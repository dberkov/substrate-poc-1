// Package egressbroker is a buffering HTTP proxy that sits between the
// ADK agent (running inside an actor-substrate gVisor sandbox) and an
// upstream MCP server.
//
// Why it exists. A long-running MCP tool call can outlast the actor's
// uptime: the actor may be suspended while the tool is still running on the
// MCP server. When the actor is suspended its TCP sockets are torn down, so
// the in-flight HTTP request from agent to MCP server would normally be
// lost.
//
// What it does. The broker holds the agent->upstream call in a goroutine
// that is detached from the agent's HTTP request context. When the actor
// suspends:
//
//  1. The agent->broker TCP connection drops; the broker observes the
//     client cancellation but does NOT cancel the upstream call.
//  2. Upstream eventually responds. The broker buffers the response and
//     calls the substrate `ResumeActor` ateapi gRPC to wake the actor.
//  3. The agent retries the same MCP request via the broker. The broker
//     dedupes by (actorID, body-hash), finds the cached response, and
//     replays it.
//
// Headers. The agent stamps `X-Actor-Id` on every outbound MCP request so
// the broker knows which actor to wake.
package egressbroker

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// HeaderActorID is the HTTP header the agent uses to identify itself.
const HeaderActorID = "X-Actor-Id"

type Broker struct {
	upstreamURL string
	httpClient  *http.Client
	ateapi      ateapipb.ControlClient
	table       *dedupTable
	// upstreamTimeout caps how long a single upstream call can run before
	// it's abandoned. Set generously: it must exceed the longest tool call.
	upstreamTimeout time.Duration
	// resumeTimeout caps the ateapi ResumeActor RPC.
	resumeTimeout time.Duration
}

type Config struct {
	UpstreamURL     string
	AteapiAddr      string
	UpstreamTimeout time.Duration
	ResumeTimeout   time.Duration
	EntryTTL        time.Duration
}

// New dials ateapi and returns a configured Broker. The returned cleanup
// closes the gRPC connection.
func New(cfg Config) (*Broker, func() error, error) {
	if cfg.UpstreamURL == "" {
		return nil, nil, errors.New("UpstreamURL is required")
	}
	if cfg.AteapiAddr == "" {
		return nil, nil, errors.New("AteapiAddr is required")
	}
	if cfg.UpstreamTimeout == 0 {
		cfg.UpstreamTimeout = 5 * time.Minute
	}
	if cfg.ResumeTimeout == 0 {
		cfg.ResumeTimeout = 30 * time.Second
	}
	if cfg.EntryTTL == 0 {
		// Retention window for completed entries. Long enough to absorb a
		// suspend/resume retry (the agent typically retries within seconds
		// of resume), short enough that an identical follow-up call later
		// in the session isn't silently served from cache.
		cfg.EntryTTL = 60 * time.Second
	}

	// Substrate's ateapi terminates TLS with a self-signed cert at the
	// gRPC boundary; the sandbox demo client uses InsecureSkipVerify too.
	// For a production deployment this would be replaced with a real CA.
	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})
	conn, err := grpc.NewClient(cfg.AteapiAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, nil, fmt.Errorf("dial ateapi %s: %w", cfg.AteapiAddr, err)
	}

	b := &Broker{
		upstreamURL: cfg.UpstreamURL,
		// No client-side timeout on the http.Client itself; we apply
		// per-request deadlines via context so the upstream call is
		// independent of the agent's HTTP request lifetime.
		httpClient:      &http.Client{},
		ateapi:          ateapipb.NewControlClient(conn),
		table:           newDedupTable(cfg.EntryTTL),
		upstreamTimeout: cfg.UpstreamTimeout,
		resumeTimeout:   cfg.ResumeTimeout,
	}
	go b.gcLoop(cfg.EntryTTL / 2)
	return b, conn.Close, nil
}

func (b *Broker) gcLoop(interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for range tick.C {
		b.table.gc()
	}
}

// HandleMCP is mounted at the broker's MCP endpoint. It accepts a JSON-RPC
// request from the agent, forwards it to the upstream MCP server in a
// detached goroutine, and either streams the response back to the agent (if
// the agent stays connected) or wakes the actor on resume (if it doesn't).
func (b *Broker) HandleMCP(w http.ResponseWriter, r *http.Request) {
	actorID := r.Header.Get(HeaderActorID)
	if actorID == "" {
		http.Error(w, HeaderActorID+" header is required", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}

	key := dedupKey(actorID, body)
	entry, isNew := b.table.getOrCreate(key)

	if isNew {
		log.Printf("egress: actor=%s key=%s new upstream call (%d bytes)", actorID, key, len(body))
		// Detach from the agent's request context so a TCP disconnect
		// (caused by actor suspend) does not cancel the upstream call.
		go b.runUpstream(actorID, key, body, r.Header, entry)
	} else {
		log.Printf("egress: actor=%s key=%s joining in-flight/cached entry", actorID, key)
	}

	if !entry.wait(r.Context()) {
		// Agent disconnected (likely suspended) before upstream finished.
		// The goroutine keeps running; on completion it will call
		// ResumeActor and a retry from the woken actor will pick the
		// cached response up.
		log.Printf("egress: actor=%s key=%s client cancelled while waiting; upstream continues", actorID, key)
		return
	}

	if entry.err != nil {
		log.Printf("egress: actor=%s key=%s upstream error: %v", actorID, key, entry.err)
		http.Error(w, entry.err.Error(), http.StatusBadGateway)
		// Drop on hard failure so the agent's next attempt re-runs upstream
		// rather than re-serving the same error forever.
		b.table.drop(key)
		return
	}

	written := replay(w, entry, body)
	// DO NOT drop the entry here. Rationale:
	//
	// In the suspend/resume flow the actor's TCP namespace is torn down
	// silently (no FIN, no RST). Go's http server can't detect the silent
	// half-close while we're idly blocked on entry.wait(), so r.Context()
	// stays "alive" and wait() returns true once upstream completes — but
	// the write below goes to a dead socket and the bytes are lost. The
	// agent, when it resumes a moment later, sees EOF on its pending
	// CallTool, kicks the connection-refresher, and retries.
	//
	// If we drop the entry here, the retry finds an empty table and we
	// re-run the upstream call from scratch. Leaving the entry in place
	// lets the retry hit the cached response (with id rewritten to match
	// the retry's JSON-RPC id) instead. The entry is GC'd by TTL —
	// short by default so identical legitimate later calls aren't shadowed
	// for long.
	log.Printf("egress: actor=%s key=%s replayed %d bytes status=%d (entry retained for retry window)", actorID, key, written, entry.status)
}

// runUpstream performs the actual upstream MCP call, then wakes the actor
// regardless of whether anyone is currently attached. The agent will retry
// the call when it resumes; that retry attaches to this same entry.
func (b *Broker) runUpstream(actorID, key string, body []byte, agentHeaders http.Header, entry *pending) {
	defer close(entry.done)

	ctx, cancel := context.WithTimeout(context.Background(), b.upstreamTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.upstreamURL, bytes.NewReader(body))
	if err != nil {
		entry.err = fmt.Errorf("build upstream request: %w", err)
		return
	}
	// Forward MCP-relevant headers. Keep this list narrow so the broker
	// doesn't blindly pass through hop-by-hop or auth headers it shouldn't.
	copyIfSet(req.Header, agentHeaders, "Content-Type", "Accept", "MCP-Protocol-Version", "Mcp-Session-Id")
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if req.Header.Get("Accept") == "" {
		req.Header.Set("Accept", "application/json, text/event-stream")
	}

	resp, err := b.httpClient.Do(req)
	if err != nil {
		entry.err = fmt.Errorf("upstream %s: %w", b.upstreamURL, err)
		b.resumeActor(actorID)
		return
	}
	defer resp.Body.Close()

	buf, err := io.ReadAll(resp.Body)
	if err != nil {
		entry.err = fmt.Errorf("read upstream body: %w", err)
		b.resumeActor(actorID)
		return
	}
	entry.status = resp.StatusCode
	entry.header = resp.Header.Clone()
	entry.body = buf

	log.Printf("egress: actor=%s key=%s upstream done status=%d %d bytes; waking actor", actorID, key, resp.StatusCode, len(buf))
	b.resumeActor(actorID)
}

// resumeActor asks substrate to bring the actor back to running so it can
// retry the MCP call and pick up the buffered response. Best-effort: if the
// actor is already running, ResumeActor is a no-op-equivalent and any error
// is logged but does not poison the entry (the agent can poll/retry on its
// own anyway).
func (b *Broker) resumeActor(actorID string) {
	ctx, cancel := context.WithTimeout(context.Background(), b.resumeTimeout)
	defer cancel()
	_, err := b.ateapi.ResumeActor(ctx, &ateapipb.ResumeActorRequest{ActorId: actorID})
	if err != nil {
		log.Printf("egress: resume actor=%s: %v", actorID, err)
		return
	}
	log.Printf("egress: resume actor=%s ok", actorID)
}

// replay writes the cached upstream response back to the agent. If the
// retry's JSON-RPC id differs from the id that was on the wire when we
// called upstream, the cached response's `id` field is rewritten to match
// the retry — the agent's MCP client matches responses to its pending
// requests by id and would silently drop a mismatched response.
//
// Only JSON-RPC envelopes (application/json) are rewritten. SSE responses
// (text/event-stream) are passed through verbatim with a warning, since
// per-event id rewriting is not implemented yet.
func replay(w http.ResponseWriter, p *pending, retryBody []byte) int {
	body := p.body
	contentType := p.header.Get("Content-Type")
	if retryID := extractJSONRPCID(retryBody); retryID != nil {
		if isJSONContent(contentType) {
			body = rewriteJSONRPCID(p.body, retryID)
		} else {
			log.Printf("egress: WARNING upstream response Content-Type=%q is not JSON; replaying without id rewrite — agent may drop the response", contentType)
		}
	}
	for k, vs := range p.header {
		// Drop hop-by-hop headers (and Content-Length, which Go re-derives
		// from the body we're about to write — and which may have changed
		// after id rewrite).
		if k == "Content-Length" || k == "Transfer-Encoding" || k == "Connection" {
			continue
		}
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(p.status)
	n, _ := w.Write(body)
	return n
}

func isJSONContent(contentType string) bool {
	// Crude but adequate: matches "application/json", "application/json; charset=utf-8", etc.
	return strings.HasPrefix(contentType, "application/json")
}

func copyIfSet(dst, src http.Header, names ...string) {
	for _, n := range names {
		if v := src.Get(n); v != "" {
			dst.Set(n, v)
		}
	}
}
