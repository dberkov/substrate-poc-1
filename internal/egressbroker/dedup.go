package egressbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"
)

// pending holds a single in-flight (or already-completed) upstream MCP call.
// Multiple agent-side HTTP retries for the same (actorID, body) join one
// pending entry, so a suspend/resume cycle does not produce a duplicate
// upstream call to the MCP server.
//
// The entry is filled in by the goroutine that forwards the request to the
// MCP server. Concurrent attachers wait on done and then replay the buffered
// response.
type pending struct {
	done    chan struct{}
	status  int
	header  http.Header
	body    []byte
	err     error
	created time.Time
}

func (p *pending) wait(ctx context.Context) bool {
	select {
	case <-p.done:
		return true
	case <-ctx.Done():
		return false
	}
}

// dedupTable maps a per-actor request hash to its in-flight or cached entry.
// Entries are evicted by ttl after completion to bound memory if a retry
// never arrives.
type dedupTable struct {
	mu      sync.Mutex
	entries map[string]*pending
	ttl     time.Duration
	now     func() time.Time
}

func newDedupTable(ttl time.Duration) *dedupTable {
	return &dedupTable{
		entries: make(map[string]*pending),
		ttl:     ttl,
		now:     time.Now,
	}
}

// getOrCreate returns the entry for key. isNew is true iff this call created
// it; the creator is responsible for filling status/body/err and closing done.
func (t *dedupTable) getOrCreate(key string) (e *pending, isNew bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	log.Printf("@@ dedupTable keys=%v", slices.Sorted(maps.Keys(t.entries)))
	if existing, ok := t.entries[key]; ok {
		return existing, false
	}
	e = &pending{done: make(chan struct{}), created: t.now()}
	t.entries[key] = e
	return e, true
}

// drop removes the entry, if present. Called after a successful replay so the
// next call from the actor with the same body executes a fresh upstream call.
func (t *dedupTable) drop(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, key)
}

// gc evicts completed entries older than ttl. Runs in a background goroutine.
func (t *dedupTable) gc() {
	t.mu.Lock()
	defer t.mu.Unlock()
	cutoff := t.now().Add(-t.ttl)
	for k, p := range t.entries {
		select {
		case <-p.done:
			if p.created.Before(cutoff) {
				delete(t.entries, k)
			}
		default:
		}
	}
}

// jsonrpcEnvelope captures the JSON-RPC fields the broker actually cares
// about. Extra fields (jsonrpc, meta, etc.) are deliberately ignored so the
// dedup key is robust against future envelope additions.
type jsonrpcEnvelope struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
	ID     json.RawMessage `json:"id"`
}

// dedupKey returns a stable key for (actor, logical request). The JSON-RPC
// `id` field is INTENTIONALLY excluded: a single logical tool call may be
// retried with a fresh id (by the ADK connectionRefresher, by an LLM-level
// retry, or by a snapshot/resume cycle), and those retries must collapse to
// one upstream call. Hashing the raw body would treat them as distinct.
//
// The key is actorID + ":" + sha256(method || NUL || canonical(params)).
// Canonical re-marshal sorts object keys, so {"a":1,"b":2} and {"b":2,"a":1}
// produce the same hash. If the body isn't valid JSON-RPC we fall back to
// hashing the raw body so behavior stays well-defined for non-MCP traffic.
func dedupKey(actorID string, body []byte) string {
	var env jsonrpcEnvelope
	if err := json.Unmarshal(body, &env); err != nil || env.Method == "" {
		sum := sha256.Sum256(body)
		log.Printf("@@@ dedupKey: actor=%s fallback raw-body hash (parse err: %v)", actorID, err)
		return actorID + ":raw:" + hex.EncodeToString(sum[:8])
	}
	canon, err := canonicalJSON(env.Params)
	if err != nil {
		sum := sha256.Sum256(body)
		log.Printf("@@@ dedupKey: actor=%s fallback raw-body hash (canon err: %v)", actorID, err)
		return actorID + ":raw:" + hex.EncodeToString(sum[:8])
	}
	h := sha256.New()
	h.Write([]byte(env.Method))
	h.Write([]byte{0})
	h.Write(canon)
	key := actorID + ":" + hex.EncodeToString(h.Sum(nil)[:8])
	log.Printf("@@@ dedupKey: actor=%s method=%s params=%s id=%s key=%s",
		actorID, env.Method, string(canon), string(env.ID), key)
	return key
}

// extractJSONRPCID returns the raw bytes of the JSON-RPC `id` field from a
// request body (e.g. `5`, `"abc"`), or nil if absent or unparseable. The
// bytes are valid JSON suitable for substitution into a response envelope.
func extractJSONRPCID(body []byte) json.RawMessage {
	var env jsonrpcEnvelope
	if err := json.Unmarshal(body, &env); err != nil || len(env.ID) == 0 {
		return nil
	}
	return env.ID
}

// rewriteJSONRPCID replaces the top-level `id` field in a JSON-RPC response
// body with newID. The agent's MCP client matches responses to its pending
// requests by id, so when we replay a cached response to a retry that used a
// different id, we must rewrite or the client silently drops it.
//
// Only the top-level `id` is touched. If the response is SSE (text/event-
// stream) with multiple events, this rewriter does not handle it and returns
// the body unchanged; the broker logs a warning in that case.
func rewriteJSONRPCID(body []byte, newID json.RawMessage) []byte {
	if len(newID) == 0 {
		return body
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return body
	}
	if _, ok := raw["id"]; !ok {
		return body
	}
	raw["id"] = newID
	out, err := json.Marshal(raw)
	if err != nil {
		return body
	}
	return out
}

// canonicalJSON re-serializes a JSON value with object keys sorted. Go's
// encoding/json sorts map[string]any keys at marshal time, so unmarshal into
// any + marshal back is sufficient for canonicalization.
func canonicalJSON(raw json.RawMessage) ([]byte, error) {
	if len(raw) == 0 {
		return []byte("null"), nil
	}
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}
