package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/adk/agent"
	"google.golang.org/adk/agent/llmagent"
	"google.golang.org/adk/model/gemini"
	"google.golang.org/adk/tool"
	"google.golang.org/adk/tool/mcptoolset"
	"google.golang.org/genai"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// HeaderActorID must match egressbroker.HeaderActorID. Duplicated here to
// avoid an import cycle through the broker package.
const HeaderActorID = "X-Actor-Id"

// actorHostSuffix is the FQDN suffix substrate uses to route to an actor.
// A request arriving at the agent-server with Host "calc-1<suffix>" was
// targeted at actor "calc-1".
const actorHostSuffix = ".actors.resources.substrate.ate.dev"

// selfSuspendDelay is how long after a tools/call request the agent waits
// before calling SuspendActor on itself. Long enough for the request to
// reach the broker and start the upstream call; short enough to suspend
// while the broker is still holding the upstream open.
const selfSuspendDelay = 1 * time.Second

// ActorIDFromHost pulls the actor ID out of an HTTP request's Host header.
// Substrate routes inbound traffic to actor pods using FQDNs of the form
// "<actor-id>.actors.resources.substrate.ate.dev"; when the suffix is
// present the leading label is the actor ID. If the suffix is absent (local
// dev, port-forward, hand-crafted curl) the bare host is returned, so
// callers always get a non-empty identifier when Host is set.
func ActorIDFromHost(host string) string {
	if i := strings.IndexByte(host, ':'); i >= 0 {
		host = host[:i]
	}
	if strings.HasSuffix(host, actorHostSuffix) {
		return strings.TrimSuffix(host, actorHostSuffix)
	}
	return host
}

type actorIDCtxKey struct{}

// WithActorID returns ctx tagged with actorID. The HTTP layer calls this
// before invoking the ADK runner so that any MCP tool call made inside the
// run inherits the identity of the actor that is currently handling the
// request.
func WithActorID(ctx context.Context, actorID string) context.Context {
	if actorID == "" {
		return ctx
	}
	return context.WithValue(ctx, actorIDCtxKey{}, actorID)
}

// ActorIDFromContext returns the actor ID stamped on ctx by WithActorID, or
// "" if none was set.
func ActorIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(actorIDCtxKey{}).(string)
	return v
}

// actorIDInjector is an http.RoundTripper that:
//   - copies the actor ID from the outbound request's context into the
//     X-Actor-Id header (so the egress-broker knows which actor to resume).
//   - on `tools/call` requests, schedules a self-SuspendActor RPC
//     selfSuspendDelay later. This exercises the broker's suspend/resume
//     retry path: agent suspends mid-call, broker holds the upstream open,
//     broker calls ResumeActor on completion, agent retries, broker replays
//     the cached response.
//
// The actor ID is per-request (read from context, not stored here) because
// a single agent-server process may serve traffic for different actor IDs
// over its lifetime.
type actorIDInjector struct {
	base   http.RoundTripper
	ateapi ateapipb.ControlClient // optional; nil disables self-suspend
}

func (i *actorIDInjector) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	actorID := ActorIDFromContext(r.Context())
	if actorID != "" {
		r.Header.Set(HeaderActorID, actorID)
	}

	// Peek at the body to decide whether this is a tools/call worth
	// suspending on. Buffering is safe for MCP — bodies are small JSON-RPC
	// envelopes — and we restore the body so the underlying transport can
	// still consume it.
	var cancelSuspend chan struct{}
	if i.ateapi != nil && actorID != "" && r.Body != nil {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		r.Body = io.NopCloser(bytes.NewReader(body))
		if err == nil && isToolsCall(body) {
			cancelSuspend = make(chan struct{})
			scheduleSelfSuspend(i.ateapi, actorID, cancelSuspend)
		}
	}

	resp, err := i.base.RoundTrip(r)
	// Signal the suspend goroutine that the upstream call already returned,
	// so it can short-circuit if 1s hasn't elapsed yet. A fast (sub-1s)
	// response means there's no in-flight call to protect with a suspend.
	if cancelSuspend != nil {
		close(cancelSuspend)
	}
	return resp, err
}

// isToolsCall reports whether body is a JSON-RPC envelope whose method is
// "tools/call". Returns false for any other method (initialize, tools/list,
// ping, notifications/*) so the handshake and refresher housekeeping aren't
// disrupted by self-suspends.
func isToolsCall(body []byte) bool {
	var env struct {
		Method string `json:"method"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return false
	}
	return env.Method == "tools/call"
}

// scheduleSelfSuspend fires a goroutine that races a selfSuspendDelay timer
// against the cancel channel. If the timer wins, the actor is suspended via
// substrate (the MCP call is still in-flight, so the suspend exercises the
// broker's hold-and-resume retry path). If cancel is closed first — i.e.
// the upstream returned within selfSuspendDelay — no suspend happens, since
// there's no in-flight call to protect.
//
// The SuspendActor RPC normally returns an error: the actor freezes before
// the response arrives and the gRPC connection breaks. That's expected and
// logged. The broker is responsible for the matching ResumeActor when the
// upstream MCP call completes.
func scheduleSelfSuspend(client ateapipb.ControlClient, actorID string, cancel <-chan struct{}) {
	go func() {
		select {
		case <-cancel:
			log.Printf("self-suspend: upstream returned within %s; skipping suspend for actor=%s", selfSuspendDelay, actorID)
			return
		case <-time.After(selfSuspendDelay):
		}
		log.Printf("self-suspend: %s elapsed without response; calling SuspendActor for actor=%s", selfSuspendDelay, actorID)
		ctx, ctxCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer ctxCancel()
		if _, err := client.SuspendActor(ctx, &ateapipb.SuspendActorRequest{ActorId: actorID}); err != nil {
			log.Printf("self-suspend: SuspendActor returned err=%v (expected if suspend succeeded)", err)
			return
		}
		log.Printf("self-suspend: SuspendActor returned without error (unusual; actor may have been already suspended)")
	}()
}

// dialAteAPI returns a lazy gRPC client for substrate's ateapi. The actual
// TCP connection is established on first use. Returns (nil, nil) when addr
// is empty so the caller can run without the self-suspend feature.
func dialAteAPI(addr string) (ateapipb.ControlClient, error) {
	if addr == "" {
		return nil, nil
	}
	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("dial ateapi %s: %w", addr, err)
	}
	return ateapipb.NewControlClient(conn), nil
}

func Build(ctx context.Context) (agent.Agent, error) {
	apiKey := os.Getenv("GOOGLE_API_KEY")
	if apiKey == "" {
		return nil, fmt.Errorf("GOOGLE_API_KEY env var is required")
	}

	mcpURL := os.Getenv("CALC_MCP_URL")
	if mcpURL == "" {
		return nil, fmt.Errorf("CALC_MCP_URL env var is required")
	}

	// ATEAPI_ADDR enables the self-suspend behavior. Leave unset to disable
	// (e.g. for local dev where the substrate control plane isn't reachable).
	ateapiClient, err := dialAteAPI(os.Getenv("ATEAPI_ADDR"))
	if err != nil {
		return nil, err
	}
	if ateapiClient != nil {
		log.Printf("self-suspend enabled: will SuspendActor %s after every tools/call", selfSuspendDelay)
	} else {
		log.Printf("self-suspend disabled (ATEAPI_ADDR not set)")
	}

	model, err := gemini.NewModel(ctx, "gemini-flash-latest", &genai.ClientConfig{APIKey: apiKey})
	if err != nil {
		return nil, fmt.Errorf("gemini.NewModel: %w", err)
	}

	mcpTools, err := mcptoolset.New(mcptoolset.Config{
		Transport: &mcp.StreamableClientTransport{
			Endpoint: mcpURL,
			HTTPClient: &http.Client{
				Transport: &actorIDInjector{base: http.DefaultTransport, ateapi: ateapiClient},
			},
			// The egress-broker only proxies POST /mcp. The default client
			// behavior opens a long-lived GET /mcp SSE stream for server-
			// initiated notifications, which the broker doesn't route; that
			// failed stream was contributing to spurious session refreshes
			// (tools/call → ping → tools/call retry) and a duplicate upstream
			// call for every tool invocation.
			DisableStandaloneSSE: true,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("mcptoolset.New: %w", err)
	}

	return llmagent.New(llmagent.Config{
		Name:        "calc_agent",
		Model:       model,
		Description: "Evaluates simple two-operand arithmetic expressions.",
		Instruction: "Parse the arithmetic expression in the user's message. " +
			"Always call the `calculator` tool with operands a, b and operator op (one of +, -, *, /). " +
			"After the tool returns, reply with ONLY the numeric result " +
			"(or the error string if the tool returned one). No prose, no explanation.",
		Toolsets: []tool.Toolset{mcpTools},
	})
}
