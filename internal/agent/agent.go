package agent

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/adk/agent"
	"google.golang.org/adk/agent/llmagent"
	"google.golang.org/adk/model/gemini"
	"google.golang.org/adk/tool"
	"google.golang.org/adk/tool/mcptoolset"
	"google.golang.org/genai"
)

// HeaderActorID must match egressbroker.HeaderActorID. Duplicated here to
// avoid an import cycle through the broker package.
const HeaderActorID = "X-Actor-Id"

// actorHostSuffix is the FQDN suffix substrate uses to route to an actor.
// A request arriving at the agent-server with Host "calc-1<suffix>" was
// targeted at actor "calc-1".
const actorHostSuffix = ".actors.resources.substrate.ate.dev"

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

// actorIDInjector is an http.RoundTripper that copies the actor ID from the
// outbound request's context into the X-Actor-Id header. The egress-broker
// uses that header to know which actor to resume after the MCP call returns.
//
// The actor ID is per-request, not per-process: a single agent-server
// constructed once at startup may serve traffic for different actor IDs over
// its lifetime (atenet routes by Host header). Putting the ID on the
// context, not in this struct, keeps the RoundTripper stateless and lets
// the agent be reused across requests.
type actorIDInjector struct {
	base http.RoundTripper
}

func (i *actorIDInjector) RoundTrip(r *http.Request) (*http.Response, error) {
	if id := ActorIDFromContext(r.Context()); id != "" {
		r = r.Clone(r.Context())
		r.Header.Set(HeaderActorID, id)
	}
	return i.base.RoundTrip(r)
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

	model, err := gemini.NewModel(ctx, "gemini-flash-latest", &genai.ClientConfig{APIKey: apiKey})
	if err != nil {
		return nil, fmt.Errorf("gemini.NewModel: %w", err)
	}

	mcpTools, err := mcptoolset.New(mcptoolset.Config{
		Transport: &mcp.StreamableClientTransport{
			Endpoint: mcpURL,
			HTTPClient: &http.Client{
				Transport: &actorIDInjector{base: http.DefaultTransport},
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
