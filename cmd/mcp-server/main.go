package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type calcArgs struct {
	A  float64 `json:"a"  jsonschema:"First operand"`
	B  float64 `json:"b"  jsonschema:"Second operand"`
	Op string  `json:"op" jsonschema:"Operator, one of +, -, *, /"`
}

type calcResult struct {
	Value float64 `json:"value,omitempty"`
	Error string  `json:"error,omitempty"`
}

func calculate(_ context.Context, _ *mcp.CallToolRequest, in calcArgs) (_ *mcp.CallToolResult, res calcResult, _ error) {
	defer func() {
		log.Printf("calculator: result is=%v", res)
	}()
	log.Printf("calculator: received a=%v b=%v op=%q", in.A, in.B, in.Op)
	log.Printf("calculator: sleeping for 20 sec...")
	time.Sleep(20 * time.Second)
	switch in.Op {
	case "+":
		return nil, calcResult{Value: in.A + in.B}, nil
	case "-":
		return nil, calcResult{Value: in.A - in.B}, nil
	case "*":
		return nil, calcResult{Value: in.A * in.B}, nil
	case "/":
		if in.B == 0 {
			return nil, calcResult{Error: "division by zero"}, nil
		}
		return nil, calcResult{Value: in.A / in.B}, nil
	default:
		return nil, calcResult{Error: fmt.Sprintf("unsupported operator %q", in.Op)}, nil
	}
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	listen := flag.String("listen", envOr("LISTEN_ADDR", ":80"), "Address to listen on")
	flag.Parse()

	server := mcp.NewServer(&mcp.Implementation{Name: "calc-mcp-server", Version: "v1.0.0"}, nil)
	mcp.AddTool(server, &mcp.Tool{
		Name:        "calculator",
		Description: "Computes A op B for + - * /. Takes ~20 seconds.",
	}, calculate)

	// JSONResponse forces application/json single-shot responses instead of
	// text/event-stream. The egress-broker needs a fixed-shape envelope to
	// rewrite the JSON-RPC `id` on replay (see internal/egressbroker), and
	// SSE-stream EOF was confusing the ADK MCP client into refreshing its
	// session after every tool call.
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return server
	}, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})

	mux := http.NewServeMux()
	mux.Handle("/mcp", handler)
	mux.Handle("/mcp/", handler)

	log.Printf("mcp-server listening on %s", *listen)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
