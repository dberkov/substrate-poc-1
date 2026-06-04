package agent

import (
	"context"
	"fmt"
	"os"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/adk/agent"
	"google.golang.org/adk/agent/llmagent"
	"google.golang.org/adk/model/gemini"
	"google.golang.org/adk/tool"
	"google.golang.org/adk/tool/mcptoolset"
	"google.golang.org/genai"
)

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
		Transport: &mcp.StreamableClientTransport{Endpoint: mcpURL},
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
