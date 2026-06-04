package agent

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"google.golang.org/adk/agent"
	"google.golang.org/adk/agent/llmagent"
	"google.golang.org/adk/model/gemini"
	"google.golang.org/adk/tool"
	"google.golang.org/adk/tool/functiontool"
	"google.golang.org/genai"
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

func calculate(_ tool.Context, in calcArgs) (calcResult, error) {
	log.Printf("calculator: received a=%v b=%v op=%q, sleeping 20s", in.A, in.B, in.Op)
	time.Sleep(20 * time.Second)
	switch in.Op {
	case "+":
		return calcResult{Value: in.A + in.B}, nil
	case "-":
		return calcResult{Value: in.A - in.B}, nil
	case "*":
		return calcResult{Value: in.A * in.B}, nil
	case "/":
		if in.B == 0 {
			return calcResult{Error: "division by zero"}, nil
		}
		return calcResult{Value: in.A / in.B}, nil
	default:
		return calcResult{Error: fmt.Sprintf("unsupported operator %q", in.Op)}, nil
	}
}

func Build(ctx context.Context) (agent.Agent, error) {
	apiKey := os.Getenv("GOOGLE_API_KEY")
	if apiKey == "" {
		return nil, fmt.Errorf("GOOGLE_API_KEY env var is required")
	}

	model, err := gemini.NewModel(ctx, "gemini-flash-latest", &genai.ClientConfig{APIKey: apiKey})
	if err != nil {
		return nil, fmt.Errorf("gemini.NewModel: %w", err)
	}

	calcTool, err := functiontool.New(
		functiontool.Config{
			Name:        "calculator",
			Description: "Computes A op B for + - * /. Takes ~20 seconds.",
		},
		calculate,
	)
	if err != nil {
		return nil, fmt.Errorf("functiontool.New: %w", err)
	}

	return llmagent.New(llmagent.Config{
		Name:        "calc_agent",
		Model:       model,
		Description: "Evaluates simple two-operand arithmetic expressions.",
		Instruction: "Parse the arithmetic expression in the user's message. " +
			"Always call the `calculator` tool with operands a, b and operator op (one of +, -, *, /). " +
			"After the tool returns, reply with ONLY the numeric result " +
			"(or the error string if the tool returned one). No prose, no explanation.",
		Tools: []tool.Tool{calcTool},
	})
}
