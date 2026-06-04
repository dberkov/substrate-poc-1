package agentsrv

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	agentpkg "github.com/dberkov/substrate-poc-1/internal/agent"
	"google.golang.org/adk/agent"
	"google.golang.org/adk/runner"
	"google.golang.org/adk/session"
	"google.golang.org/genai"
)

const (
	appName = "calc-poc"
	userID  = "poc-user"
)

type Server struct {
	runner    *runner.Runner
	notifyURL string // POST endpoint on the broker; empty disables notifications.
	notifier  *http.Client
	registry  *registry
}

// New constructs a Server. notifyURL is the broker's wake endpoint
// (e.g. "http://ingress-broker.ate-demo-adk-calc.svc/notify"); pass "" to
// disable broker notifications (useful for local dev with no broker).
func New(a agent.Agent, notifyURL string) (*Server, error) {
	r, err := runner.New(runner.Config{
		AppName:           appName,
		Agent:             a,
		SessionService:    session.InMemoryService(),
		AutoCreateSession: true,
	})
	if err != nil {
		return nil, fmt.Errorf("runner.New: %w", err)
	}
	return &Server{
		runner:    r,
		notifyURL: notifyURL,
		notifier:  &http.Client{Timeout: 5 * time.Second},
		registry:  newRegistry(),
	}, nil
}

type runReq struct {
	SessionID string `json:"sessionId"`
	Input     string `json:"input"`
}

type runResp struct {
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

func (s *Server) HandleRun(w http.ResponseWriter, r *http.Request) {
	var req runReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, runResp{Error: "invalid JSON: " + err.Error()})
		return
	}
	if req.SessionID == "" || req.Input == "" {
		writeJSON(w, http.StatusBadRequest, runResp{Error: "sessionId and input are required"})
		return
	}

	key := dedupKey(req.SessionID, req.Input)
	e, isNew := s.registry.getOrCreate(key)

	if !isNew {
		log.Printf("run: session=%s key=%s joining in-flight/cached", req.SessionID, key)
		result, errMsg, ok := e.wait(r.Context())
		if !ok {
			// Client gave up before the first runner finished. The entry
			// stays in the registry; another caller (e.g. the broker after
			// a wake) can still pick up the result.
			writeJSON(w, http.StatusServiceUnavailable, runResp{Error: "client cancelled while waiting for cached result"})
			return
		}
		if errMsg != "" {
			writeJSON(w, http.StatusInternalServerError, runResp{Error: errMsg})
			return
		}
		writeJSON(w, http.StatusOK, runResp{Result: result})
		return
	}

	log.Printf("run: session=%s key=%s input=%q starting", req.SessionID, key, req.Input)

	// Detach from the request context: if the broker's TCP connection drops
	// when the actor is suspended, we still want the goroutine to finish on
	// resume, cache the result, and notify the broker.
	runCtx := context.Background()

	// // Stamp the actor ID (extracted from the inbound Host header, which atenet
	// // sets to "<actor-id>.actors.resources.substrate.ate.dev") onto runCtx so
	// // downstream MCP tool calls can identify which actor they belong to. The
	// // egress-broker reads this from the X-Actor-Id header to decide which
	// // actor to resume after the upstream call returns.
	// actorID := agentpkg.ActorIDFromHost(r.Host)
	actorID := req.SessionID
	if actorID != "" {
		log.Printf("run: session=%s actor=%s (from Host=%q)", req.SessionID, actorID, r.Host)
		runCtx = agentpkg.WithActorID(runCtx, actorID)
	} else {
		log.Printf("run: session=%s WARNING no actor ID could be extracted from Host=%q", req.SessionID, r.Host)
	}

	msg := &genai.Content{
		Role:  "user",
		Parts: []*genai.Part{{Text: req.Input}},
	}

	var final, errMsg string
	for ev, err := range s.runner.Run(runCtx, userID, req.SessionID, msg, agent.RunConfig{}) {
		if err != nil {
			errMsg = err.Error()
			log.Printf("run: session=%s error=%v", req.SessionID, err)
			break
		}
		if ev == nil || !ev.IsFinalResponse() || ev.Content == nil {
			continue
		}
		for _, p := range ev.Content.Parts {
			if p.Text != "" {
				final = p.Text
			}
		}
	}

	e.complete(final, errMsg)
	s.notifyBroker(req.SessionID, req.Input)

	log.Printf("run: session=%s key=%s result=%q err=%q", req.SessionID, key, final, errMsg)

	if errMsg != "" {
		writeJSON(w, http.StatusInternalServerError, runResp{Error: errMsg})
		return
	}
	writeJSON(w, http.StatusOK, runResp{Result: final})
}

// notifyBroker tells the broker that a result is ready for (sessionID, input).
// Best-effort: if the broker is unreachable, the original /run response will
// still carry the result. The broker matters only when the original TCP
// connection was reset by a suspend.
func (s *Server) notifyBroker(sessionID, input string) {
	if s.notifyURL == "" {
		return
	}
	body, _ := json.Marshal(runReq{SessionID: sessionID, Input: input})
	req, err := http.NewRequest(http.MethodPost, s.notifyURL, bytes.NewReader(body))
	if err != nil {
		log.Printf("notify: build request: %v", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.notifier.Do(req)
	if err != nil {
		log.Printf("notify %s: %v", s.notifyURL, err)
		return
	}
	defer resp.Body.Close()
	log.Printf("notify %s: status=%d", s.notifyURL, resp.StatusCode)
}

func writeJSON(w http.ResponseWriter, status int, body runResp) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
