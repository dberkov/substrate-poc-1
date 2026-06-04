package main

import (
	"context"
	"log"
	"net/http"
	"os"

	agentpkg "github.com/dberkov/substrate-poc-1/internal/agent"
	"github.com/dberkov/substrate-poc-1/internal/agentsrv"
)

func main() {
	ctx := context.Background()

	a, err := agentpkg.Build(ctx)
	if err != nil {
		log.Fatalf("build agent: %v", err)
	}

	notifyURL := os.Getenv("BROKER_NOTIFY_URL")
	if notifyURL == "" {
		log.Printf("BROKER_NOTIFY_URL not set; broker wake notifications disabled")
	} else {
		log.Printf("broker notify URL: %s", notifyURL)
	}

	srv, err := agentsrv.New(a, notifyURL)
	if err != nil {
		log.Fatalf("build server: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /run", srv.HandleRun)

	addr := ":80"
	log.Printf("agent-server listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, mux))
}
