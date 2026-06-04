// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const (
	defaultTemplateNamespace = "ate-demo-adk-calc"
	defaultTemplateName      = "adk-calc"
)

type runReq struct {
	SessionID string `json:"sessionId"`
	Input     string `json:"input"`
}

type runResp struct {
	Result string `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

func dialAteAPI(endpoint string) (ateapipb.ControlClient, *grpc.ClientConn, error) {
	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, nil, err
	}
	return ateapipb.NewControlClient(conn), conn, nil
}

func main() {
	ateapiAddr := flag.String("ateapi", "localhost:8080", "Address of the ateapi gRPC server")
	ingressAddr := flag.String("ingress", "localhost:8000", "Address of the ingress-broker HTTP service")
	templateNS := flag.String("template-namespace", defaultTemplateNamespace, "ActorTemplate namespace")
	templateName := flag.String("template-name", defaultTemplateName, "ActorTemplate name")
	deleteOnExit := flag.Bool("delete-on-exit", false, "Delete the actor after suspending on exit")
	flag.Parse()

	// One session per client invocation. The session ID doubles as the actor ID,
	// so each conversation gets its own isolated actor.
	sessionID := uuid.NewString()
	actorID := sessionID

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\nInterrupt received, shutting down...")
		cancel()
	}()

	// 1. Connect to ateapi.
	log.Printf("Connecting to ateapi at %s...", *ateapiAddr)
	cli, conn, err := dialAteAPI(*ateapiAddr)
	if err != nil {
		log.Fatalf("Failed to dial ateapi: %v", err)
	}
	defer conn.Close()

	// 2. Create the actor.
	log.Printf("Creating actor %s from template %s/%s...", actorID, *templateNS, *templateName)
	if _, err := cli.CreateActor(ctx, &ateapipb.CreateActorRequest{
		ActorId:                actorID,
		ActorTemplateNamespace: *templateNS,
		ActorTemplateName:      *templateName,
	}); err != nil {
		log.Fatalf("Failed to create actor: %v", err)
	}

	// // 3. Resume the actor.
	// log.Printf("Resuming actor %s...", actorID)
	// if _, err := cli.ResumeActor(ctx, &ateapipb.ResumeActorRequest{ActorId: actorID}); err != nil {
	// 	log.Fatalf("Failed to resume actor: %v", err)
	// }
	log.Println("Actor ready.")

	// Suspend (and optionally delete) the actor on exit.
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cleanupCancel()

		log.Printf("Suspending actor %s...", actorID)
		if _, err := cli.SuspendActor(cleanupCtx, &ateapipb.SuspendActorRequest{ActorId: actorID}); err != nil {
			log.Printf("Failed to suspend actor: %v", err)
		}

		if *deleteOnExit {
			log.Printf("Deleting actor %s...", actorID)
			if _, err := cli.DeleteActor(cleanupCtx, &ateapipb.DeleteActorRequest{ActorId: actorID}); err != nil {
				log.Printf("Failed to delete actor: %v", err)
			}
		}
	}()

	// 4. REPL.
	fmt.Printf("Session: %s\n", sessionID)
	fmt.Println("Type an arithmetic expression (e.g. 'calculate 2+5='). Type 'exit' to leave.")

	lines := make(chan string)
	scanErrors := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			lines <- scanner.Text()
		}
		if err := scanner.Err(); err != nil {
			scanErrors <- err
		}
		close(lines)
	}()

	for {
		fmt.Print("calc> ")
		select {
		case <-ctx.Done():
			return
		case err := <-scanErrors:
			log.Printf("Error reading stdin: %v", err)
			return
		case line, ok := <-lines:
			if !ok {
				return
			}
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			if line == "exit" {
				return
			}

			result, err := callAgent(ctx, *ingressAddr, sessionID, line)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				continue
			}
			if result.Error != "" {
				fmt.Printf("Agent error: %s\n", result.Error)
				continue
			}
			fmt.Printf("Result: %s\n", result.Result)
			log.Printf("Suspending actor %s...", actorID)
			if _, err := cli.SuspendActor(ctx, &ateapipb.SuspendActorRequest{ActorId: actorID}); err != nil {
				log.Printf("Failed to suspend actor: %v", err)
			}
		}
	}
}

func callAgent(ctx context.Context, ingressAddr, sessionID, input string) (*runResp, error) {
	url := fmt.Sprintf("http://%s/run", ingressAddr)
	jsonBody, _ := json.Marshal(runReq{SessionID: sessionID, Input: input})

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBuffer(jsonBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	// The broker holds the connection across an actor suspend/resume, so the
	// client timeout must be generous. Ctrl-C or sigterm still cancels via ctx.
	httpClient := &http.Client{Timeout: 10 * time.Minute}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("unexpected status %d: %s", resp.StatusCode, string(body))
	}

	var parsed runResp
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	return &parsed, nil
}
