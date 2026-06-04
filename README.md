# ADK Calculator Demo on Agent Substrate

This repo demos a minimal Google ADK (Go) agent hosted on
[Agent Substrate](https://github.com/agent-substrate/substrate).

The agent receives a simple arithmetic expression (e.g. `calculate 2+5=`) and
invokes a `calculator` function tool that sleeps 20 seconds before returning the
result. State is preserved across actor suspend/resume — each conversation gets
its own actor named after the client's session ID.

## Components

1. **agent-server (`cmd/agent-server`)** — HTTP server (`POST /run`) that wraps an
   ADK `llmagent` configured with `gemini-flash-latest` and the in-process
   `calculator` tool. Runs inside the Substrate actor.
2. **client (`cmd/client`)** — REPL that generates a session ID, creates an actor
   with that ID via the ateapi gRPC service, resumes it, and sends each user
   line to the agent through the atenet HTTP router. Suspends and deletes the
   actor on exit.

## Prerequisites

- A Kubernetes cluster with [Agent Substrate](https://github.com/agent-substrate/substrate)
  installed (`./hack/install-ate.sh --deploy-ate-system` in the substrate repo).
- `ko` installed for building images.
- A GCS bucket for actor snapshots (set as `BUCKET_NAME`).
- A Gemini API key (https://aistudio.google.com/apikey) set as `GOOGLE_API_KEY`.
- `kubectl-ate` CLI installed (`go install ./cmd/kubectl-ate` from the substrate repo).

## How to Run on Agent Substrate

### 1. Build and Deploy the ActorTemplate

> [!NOTE]
> Do not manually edit `deploy/agent-server.yaml.tmpl`. The installation script
> automatically injects your `${BUCKET_NAME}` and `${GOOGLE_API_KEY}` environment
> variables during deployment.

Copy the env template, fill in your values, and source it:

```bash
cp hack/poc-dev-env.sh.example .poc-dev-env.sh
$EDITOR .poc-dev-env.sh   # set PROJECT_ID, BUCKET_NAME, GOOGLE_API_KEY, KO_DOCKER_REPO
```

Build the agent-server image and apply the resolved manifests:

```bash
./hack/install-agent-server.sh --deploy-all
```

This command will:
- Build the agent-server image using `ko`.
- Create the `ate-demo-adk-calc` namespace.
- Create the `WorkerPool` and `ActorTemplate` (named `adk-calc`).

Wait until the template is ready:

```bash
kubectl wait --for=condition=Ready actortemplate/adk-calc -n ate-demo-adk-calc --timeout=5m
```

### 2. Port-Forward Services

Run the client locally — it needs to reach two cluster services. Open two
terminals:

```bash
# Terminal 1: ateapi gRPC server (for actor lifecycle: create / resume / suspend / delete)
kubectl port-forward -n ate-system svc/api 8080:443

# Terminal 2: atenet HTTP router (forwards requests to the ingress-broker)
kubectl port-forward -n ate-demo-adk-calc svc/ingress-broker 8000:80
```

### 3. Run the Client

Build and run:

```bash
go build -o bin/client ./cmd/client
./bin/client --ateapi=localhost:8080 --ingress=localhost:8000 --delete-on-exit=true
```

The client will:
1. Generate a UUID session ID (also used as the actor ID).
2. Create the actor from the `ate-demo-adk-calc/adk-calc` template via ateapi.
3. Resume the actor.
4. Enter a `calc>` REPL. Type arithmetic expressions; each call takes ~20s
   because the calculator tool sleeps.
5. On `exit` (or Ctrl-C), suspend and delete the actor.

Example session:

```
Session: 8f3a2c1e-...
Type an arithmetic expression (e.g. 'calculate 2+5='). Type 'exit' to leave.
calc> calculate 2+5=
Result: 7
calc> calculate 10/2=
Result: 5
calc> exit
```

Flags:

| Flag | Default | Purpose |
|---|---|---|
| `--ateapi` | `localhost:8080` | ateapi gRPC address |
| `--atenet` | `localhost:8000` | atenet router HTTP address |
| `--template-namespace` | `ate-demo-adk-calc` | ActorTemplate namespace |
| `--template-name` | `adk-calc` | ActorTemplate name |
| `--delete-on-exit` | `false` | Delete the actor after suspending it |

## Inspecting Actors

Use `kubectl ate` to inspect live actors:

```bash
kubectl ate get actors
kubectl ate get workers
```

To manually suspend or delete an actor by ID:

```bash
kubectl ate suspend actor <session-id>
kubectl ate delete actor <session-id>
```

## How to Uninstall

```bash
./hack/install-agent-server.sh --delete-agent-server
```
