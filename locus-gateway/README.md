# locus-gateway

The TPT Locus API gateway (spec.txt §3 API Gateway, Phase 9). A separate Go
module that fronts the Rust Locus core, exposing HTTP REST + WebSocket
endpoints for submitting goals and streaming their status. It is a **gRPC
client** of the `locus-bus` `TaskService` / `AgentControlService` (see
`proto/locus/v1/locus.proto`, shared with the Rust core).

## Layout

```
proto/locus/v1/locus.proto   # gRPC contract, mirrored from locus-bus/proto/locus.proto
internal/locuspb/            # generated Go stubs
internal/core/               # gRPC client into locus-core (translation layer)
internal/gateway/            # HTTP/WS server, handlers, auth
cmd/locus-gateway/           # server binary
cmd/locus-loadtest/          # manual concurrent-WebSocket load generator
tests/                       # gateway + 200-connection load test (hermetic fake core)
```

## Build & test

```sh
go build ./...
go test ./...          # includes TestConcurrentWebSockets (200 concurrent streams)
```

Regenerate stubs after editing the proto (requires `protoc`, `protoc-gen-go`,
`protoc-gen-go-grpc` on PATH):

```sh
protoc -I proto proto/locus/v1/locus.proto \
  --go_out=. --go_opt=module=locus-gateway \
  --go-grpc_out=. --go-grpc_opt=module=locus-gateway
```

## Run

```sh
go run ./cmd/locus-gateway \
  --core 127.0.0.1:50051 \
  --addr :8080 \
  --admin-token secret-admin \
  --user-token secret-user
```

Endpoints (all `/api/v1/...`):

| Method | Path                              | Scope  | Purpose                          |
|--------|-----------------------------------|--------|----------------------------------|
| POST   | `/goals`                          | user   | Submit a goal (→ core `SubmitTask`) |
| GET    | `/goals/{id}`                     | user   | Get task status                  |
| GET    | `/goals/{id}/stream` (WebSocket)  | user   | Stream status until terminal     |
| POST   | `/agents`                         | admin  | Register an agent                |
| POST   | `/agents/{id}/transition`         | admin  | Drive the agent FSM              |
| DELETE | `/agents/{id}`                    | admin  | Deregister an agent              |
| GET    | `/healthz`                        | open   | Liveness probe                   |

Auth is bearer-token: a `user` token may submit goals and read status; an
`admin` token may additionally manage agents. Pass `--no-auth` for a local,
open gateway. The WebSocket stream polls core status on an interval and pushes
updates until the task reaches `COMPLETED`/`FAILED` (or the client disconnects).

## Load test

```sh
go run ./cmd/locus-loadtest --gateway ws://127.0.0.1:8080 \
  --token secret-user --conns 500 --goals 50 --duration 30s
```
