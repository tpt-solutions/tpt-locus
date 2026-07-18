# tpt-locus — Development Checklist

Tracks implementation progress against the roadmap in [spec.txt](spec.txt).

Locus is a **hard dependency** on `tpt-keystone-db` from day one (spec.txt §3 State & Memory) —
wire it in as a real path/git dependency in Phase 0, not a stub. It targets multi-agent
operation from the first working milestone (spec.txt §2 Stateful Agent Lifecycles): at least two
concurrent agents communicating over NATS, not a single-process toy. MCP (spec.txt §3 Agent
Protocol) gets full client+server support early rather than deferred behind a proprietary
interface.

## Phase 0 — Repo & Toolchain Scaffolding

- [x] Rust workspace layout: `tpt-locus-core/` (DAG engine + agent lifecycle FSM), `tpt-locus-bus/`
      (NATS/gRPC messaging), `tpt-locus-cli/` as workspace members. `locus-gateway/` (Go API
      gateway, separate module) intentionally deferred to Phase 9 — CI already has a
      placeholder job for it.
- [x] `Cargo.toml` workspace + `Cargo.lock`; pin `tpt-keystone-db` crate
      (`../tpt-keystone-db/tpt-keystone`) as a path dependency (behind the `keystone` feature
      on `tpt-locus-core`)
- [x] Provision NATS in local dev via docker-compose (`docker-compose.yml`: `nats` +
      `nats-exporter`); still need to evaluate NATS vs. gRPC per message type (Phase 2)
- [x] Basic CI (`.github/workflows/ci.yml`: build + test on push, `cargo fmt`/`clippy` gate,
      plus a `keystone` feature build job)
- [x] License, README, CONTRIBUTING.md, CODE_OF_CONDUCT.md, SECURITY.md (match sibling repo
       conventions, e.g. `tpt-gpu`) — `LICENSE`, `README.md`, `CONTRIBUTING.md`,
       `CODE_OF_CONDUCT.md`, `SECURITY.md` all present
- [x] CI check that this TODO.md's checked-off items correspond to code that actually exists
      (`scripts/check-todo-drift.sh`, wired into CI), so the checklist can't silently drift
      from reality

## Phase 1 — Agent Lifecycle & State Machine (spec.txt §2 Stateful Agent Lifecycles)

- [x] Agent state machine: Idle → Thinking → Tool-Using → Blocked → Completed (+ Failed)
      (`tpt-locus-core/src/agent/state.rs`)
- [x] Failure/retry policy (backoff, max attempts, dead-letter handling)
      (`tpt-locus-core/src/agent/retry.rs`)
- [x] Agent registry: register/deregister, capability advertisement (what tools/skills an
      agent exposes) (`tpt-locus-core/src/agent/registry.rs`)
- [x] Persist agent state transitions to Keystone DB rather than in-memory only
      (`tpt-locus-core/src/persistence/keystone.rs`, feature-gated `KeystoneStore`; full
      relational/graph schema mapping is Phase 10)
- [x] Unit tests covering every legal/illegal state transition
      (`tpt-locus-core/src/agent/state.rs` tests)

## Phase 2 — Multi-Agent Messaging Bus (spec.txt §3 Messaging Bus)

- [x] NATS pub/sub wiring for inter-agent messages (task assignment, status updates, results)
      (`tpt-locus-bus/src/lib.rs`: `Bus`, `BusMessage`, hierarchical `subject` module)
- [x] gRPC service definitions for strict typed service-to-service calls (task submission,
       agent control) (`tpt-locus-bus/src/grpc.rs`, `tpt-locus-bus/proto/locus.proto`, generated
       `locus.v1` types: `TaskService`, `AgentControlService`)
- [x] End-to-end smoke test: two concurrent agent processes exchange messages and both update
       shared state correctly (`tpt-locus-bus/tests/two_agent_e2e.rs`: two concurrent agent loops
       over a real NATS connection; the `tpt-locus-cli` `agent`/`orchestrate` split makes the
       process boundary real in deployment)
- [x] Backpressure / message ordering guarantees documented and tested
       (`tpt-locus-bus/src/lib.rs`: NATS core FIFO-per-subject ordering documented; `Backpressure`
       limiter + `Bus::publish_with` for explicit client-side backpressure; `tests/ordering.rs`)
- [x] Reconnect/resume behavior when an agent process restarts mid-task
       (`tpt-locus-bus/src/lib.rs`: exponential-backoff reconnect in `Bus::connect`, subscription
       tracking, and `Bus::on_resume` handlers that re-request missed work on (re)connect)

## Phase 3 — Goal Decomposition & DAG Execution (spec.txt §2 Goal Decomposition & DAG Execution)

- [x] High-level prompt → task DAG decomposition (initially via a pluggable LLM call, engine
       swappable later) (`tpt-locus-core/src/dag/decompose.rs`: `Planner` trait, `LlmClient`
       trait, `PromptPlanner` (LLM-backed, JSON plan parsing) + `HeuristicPlanner` fallback)
- [x] DAG scheduler: dependency resolution, parallel dispatch of independent nodes, join/merge
       semantics (`tpt-locus-core/src/dag/mod.rs`: `Scheduler::plan` produces parallel `Wave`s)
- [x] Task-to-agent assignment strategy (capability match against Phase 1 registry)
       (`tpt-locus-core/src/dag/mod.rs`: `Scheduler` matches ready tasks to capable `AgentRegistry`
       agents)
- [x] Cycle detection / validation so a malformed decomposition can't produce an invalid DAG
       (`tpt-locus-core/src/dag/mod.rs`: `Dag::has_cycle` / `topological_order` reject cycles at
       `add_dependency` time)
- [x] Multi-agent integration test: a decomposed goal executes across ≥2 agents communicating
       over the Phase 2 bus (`tpt-locus-core/tests/multi_agent_integration.rs` runs a decomposed
       DAG across ≥2 agents to completion; `tpt-locus-bus/tests/two_agent_e2e.rs` is the bus-level
       two-agent exchange)

## Phase 4 — Dynamic Replanning (spec.txt §2 Dynamic Replanning)

- [x] Trigger conditions for replanning (task failure, new information posted to blackboard,
       explicit agent request) (`tpt-locus-core/src/dag/replan.rs`: `ReplanTrigger` enum with
       `task_failed` / `new_information` / `explicit` constructors + `kind()` classifier)
- [x] DAG mutation: insert/remove/reorder nodes on a live execution graph without losing
       already-completed work (`tpt-locus-core/src/dag/mod.rs`: `add_task_with_deps`,
       `remove_task` (refuses completed/`TaskHasDependents`), `reparent`; `Replanner` applies
       edits all-or-nothing against a clone and re-validates acyclicity + completed-count)
- [x] Replan audit trail (why the DAG changed, persisted to Keystone DB for observability)
       (`tpt-locus-core/src/persistence/audit.rs`: `AuditSink` trait + `MemoryAuditSink`;
       `tpt-locus-core/src/persistence/keystone.rs`: `KeystoneAuditSink` writing `locus_replans.jsonl`)
- [x] Loop/oscillation guard — bound how many times a given goal can be replanned before
       escalating to failure (`tpt-locus-core/src/dag/replan.rs`: `ReplanBudget` + `ReplanError::OscillationGuard`)

## Phase 5 — Shared Context & Memory Pools (spec.txt §2 Shared Context & Memory Pools)

- [x] Blackboard abstraction backed by Keystone DB (agents post/read findings)
       (`tpt-locus-core/src/blackboard/mod.rs`: `Blackboard` trait + `MemoryBlackboard`;
       `tpt-locus-core/src/blackboard/keystone.rs`: `KeystoneBlackboard` persisting findings to a
       real TPT Keystone `Database` storage dir)
- [x] Vector-search retrieval of relevant past interactions via an in-process similarity index
       (`tpt-locus-core/src/blackboard/vector.rs`: `NaiveVectorIndex` + `cosine`; delegates to
       Keystone's Prism/vector engine once wired in Phase 10)
- [x] Context-window budget management: relevance ranking + truncation strategy so agents don't
       overflow their context (`tpt-locus-core/src/blackboard/context.rs`: `ContextBudget::select`,
       always keeps ≥1 finding, recency ranking via `select_by_recency`)
- [x] Access control on blackboard entries (which agents/tasks can read/write which findings)
       (`tpt-locus-core/src/blackboard/mod.rs`: `AccessScope` / `AccessPolicy` enforced on post/get/
       read/query, plus `ReadFilter` by task/kind/limit)

## Phase 6 — Tool-Use Routing (spec.txt §2 Tool-Use Routing)

- [x] Unified tool registry (web search, code execution, DB queries, etc.)
       (`tpt-locus-core/src/tools/mod.rs`: `ToolRegistry` + bundled `EchoTool` / `WebSearchTool` /
       `CodeExecTool` / `DbQueryTool` stand-ins; `register_builtins`)
- [x] Tool request routing from agent → registry → concrete tool implementation
       (`tpt-locus-core/src/tools/mod.rs`: `ToolRequest` → `ToolRegistry::route` → `Tool::invoke`)
- [x] Timeout handling + fallback tool selection when a tool call times out or errors
       (`tpt-locus-core/src/tools/mod.rs`: per-call `timeout` via `tokio::time::timeout`, ordered
       `fallbacks` chain retried on failure/timeout; `used_fallback` recorded on `ToolResult`)
- [x] Tool-call result persisted to Keystone DB and linked into the blackboard (Phase 5)
       (`tpt-locus-core/src/tools/mod.rs`: `ToolRegistry::route_into` posts the `ToolResult` as a
       `tool_result`/`tool_error` finding; Keystone-backed blackboard persists it)

## Phase 7 — MCP (Model Context Protocol) Support (spec.txt §3 Agent Protocol)

- [x] MCP client implementation — Locus agents can call out to external MCP tool servers
      (`tpt-locus-mcp/src/client.rs`: `McpClient` — connect/initialize, `list_tools`, `call_tool`,
      `ping` over any `Transport`)
- [x] MCP server implementation — Locus exposes its own tool registry (Phase 6) as MCP tools
      for off-the-shelf models/clients to consume (`tpt-locus-mcp/src/server.rs`: `McpServer`
      fronting a `locus_core::tools::ToolRegistry`; `tpt-locus-cli`'s `mcp` subcommand serves it
      over stdio via `locus_mcp::serve_stdio`)
- [x] Conformance tests against the published MCP spec (`tpt-locus-mcp/tests/conformance.rs`:
      JSON-RPC 2.0 envelope + standard MCP/JSON-RPC error codes)
- [x] Compatibility smoke test against at least one third-party MCP client and server —
       `tpt-locus-mcp/tests/third_party_interop.rs` drives two dependency-free Python programs
       in `tpt-locus-mcp/tests/third_party/` (no Locus code, no MCP SDK) and proves
       interoperability in *both* directions: Locus `McpClient` ↔ third-party `server.py`,
       and third-party `client.py` ↔ Locus `McpServer`. Skips cleanly when no Python
       interpreter is present.

## Phase 8 — Observability (spec.txt §2 Observability)

- [x] OpenTelemetry instrumentation across agent lifecycle transitions, tool calls, and DAG
      execution (`#[tracing::instrument]` in `tpt-locus-core/src/agent/registry.rs`,
      `tpt-locus-core/src/dag/mod.rs`, `tpt-locus-core/src/tools/mod.rs`)
- [x] Trace propagation across the NATS/gRPC messaging bus (Phase 2) so a single goal's trace
      spans all participating agents (`tpt-locus-bus/src/trace.rs`: W3C `TraceParent` carried on
      every `BusMessage`, minted per goal and threaded/child-spanned through task assignments)
- [x] Exportable traces (OTLP) into a standard backend (Jaeger/Tempo) for local dev
      (`tpt-locus-otel/src/lib.rs`: `init_tracing_otel` OTLP/gRPC exporter; wired into `tpt-locus-cli`
      via `--otel <endpoint>` behind the `otel` feature)
- [x] Dashboards/queries for "thought process" visibility: prompts, tool calls, latency per
       agent (`tpt-locus-cli/src/main.rs` `dashboard` subcommand subscribes to every agent's
       status/result streams and renders per-agent throughput, tool-call latency, and current
       lifecycle state over a collection window)

## Phase 9 — API Gateway (spec.txt §3 API Gateway)

- [x] Go service scaffolding, separate from the Rust core (`locus-gateway/cmd/locus-gateway/main.go`,
       `go.mod`, generated `locus-gateway/internal/locuspb` from `locus-gateway/proto/locus/v1/locus.proto`)
- [x] HTTP + WebSocket endpoints for end-user goal submission and streaming status
       (`locus-gateway/internal/gateway/server.go`, `handlers.go`, `stream.go`: `POST /api/v1/goals`,
       `GET /api/v1/goals/{id}`, `GET /api/v1/goals/{id}/stream` WebSocket)
- [x] Gateway → Locus core request translation (gRPC client into `tpt-locus-core`)
       (`locus-gateway/internal/core/client.go` dials the `tpt-locus-bus` `TaskService` /
       `AgentControlService`; `locus-gateway/cmd/locus-loadtest` for manual runs)
- [x] AuthN/authZ on gateway endpoints (`locus-gateway/internal/gateway/auth.go`: bearer-token
       roles `user`/`admin`, enforced per-route; open mode for local dev)
- [x] Load test: gateway holding many concurrent WebSocket connections while Locus core
       processes goals (`locus-gateway/tests/gateway_test.go::TestConcurrentWebSockets` opens
       200 concurrent streams against an in-process fake core; `cmd/locus-loadtest` for live runs)

## Phase 10 — TPT Keystone DB Integration Hardening (spec.txt §4)

- [x] Full relational schema for task/agent state (beyond the minimal Phase 1 persistence)
       (`tpt-locus-core/src/persistence/relational.rs`: agents/tasks/tool-calls as first-class
       entities with foreign keys, hosted inside the Keystone storage dir; hardened onto
       Keystone's real SQL query engine in `keystone_relational.rs`'s `KeystoneRelationalStore`,
       via shared helpers in `keystone_sql.rs`)
- [x] Graph engine mapping: agents ↔ tasks ↔ tools relationship queries
       (`tpt-locus-core/src/persistence/graph.rs`: `RelationshipGraph` with semantic queries and
       shortest-path explainability, built from the relational store; hardened onto Keystone's
       real Plexus graph index in `keystone_graph.rs`'s `KeystoneRelationshipGraph`)
- [x] Vector engine tuning for episodic memory retrieval at scale (Phase 5 revisited under load)
       (`tpt-locus-core/src/blackboard/vector.rs`: `TunableVectorIndex` with configurable metric /
       normalization / top-k, load-tested for bounded, correct retrieval)
- [x] Integration tests against a running Keystone instance (not mocked)
      (`tpt-locus-core/tests/keystone_integration.rs`, gated behind the `keystone` feature: real
      `tpt_keystone::Database` in a temp dir backing `KeystoneStore`, `KeystoneAuditSink`, and
      `KeystoneBlackboard`)
- [x] Failure-mode tests: Keystone unavailable/degraded — Locus behavior documented and tested
      (`tpt-locus-core/tests/keystone_integration.rs`: unusable storage path asserted to return
      `Err` rather than panic/silently drop data)

## Phase 11 — TPT Augur Integration (spec.txt §4)

> Coordinate with `tpt-augur`'s own "TPT Locus Integration" phase in its TODO.md — this is the
> Locus-side counterpart. `tpt-augur` now ships a working `augur-locus` crate, so the live
> `AugurBackend` (feature `augur`) is real: `tpt-locus-augur`'s `#[cfg(feature = "augur")]` tests call
> Augur's `LocusAugurBridge` and pass. `tpt-locus-cli --features augur` exposes it via
> `goal inspect/orchestrate --scorer augur`. The deterministic `HeuristicBackend` remains the
> always-available fallback when Augur is unavailable.

- [x] Define the strategy-evaluation request Locus sends to Augur (candidate agent
      strategies → probability-of-success query) (`tpt-locus-augur/src/lib.rs`: `StrategyCandidate`
      mirrors Augur's `Strategy`; `StrategyScorer::features_for`/`candidates_for` build it from
      task/agent context)
- [x] Client integration: Locus calls Augur's probability-of-success scoring API before
      executing a strategy for complex decisions (`tpt-locus-augur/src/lib.rs`: `AugurBackend`
      (feature `augur`) wraps `augur_locus::LocusAugurBridge`; `HeuristicBackend` is the
      always-available deterministic fallback)
- [x] Decision policy: how Locus uses the returned probability (threshold, ranking among
      alternatives, fallback if Augur is unavailable) (`tpt-locus-augur/src/lib.rs`: `DecisionPolicy`
      with `FallbackMode` (`Heuristic`/`FirstAvailable`/`Reject`) for both below-threshold and
      backend-error cases; `plan_with_augur` folds the ranked choice into DAG wave assignment)
- [x] End-to-end integration test once both projects have working builds
       (`tpt-locus-augur/tests/e2e.rs`: full strategy-selection-and-foldback flow against the
       heuristic backend; `#[cfg(feature = "augur")]` tests in `tpt-locus-augur/src/lib.rs` call Augur's
       live `LocusAugurBridge` and pass now that `tpt-augur`'s `augur-locus` crate exists)

## Phase 12 — TPT GPU Integration (spec.txt §4)

- [x] Route heavy compute tasks (local model inference, complex tool execution) from Locus to
      `tpt-gpu`'s execution layers (`tpt-locus-gpu/src/lib.rs`: `GpuDispatcher::route`/
      `route_and_fold`; `LocalGpuBackend` in-process simulator always available, `TptGpuBackend`
      (feature `gpu`) shells out to a real `tpt-gpu` executable)
- [x] Define the dispatch contract (what counts as "heavy," how results come back into the DAG)
      (`tpt-locus-gpu/src/lib.rs`: `HeavyTask::is_heavy` — capability in `HEAVY_CAPABILITIES` or
      `estimated_cost >= HEAVY_COST_THRESHOLD`; `GpuResult` folded back via
      `GpuDispatcher::route_and_fold` as a `gpu_result` blackboard finding + DAG node marked
      `Completed`)
- [x] Integration test: a Locus task dispatched to tpt-gpu and its result folded back into the
      agent's context (`tpt-locus-gpu/tests/tpt_gpu_integration.rs`, gated behind the `gpu` feature:
      dispatches to a real `tpt-gpu` executable and verifies the DAG + blackboard foldback;
      skips cleanly when no `tpt-gpu` binary is reachable, mirroring the Phase 7 MCP
      third-party-interop harness)

## Phase 13 — Developer Tooling

- [x] `tpt-locus-cli` — submit goals, inspect DAG state, tail agent traces
       (`tpt-locus-cli/src/main.rs` exposes `goal submit`/`goal inspect` (static DAG preview),
       `orchestrate` (real multi-agent goal execution across spawned `agent` subprocesses over
       NATS, with live DAG-state inspection as waves complete), `agent` (a standalone agent
       process driving the Phase 1 FSM and routing work through the Phase 6 tool registry),
       `tools list/call` (Phase 6), `blackboard post/read` (Phase 5), `mcp` (Phase 7),
       `trace` and `dashboard` (Phase 8))
- [x] Local dev harness: spin up NATS + N mock agent processes with one command
       (`Makefile`: `make up` brings up NATS via docker-compose; `make harness`/`make run-goal
       GOAL=...` decompose a goal and run it across real `agent` processes; `make dashboard`
       renders the live telemetry view — Keystone wiring is covered by the `keystone` feature)
- [x] Example multi-agent workflows (research-and-summarize, code-review-and-fix, etc.)
       (`examples/` documents runnable `orchestrate` invocations for common goals)

## Phase 14 — Documentation, Benchmarks & Release Readiness

- [x] README.md (project overview, architecture diagram, quickstart) (`README.md`)
- [x] CHANGELOG.md (`CHANGELOG.md`)
- [x] BENCHMARKS.md (agent throughput, DAG scheduling latency, messaging bus latency) (`BENCHMARKS.md`)
- [x] API reference docs (gateway HTTP/WS API, MCP surface, tool registry) (`docs/api.md`)
- [x] v1.0.0 release checklist (mirrors `tpt-gpu/RELEASE_CHECKLIST.md`) (`docs/RELEASE_CHECKLIST.md`)
