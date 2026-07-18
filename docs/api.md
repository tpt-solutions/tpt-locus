# API Reference

Locus exposes three surfaces today: the **`locus` CLI**, the **MCP server**
(fronting the tool registry), and (planned, Phase 9) the **Go gateway**
HTTP/WebSocket API. This document covers the implemented surfaces; the gateway
section is the spec for Phase 9.

## 1. `locus` CLI

Built from `tpt-locus-cli`. Global flag: `--otel <endpoint>` (OTLP export, requires
the `otel` feature).

| Subcommand | Purpose | Key flags |
| :--- | :--- | :--- |
| `demo` | Local two-agent lifecycle + bus exchange | `--nats` |
| `agent` | Standalone agent process (Phase 13 runtime) | `--id <uuid>`, `--caps <c,...>`, `--nats`, `--max-tasks` |
| `orchestrate <goal>` | Decompose a goal and run it across `agent` subprocesses | `--nats`, `--timeout-secs` |
| `goal submit <goal>` | Decompose and print the task DAG | — |
| `goal inspect <goal>` | Show scheduler waves against a seeded registry | — |
| `tools list` | List registered tools | — |
| `tools call` | Route a tool call | `--name`, `--params` (JSON), `--timeout-ms`, `--fallback` |
| `blackboard post` / `blackboard read` | Post/read shared findings | `--author`, `--kind`, `--body`, `--task` / `--reader`, `--kind`, `--limit` |
| `mcp` | Serve the tool registry over MCP (stdio) | — |
| `trace` | Tail bus messages by subject | `--nats`, `--subject`, `--limit` |
| `dashboard` | Live per-agent throughput/latency view | `--nats`, `--duration-secs` |

### `orchestrate` protocol (over NATS)
`orchestrate` spawns one `agent` process per distinct task capability. It uses
the `tpt-locus-bus` subject hierarchy:
- `locus.agent.<id>.task` — orchestrator → agent: `BusMessage::TaskAssigned`
- `locus.agent.<id>.status` — agent → orchestrator: `BusMessage::StatusUpdate`
  (lifecycle FSM transitions, carries W3C `traceparent`)
- `locus.agent.<id>.result` — agent → orchestrator: `BusMessage::Result`
  (`payload` includes `tool`, `ok`, `output`, `elapsed_ms`)

The orchestrator waits for each `agent` to publish an `Idle` `StatusUpdate`
("ready") before assigning waves, then advances wave-by-wave, marking tasks
`Completed` as `Result`s arrive, and prints the final DAG state.

## 2. MCP server (`tpt-locus-mcp`)

Locus exposes its `ToolRegistry` (Phase 6) as an MCP server so off-the-shelf
models/clients can call Locus tools. Transport: stdio via
`tpt-locus-cli mcp` (or `locus_mcp::serve_stdio`).

- `initialize` — capability/version handshake.
- `tools/list` — returns Locus tools with name, description, JSON-Schema input.
- `tools/call` — invokes a tool by name with JSON args; returns the
  `ToolResult` output.

The MCP **client** (`McpClient`) can call out to external MCP tool servers
using any `Transport` (connect/initialize/list_tools/call_tool/ping), enabling
Locus agents to consume third-party tools.

## 3. Go gateway API (Phase 9 — spec)

> Not yet implemented. Documented here as the target contract.

- `POST /goals` — submit a high-level goal; returns a `goal_id`.
- `GET /goals/{goal_id}` — goal state (decomposed DAG + per-task status).
- `WS /goals/{goal_id}/stream` — streaming status/trace events as the goal runs.
- AuthN/AuthZ on all endpoints (Phase 9).
- The gateway translates HTTP/WS into Locus core calls over gRPC
  (`tpt-locus-bus` `TaskService` / `AgentControlService`).
