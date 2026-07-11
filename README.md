# TPT Locus

**Autonomous multi-agent orchestration framework.** Locus is the central point
of control — the *locus* — where agents, tools, and memory converge. It manages
agent lifecycles, decomposes high-level goals into executable DAGs, handles
state/memory, and resolves conflicts between collaborating agents.

See [`spec.txt`](spec.txt) for the full design and [`TODO.md`](TODO.md) for the
phased implementation checklist.

## Architecture

| Layer | Technology | Crate / Module |
| :--- | :--- | :--- |
| Core runtime | Rust (Tokio async) | `locus-core` |
| Messaging bus | NATS pub/sub (+ gRPC later) | `locus-bus` |
| State & memory | **TPT Keystone DB** (hard dependency) | `locus-core` + `keystone` feature |
| Agent protocol | MCP | Phase 7 |
| Observability | OpenTelemetry | Phase 8 |
| API gateway | Go | `locus-gateway` (Phase 9) |

```
┌────────────┐   goals    ┌──────────────┐   tasks    ┌──────────────────┐
│  Gateway   │ ─────────▶ │  Locus Core  │ ─────────▶ │  Agent processes │
│  (Go, WS)  │            │  DAG + FSM   │            │  (NATS pub/sub)  │
└────────────┘            └──────┬───────┘            └──────────────────┘
                                 │ persists
                                 ▼
                        ┌────────────────┐
                        │ TPT Keystone DB│  (relational + graph + vector)
                        └────────────────┘
```

## Current status

Phase 0 (scaffolding) and the foundation of Phase 1 (agent lifecycle FSM) are
implemented and tested. See `TODO.md` for the live checklist — checked items are
enforced by CI to correspond to real code ([`scripts/check-todo-drift.sh`](scripts/check-todo-drift.sh)).

Implemented so far:
- Rust workspace (`locus-core`, `locus-bus`, `locus-cli`).
- Agent lifecycle FSM: `Idle → Thinking → ToolUsing → Blocked → Completed/Failed`
  with exhaustive transition checks and unit tests.
- Retry policy with exponential backoff + dead-letter escape hatch.
- In-memory agent registry with capability advertisement.
- `StateStore` persistence trait + `MemoryStore` (default) and a `KeystoneStore`
  backend (behind the `keystone` feature) that opens a real local TPT Keystone
  `Database`.
- NATS pub/sub bus client with reconnect/backoff and hierarchical subjects.
- `locus` CLI with a local end-to-end `demo` (lifecycle + bus exchange).

## Quickstart

```bash
# 1. Start NATS (requires Docker)
docker compose up -d

# 2. Build and run the demo (registers two agents, drives their lifecycle,
#    and exchanges a message over NATS)
cargo run -p locus-cli -- demo

# 3. Run the test suite
cargo test --workspace
```

### Keystone-backed persistence

```bash
cargo build -p locus-core --features keystone
```

This wires the real `tpt-keystone` crate (a path dependency in `../tpt-keystone-db`)
and persists lifecycle transitions durably to Keystone's storage directory.

## Repository layout

```
locus-core/   DAG engine + agent lifecycle FSM + persistence
locus-bus/    NATS/gRPC messaging
locus-cli/    command-line client
locus-gateway/  Go API gateway (Phase 9)
scripts/      CI helpers (TODO drift check)
docker-compose.yml  local NATS broker
```

## License

Licensed under the [Apache License 2.0 with LLVM Exception](LICENSE).
