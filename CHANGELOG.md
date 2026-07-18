# Changelog

All notable changes to TPT Locus are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/); this project adheres to
semantic versioning once `v1.0.0` lands (see `docs/RELEASE_CHECKLIST.md`).

## [Unreleased]

### Added
- **Phase 13 — Real multi-agent runtime.** `tpt-locus-cli` now ships the
  `orchestrate` and `agent` subcommands implementing the `agent`/`orchestrate`
  process split referenced throughout the spec:
  - `orchestrate <goal>` decomposes a goal (Phase 3), spawns one `agent`
    subprocess per required capability, assigns task waves over NATS (Phase 2),
    and prints live DAG-state as results stream back.
  - `agent --id <uuid> --caps <c>` is a standalone agent process that drives the
    Phase 1 lifecycle FSM and routes assigned work through the Phase 6 tool
    registry.
- **Phase 8 — "Thought process" dashboard.** `tpt-locus-cli dashboard` subscribes to
  every agent's status/result streams for a collection window and renders
  per-agent throughput, tool-call latency, and current lifecycle state.
- **Phase 13 — Local dev harness.** `Makefile` gains `harness`, `run-goal`, and
  `dashboard` targets that bring up NATS (docker-compose) and drive a real
  multi-agent goal.
- **Phase 13 — Example workflows.** `examples/` documents runnable
  `orchestrate` invocations for common goals (research-and-summarize,
  code-review-and-fix).

### Changed
- The `BusMessage` variants now carry a W3C `traceparent` for trace propagation
  across the bus (Phase 8); existing tests were updated accordingly.

### Fixed
- Workspace is now `cargo clippy --all-targets -- -D warnings` clean on stable
  (resolved pre-existing `single_match`, `print_literal`, `manual_is_multiple_of`,
  and `unnecessary_sort_by` lints).

## [0.1.0] — scaffolding
- Rust workspace (`tpt-locus-core`, `tpt-locus-bus`, `tpt-locus-cli`, `tpt-locus-mcp`,
  `tpt-locus-otel`) with Phase 0–7 foundations: agent lifecycle FSM, NATS/gRPC bus,
  goal decomposition + DAG scheduling, dynamic replanning, shared blackboard,
  tool-use routing, and MCP client/server.
