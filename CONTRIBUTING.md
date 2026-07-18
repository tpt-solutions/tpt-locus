# Contributing to TPT Locus

Thanks for your interest in contributing! This document covers the workflow and
conventions used across the TPT Locus workspace.

## Getting started

1. Install the toolchain: Rust (stable, via `rustup`), Go 1.23+, and Docker.
2. Start the local NATS broker: `docker compose up -d`.
3. Build and test: `cargo build --workspace && cargo test --workspace`.

## Workflow

- Branch from `main`; open PRs against `main`.
- Keep `TODO.md` in sync with your work. When you complete a checklist item,
  **check the box AND leave evidence in the code** (a `TODO-EVIDENCE:<slug>`
  marker, a matching file, or a `.todo-evidence/<slug>` file). CI rejects
  checked items with no backing code — see `scripts/check-todo-drift.sh`.
- Run `cargo fmt --all` and `cargo clippy --all-targets` before pushing; CI
  fails on formatting and lint warnings (`-D warnings`).

## Conventions

- `tpt-locus-core` is transport-agnostic: no NATS/gRPC imports there. Messaging
  lives in `tpt-locus-bus`; the user surface lives in `tpt-locus-cli` / `locus-gateway`.
- All agent state changes must pass through `AgentRegistry::transition`, which
  enforces the FSM. Do not mutate `AgentRecord.state` directly.
- Persist durable facts through the `StateStore` trait, never ad-hoc files.
- Add unit tests for every legal **and** illegal state transition you touch.

## Code of Conduct

This project adheres to the [Code of Conduct](CODE_OF_CONDUCT.md). By
participating you agree to uphold it.

## Security

Report vulnerabilities privately per [SECURITY.md](SECURITY.md). Do not open
public issues for security reports.
