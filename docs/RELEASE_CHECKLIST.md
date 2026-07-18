# v1.0.0 Release Checklist

Mirrors the release-readiness bar used by sibling TPT crates (e.g. `tpt-gpu`).
Work through each item before tagging `v1.0.0`.

## Code health
- [ ] `cargo fmt --all -- --check` is clean.
- [ ] `cargo clippy --all-targets -- -D warnings` is clean (incl. `keystone` feature).
- [ ] `cargo test --workspace` is green; `two_agent_e2e` and
      `keystone_integration` pass against live NATS / Keystone.
- [ ] `./scripts/check-todo-drift.sh` passes (every `[x]` has backing code).

## Documentation
- [ ] `README.md` overview + architecture + quickstart verified against a clean checkout.
- [ ] `CHANGELOG.md` has an entry for the release.
- [ ] `BENCHMARKS.md` numbers regenerated on reference hardware (not placeholders).
- [ ] `docs/api.md` (CLI, MCP, gateway) current with the shipped surface.
- [ ] Spec cross-check: every spec.txt §section maps to a checked Phase in `TODO.md`.

## Phases gating 1.0
- [ ] Phase 9 (Go gateway) scaffolding + endpoint translation merged.
- [ ] Phase 10 (Keystone hardening: relational schema, graph mapping, vector tuning) merged.
- [ ] Phase 7 third-party MCP compatibility smoke test passing.

## Packaging & distribution
- [ ] Version bumped across the workspace (`[workspace.package] version`).
- [ ] `tpt-locus-cli` release binaries built for target platforms.
- [ ] Docker image / compose for NATS + Keystone documented for operators.
- [ ] Tag `v1.0.0`, draft GitHub release from `CHANGELOG.md`.
- [ ] Announce / update sibling repo pointers (tpt-augur, tpt-gpu integration phases).
