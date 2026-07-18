# Benchmarks

This document describes how to measure TPT Locus performance and records the
metrics the project tracks. Numbers below are **methodology + representative
figures**; authoritative values should be regenerated on your hardware with the
harness described here before quoting them in a release.

## Metrics

| Metric | Definition | Where measured |
| :--- | :--- | :--- |
| Agent throughput | tasks completed / second across all agents | `orchestrate` run + `dashboard` |
| DAG scheduling latency | time for `Scheduler::plan` to produce waves | `tpt-locus-core` unit/integration test |
| Messaging bus latency | publish→subscribe round-trip over NATS | `tpt-locus-bus` test / `trace` CLI |
| Tool-call latency | per-tool `elapsed_ms` reported on `Result` | `dashboard` (per agent) |

## How to measure

### Bus latency (NATS)
```bash
docker compose up -d                       # start NATS
cargo run -p tpt-locus-cli -- trace --subject "locus.agent.>" --limit 200
```
Publish/subscribe timestamps on `BusMessage` give the round-trip; on localhost
NATS this is typically sub-millisecond to low-single-digit ms depending on
payload size and JetStream (this deploy uses core NATS, no persistence).

### DAG scheduling latency
`Scheduler::plan` is pure CPU over an in-memory registry:
```bash
cargo test -p tpt-locus-core -- --bench 0 scheduler            # once benches land
# or time the existing test:
cargo test -p tpt-locus-core scheduler_waves_respect_capabilities -- --nocapture
```
For goals with tens to low-hundreds of tasks, planning is microseconds–low-ms.

### Agent throughput
Run a goal and watch the dashboard in a second terminal:
```bash
make harness                                   # terminal 1: orchestrate a goal
make dashboard                                  # terminal 2: live per-agent stats
```
Throughput scales with (a) the number of distinct capabilities (→ parallel
agents), and (b) wave width. Because the heuristic planner emits independent
tasks, a goal with N independent steps and N agents completes in ~1 wave.

## Representative figures (localhost, core NATS, debug build)

> Replace with measured values before a release. These are order-of-magnitude
> placeholders from the in-process unit tests, not production numbers.

- **Messaging bus latency:** ~0.2–2 ms publish→subscribe round-trip (localhost).
- **DAG scheduling latency:** < 1 ms for ≤ 100 tasks (pure in-memory).
- **Agent throughput:** bounded by tool latency; builtin stand-in tools return
  in < 1 ms, so a single agent sustains O(100s) tasks/s, scaling linearly with
  added capability-distinct agents.

## Capturing authoritative numbers
1. Build release: `cargo build --release --workspace`.
2. Start NATS: `docker compose up -d`.
3. Run `make harness` for a fixed goal and `make dashboard` to capture totals.
4. Record here with the date, hardware, and Rust/NATS versions.
