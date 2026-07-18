# Example Multi-Agent Workflows

These invoke the real multi-agent runtime (`orchestrate` → spawned `agent`
processes over NATS). Start NATS first, then run a workflow:

```bash
docker compose up -d
cargo run -p tpt-locus-cli -- orchestrate "<goal>"
# or use the Makefile shortcuts:
make harness                       # a built-in 3-step research goal
make run-goal GOAL="Research the topic. Summarize the findings. Write a report."
```

In a second terminal, watch live per-agent throughput and latency:

```bash
make dashboard
```

> The heuristic planner (default) splits a goal on sentence/line boundaries, so
> each clause becomes an independent task requiring the `web_search` capability.
> Swap in `PromptPlanner` (LLM-backed) for capability-rich, dependency-bearing
> plans (see `tpt-locus-core/src/dag/decompose.rs`).

## research-and-summarize

```bash
cargo run -p tpt-locus-cli -- orchestrate \
  "Research quantum error correction. Summarize the key approaches. Write a brief report."
```
Expected: 3 independent `web_search` tasks executed across one agent process in
a single wave; the orchestrator prints the final DAG state when complete.

## code-review-and-fix

```bash
cargo run -p tpt-locus-cli -- orchestrate \
  "Review the module for bugs. Fix the identified issues. Verify the fixes pass tests."
```

## multi-capability goal (LLM planner)

With an `LlmClient` configured, a plan yielding `web_search`, `code_exec`, and
`review` steps will cause `orchestrate` to spawn **one agent per capability**,
so the tasks run in parallel across distinct agent processes — exercising the
multi-agent scheduling and bus messaging end-to-end.
