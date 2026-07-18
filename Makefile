# Local dev harness for TPT Locus.
# Spins up NATS and runs a real multi-agent goal over the bus (Phase 13):
# `orchestrate` decomposes the goal, spawns one `agent` process per required
# capability, assigns task waves, and reports live DAG state. `dashboard`
# renders per-agent throughput/latency while a goal runs in another terminal.

.PHONY: dev up down build test check fmt clippy demo keystone harness run-goal dashboard gateway gateway-test

up:
	docker compose up -d

down:
	docker compose down

build:
	cargo build --workspace

test:
	cargo test --workspace

fmt:
	cargo fmt --all

clippy:
	cargo clippy --all-targets -- -D warnings

check:
	cargo fmt --all -- --check
	cargo clippy --all-targets -- -D warnings
	cargo test --workspace
	./scripts/check-todo-drift.sh

demo: up
	cargo run -p tpt-locus-cli -- demo

# Run a real multi-agent goal over NATS (Phase 13). Requires `up` first.
harness: up
	cargo run -p tpt-locus-cli -- orchestrate "Research the topic. Summarize the findings. Write a report."

# Run an arbitrary goal through the orchestrator.
#   make run-goal GOAL="Research. Implement. Test."
run-goal: up
	cargo run -p tpt-locus-cli -- orchestrate "$(GOAL)"

# Render the live "thought process" dashboard for 20s (Phase 8 / 13).
dashboard: up
	cargo run -p tpt-locus-cli -- dashboard --duration-secs 20

keystone:
	cargo build -p tpt-locus-core --features keystone

# --- Phase 9: Go API gateway --------------------------------------------

# Build the Go gateway module.
gateway:
	cd locus-gateway && go build ./...

# Run the gateway test suite (incl. the concurrent-WebSocket load test).
gateway-test:
	cd locus-gateway && go test ./...

# One command: broker up + real multi-agent goal execution.
dev: harness
