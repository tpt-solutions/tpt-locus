# Local dev harness for TPT Locus.
# Phase 13 will extend `dev` to spin up NATS + Keystone + N mock agents.

.PHONY: dev up down build test check fmt clippy demo keystone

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
	cargo run -p locus-cli -- demo

keystone:
	cargo build -p locus-core --features keystone

# One command: broker up + build + end-to-end demo.
dev: up demo
