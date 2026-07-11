//! `locus` — command-line client for the TPT Locus orchestration framework.
//!
//! Phase 13 will grow this into goal submission, DAG inspection, and agent
//! trace tailing. For now it exercises the core lifecycle engine and the
//! NATS bus end-to-end so the foundation is verifiable from the terminal.

use anyhow::Result;
use clap::{Parser, Subcommand};
use locus_bus::{subject, Bus, BusMessage, DEFAULT_NATS_URL};
use locus_core::agent::{AgentInfo, AgentRegistry, AgentState, RetryPolicy};
use locus_core::persistence::{MemoryStore, StateStore};
use std::collections::HashSet;

#[derive(Parser)]
#[command(name = "locus", version, about = "TPT Locus orchestration CLI")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a local demo: register two agents, drive their lifecycle, and
    /// exchange a message over NATS.
    Demo {
        /// NATS URL to connect to.
        #[arg(long, default_value = DEFAULT_NATS_URL)]
        nats: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::Demo { nats } => demo(nats).await,
    }
}

async fn demo(nats: String) -> Result<()> {
    // --- Phase 1: registry + lifecycle ---
    let mut registry = AgentRegistry::new();
    let researcher = registry.register(AgentInfo {
        name: "researcher".into(),
        capabilities: HashSet::from(["web_search".into(), "summarize".into()]),
        retry_policy: RetryPolicy::default(),
    });
    let coder = registry.register(AgentInfo {
        name: "coder".into(),
        capabilities: HashSet::from(["code_exec".into()]),
        retry_policy: RetryPolicy::default(),
    });
    println!("registered agents: {researcher}, {coder}");

    let store = MemoryStore::new();
    for (id, next) in [
        (researcher, AgentState::Thinking),
        (coder, AgentState::ToolUsing),
    ] {
        let from = registry.get(id).unwrap().state;
        registry.transition(id, next)?;
        store
            .record_transition(locus_core::persistence::TransitionRecord::new(
                id, from, next, 0, None,
            ))
            .await?;
        println!("agent {id} -> {next:?}");
    }

    // --- Phase 2: NATS bus exchange ---
    let bus = Bus::connect(&nats, 5).await?;
    let mut sub = bus.subscribe(&subject::status(coder)).await?;
    bus.publish(
        &subject::status(coder),
        &BusMessage::StatusUpdate {
            agent_id: coder,
            state: AgentState::Completed,
            detail: Some("task done".into()),
        },
    )
    .await?;
    if let Some(Ok(msg)) = sub.next().await {
        println!("received over bus: {msg:?}");
    }

    println!("demo complete");
    Ok(())
}
