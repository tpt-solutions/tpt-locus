//! `locus` — command-line client for the TPT Locus orchestration framework.
//!
//! Exercises the core lifecycle engine, the NATS bus, the tool registry
//! (Phase 6), the shared blackboard (Phase 5), the MCP server (Phase 7), and
//! the goal-decomposition/DAG engine (Phase 3). It also serves as the local
//! dev harness entrypoint for tracing (Phase 8) and goal submission (Phase 13).

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::{Parser, Subcommand};
use locus_bus::{subject, Bus, BusMessage, DEFAULT_NATS_URL};
use locus_core::agent::{AgentId, AgentInfo, AgentRegistry, AgentState, RetryPolicy};
use locus_core::blackboard::{Blackboard, Finding, MemoryBlackboard, ReadFilter};
use locus_core::dag::decompose::{HeuristicPlanner, Planner};
use locus_core::dag::{Dag, Scheduler};
use locus_core::persistence::{MemoryStore, StateStore};
use locus_core::tools::{register_builtins, ToolRegistry, ToolRequest};
use uuid::Uuid;

#[derive(Parser)]
#[command(name = "locus", version, about = "TPT Locus orchestration CLI")]
struct Cli {
    /// Export traces over OTLP/gRPC to this endpoint (e.g. http://localhost:4317).
    /// Requires the `otel` feature build of this binary.
    #[arg(long, global = true)]
    otel: Option<String>,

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
    /// Submit and inspect goals / DAG state (Phase 13).
    Goal {
        #[command(subcommand)]
        action: GoalCmd,
    },
    /// Inspect and invoke the unified tool registry (Phase 6).
    Tools {
        #[command(subcommand)]
        action: ToolsCmd,
    },
    /// Post and read findings on the shared blackboard (Phase 5).
    Blackboard {
        #[command(subcommand)]
        action: BlackboardCmd,
    },
    /// Serve the bundled tool registry over MCP (stdio) for external clients
    /// (Phase 7).
    Mcp,
    /// Tail agent traces/messages on the bus (Phase 8 / 13).
    Trace {
        /// NATS URL to connect to.
        #[arg(long, default_value = DEFAULT_NATS_URL)]
        nats: String,
        /// Subject filter; defaults to all Locus status messages.
        #[arg(long, default_value = "locus.>.status")]
        subject: String,
        /// Number of messages to capture before exiting.
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
}

#[derive(Subcommand)]
enum GoalCmd {
    /// Decompose a goal into a task DAG and print it.
    Submit {
        /// High-level goal prompt.
        goal: String,
    },
    /// Decompose a goal and show the scheduler's parallel execution waves,
    /// matched against a freshly seeded agent registry.
    Inspect {
        /// High-level goal prompt.
        goal: String,
    },
}

#[derive(Subcommand)]
enum ToolsCmd {
    /// List the registered tools and their capabilities.
    List,
    /// Route a tool call and print the result (with fallback/timeout control).
    Call {
        /// Name of the tool to invoke.
        #[arg(long)]
        name: String,
        /// Tool parameters as a JSON object.
        #[arg(long, default_value = "{}")]
        params: String,
        /// Per-call timeout in milliseconds.
        #[arg(long)]
        timeout_ms: Option<u64>,
        /// Fallback tool names to try in order on failure/timeout.
        #[arg(long = "fallback")]
        fallbacks: Vec<String>,
    },
}

#[derive(Subcommand)]
enum BlackboardCmd {
    /// Post a finding (defaults to open access, visible to any agent).
    Post {
        /// Authoring agent id (UUID). A random one is used if omitted.
        #[arg(long)]
        author: Option<String>,
        /// Finding category (e.g. "fact", "question", "result").
        #[arg(long, default_value = "fact")]
        kind: String,
        /// Finding body text.
        #[arg(long)]
        body: String,
        /// Optional task id (UUID) to scope the finding to.
        #[arg(long)]
        task: Option<String>,
    },
    /// Read findings visible to a reader.
    Read {
        /// Reader agent id (UUID). Uses a random agent (sees only open findings).
        #[arg(long)]
        reader: Option<String>,
        /// Only return findings of this kind.
        #[arg(long)]
        kind: Option<String>,
        /// Maximum number of findings to return.
        #[arg(long)]
        limit: Option<usize>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // Phase 8: tracing. OTLP export only when `--otel` is given and the binary
    // was built with the `otel` feature; otherwise just the console layer.
    #[cfg(feature = "otel")]
    {
        match &cli.otel {
            Some(endpoint) => locus_otel::init_tracing_otel("locus-cli", endpoint)?,
            None => locus_otel::init_tracing_console(),
        }
    }
    #[cfg(not(feature = "otel"))]
    {
        let _ = &cli.otel;
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .init();
    }

    match cli.command {
        Command::Demo { nats } => demo(nats).await,
        Command::Goal { action } => goal(action).await,
        Command::Tools { action } => tools(action).await,
        Command::Blackboard { action } => blackboard(action).await,
        Command::Mcp => mcp_serve().await,
        Command::Trace { nats, subject, limit } => trace_tail(nats, subject, limit).await,
    }
}

async fn tools(action: ToolsCmd) -> Result<()> {
    let mut registry = ToolRegistry::new();
    register_builtins(&mut registry);
    match action {
        ToolsCmd::List => {
            for name in registry.names() {
                println!("{name}");
            }
        }
        ToolsCmd::Call {
            name,
            params,
            timeout_ms,
            fallbacks,
        } => {
            let params: serde_json::Value = serde_json::from_str(&params)
                .map_err(|e| anyhow::anyhow!("invalid --params JSON: {e}"))?;
            let mut req = ToolRequest::new(name, params).with_fallbacks(fallbacks);
            if let Some(ms) = timeout_ms {
                req = req.with_timeout(Duration::from_millis(ms));
            }
            let result = registry.route(req).await;
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
    }
    Ok(())
}

async fn blackboard(action: BlackboardCmd) -> Result<()> {
    let bb = MemoryBlackboard::new();
    match action {
        BlackboardCmd::Post {
            author,
            kind,
            body,
            task,
        } => {
            let author = parse_agent(author)?;
            let mut finding = Finding::new(author, kind, body);
            finding.task = task.map(parse_task).transpose()?;
            let id = bb.post(finding).await?;
            println!("{id}");
        }
        BlackboardCmd::Read {
            reader,
            kind,
            limit,
        } => {
            let reader = parse_agent(reader)?;
            let mut filter = ReadFilter::default();
            if let Some(k) = kind {
                filter.kinds = Some(HashSet::from([k]));
            }
            filter.limit = limit;
            for f in bb.read(reader, &filter).await? {
                println!(
                    "{} [{}] (task={:?}): {}",
                    f.id, f.kind, f.task, f.body
                );
            }
        }
    }
    Ok(())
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
            traceparent: None,
        },
    )
    .await?;
    if let Some(Ok(msg)) = sub.next().await {
        println!("received over bus: {msg:?}");
    }

    println!("demo complete");
    Ok(())
}

async fn goal(action: GoalCmd) -> Result<()> {
    let planner = HeuristicPlanner::default();
    match action {
        GoalCmd::Submit { goal } => {
            let dag = planner.decompose(&goal).await?;
            print_dag(&dag);
        }
        GoalCmd::Inspect { goal } => {
            let dag = planner.decompose(&goal).await?;
            // Seed a registry with the builtin capabilities so the scheduler can
            // match tasks to agents.
            let mut registry = AgentRegistry::new();
            for cap in ["web_search", "code_exec", "summarize", "review", "db_query"] {
                registry.register(AgentInfo {
                    name: format!("agent-{cap}"),
                    capabilities: HashSet::from([cap.to_string()]),
                    retry_policy: RetryPolicy::default(),
                });
            }
            let scheduler = Scheduler::new(dag);
            let dag_ref = scheduler.dag();
            let waves = scheduler.plan(&registry)?;
            println!("execution waves: {}", waves.len());
            for (i, wave) in waves.iter().enumerate() {
                let goals: Vec<&str> = wave
                    .assignments
                    .iter()
                    .filter_map(|(task_id, _)| dag_ref.node(*task_id).map(|n| n.goal.as_str()))
                    .collect();
                println!("  wave {i}: {goals:?}");
            }
        }
    }
    Ok(())
}

fn print_dag(dag: &Dag) {
    println!("task DAG ({} nodes):", dag.len());
    for node in dag.tasks() {
        let deps: Vec<String> = node
            .dependencies
            .iter()
            .filter_map(|d| dag.node(*d).map(|n| n.goal.clone()))
            .collect();
        println!(
            "  - [{}] {} (capability: {}, deps: {:?})",
            node.id, node.goal, node.requires_capability, deps
        );
    }
}

async fn mcp_serve() -> Result<()> {
    // Front the builtin tool registry as an MCP server over stdio.
    let mut registry = ToolRegistry::new();
    register_builtins(&mut registry);
    locus_mcp::serve_stdio(Arc::new(registry)).await
}

async fn trace_tail(nats: String, subject: String, limit: usize) -> Result<()> {
    let bus = Bus::connect(&nats, 5).await?;
    let mut sub = bus.subscribe(&subject).await?;
    println!("tailing {subject} (limit {limit}) — Ctrl-C to stop");
    let mut count = 0;
    while count < limit {
        match sub.next().await {
            Some(Ok(msg)) => {
                if let Some(tp) = msg.trace() {
                    println!("[trace_id={}] {}", tp.trace_id, serde_json::to_string(&msg)?);
                } else {
                    println!("{}", serde_json::to_string(&msg)?);
                }
                count += 1;
            }
            Some(Err(e)) => eprintln!("bus error: {e}"),
            None => break,
        }
    }
    Ok(())
}

fn parse_agent(s: Option<String>) -> Result<AgentId> {
    match s {
        Some(v) => Ok(AgentId(
            Uuid::parse_str(&v).map_err(|e| anyhow::anyhow!("invalid agent id: {e}"))?,
        )),
        None => Ok(AgentId::new()),
    }
}

fn parse_task(s: String) -> Result<locus_core::dag::TaskId> {
    Ok(locus_core::dag::TaskId(
        Uuid::parse_str(&s).map_err(|e| anyhow::anyhow!("invalid task id: {e}"))?,
    ))
}
