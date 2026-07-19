//! `locus` — command-line client for the TPT Locus orchestration framework.
//!
//! Exercises the core lifecycle engine, the NATS bus, the tool registry
//! (Phase 6), the shared blackboard (Phase 5), the MCP server (Phase 7), and
//! the goal-decomposition/DAG engine (Phase 3). It also serves as the local
//! dev harness entrypoint for tracing (Phase 8) and goal submission (Phase 13).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tokio::process::Child;
use tpt_locus_augur::{DecisionPolicy, StrategyScorer};
use tpt_locus_bus::{subject, Bus, BusMessage, DEFAULT_NATS_URL};
use tpt_locus_core::agent::{AgentId, AgentInfo, AgentRegistry, AgentState, RetryPolicy};
use tpt_locus_core::blackboard::{Blackboard, Finding, MemoryBlackboard, ReadFilter};
use tpt_locus_core::dag::decompose::{HeuristicPlanner, Planner};
use tpt_locus_core::dag::{Dag, Scheduler, Wave};
use tpt_locus_core::persistence::{MemoryStore, StateStore};
use tpt_locus_core::tools::{register_builtins, ToolRegistry, ToolRequest};
use tpt_locus_gpu::{GpuDispatcher, HeavyTask};
use tracing::instrument;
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
    /// Run a real agent process: connect to NATS, advertise capabilities, and
    /// execute tasks assigned by an `orchestrate` process (Phase 13 / §2
    /// Stateful Agent Lifecycles). The process boundary is real — `orchestrate`
    /// spawns one of these per capability.
    Agent {
        /// Stable agent id (UUID). Supplied by the orchestrator.
        #[arg(long)]
        id: String,
        /// Comma/space-separated capabilities this agent advertises.
        #[arg(long, value_delimiter = ',')]
        caps: Vec<String>,
        /// NATS URL to connect to.
        #[arg(long, default_value = DEFAULT_NATS_URL)]
        nats: String,
        /// Exit after handling this many tasks (0 = run until terminated).
        #[arg(long, default_value_t = 0)]
        max_tasks: usize,
    },
    /// Decompose a goal and drive it across real `agent` processes over NATS
    /// (Phase 13: goal submission + live DAG-state inspection). Spawns one
    /// agent subprocess per required capability, assigns task waves, and
    /// reports progress as results stream back.
    Orchestrate {
        /// High-level goal prompt.
        goal: String,
        /// NATS URL to connect to.
        #[arg(long, default_value = DEFAULT_NATS_URL)]
        nats: String,
        /// Overall deadline for the whole goal, in seconds.
        #[arg(long, default_value_t = 60)]
        timeout_secs: u64,
        /// Agent-selection strategy: `first` (capability match only) or
        /// `heuristic` (rank capable agents by Augur-style probability-of-success
        /// and pick the best; `augur` live backend needs `--features augur`).
        #[arg(long, default_value = "first")]
        scorer: String,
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
    /// "Thought process" visibility: subscribe to every agent's status and
    /// result streams for a window and print per-agent throughput, tool-call
    /// latency, and current lifecycle state (Phase 8 dashboards/queries).
    Dashboard {
        /// NATS URL to connect to.
        #[arg(long, default_value = DEFAULT_NATS_URL)]
        nats: String,
        /// Collection window, in seconds.
        #[arg(long, default_value_t = 15)]
        duration_secs: u64,
    },
    /// Route heavy compute tasks to TPT GPU execution layers (Phase 12).
    Gpu {
        #[command(subcommand)]
        action: GpuCmd,
    },
}

#[derive(Subcommand)]
enum GpuCmd {
    /// Classify a task: is it heavy enough to offload to a GPU execution layer?
    Classify {
        /// Capability the task requires.
        #[arg(long)]
        capability: String,
        /// Estimated compute cost in arbitrary units.
        #[arg(long, default_value_t = 0.0)]
        cost: f64,
    },
    /// Dispatch a heavy task to the configured GPU backend and print the result.
    Dispatch {
        /// Capability the task requires (e.g. `model_inference`).
        #[arg(long)]
        capability: String,
        /// Task goal/prompt text.
        #[arg(long)]
        goal: String,
        /// Estimated compute cost in arbitrary units.
        #[arg(long, default_value_t = 1000.0)]
        cost: f64,
        /// Task parameters as a JSON object.
        #[arg(long, default_value = "{}")]
        payload: String,
        /// Use the live `tpt-gpu` backend (requires `--features gpu` build of the
        /// CLI); otherwise the in-process simulator is used.
        #[arg(long)]
        live: bool,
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
        /// Agent-selection strategy: `first` (capability match only) or
        /// `heuristic` (rank capable agents by Augur-style probability-of-success
        /// and pick the best; `augur` live backend needs `--features augur`).
        #[arg(long, default_value = "first")]
        scorer: String,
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
            Some(endpoint) => tpt_locus_otel::init_tracing_otel("tpt-locus-cli", endpoint)?,
            None => tpt_locus_otel::init_tracing_console(),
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
        Command::Agent {
            id,
            caps,
            nats,
            max_tasks,
        } => run_agent(id, caps, nats, max_tasks).await,
        Command::Orchestrate {
            goal,
            nats,
            timeout_secs,
            scorer,
        } => orchestrate(goal, nats, timeout_secs, scorer).await,
        Command::Goal { action } => goal(action).await,
        Command::Tools { action } => tools(action).await,
        Command::Blackboard { action } => blackboard(action).await,
        Command::Mcp => mcp_serve().await,
        Command::Trace {
            nats,
            subject,
            limit,
        } => trace_tail(nats, subject, limit).await,
        Command::Dashboard {
            nats,
            duration_secs,
        } => dashboard(nats, duration_secs).await,
        Command::Gpu { action } => gpu(action).await,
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
                println!("{} [{}] (task={:?}): {}", f.id, f.kind, f.task, f.body);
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
            .record_transition(tpt_locus_core::persistence::TransitionRecord::new(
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

/// A standalone agent process. Connects to NATS, advertises `caps`, and loops
/// on its dedicated task subject. Each `TaskAssigned` drives the lifecycle
/// FSM (Idle → Thinking → ToolUsing → Completed) and routes the work through
/// the unified tool registry (Phase 6), echoing results back to the
/// orchestrator over the agent's result subject.
#[instrument(skip_all, fields(agent_id = %id))]
async fn run_agent(id: String, caps: Vec<String>, nats: String, max_tasks: usize) -> Result<()> {
    let agent_id = parse_agent_id(&id)?;
    let caps: HashSet<String> = caps.into_iter().filter(|c| !c.trim().is_empty()).collect();
    if caps.is_empty() {
        anyhow::bail!("agent must advertise at least one --caps capability");
    }

    let bus = Bus::connect(&nats, 5).await?;

    let mut registry = AgentRegistry::new();
    registry.register(AgentInfo {
        name: format!("agent-{agent_id}"),
        capabilities: caps.clone(),
        retry_policy: RetryPolicy::default(),
    });

    let mut tools = ToolRegistry::new();
    register_builtins(&mut tools);

    // Announce readiness so the orchestrator's handshake can proceed.
    bus.publish(
        &subject::status(agent_id),
        &BusMessage::StatusUpdate {
            agent_id,
            state: AgentState::Idle,
            detail: Some("ready".into()),
            traceparent: None,
        },
    )
    .await?;

    let mut sub = bus.subscribe(&subject::task_assigned(agent_id)).await?;
    println!("agent {agent_id} online (caps: {caps:?})");

    let mut handled = 0usize;
    while max_tasks == 0 || handled < max_tasks {
        let assigned = match sub.next().await {
            Some(Ok(BusMessage::TaskAssigned {
                agent_id,
                task_id,
                goal,
                ..
            })) => (agent_id, task_id, goal),
            Some(Ok(_)) => continue,
            Some(Err(e)) => {
                eprintln!("agent {agent_id} bus error: {e}");
                continue;
            }
            None => break,
        };

        let (agent_id, task_id, goal) = assigned;
        let cap = caps.iter().next().cloned().unwrap_or_default();
        let tool = if tools.has(&cap) { cap } else { "echo".into() };

        registry.transition(agent_id, AgentState::Thinking)?;
        bus.publish(
            &subject::status(agent_id),
            &BusMessage::StatusUpdate {
                agent_id,
                state: AgentState::Thinking,
                detail: Some(format!("task {task_id}")),
                traceparent: None,
            },
        )
        .await?;

        registry.transition(agent_id, AgentState::ToolUsing)?;
        let req = ToolRequest::new(
            tool.clone(),
            serde_json::json!({ "input": goal, "query": goal, "code": goal, "sql": goal }),
        );
        let result = tools.route(req).await;

        registry.transition(agent_id, AgentState::Completed)?;
        bus.publish(
            &subject::results(agent_id),
            &BusMessage::Result {
                agent_id,
                task_id: task_id.clone(),
                payload: serde_json::json!({
                    "tool": result.tool,
                    "ok": result.ok,
                    "output": result.output,
                    "elapsed_ms": result.elapsed_ms,
                }),
                traceparent: None,
            },
        )
        .await?;
        bus.publish(
            &subject::status(agent_id),
            &BusMessage::StatusUpdate {
                agent_id,
                state: AgentState::Completed,
                detail: Some(format!("task {task_id} done via {tool}")),
                traceparent: None,
            },
        )
        .await?;

        registry.transition(agent_id, AgentState::Idle)?;
        handled += 1;
        println!("agent {agent_id} completed task {task_id} via {tool}");
    }

    println!("agent {agent_id} exiting");
    Ok(())
}

/// Orchestrate a goal across real `agent` subprocesses over NATS.
///
/// Decomposition (Phase 3) → capability discovery (one agent process per
/// required capability) → wave-by-wave assignment (Phase 2 bus) → live result
/// collection → DAG-state inspection as the goal completes.
#[instrument(skip_all, fields(goal = %goal))]
async fn orchestrate(goal: String, nats: String, timeout_secs: u64, scorer: String) -> Result<()> {
    let planner = HeuristicPlanner::default();
    let dag = planner.decompose(&goal).await?;
    println!("decomposed goal into {} tasks", dag.len());

    // One agent process per distinct required capability.
    let mut caps: Vec<String> = dag
        .tasks()
        .map(|n| n.requires_capability.clone())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    caps.sort();

    let exe = std::env::current_exe().context("cannot locate current executable")?;
    let bus = Bus::connect(&nats, 5).await?;

    // Temporary subscription to observe agent readiness handshakes.
    let mut ready_sub = bus.subscribe("locus.agent.*.status").await?;
    let mut children: Vec<Child> = Vec::new();
    let mut roster: Vec<(AgentId, String)> = Vec::new();
    for cap in &caps {
        let id = AgentId::new();
        roster.push((id, cap.clone()));
        let child = tokio::process::Command::new(&exe)
            .arg("agent")
            .arg("--id")
            .arg(id.to_string())
            .arg("--caps")
            .arg(cap)
            .arg("--nats")
            .arg(&nats)
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .spawn()
            .with_context(|| format!("failed to spawn agent subprocess for capability '{cap}'"))?;
        children.push(child);
    }

    // Wait for every spawned agent to announce readiness (with a hard timeout so
    // a misbehaving broker/agent can't hang the orchestrator forever).
    let needed: HashSet<AgentId> = roster.iter().map(|(id, _)| *id).collect();
    let mut ready: HashSet<AgentId> = HashSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs.max(10));
    while ready != needed {
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for agents to come online");
        }
        match tokio::time::timeout(Duration::from_secs(2), ready_sub.next()).await {
            Ok(Some(Ok(BusMessage::StatusUpdate {
                agent_id,
                state: AgentState::Idle,
                ..
            }))) if needed.contains(&agent_id) => {
                ready.insert(agent_id);
                println!(
                    "agent {agent_id} ready ({}/{} online)",
                    ready.len(),
                    needed.len()
                );
            }
            _ => {}
        }
    }
    drop(ready_sub);

    // Now that agents are live, build the registry and plan execution waves.
    let mut registry = AgentRegistry::new();
    for (id, cap) in &roster {
        registry.register(AgentInfo {
            name: format!("agent-{id}"),
            capabilities: HashSet::from([cap.clone()]),
            retry_policy: RetryPolicy::default(),
        });
    }
    // Assign tasks to agents. By default this is capability-match-only
    // (Scheduler::plan). With `--scorer heuristic` (or `augur` under the `augur`
    // feature build) the assignment is ranked by Augur-style probability of
    // success before each wave (Phase 11), preferring the highest-scoring
    // available agent.
    let waves = plan_waves(&dag, &registry, &scorer)?;
    println!(
        "planned {} execution wave(s) via scorer '{scorer}'",
        waves.len()
    );

    // Persistent listener for lifecycle visibility, plus result collection.
    let mut status_sub = bus.subscribe("locus.agent.*.status").await?;
    let mut result_sub = bus.subscribe("locus.agent.*.result").await?;
    let _logger = tokio::spawn(async move {
        while let Some(Ok(msg)) = status_sub.next().await {
            if let BusMessage::StatusUpdate {
                agent_id, state, ..
            } = msg
            {
                tracing::info!(%agent_id, ?state, "agent lifecycle");
            }
        }
    });

    let mut dag_state = dag;
    let overall_deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    let mut received: HashSet<String> = HashSet::new();
    for (i, wave) in waves.iter().enumerate() {
        println!("--- wave {i} ---");
        for (task_id, agent_id) in &wave.assignments {
            let node = dag_state.node(*task_id).unwrap();
            println!(
                "  assign task {} ({}) -> agent {}",
                task_id, node.goal, agent_id
            );
            bus.publish(
                &subject::task_assigned(*agent_id),
                &BusMessage::TaskAssigned {
                    agent_id: *agent_id,
                    task_id: task_id.to_string(),
                    goal: node.goal.clone(),
                    traceparent: None,
                },
            )
            .await?;
        }

        let expected: HashSet<String> = wave
            .assignments
            .iter()
            .map(|(t, _)| t.to_string())
            .collect();
        while !expected.is_subset(&received) {
            if tokio::time::Instant::now() >= overall_deadline {
                anyhow::bail!("goal timed out waiting for wave {i} results");
            }
            match tokio::time::timeout(Duration::from_secs(2), result_sub.next()).await {
                Ok(Some(Ok(BusMessage::Result {
                    task_id, payload, ..
                }))) => {
                    let task_id = task_id.clone();
                    received.insert(task_id.clone());
                    dag_state.set_status(
                        parse_task(task_id.clone())?,
                        tpt_locus_core::dag::TaskStatus::Completed,
                    );
                    println!("  task {task_id} returned: {payload}");
                }
                Ok(Some(Ok(_))) => {}
                Ok(Some(Err(e))) => eprintln!("bus error: {e}"),
                _ => {}
            }
        }
    }

    println!(
        "goal complete: {} tasks across {} wave(s)",
        received.len(),
        waves.len()
    );
    // Live DAG-state inspection: print the final task graph state.
    println!("final DAG state:");
    print_dag(&dag_state);

    for mut child in children {
        let _ = child.start_kill();
    }
    Ok(())
}

async fn goal(action: GoalCmd) -> Result<()> {
    let planner = HeuristicPlanner::default();
    match action {
        GoalCmd::Submit { goal } => {
            let dag = planner.decompose(&goal).await?;
            print_dag(&dag);
        }
        GoalCmd::Inspect { goal, scorer } => {
            let dag = planner.decompose(&goal).await?;
            // Seed a registry with the builtin capabilities so the scheduler can
            // match tasks to agents. Register two agents per capability (with
            // differing reliability) so the Augur-style ranking has something to
            // discriminate between.
            let mut registry = AgentRegistry::new();
            for cap in ["web_search", "code_exec", "summarize", "review", "db_query"] {
                for variant in ["a", "b"] {
                    registry.register(AgentInfo {
                        name: format!("agent-{cap}-{variant}"),
                        capabilities: HashSet::from([cap.to_string()]),
                        retry_policy: RetryPolicy::default(),
                    });
                }
            }
            let waves = plan_waves(&dag, &registry, &scorer)?;
            println!("execution waves ({scorer}): {}", waves.len());
            for (i, wave) in waves.iter().enumerate() {
                let goals: Vec<&str> = wave
                    .assignments
                    .iter()
                    .filter_map(|(task_id, _)| dag.node(*task_id).map(|n| n.goal.as_str()))
                    .collect();
                println!("  wave {i}: {goals:?}");
            }
            if scorer != "first" {
                // Show the per-task candidate ranking so the decision policy is
                // observable (Phase 11: how Locus uses the returned probability).
                let s = build_scorer(&scorer)?;
                for node in dag.tasks() {
                    let (_, ranked) = s.select(node, &registry, 0.3).unwrap_or((None, Vec::new()));
                    if !ranked.is_empty() {
                        let top = &ranked[0];
                        println!(
                            "  '{}' -> best agent {} (p={:.3}, {} candidates)",
                            node.goal,
                            top.agent,
                            top.probability,
                            ranked.len()
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

/// Build the Augur-style scorer selected by `--scorer`. `first` is treated as
/// capability-match-only and uses the base scheduler; `heuristic` uses the
/// deterministic fallback backend; `augur` requires the `augur` feature build of
/// the CLI (forwards to TPT Augur's live probability-of-success API).
fn build_scorer(scorer: &str) -> Result<StrategyScorer> {
    match scorer {
        "first" | "heuristic" => Ok(StrategyScorer::heuristic(DecisionPolicy::default())),
        "augur" => {
            #[cfg(feature = "augur")]
            {
                Ok(StrategyScorer::with_augur(20.0, DecisionPolicy::default()))
            }
            #[cfg(not(feature = "augur"))]
            {
                anyhow::bail!(
                    "the 'augur' scorer requires building tpt-locus-cli with --features augur"
                )
            }
        }
        other => anyhow::bail!("unknown --scorer '{other}' (expected first|heuristic|augur)"),
    }
}

/// Plan execution waves for `dag` against `registry`, using the requested
/// scorer. `first` uses the base capability-match scheduler; anything else ranks
/// capable agents by Augur-style probability of success (Phase 11).
fn plan_waves(dag: &Dag, registry: &AgentRegistry, scorer: &str) -> Result<Vec<Wave>> {
    if scorer == "first" {
        let scheduler = Scheduler::new(dag.clone());
        return Ok(scheduler.plan(registry)?);
    }
    let s = build_scorer(scorer)?;
    Ok(tpt_locus_augur::plan_with_augur(dag, registry, &s, 0.3)?)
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
    tpt_locus_mcp::serve_stdio(Arc::new(registry)).await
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
                    println!(
                        "[trace_id={}] {}",
                        tp.trace_id,
                        serde_json::to_string(&msg)?
                    );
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

/// Collect agent activity for `duration_secs` and render a "thought process"
/// summary: per-agent task throughput, tool-call latency, and lifecycle state.
async fn dashboard(nats: String, duration_secs: u64) -> Result<()> {
    let bus = Bus::connect(&nats, 5).await?;
    let mut status_sub = bus.subscribe("locus.agent.*.status").await?;
    let mut result_sub = bus.subscribe("locus.agent.*.result").await?;

    #[derive(Default)]
    struct Stats {
        last_state: String,
        tasks: u64,
        tool_calls: u64,
        latency_sum_ms: u64,
        last_tool: String,
    }

    let mut stats: HashMap<AgentId, Stats> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(duration_secs);

    println!("collecting agent telemetry for {duration_secs}s …");
    loop {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let sleep = tokio::time::sleep_until(deadline);
        tokio::pin!(sleep);
        tokio::select! {
            _ = &mut sleep => break,
            s = status_sub.next() => {
                if let Some(Ok(BusMessage::StatusUpdate { agent_id, state, .. })) = s {
                    stats.entry(agent_id).or_default().last_state = state.name().to_string();
                }
            }
            r = result_sub.next() => {
                if let Some(Ok(BusMessage::Result { agent_id, payload, .. })) = r {
                    let e = stats.entry(agent_id).or_default();
                    e.tasks += 1;
                    e.tool_calls += 1;
                    if let Some(ms) = payload.get("elapsed_ms").and_then(|v| v.as_u64()) {
                        e.latency_sum_ms += ms;
                    }
                    if let Some(t) = payload.get("tool").and_then(|v| v.as_str()) {
                        e.last_tool = t.to_string();
                    }
                }
            }
        }
    }

    println!("\n=== Agent dashboard ===");
    if stats.is_empty() {
        println!("(no agent activity observed in window)");
    } else {
        println!(
            "{:<40} {:<12} {:<6} {:<10} {:<10} LAST_TOOL",
            "AGENT", "STATE", "TASKS", "TOOLCALLS", "AVG_MS"
        );
        for (id, s) in stats {
            let avg = s.latency_sum_ms.checked_div(s.tool_calls).unwrap_or(0);
            println!(
                "{:<40} {:<12} {:<6} {:<10} {:<10} {}",
                id.to_string(),
                s.last_state,
                s.tasks,
                s.tool_calls,
                avg,
                s.last_tool
            );
        }
    }
    Ok(())
}

/// Route heavy compute tasks to TPT GPU execution layers (Phase 12).
async fn gpu(action: GpuCmd) -> Result<()> {
    match action {
        GpuCmd::Classify { capability, cost } => {
            let task = HeavyTask::from_node(
                tpt_locus_core::dag::TaskId::new(),
                "classify",
                capability,
                serde_json::Value::Null,
                cost,
            );
            println!("is_heavy={}", task.is_heavy());
        }
        GpuCmd::Dispatch {
            capability,
            goal,
            cost,
            payload,
            live,
        } => {
            let params: serde_json::Value = serde_json::from_str(&payload)
                .map_err(|e| anyhow::anyhow!("invalid --payload JSON: {e}"))?;
            let task = HeavyTask::from_node(
                tpt_locus_core::dag::TaskId::new(),
                goal.clone(),
                capability.clone(),
                params,
                cost,
            );
            if !task.is_heavy() {
                anyhow::bail!(
                    "task is not heavy (capability {capability:?}, cost {cost}); not offloaded"
                );
            }
            let dispatcher = build_gpu_dispatcher(live)?;
            let result = dispatcher.route(&task)?;
            println!("{}", serde_json::to_string_pretty(&result)?);
        }
    }
    Ok(())
}

/// Build the GPU dispatcher. `live` selects the `tpt-gpu` backend, which
/// requires the CLI to be built with `--features gpu`.
fn build_gpu_dispatcher(live: bool) -> Result<GpuDispatcher> {
    if live {
        #[cfg(feature = "gpu")]
        {
            Ok(GpuDispatcher::new(std::sync::Arc::new(
                tpt_locus_gpu::TptGpuBackend::from_env(),
            )))
        }
        #[cfg(not(feature = "gpu"))]
        {
            anyhow::bail!(
                "live tpt-gpu dispatch requires building tpt-locus-cli with --features gpu"
            )
        }
    } else {
        Ok(GpuDispatcher::local())
    }
}

fn parse_agent_id(s: &str) -> Result<AgentId> {
    Ok(AgentId(Uuid::parse_str(s).map_err(|e| {
        anyhow::anyhow!("invalid --id agent id: {e}")
    })?))
}

fn parse_agent(s: Option<String>) -> Result<AgentId> {
    match s {
        Some(v) => Ok(AgentId(
            Uuid::parse_str(&v).map_err(|e| anyhow::anyhow!("invalid agent id: {e}"))?,
        )),
        None => Ok(AgentId::new()),
    }
}

fn parse_task(s: String) -> Result<tpt_locus_core::dag::TaskId> {
    Ok(tpt_locus_core::dag::TaskId(
        Uuid::parse_str(&s).map_err(|e| anyhow::anyhow!("invalid task id: {e}"))?,
    ))
}
