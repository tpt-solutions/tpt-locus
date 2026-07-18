//! Phase 10 — TPT Keystone DB integration hardening.
//!
//! These tests run against a *real* local TPT Keystone `Database` instance
//! (opened in a temp dir), not a mock, and exercise the durable persistence
//! contract that the rest of Locus relies on:
//!
//! * lifecycle transitions survive in a Keystone store (`StateStore`),
//! * replan audit events are durably recorded (`AuditSink`),
//! * blackboard findings are persisted into the Keystone storage dir,
//! * and Locus degrades gracefully (returns `Err`) when Keystone is
//!   unavailable / the storage path is unusable.
//!
//! Gated behind the `keystone` feature so the default (`cargo test`) stays
//! dependency-light; run with `cargo test -p tpt-locus-core --features keystone`.

#![cfg(feature = "keystone")]

use tpt_locus_core::agent::{AgentId, AgentState};
use tpt_locus_core::blackboard::keystone::KeystoneBlackboard;
use tpt_locus_core::blackboard::Blackboard;
use tpt_locus_core::blackboard::Finding;
use tpt_locus_core::dag::replan::{ReplanEvent, ReplanTrigger};
use tpt_locus_core::persistence::audit::AuditSink;
use tpt_locus_core::persistence::graph::RelationshipGraph;
use tpt_locus_core::persistence::keystone::KeystoneStore;
use tpt_locus_core::persistence::relational::{AgentRow, RelationalStore, TaskRow};
use tpt_locus_core::persistence::{StateStore, TransitionRecord};
use tempfile::TempDir;

fn sample_event(goal_id: &str, seq: u32) -> ReplanEvent {
    ReplanEvent {
        goal_id: goal_id.to_string(),
        seq,
        at_ms: 1_700_000_000_000 + seq as u64,
        trigger: ReplanTrigger::ExplicitRequest {
            task: None,
            reason: "integration test".into(),
        },
        dag_before_len: 3,
        dag_after_len: 4,
        completed_preserved: 2,
    }
}

#[tokio::test]
async fn keystone_store_records_and_reads_transitions() {
    let dir = TempDir::new().unwrap();
    let store = KeystoneStore::open(dir.path()).unwrap();

    let agent = AgentId::new();
    let record = TransitionRecord::new(agent, AgentState::Idle, AgentState::Thinking, 0, None);
    store.record_transition(record).await.unwrap();

    let history = store.transitions_for(agent).await.unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].to, AgentState::Thinking);
}

#[tokio::test]
async fn keystone_audit_sink_persists_replans() {
    let dir = TempDir::new().unwrap();
    let store = KeystoneStore::open(dir.path()).unwrap();

    let e1 = sample_event("goal-x", 0);
    let e2 = sample_event("goal-x", 1);
    let other = sample_event("goal-y", 0);
    store.record_replan(e1).await.unwrap();
    store.record_replan(e2).await.unwrap();
    store.record_replan(other).await.unwrap();

    let x = store.replans_for("goal-x").await.unwrap();
    assert_eq!(x.len(), 2);
    assert_eq!(store.replans_for("goal-y").await.unwrap().len(), 1);

    // Durability: the replan log is on disk in the Keystone storage dir.
    let log_path = dir.path().join("locus_replans.jsonl");
    let text = std::fs::read_to_string(&log_path).unwrap();
    assert_eq!(text.lines().filter(|l| !l.trim().is_empty()).count(), 3);
}

#[tokio::test]
async fn keystone_blackboard_persists_findings() {
    let dir = TempDir::new().unwrap();
    let bb = KeystoneBlackboard::open(dir.path()).unwrap();
    let author = AgentId::new();
    let id = bb
        .post(Finding::new(author, "fact", "durable finding"))
        .await
        .unwrap();

    // The Keystone write lease fences a second writer in the same dir, so we
    // verify durability by replaying the on-disk findings log the backend
    // appends on every post.
    let log_path = dir.path().join("locus_blackboard.jsonl");
    let text = std::fs::read_to_string(&log_path).unwrap();
    assert!(text.contains(&id.to_string()));
    assert!(text.contains("durable finding"));
}

#[test]
fn keystone_unavailable_storage_path_is_an_error() {
    // Point the store at a path whose parent is a file, so the storage dir
    // cannot be created — Locus must surface this as a clean `Err` rather than
    // panic, documenting degraded-mode behavior.
    let file = TempDir::new().unwrap();
    let blocker = file.path().join("afile");
    std::fs::write(&blocker, b"not a dir").unwrap();
    let bad = blocker.join("sub/locus");

    let result = KeystoneStore::open(&bad);
    assert!(result.is_err(), "opening Keystone under a file must fail");
}

#[tokio::test]
async fn keystone_relational_schema_persists() {
    // Phase 10: the relational schema lives inside the same durable Keystone
    // storage directory, so agents/tasks/tool-calls survive restarts too.
    let dir = TempDir::new().unwrap();
    let store = KeystoneStore::open(dir.path()).unwrap();
    let rel = store.relational();

    rel.register_agent("agent-1", "researcher", &["web_search".into()])
        .unwrap();
    rel.create_task("task-1", "agent-1", "find facts", "Idle")
        .unwrap();
    rel.record_tool_call("call-1", "task-1", "agent-1", "web_search", true)
        .unwrap();
    rel.set_task_state("task-1", "Completed").unwrap();

    // Reopen from the same storage directory — data must still be there.
    drop(store);
    let reopened = KeystoneStore::open(dir.path()).unwrap();
    let rel = reopened.relational();

    let agent: AgentRow = rel.agent("agent-1").expect("agent persisted");
    assert_eq!(agent.name, "researcher");
    let task: TaskRow = rel.task("task-1").expect("task persisted");
    assert_eq!(task.state, "Completed");
    assert_eq!(rel.tasks_for_agent("agent-1").len(), 1);
    assert_eq!(rel.tool_success_rate("web_search"), Some(1.0));
}

#[tokio::test]
async fn keystone_graph_mapping_queries() {
    // Phase 10: graph engine mapping over the relational schema.
    let dir = TempDir::new().unwrap();
    let store = KeystoneStore::open(dir.path()).unwrap();
    let rel = store.relational();

    rel.register_agent("a1", "coder", &[]).unwrap();
    rel.register_agent("a2", "researcher", &[]).unwrap();
    rel.create_task("t1", "a1", "code", "Idle").unwrap();
    rel.create_task("t2", "a2", "research", "Idle").unwrap();
    rel.record_tool_call("c1", "t1", "a1", "code_exec", true)
        .unwrap();
    rel.record_tool_call("c2", "t2", "a2", "web_search", true)
        .unwrap();

    let graph = RelationshipGraph::from_relational(rel);

    let code_agents: Vec<String> = graph
        .agents_using_tool("code_exec")
        .into_iter()
        .map(|n| n.id)
        .collect();
    assert_eq!(code_agents, vec!["a1".to_string()]);

    let a1_tools: Vec<String> = graph
        .tools_for_agent("a1")
        .into_iter()
        .map(|n| n.id)
        .collect();
    assert_eq!(a1_tools, vec!["code_exec".to_string()]);

    // a1 -> t1 -> code_exec is reachable.
    let path = graph.path_between(
        &tpt_locus_core::persistence::graph::Node::new(
            tpt_locus_core::persistence::graph::NodeKind::Agent,
            "a1",
        ),
        &tpt_locus_core::persistence::graph::Node::new(
            tpt_locus_core::persistence::graph::NodeKind::Tool,
            "code_exec",
        ),
    );
    assert!(path.is_some());
    assert_eq!(path.unwrap().len(), 3);
}
