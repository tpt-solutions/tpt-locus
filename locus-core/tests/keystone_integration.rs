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
//! dependency-light; run with `cargo test -p locus-core --features keystone`.

#![cfg(feature = "keystone")]

use locus_core::agent::{AgentId, AgentState};
use locus_core::blackboard::keystone::KeystoneBlackboard;
use locus_core::blackboard::Blackboard;
use locus_core::blackboard::Finding;
use locus_core::dag::replan::{ReplanEvent, ReplanTrigger};
use locus_core::persistence::audit::AuditSink;
use locus_core::persistence::keystone::KeystoneStore;
use locus_core::persistence::{StateStore, TransitionRecord};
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
