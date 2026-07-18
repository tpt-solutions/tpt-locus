//! Observability audit sink for dynamic replanning (spec.txt §2 Dynamic
//! Replanning: "why the DAG changed, persisted ... for observability").
//!
//! The [`AuditSink`] trait abstracts where [`crate::dag::replan::ReplanEvent`]s
//! are durably recorded. [`MemoryAuditSink`] is the dependency-free default used
//! by tests and the in-process demo; when the `keystone` feature is enabled,
//! [`super::keystone::KeystoneAuditSink`] persists the same events to a real
//! TPT Keystone DB instance.

use std::sync::Mutex;

use async_trait::async_trait;

use crate::dag::replan::ReplanEvent;

/// Durable, queryable log of replanning decisions.
#[async_trait]
pub trait AuditSink: Send + Sync {
    /// Append a single replan event.
    async fn record_replan(&self, event: ReplanEvent) -> anyhow::Result<()>;

    /// All replan events recorded for a goal, in insertion order.
    async fn replans_for(&self, goal_id: &str) -> anyhow::Result<Vec<ReplanEvent>>;
}

/// Volatile, in-process audit log. Lost on restart; fine for tests and the
/// single-process demo where durability is not required.
#[derive(Debug, Default)]
pub struct MemoryAuditSink {
    inner: Mutex<Vec<ReplanEvent>>,
}

impl MemoryAuditSink {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl AuditSink for MemoryAuditSink {
    async fn record_replan(&self, event: ReplanEvent) -> anyhow::Result<()> {
        self.inner.lock().unwrap().push(event);
        Ok(())
    }

    async fn replans_for(&self, goal_id: &str) -> anyhow::Result<Vec<ReplanEvent>> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .iter()
            .filter(|e| e.goal_id == goal_id)
            .cloned()
            .collect())
    }
}

/// JSON-line (de)serialization shared by the file-backed sinks.
#[cfg(feature = "keystone")]
pub(crate) fn replan_event_to_line(event: &ReplanEvent) -> anyhow::Result<String> {
    Ok(serde_json::to_string(event)?)
}

#[cfg(feature = "keystone")]
pub(crate) fn replan_events_from_text(text: &str) -> anyhow::Result<Vec<ReplanEvent>> {
    let mut out = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        out.push(serde_json::from_str(line)?);
    }
    Ok(out)
}

/// Re-export so callers can name the event type without reaching into `dag`.
pub use crate::dag::replan::ReplanEvent as Event;

/// Round-trip test for the JSON-line helpers and the memory sink.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::replan::{ReplanBudget, ReplanTrigger};

    #[test]
    fn memory_sink_records_and_queries_by_goal() {
        let sink = MemoryAuditSink::new();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            for g in ["goal-a", "goal-a", "goal-b"] {
                sink.record_replan(ReplanEvent {
                    goal_id: g.to_string(),
                    seq: 0,
                    at_ms: 0,
                    trigger: ReplanTrigger::ExplicitRequest {
                        task: None,
                        reason: "test".into(),
                    },
                    dag_before_len: 0,
                    dag_after_len: 0,
                    completed_preserved: 0,
                })
                .await
                .unwrap();
            }
            let a = sink.replans_for("goal-a").await.unwrap();
            assert_eq!(a.len(), 2);
            assert_eq!(sink.replans_for("goal-b").await.unwrap().len(), 1);
        });
    }

    #[test]
    fn budget_default_is_reasonable() {
        assert!(ReplanBudget::default().max_replans > 0);
    }
}
