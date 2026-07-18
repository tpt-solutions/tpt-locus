//! Persistence abstraction for agent lifecycle state.
//!
//! `StateStore` is the trait the engine uses to durably record lifecycle
//! transitions. The default, dependency-free backend is [`MemoryStore`]
//! (used by unit tests and the in-process demo). When the `keystone` feature
//! is enabled, [`KeystoneStore`] persists transitions to a real TPT Keystone
//! DB instance (spec.txt §3 State & Memory) rather than memory only.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::agent::{AgentId, AgentState};

/// Observability audit log for dynamic replanning (Phase 4).
pub mod audit;

/// Relational schema layer (Phase 10): agents/tasks/tool-calls as first-class
/// entities with foreign keys, persisted as JSONL collections.
pub mod relational;

/// Graph engine mapping (Phase 10): agents ↔ tasks ↔ tools relationship graph.
pub mod graph;

#[cfg(feature = "keystone")]
pub mod keystone;

/// SQL-backed relational schema (Phase 10): agents/tasks/tool-calls issued
/// through Keystone's real query engine instead of JSONL.
#[cfg(feature = "keystone")]
pub mod keystone_relational;

/// Graph engine mapping over Keystone's real Plexus graph index (Phase 10).
#[cfg(feature = "keystone")]
pub mod keystone_graph;

/// Small SQL-text helpers shared by the `keystone_*` modules.
#[cfg(feature = "keystone")]
pub(crate) mod keystone_sql;

#[cfg(feature = "keystone")]
pub use keystone::KeystoneStore;
#[cfg(feature = "keystone")]
pub use keystone_graph::KeystoneRelationshipGraph;
#[cfg(feature = "keystone")]
pub use keystone_relational::KeystoneRelationalStore;

/// A single persisted lifecycle transition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransitionRecord {
    pub agent_id: AgentId,
    pub from: AgentState,
    pub to: AgentState,
    /// Unix epoch milliseconds when the transition occurred.
    pub at_ms: u64,
    /// Failure/retry attempt counter at the time of the transition (0 when
    /// not failure-related).
    pub attempt: u32,
    /// Optional human-readable note (e.g. dead-letter reason).
    pub note: Option<String>,
}

impl TransitionRecord {
    pub fn new(
        agent_id: AgentId,
        from: AgentState,
        to: AgentState,
        attempt: u32,
        note: Option<String>,
    ) -> Self {
        let at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        Self {
            agent_id,
            from,
            to,
            at_ms,
            attempt,
            note,
        }
    }
}

/// Backend used to durably record and replay agent transitions.
#[async_trait::async_trait]
pub trait StateStore: Send + Sync {
    /// Persist a lifecycle transition.
    async fn record_transition(&self, record: TransitionRecord) -> anyhow::Result<()>;

    /// Return all transitions recorded for an agent, oldest first.
    async fn transitions_for(&self, agent_id: AgentId) -> anyhow::Result<Vec<TransitionRecord>>;
}

/// In-memory backend. Volatile: lost on process exit. Suitable for tests and
/// the single-process demo where durability is not required.
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: std::sync::Mutex<Vec<TransitionRecord>>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait::async_trait]
impl StateStore for MemoryStore {
    async fn record_transition(&self, record: TransitionRecord) -> anyhow::Result<()> {
        self.inner.lock().unwrap().push(record);
        Ok(())
    }

    async fn transitions_for(&self, agent_id: AgentId) -> anyhow::Result<Vec<TransitionRecord>> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .iter()
            .filter(|r| r.agent_id == agent_id)
            .cloned()
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::registry::AgentRegistry;
    use crate::agent::AgentInfo;
    use crate::agent::RetryPolicy;
    use std::collections::HashSet;

    #[tokio::test]
    async fn memory_store_records_and_replays() {
        let store = MemoryStore::new();
        let mut reg = AgentRegistry::new();
        let id = reg.register(AgentInfo {
            name: "coder".into(),
            capabilities: HashSet::from(["code_exec".into()]),
            retry_policy: RetryPolicy::default(),
        });
        reg.transition(id, AgentState::Thinking).unwrap();
        store
            .record_transition(TransitionRecord::new(
                id,
                AgentState::Idle,
                AgentState::Thinking,
                0,
                None,
            ))
            .await
            .unwrap();
        reg.transition(id, AgentState::Failed).unwrap();
        store
            .record_transition(TransitionRecord::new(
                id,
                AgentState::Thinking,
                AgentState::Failed,
                1,
                Some("boom".into()),
            ))
            .await
            .unwrap();

        let hist = store.transitions_for(id).await.unwrap();
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0].to, AgentState::Thinking);
        assert_eq!(hist[1].attempt, 1);
        assert_eq!(hist[1].note.as_deref(), Some("boom"));
    }
}
