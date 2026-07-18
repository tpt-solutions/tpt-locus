//! Agent registry: registration, deregistration, and capability advertisement.
//!
//! The registry is the source of truth for which agents are alive and what
//! tools/skills they expose. The DAG scheduler (Phase 3) matches task
//! requirements against advertised capabilities here.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use tracing::instrument;
use uuid::Uuid;

use super::retry::RetryPolicy;
use super::state::{can_transition, AgentState};
use crate::error::LocusError;

/// Stable identifier for a registered agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentId(pub Uuid);

impl AgentId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for AgentId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for AgentId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Static description of an agent advertised to the registry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentInfo {
    /// Human-readable agent name (e.g. "researcher", "coder").
    pub name: String,
    /// Capabilities this agent can satisfy (tool/skill names).
    pub capabilities: HashSet<String>,
    /// Retry policy used when this agent fails a task.
    pub retry_policy: RetryPolicy,
}

/// Live, mutable record for a registered agent.
#[derive(Debug, Clone)]
pub struct AgentRecord {
    pub id: AgentId,
    pub info: AgentInfo,
    pub state: AgentState,
    /// Number of failures observed for the current task (drives retries).
    pub failure_count: u32,
}

/// In-memory registry of agents and their advertised capabilities.
///
/// Persistence of transitions is delegated to a [`crate::persistence`] backend
/// wired in by `tpt-locus-core` when the `keystone` feature is enabled; the
/// registry itself remains transport-agnostic.
#[derive(Debug, Default)]
pub struct AgentRegistry {
    agents: HashMap<AgentId, AgentRecord>,
}

impl AgentRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a new agent. Returns its freshly minted [`AgentId`].
    pub fn register(&mut self, info: AgentInfo) -> AgentId {
        let id = AgentId::new();
        self.agents.insert(
            id,
            AgentRecord {
                id,
                info,
                state: AgentState::Idle,
                failure_count: 0,
            },
        );
        id
    }

    /// Remove an agent. Returns the dropped record if it existed.
    pub fn deregister(&mut self, id: AgentId) -> Option<AgentRecord> {
        self.agents.remove(&id)
    }

    /// Look up a live record.
    pub fn get(&self, id: AgentId) -> Option<&AgentRecord> {
        self.agents.get(&id)
    }

    /// All currently registered agent ids.
    pub fn ids(&self) -> Vec<AgentId> {
        self.agents.keys().copied().collect()
    }

    /// Agents that advertise `capability` and are currently available for work.
    pub fn find_available(&self, capability: &str) -> Vec<AgentId> {
        self.agents
            .values()
            .filter(|r| r.state.is_available() && r.info.capabilities.contains(capability))
            .map(|r| r.id)
            .collect()
    }

    /// True when the agent advertises the given capability.
    pub fn can(&self, id: AgentId, capability: &str) -> bool {
        self.agents
            .get(&id)
            .is_some_and(|r| r.info.capabilities.contains(capability))
    }

    /// Transition an agent's lifecycle state, enforcing the FSM. This is the
    /// single funnel through which all state changes must pass.
    #[instrument(skip_all, fields(agent_id = %id, to = ?to))]
    pub fn transition(&mut self, id: AgentId, to: AgentState) -> Result<AgentState, LocusError> {
        let record = self
            .agents
            .get_mut(&id)
            .ok_or(LocusError::UnknownAgent(id.to_string()))?;
        let from = record.state;
        if !can_transition(from, to) {
            return Err(LocusError::IllegalTransition {
                from: from.name(),
                to: to.name(),
            });
        }
        record.state = to;
        Ok(to)
    }

    /// Record a failure and return the retry decision for the current task.
    pub fn record_failure(
        &mut self,
        id: AgentId,
    ) -> Result<crate::agent::retry::RetryDecision, LocusError> {
        let record = self
            .agents
            .get_mut(&id)
            .ok_or(LocusError::UnknownAgent(id.to_string()))?;
        record.failure_count += 1;
        Ok(record.info.retry_policy.decide(record.failure_count))
    }

    /// Reset failure accounting when a task is (re)started successfully.
    pub fn reset_failures(&mut self, id: AgentId) -> Result<(), LocusError> {
        let record = self
            .agents
            .get_mut(&id)
            .ok_or(LocusError::UnknownAgent(id.to_string()))?;
        record.failure_count = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_info() -> AgentInfo {
        AgentInfo {
            name: "researcher".into(),
            capabilities: HashSet::from(["web_search".into(), "summarize".into()]),
            retry_policy: RetryPolicy::default(),
        }
    }

    #[test]
    fn register_deregister_roundtrip() {
        let mut reg = AgentRegistry::new();
        let id = reg.register(sample_info());
        assert!(reg.get(id).is_some());
        assert!(reg.can(id, "web_search"));
        assert!(!reg.can(id, "code_exec"));
        assert!(reg.deregister(id).is_some());
        assert!(reg.get(id).is_none());
    }

    #[test]
    fn find_available_respects_capability_and_state() {
        let mut reg = AgentRegistry::new();
        let id = reg.register(sample_info());
        assert_eq!(reg.find_available("web_search"), vec![id]);
        reg.transition(id, AgentState::Thinking).unwrap();
        assert!(reg.find_available("web_search").is_empty());
    }

    #[test]
    fn transition_enforces_fsm() {
        let mut reg = AgentRegistry::new();
        let id = reg.register(sample_info());
        assert_eq!(
            reg.transition(id, AgentState::Thinking).unwrap(),
            AgentState::Thinking
        );
        assert!(matches!(
            reg.transition(id, AgentState::Idle),
            Err(LocusError::IllegalTransition { .. })
        ));
        assert_eq!(
            reg.transition(id, AgentState::Failed).unwrap(),
            AgentState::Failed
        );
        // Failed -> Idle is legal (retry/reset).
        assert_eq!(
            reg.transition(id, AgentState::Idle).unwrap(),
            AgentState::Idle
        );
    }

    #[test]
    fn failures_drive_retry_decision() {
        let mut reg = AgentRegistry::new();
        let id = reg.register(sample_info());
        for attempt in 1..=5 {
            let decision = reg.record_failure(id).unwrap();
            if attempt < 5 {
                assert!(matches!(
                    decision,
                    crate::agent::retry::RetryDecision::RetryAfter(_)
                ));
            } else {
                assert_eq!(decision, crate::agent::retry::RetryDecision::DeadLetter);
            }
        }
    }
}
