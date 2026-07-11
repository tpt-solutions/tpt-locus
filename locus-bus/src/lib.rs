//! TPT Locus messaging bus.
//!
//! Inter-agent communication per spec.txt §3 Messaging Bus. NATS provides
//! ultra-low-latency pub/sub for task assignment, status updates, and results
//! between concurrent agent processes. The client is built to transparently
//! reconnect (spec.txt §3 "Reconnect/resume behavior") and uses a subject
//! hierarchy namespaced by agent and message kind.

use anyhow::Result;
use async_nats::Client;
use futures::StreamExt;
use locus_core::agent::AgentId;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Default NATS endpoint used by the local dev harness (see docker-compose.yml).
pub const DEFAULT_NATS_URL: &str = "nats://localhost:4222";

/// Message kinds exchanged between agents and the orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BusMessage {
    /// Orchestrator -> agent: a task has been assigned.
    TaskAssigned {
        agent_id: AgentId,
        task_id: String,
        goal: String,
    },
    /// Agent -> orchestrator: a lifecycle/status update.
    StatusUpdate {
        agent_id: AgentId,
        state: locus_core::agent::AgentState,
        detail: Option<String>,
    },
    /// Agent -> orchestrator: a completed task result.
    Result {
        agent_id: AgentId,
        task_id: String,
        payload: serde_json::Value,
    },
}

/// NATS subject layout. Subjects are hierarchical so wildcards can subscribe
/// to "all status updates" (`locus.>.status`) etc.
pub mod subject {
    use super::AgentId;
    use std::fmt::Write;

    pub fn agent(agent_id: AgentId) -> String {
        format!("locus.agent.{agent_id}")
    }
    pub fn task_assigned(agent_id: AgentId) -> String {
        let mut s = String::new();
        let _ = write!(s, "locus.agent.{agent_id}.task");
        s
    }
    pub fn status(agent_id: AgentId) -> String {
        let mut s = String::new();
        let _ = write!(s, "locus.agent.{agent_id}.status");
        s
    }
    pub fn results(agent_id: AgentId) -> String {
        let mut s = String::new();
        let _ = write!(s, "locus.agent.{agent_id}.result");
        s
    }
    /// Fan-out subject every agent subscribes to for orchestrator broadcasts.
    pub const ORCHESTRATOR: &str = "locus.orchestrator";
}

/// A connected NATS bus client with reconnect handling.
pub struct Bus {
    client: Client,
}

impl Bus {
    /// Connect to NATS, retrying with backoff for `max_retries` attempts so an
    /// agent process can start before the broker is up (spec.txt §3).
    pub async fn connect(url: &str, max_retries: u32) -> Result<Self> {
        let mut attempt: u32 = 0;
        loop {
            match async_nats::connect(url).await {
                Ok(client) => return Ok(Self { client }),
                Err(e) if attempt < max_retries => {
                    attempt += 1;
                    tracing::warn!(attempt, error = %e, "nats connect failed; retrying");
                    tokio::time::sleep(Duration::from_millis(250 * attempt as u64)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Publish a typed message to a subject.
    pub async fn publish(&self, subject: &str, msg: &BusMessage) -> Result<()> {
        let bytes = serde_json::to_vec(msg)?;
        self.client
            .publish(subject.to_string(), bytes.into())
            .await?;
        Ok(())
    }

    /// Subscribe to a subject, returning a stream of typed messages.
    pub async fn subscribe(&self, subject: &str) -> Result<BusSubscription> {
        let sub = self.client.subscribe(subject.to_string()).await?;
        Ok(BusSubscription { inner: sub })
    }

    /// Underlying client (for advanced uses / gRPC bridge later).
    pub fn client(&self) -> &Client {
        &self.client
    }
}

/// Stream of [`BusMessage`]s from a NATS subscription.
pub struct BusSubscription {
    inner: async_nats::Subscriber,
}

impl BusSubscription {
    /// Await the next message, decoding it. Returns `None` when the
    /// subscription ends.
    pub async fn next(&mut self) -> Option<Result<BusMessage>> {
        let msg = self.inner.next().await?;
        Some(serde_json::from_slice(&msg.payload).map_err(Into::into))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subjects_are_hierarchical() {
        let id = AgentId::new();
        assert!(subject::agent(id).starts_with("locus.agent."));
        assert!(subject::task_assigned(id).ends_with(".task"));
        assert_eq!(subject::ORCHESTRATOR, "locus.orchestrator");
    }

    #[test]
    fn messages_roundtrip_json() {
        let id = AgentId::new();
        let m = BusMessage::StatusUpdate {
            agent_id: id,
            state: locus_core::agent::AgentState::Thinking,
            detail: None,
        };
        let bytes = serde_json::to_vec(&m).unwrap();
        let back: BusMessage = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(m, back);
    }
}
