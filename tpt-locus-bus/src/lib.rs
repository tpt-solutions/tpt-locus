//! TPT Locus messaging bus.
//!
//! Inter-agent communication per spec.txt §3 Messaging Bus. NATS provides
//! ultra-low-latency pub/sub for task assignment, status updates, and results
//! between concurrent agent processes. The client transparently reconnects and
//! resumes after a broker outage (spec.txt §3 "Reconnect/resume behavior") and
//! uses a subject hierarchy namespaced by agent and message kind.
//!
//! # Message ordering & backpressure
//!
//! NATS core delivers messages **in publish order for a single subject**
//! (FIFO). Because every agent has its own dedicated subject
//! (`subject::task_assigned`, `subject::status`, `subject::results`), an agent
//! always observes its task assignments and status events in the exact order
//! the orchestrator emitted them. Ordering is *not* guaranteed *across
//! distinct subjects* — that is by design, since cross-agent causality is
//! captured by the DAG dependency edges (Phase 3), not by bus ordering.
//!
//! Publish is acknowledged by the server before `publish` returns, so an agent
//! that is slow to drain its inbound queue exerts natural backpressure: the
//! publisher's `publish` future stays pending until the broker accepts the
//! message. For callers that need to bound in-flight (un-acknowledged) publishes
//! explicitly, use [`Bus::publish_with`] together with a [`Backpressure`] limiter.

use anyhow::Result;
use async_nats::connection::State as ConnectionState;
use async_nats::Client;
use futures::StreamExt;
use tpt_locus_core::agent::AgentId;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Semaphore};

pub mod grpc;
pub mod trace;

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
        /// W3C `traceparent` linking this message to a distributed trace.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        traceparent: Option<String>,
    },
    /// Agent -> orchestrator: a lifecycle/status update.
    StatusUpdate {
        agent_id: AgentId,
        state: tpt_locus_core::agent::AgentState,
        detail: Option<String>,
        /// W3C `traceparent` linking this message to a distributed trace.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        traceparent: Option<String>,
    },
    /// Agent -> orchestrator: a completed task result.
    Result {
        agent_id: AgentId,
        task_id: String,
        payload: serde_json::Value,
        /// W3C `traceparent` linking this message to a distributed trace.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        traceparent: Option<String>,
    },
}

impl BusMessage {
    /// Attach a W3C `traceparent` (from [`trace::TraceParent`]) so the consumer
    /// can continue the same distributed trace across the bus (spec.txt §2
    /// Observability, "Trace propagation across the NATS/gRPC messaging bus").
    pub fn with_trace(self, parent: Option<trace::TraceParent>) -> Self {
        let tp = parent.map(|p| p.to_string());
        match self {
            BusMessage::TaskAssigned {
                agent_id,
                task_id,
                goal,
                ..
            } => BusMessage::TaskAssigned {
                agent_id,
                task_id,
                goal,
                traceparent: tp,
            },
            BusMessage::StatusUpdate {
                agent_id,
                state,
                detail,
                ..
            } => BusMessage::StatusUpdate {
                agent_id,
                state,
                detail,
                traceparent: tp,
            },
            BusMessage::Result {
                agent_id,
                task_id,
                payload,
                ..
            } => BusMessage::Result {
                agent_id,
                task_id,
                payload,
                traceparent: tp,
            },
        }
    }

    /// Extract the `traceparent` carried by this message, if any.
    pub fn trace(&self) -> Option<trace::TraceParent> {
        let s = match self {
            BusMessage::TaskAssigned { traceparent, .. } => traceparent,
            BusMessage::StatusUpdate { traceparent, .. } => traceparent,
            BusMessage::Result { traceparent, .. } => traceparent,
        };
        s.as_ref().and_then(|s| s.parse().ok())
    }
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

/// Handler invoked for each tracked subject whenever connectivity is
/// (re)established. Use it to re-publish a "resume" request to the
/// orchestrator so missed task assignments are replayed.
pub type ResumeHandler = Arc<dyn Fn(&str) + Send + Sync>;

/// A connected NATS bus client with reconnect/resume handling.
///
/// Beyond the initial-connect retry loop in [`Bus::connect`], the underlying
/// NATS client reconnects automatically with exponential backoff for the life
/// of the [`Bus`]. NATS core re-establishes server-side subscriptions on
/// reconnect, so an agent's [`BusSubscription`] streams keep delivering after a
/// broker blip.
///
/// The remaining gap — an agent that *crashed and restarted* (a brand-new
/// process, not just a dropped socket) — is handled by [`Bus::on_resume`]:
/// register a handler that re-requests any work the orchestrator assigned while
/// the agent was dark. The handler runs on every (re)connection.
#[derive(Clone)]
pub struct Bus {
    client: Client,
    /// Subjects this process has subscribed to, used to drive resume handlers.
    tracked: Arc<Mutex<HashSet<String>>>,
    /// Handlers invoked for each tracked subject whenever connectivity is
    /// (re)established.
    resume_handlers: Arc<Mutex<Vec<ResumeHandler>>>,
}

impl Bus {
    /// Connect to NATS.
    ///
    /// 1. Retry the *initial* connection with linear backoff for up to
    ///    `max_retries` attempts so an agent process can start before the
    ///    broker is up.
    /// 2. Once connected, the NATS client itself keeps reconnecting with
    ///    exponential backoff for the life of the [`Bus`].
    /// 3. Watch connection state; whenever we return to `Connected` (including
    ///    the very first connect) fire every [`Bus::on_resume`] handler so a
    ///    freshly (re)started agent can recover missed work.
    pub async fn connect(url: &str, max_retries: u32) -> Result<Self> {
        let mut attempt: u32 = 0;
        let client = loop {
            match async_nats::ConnectOptions::new()
                .reconnect_delay_callback(|attempts| {
                    let cap = 30u32;
                    let exp = 2u64.saturating_pow(attempts.min(cap as usize) as u32);
                    Duration::from_millis(50 * exp)
                })
                .connect(url)
                .await
            {
                Ok(client) => break client,
                Err(e) if attempt < max_retries => {
                    attempt += 1;
                    tracing::warn!(attempt, error = %e, "nats connect failed; retrying");
                    tokio::time::sleep(Duration::from_millis(250 * attempt as u64)).await;
                }
                Err(e) => return Err(e.into()),
            }
        };

        let bus = Self {
            client: client.clone(),
            tracked: Arc::new(Mutex::new(HashSet::new())),
            resume_handlers: Arc::new(Mutex::new(Vec::new())),
        };

        bus.spawn_resume_watcher(client);
        Ok(bus)
    }

    /// Spawn the connection-state watcher that drives resume handlers.
    ///
    /// `async_nats` exposes only the current [`ConnectionState`] snapshot (no
    /// event stream), so we poll it and fire handlers on the
    /// Disconnected→Connected transition. The transport itself auto-reconnects
    /// with backoff; this only detects *when* we are healthy again so the
    /// application can recover missed work.
    fn spawn_resume_watcher(&self, client: Client) {
        let tracked = self.tracked.clone();
        let handlers = self.resume_handlers.clone();
        tokio::spawn(async move {
            let mut was_connected = false;
            loop {
                let state = client.connection_state();
                if matches!(state, ConnectionState::Connected) {
                    if !was_connected {
                        was_connected = true;
                        let subjects: Vec<String> = tracked.lock().await.iter().cloned().collect();
                        let handlers = handlers.lock().await;
                        for subject in subjects {
                            for h in handlers.iter() {
                                h(&subject);
                            }
                        }
                    }
                } else if matches!(state, ConnectionState::Disconnected) {
                    was_connected = false;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
    }

    /// Register a resume handler invoked for every subscribed subject whenever
    /// connectivity is (re)established. Use it to re-publish a "resume" request
    /// to the orchestrator so missed task assignments are replayed.
    ///
    /// The handler is also invoked once for each already-tracked subject if
    /// connectivity is currently up (e.g. registered after connect), so callers
    /// do not need a separate cold-start path.
    pub async fn on_resume<F>(&self, handler: F)
    where
        F: Fn(&str) + Send + Sync + 'static,
    {
        let handler = Arc::new(handler) as ResumeHandler;
        self.resume_handlers.lock().await.push(handler.clone());

        // Fire immediately for subjects already subscribed to, in case we are
        // already connected (the watcher only fires on *transitions*).
        if matches!(self.client.connection_state(), ConnectionState::Connected) {
            let subjects: Vec<String> = self.tracked.lock().await.iter().cloned().collect();
            for subject in subjects {
                handler(&subject);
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

    /// Publish a typed message, bounding the number of in-flight (un-acknowledged)
    /// publishes to `backpressure.capacity()` via [`Backpressure`].
    pub async fn publish_with(
        &self,
        subject: &str,
        msg: &BusMessage,
        backpressure: &Backpressure,
    ) -> Result<()> {
        let _permit = backpressure
            .acquire()
            .await
            .map_err(|e| anyhow::anyhow!("backpressure closed: {e}"))?;
        self.publish(subject, msg).await
    }

    /// Publish a typed message, injecting a W3C `traceparent` so the consumer
    /// can continue the same distributed trace (see [`trace`]).
    pub async fn publish_with_trace(
        &self,
        subject: &str,
        msg: &BusMessage,
        parent: Option<trace::TraceParent>,
    ) -> Result<()> {
        self.publish(subject, &msg.clone().with_trace(parent)).await
    }

    /// Subscribe to a subject, returning a stream of typed messages. The subject
    /// is recorded so [`Bus::on_resume`] handlers can recover work for it.
    pub async fn subscribe(&self, subject: &str) -> Result<BusSubscription> {
        let sub = self.client.subscribe(subject.to_string()).await?;
        self.tracked.lock().await.insert(subject.to_string());
        Ok(BusSubscription { inner: sub })
    }

    /// Underlying client (for advanced uses / gRPC bridge).
    pub fn client(&self) -> &Client {
        &self.client
    }
}

/// Bounds the number of in-flight (un-acknowledged) publishes, applying explicit
/// client-side backpressure when a caller floods the bus. Each [`Bus::publish_with`]
/// call acquires one permit and releases it once the broker has accepted the
/// message; when all permits are held, further publishes wait rather than buffer
/// unbounded.
#[derive(Clone)]
pub struct Backpressure {
    sem: Arc<Semaphore>,
}

impl Backpressure {
    /// Create a limiter allowing `capacity` concurrent in-flight publishes.
    pub fn new(capacity: usize) -> Self {
        Self {
            sem: Arc::new(Semaphore::new(capacity.max(1))),
        }
    }

    /// Number of publishes allowed to be in flight at once.
    pub fn capacity(&self) -> usize {
        self.sem.available_permits()
    }

    /// Acquire a single publish permit, waiting if `capacity` are already held.
    pub async fn acquire(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, tokio::sync::AcquireError> {
        self.sem.clone().acquire_owned().await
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
            state: tpt_locus_core::agent::AgentState::Thinking,
            detail: None,
            traceparent: None,
        };
        let bytes = serde_json::to_vec(&m).unwrap();
        let back: BusMessage = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(m, back);
    }

    #[tokio::test]
    async fn backpressure_limits_in_flight_publishes() {
        let bp = Backpressure::new(2);
        assert_eq!(bp.capacity(), 2);

        let _p1 = bp.acquire().await.unwrap();
        assert_eq!(bp.capacity(), 1);
        let _p2 = bp.acquire().await.unwrap();
        assert_eq!(bp.capacity(), 0);

        // The third acquire must block until a permit is released.
        let bp2 = bp.clone();
        let waiter = tokio::spawn(async move { bp2.acquire().await.unwrap() });
        // Give the task a chance to poll; it should still be parked.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());

        drop(_p1);
        let permit = waiter.await.unwrap();
        assert_eq!(bp.capacity(), 0);
        drop(permit);
        assert_eq!(bp.capacity(), 1);
    }
}
