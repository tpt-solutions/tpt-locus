//! [`TaskKind::ProofBound`]: a DAG node whose completion is strictly gated
//! on a real checker result (see [`crate::verify::run_verification_loop`]),
//! never on an LLM's own self-assessment.

use serde::{Deserialize, Serialize};

/// What to do when a `ProofBound` task exhausts its retries without a
/// passing check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailurePolicy {
    /// Stop the DAG; do not attempt downstream tasks.
    Halt,
    /// Surface the failure for a human to review.
    NotifyHuman,
    /// Hand off to a higher-level "Architect" agent.
    EscalateToArchitect,
}

/// Configuration for a [`TaskKind::ProofBound`] node.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProofBoundConfig {
    pub prompt: String,
    pub initial_code: String,
    pub max_retries: u8,
    pub failure_policy: FailurePolicy,
}

/// Discriminates what kind of work a [`super::TaskNode`] represents.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum TaskKind {
    /// An ordinary task, dispatched to an agent with no compiler-in-the-loop
    /// verification.
    #[default]
    Plain,
    /// A task whose success is decided exclusively by
    /// [`crate::verify::run_verification_loop`] via
    /// [`crate::verify::execute_proof_bound_task`].
    ProofBound(ProofBoundConfig),
}
