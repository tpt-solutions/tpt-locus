//! TPT Locus core error types.

use thiserror::Error;

/// Errors produced by the Locus core engine.
#[derive(Debug, Error)]
pub enum LocusError {
    #[error("illegal state transition: {from} -> {to}")]
    IllegalTransition {
        from: &'static str,
        to: &'static str,
    },

    #[error("agent '{0}' is not registered")]
    UnknownAgent(String),

    #[error("agent '{0}' already registered")]
    AgentAlreadyRegistered(String),

    #[error("retry budget exhausted after {0} attempts")]
    RetryBudgetExhausted(u32),

    #[error("capability '{0}' is not advertised by this agent")]
    CapabilityNotAdvertised(String),

    #[error("persistence backend error: {0}")]
    Persistence(String),

    #[error("serialization error: {0}")]
    Serialization(String),
}
