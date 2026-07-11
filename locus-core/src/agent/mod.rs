//! Agent lifecycle: state machine, registry, and retry policy.

pub mod registry;
pub mod retry;
pub mod state;

pub use registry::{AgentId, AgentInfo, AgentRecord, AgentRegistry};
pub use retry::{RetryDecision, RetryPolicy};
pub use state::{can_transition, AgentState};
