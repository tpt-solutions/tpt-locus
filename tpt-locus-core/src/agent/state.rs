//! Stateful agent lifecycle finite state machine.
//!
//! Implements the lifecycle described in spec.txt §2 Stateful Agent Lifecycles:
//!
//! ```text
//!                ┌─────────┐
//!                │  Idle   │
//!                └────┬────┘
//!           start     │
//!                ┌────▼────┐
//!        ┌──────►Thinking │◄───────┐
//!        │       └──┬──┬──┘        │
//!        │  tool    │  │ completed │
//!        │  result  │  │           │
//!   ┌────▼────┐     │  └────►┌─────▼─────┐
//!   │         │ completed    │ Completed │
//!   │ToolUsing│─────┘        │ Completed │
//!   └────┬────┘              └───────────┘
//!        │ blocked           ▲
//!   ┌────▼────┐    unblock   │
//!   │ Blocked │──────────────┘
//!   └────┬────┘
//!        │ give up
//!   ┌────▼────┐
//!   │ Failed  │───── reset ───► Idle
//!   └─────────┘
//! ```
//!
//! `Failed` may transition back to `Idle` to support retry/reset (see
//! [`crate::agent::retry`] for the retry policy that drives this).

use serde::{Deserialize, Serialize};

/// The lifecycle state of a single agent instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    /// Registered and available but not yet assigned work.
    Idle,
    /// Actively reasoning about a task.
    Thinking,
    /// Executing a tool/action on behalf of the task.
    ToolUsing,
    /// Waiting on a resource, another agent, or external input before it can progress.
    Blocked,
    /// Task finished successfully.
    Completed,
    /// Task terminated unsuccessfully.
    Failed,
}

impl AgentState {
    /// Human-readable name used in error messages and telemetry.
    pub const fn name(self) -> &'static str {
        match self {
            AgentState::Idle => "idle",
            AgentState::Thinking => "thinking",
            AgentState::ToolUsing => "tool_using",
            AgentState::Blocked => "blocked",
            AgentState::Completed => "completed",
            AgentState::Failed => "failed",
        }
    }

    /// Returns `true` when the agent is in a terminal state.
    pub const fn is_terminal(self) -> bool {
        matches!(self, AgentState::Completed | AgentState::Failed)
    }

    /// Returns `true` when the agent is available for new work.
    pub const fn is_available(self) -> bool {
        matches!(self, AgentState::Idle)
    }

    /// The set of states that may legally follow `self`.
    pub const fn allowed_next(self) -> &'static [AgentState] {
        use AgentState::*;
        match self {
            Idle => &[Thinking, Failed],
            Thinking => &[ToolUsing, Blocked, Completed, Failed],
            ToolUsing => &[Thinking, Blocked, Completed, Failed],
            Blocked => &[Thinking, Completed, Failed],
            Completed => &[Idle],
            Failed => &[Idle],
        }
    }
}

/// Validate a transition without mutating any state.
pub fn can_transition(from: AgentState, to: AgentState) -> bool {
    from.allowed_next().contains(&to)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_only_starts_or_fails() {
        assert!(can_transition(AgentState::Idle, AgentState::Thinking));
        assert!(can_transition(AgentState::Idle, AgentState::Failed));
        assert!(!can_transition(AgentState::Idle, AgentState::ToolUsing));
        assert!(!can_transition(AgentState::Idle, AgentState::Blocked));
        assert!(!can_transition(AgentState::Idle, AgentState::Completed));
    }

    #[test]
    fn thinking_can_advance_or_finish() {
        assert!(can_transition(AgentState::Thinking, AgentState::ToolUsing));
        assert!(can_transition(AgentState::Thinking, AgentState::Blocked));
        assert!(can_transition(AgentState::Thinking, AgentState::Completed));
        assert!(can_transition(AgentState::Thinking, AgentState::Failed));
        assert!(!can_transition(AgentState::Thinking, AgentState::Idle));
    }

    #[test]
    fn tool_using_returns_to_thinking_or_ends() {
        assert!(can_transition(AgentState::ToolUsing, AgentState::Thinking));
        assert!(can_transition(AgentState::ToolUsing, AgentState::Blocked));
        assert!(can_transition(AgentState::ToolUsing, AgentState::Failed));
        assert!(can_transition(AgentState::ToolUsing, AgentState::Completed));
    }

    #[test]
    fn blocked_unblocks_or_gives_up() {
        assert!(can_transition(AgentState::Blocked, AgentState::Thinking));
        assert!(can_transition(AgentState::Blocked, AgentState::Completed));
        assert!(can_transition(AgentState::Blocked, AgentState::Failed));
        assert!(!can_transition(AgentState::Blocked, AgentState::Idle));
    }

    #[test]
    fn terminal_states_recycle_to_idle() {
        assert!(can_transition(AgentState::Completed, AgentState::Idle));
        assert!(can_transition(AgentState::Failed, AgentState::Idle));
        assert!(AgentState::Completed.is_terminal());
        assert!(AgentState::Failed.is_terminal());
        assert!(AgentState::Idle.is_available());
    }
}
