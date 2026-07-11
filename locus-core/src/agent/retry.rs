//! Failure / retry policy for agent tasks.
//!
//! Implements bounded exponential backoff with a dead-letter escape hatch so a
//! misbehaving task cannot loop forever (spec.txt §2 Stateful Agent Lifecycles
//! + §4 failure-mode handling).

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Policy controlling how many times and how slowly a failed agent is retried.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct RetryPolicy {
    /// Maximum number of retry attempts before the task is dead-lettered.
    pub max_attempts: u32,
    /// Backoff applied to the first retry.
    pub base_delay: Duration,
    /// Multiplier applied to the delay after each failed attempt.
    pub multiplier: f64,
    /// Upper bound on a single retry delay.
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            base_delay: Duration::from_millis(100),
            multiplier: 2.0,
            max_delay: Duration::from_secs(30),
        }
    }
}

/// Outcome of consulting the retry policy after a failure.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// Retry is permitted; caller should wait this long before restarting.
    RetryAfter(Duration),
    /// No attempts remain; the task must be moved to a dead-letter state.
    DeadLetter,
}

impl RetryPolicy {
    /// Decide what to do after `attempt` failures (1-indexed).
    pub fn decide(&self, attempt: u32) -> RetryDecision {
        if attempt >= self.max_attempts {
            return RetryDecision::DeadLetter;
        }
        let exp = self.base_delay.as_secs_f64() * self.multiplier.powi((attempt as i32).max(0));
        let delay = Duration::from_secs_f64(exp.min(self.max_delay.as_secs_f64()));
        RetryDecision::RetryAfter(delay)
    }

    /// Total number of attempts this policy allows (initial + retries).
    pub const fn total_allowed(&self) -> u32 {
        self.max_attempts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_until_budget_exhausted() {
        let policy = RetryPolicy::default();
        assert_eq!(
            policy.decide(0),
            RetryDecision::RetryAfter(policy.base_delay)
        );
        // attempt 4 still retries, attempt 5 (== max_attempts) is dead-lettered.
        assert!(matches!(policy.decide(4), RetryDecision::RetryAfter(_)));
        assert_eq!(policy.decide(5), RetryDecision::DeadLetter);
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        let policy = RetryPolicy {
            max_attempts: 10,
            base_delay: Duration::from_millis(100),
            multiplier: 2.0,
            max_delay: Duration::from_secs(1),
        };
        let d1 = policy.decide(0);
        let d2 = policy.decide(1);
        let d_cap = policy.decide(9);
        if let (
            RetryDecision::RetryAfter(a),
            RetryDecision::RetryAfter(b),
            RetryDecision::RetryAfter(c),
        ) = (d1, d2, d_cap)
        {
            assert!(b > a, "backoff should grow");
            assert_eq!(c, Duration::from_secs(1), "backoff should be capped");
        } else {
            panic!("expected RetryAfter decisions");
        }
    }
}
