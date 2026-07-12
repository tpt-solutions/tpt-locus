//! Dynamic replanning of a live execution DAG (spec.txt §2 Dynamic Replanning).
//!
//! A [`Replanner`] owns the policy for rewriting a [`Dag`] *while it is
//! executing*: why it may replan (triggers), how to mutate the graph without
//! destroying finished work, an audit trail of every change, and a guard
//! against oscillation (replanning forever on the same failing goal).
//!
//! Replans are applied all-or-nothing: the edit closure runs against a clone of
//! the DAG, the result is validated (still acyclic, no completed task removed),
//! and only then committed back to the live [`Dag`]. This guarantees the
//! "without losing already-completed work" requirement.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{Dag, TaskId, TaskStatus};
use crate::agent::AgentId;
use crate::persistence::audit::AuditSink;

/// Why a replan was requested. These mirror the three trigger conditions in
/// spec.txt §2: a task failure, new information posted to the blackboard, or
/// an explicit request from an agent/orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplanTrigger {
    /// An agent failed (or exhausted its retry budget for) a task.
    TaskFailed {
        task: TaskId,
        agent: AgentId,
        reason: String,
    },
    /// A task posted a new finding to the shared blackboard (Phase 5) that
    /// changes the plan (e.g. discovered a dependency, or that a step is moot).
    NewInformation { source: TaskId, finding: String },
    /// An agent or the orchestrator explicitly asked for a replan.
    ExplicitRequest {
        task: Option<TaskId>,
        reason: String,
    },
}

impl ReplanTrigger {
    /// Category of the trigger, for logging/metrics without cloning the payload.
    pub fn kind(&self) -> TriggerKind {
        match self {
            ReplanTrigger::TaskFailed { .. } => TriggerKind::TaskFailure,
            ReplanTrigger::NewInformation { .. } => TriggerKind::NewInformation,
            ReplanTrigger::ExplicitRequest { .. } => TriggerKind::ExplicitRequest,
        }
    }

    pub fn task_failed(task: TaskId, agent: AgentId, reason: impl Into<String>) -> Self {
        ReplanTrigger::TaskFailed {
            task,
            agent,
            reason: reason.into(),
        }
    }

    pub fn new_information(source: TaskId, finding: impl Into<String>) -> Self {
        ReplanTrigger::NewInformation {
            source,
            finding: finding.into(),
        }
    }

    pub fn explicit(reason: impl Into<String>) -> Self {
        ReplanTrigger::ExplicitRequest {
            task: None,
            reason: reason.into(),
        }
    }

    pub fn explicit_for(task: TaskId, reason: impl Into<String>) -> Self {
        ReplanTrigger::ExplicitRequest {
            task: Some(task),
            reason: reason.into(),
        }
    }
}

/// Coarse category of a [`ReplanTrigger`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerKind {
    TaskFailure,
    NewInformation,
    ExplicitRequest,
}

/// Bounds how many times a single goal may be replanned before we escalate to
/// failure instead of chasing our tail (spec.txt §2 "Loop/oscillation guard").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplanBudget {
    pub max_replans: u32,
}

impl Default for ReplanBudget {
    fn default() -> Self {
        // Generous enough for genuine recovery, tight enough to catch loops.
        Self { max_replans: 5 }
    }
}

/// One recorded replan decision, persisted via an [`AuditSink`] for observability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplanEvent {
    pub goal_id: String,
    /// Monotonic sequence number for this goal (1-based).
    pub seq: u32,
    /// Unix epoch milliseconds when the replan was committed.
    pub at_ms: u64,
    pub trigger: ReplanTrigger,
    pub dag_before_len: usize,
    pub dag_after_len: usize,
    /// Number of completed tasks that survived the replan (must equal the count
    /// before the edit for the replan to be accepted).
    pub completed_preserved: usize,
}

/// Errors produced while attempting a replan.
#[derive(Debug, Error)]
pub enum ReplanError {
    #[error("replan mutation rejected by the DAG: {0}")]
    Mutation(#[from] super::DagError),
    #[error("oscillation guard: budget of {budget} replans exhausted (used {used})")]
    OscillationGuard { budget: u32, used: u32 },
    #[error("replan would discard completed work ({before} before, {after} after)")]
    CompletedWorkLost { before: usize, after: usize },
    #[error("failed to record replan audit event: {0}")]
    Audit(#[from] anyhow::Error),
}

/// Stateful replan controller for one goal. The orchestrator creates one
/// [`Replanner`] per goal and calls [`Replanner::replan`] whenever a trigger
/// condition occurs.
pub struct Replanner {
    goal_id: String,
    budget: ReplanBudget,
    audit: Option<Arc<dyn AuditSink>>,
    count: u32,
}

impl Replanner {
    pub fn new(
        goal_id: impl Into<String>,
        budget: ReplanBudget,
        audit: Option<Arc<dyn AuditSink>>,
    ) -> Self {
        Self {
            goal_id: goal_id.into(),
            budget,
            audit,
            count: 0,
        }
    }

    /// How many replans have been committed for this goal so far.
    pub fn replan_count(&self) -> u32 {
        self.count
    }

    /// Attempt a replan.
    ///
    /// `edit` mutates a *clone* of the live DAG. The candidate is validated
    /// (acyclic, no completed task removed) and, if legal, committed back to
    /// `dag` and recorded to the audit sink. The oscillation guard is enforced
    /// first: once [`ReplanBudget::max_replans`] is reached, further calls fail
    /// without touching the DAG, forcing the orchestrator to escalate.
    pub async fn replan<F>(
        &mut self,
        dag: &mut Dag,
        trigger: ReplanTrigger,
        edit: F,
    ) -> Result<ReplanEvent, ReplanError>
    where
        F: FnOnce(&mut Dag) -> Result<(), super::DagError>,
    {
        if self.count >= self.budget.max_replans {
            return Err(ReplanError::OscillationGuard {
                budget: self.budget.max_replans,
                used: self.count,
            });
        }

        let before_len = dag.len();
        let completed_before = dag
            .tasks()
            .filter(|n| n.status == TaskStatus::Completed)
            .count();

        // All-or-nothing: validate a clone before committing.
        let mut candidate = dag.clone();
        edit(&mut candidate)?;
        // Re-validate acyclicity after the edit.
        candidate.topological_order()?;
        let completed_after = candidate
            .tasks()
            .filter(|n| n.status == TaskStatus::Completed)
            .count();
        if completed_after < completed_before {
            return Err(ReplanError::CompletedWorkLost {
                before: completed_before,
                after: completed_after,
            });
        }

        *dag = candidate;
        self.count += 1;

        let event = ReplanEvent {
            goal_id: self.goal_id.clone(),
            seq: self.count,
            at_ms: now_ms(),
            trigger,
            dag_before_len: before_len,
            dag_after_len: dag.len(),
            completed_preserved: completed_after,
        };

        if let Some(sink) = &self.audit {
            sink.record_replan(event.clone()).await?;
        }
        Ok(event)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentId;
    use crate::dag::decompose::{HeuristicPlanner, Planner};
    use crate::persistence::audit::MemoryAuditSink;

    #[test]
    fn trigger_kinds_classify() {
        let t = ReplanTrigger::task_failed(TaskId::new(), AgentId::new(), "boom");
        assert_eq!(t.kind(), TriggerKind::TaskFailure);
        let t = ReplanTrigger::new_information(TaskId::new(), "found it");
        assert_eq!(t.kind(), TriggerKind::NewInformation);
        let t = ReplanTrigger::explicit("user asked");
        assert_eq!(t.kind(), TriggerKind::ExplicitRequest);
    }

    #[tokio::test]
    async fn replan_inserts_task_and_audits() {
        let mut dag = HeuristicPlanner::default()
            .decompose("A. B.")
            .await
            .unwrap();

        let sink = Arc::new(MemoryAuditSink::new());
        let mut planner = Replanner::new("goal-1", ReplanBudget::default(), Some(sink.clone()));

        let ev = planner
            .replan(&mut dag, ReplanTrigger::explicit("add a step"), |d| {
                d.add_task_with_deps("new step", "code_exec", &[])?;
                Ok(())
            })
            .await
            .unwrap();

        assert_eq!(dag.len(), 3);
        assert_eq!(ev.dag_after_len, 3);
        assert_eq!(ev.seq, 1);
        assert_eq!(sink.replans_for("goal-1").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn replan_preserves_completed_work() {
        let mut dag = HeuristicPlanner::default()
            .decompose("A. B.")
            .await
            .unwrap();
        let done = dag.tasks().next().unwrap().id;
        dag.set_status(done, TaskStatus::Completed);

        let mut planner = Replanner::new("g", ReplanBudget::default(), None);

        let err = planner
            .replan(&mut dag, ReplanTrigger::explicit("drop it"), |d| {
                d.remove_task(done)?;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ReplanError::Mutation(_)));
        assert_eq!(dag.len(), 2);
        assert_eq!(dag.node(done).unwrap().status, TaskStatus::Completed);
    }

    #[tokio::test]
    async fn oscillation_guard_blocks_excess_replans() {
        let mut dag = HeuristicPlanner::default().decompose("A.").await.unwrap();
        let mut planner = Replanner::new("g", ReplanBudget { max_replans: 2 }, None);

        for _ in 0..2 {
            planner
                .replan(&mut dag, ReplanTrigger::explicit("x"), |d| {
                    d.add_task_with_deps("more", "code_exec", &[])?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        assert_eq!(planner.replan_count(), 2);

        let err = planner
            .replan(&mut dag, ReplanTrigger::explicit("y"), |d| {
                d.add_task_with_deps("yet more", "code_exec", &[])?;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            ReplanError::OscillationGuard { budget: 2, used: 2 }
        ));
        assert_eq!(dag.len(), 3);
    }

    #[tokio::test]
    async fn replan_rejects_cyclic_edits() {
        let mut dag = HeuristicPlanner::default()
            .decompose("A. B.")
            .await
            .unwrap();
        let ids: Vec<TaskId> = dag.tasks().map(|n| n.id).collect();
        let mut planner = Replanner::new("g", ReplanBudget::default(), None);

        let err = planner
            .replan(&mut dag, ReplanTrigger::explicit("cycle"), |d| {
                // Independently A and B; make each depend on the other -> cycle.
                d.add_dependency(ids[0], ids[1])?;
                d.add_dependency(ids[1], ids[0])?;
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ReplanError::Mutation(_)));
    }

    #[test]
    fn budget_default_is_nonzero() {
        assert!(ReplanBudget::default().max_replans > 0);
    }
}
