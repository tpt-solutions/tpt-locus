//! Integration test: a goal executes, then a replan rewrites the live DAG
//! mid-flight without losing completed work, and the scheduler re-plans against
//! the mutated graph. Pure in-process (no NATS broker required).

use std::collections::HashSet;
use std::sync::Arc;

use tpt_locus_core::agent::{AgentId, AgentInfo, AgentRegistry, AgentState, RetryPolicy};
use tpt_locus_core::dag::decompose::{HeuristicPlanner, Planner};
use tpt_locus_core::dag::replan::{ReplanBudget, ReplanTrigger, Replanner};
use tpt_locus_core::dag::{Scheduler, TaskStatus};
use tpt_locus_core::persistence::audit::{AuditSink, MemoryAuditSink};

#[tokio::test]
async fn goal_runs_then_replan_inserts_step_without_losing_work() {
    // 1. Decompose + schedule a two-step goal.
    let dag = HeuristicPlanner::new("web_search")
        .decompose("Research the topic. Implement the solution.")
        .await
        .unwrap();
    assert_eq!(dag.len(), 2);

    let mut reg = AgentRegistry::new();
    let _agent: AgentId = reg.register(AgentInfo {
        name: "generalist".into(),
        capabilities: HashSet::from(["web_search".into()]),
        retry_policy: RetryPolicy::default(),
    });

    let mut scheduler = Scheduler::new(dag);
    let waves = scheduler.plan(&reg).unwrap();
    assert_eq!(waves.len(), 1); // both steps runnable in parallel

    // 2. Simulate successful completion of both initial tasks.
    for (task, _) in &waves[0].assignments {
        scheduler.dag_mut().set_status(*task, TaskStatus::Completed);
    }
    let completed_before = scheduler
        .dag()
        .tasks()
        .filter(|n| n.status == TaskStatus::Completed)
        .count();
    assert_eq!(completed_before, 2);

    // 3. A new finding arrives: we must add a "review" step. Replan,
    //    verifying completed work survives and the audit trail records it.
    let sink = Arc::new(MemoryAuditSink::new());
    let mut planner = Replanner::new("goal-x", ReplanBudget::default(), Some(sink.clone()));

    let last = scheduler.dag().tasks().last().unwrap().id;
    planner
        .replan(
            scheduler.dag_mut(),
            ReplanTrigger::new_information(last, "needs a review pass"),
            |d| {
                d.add_task_with_deps("Review the solution", "web_search", &[last])?;
                Ok(())
            },
        )
        .await
        .unwrap();

    assert_eq!(scheduler.dag().len(), 3);
    let completed_after = scheduler
        .dag()
        .tasks()
        .filter(|n| n.status == TaskStatus::Completed)
        .count();
    assert_eq!(completed_after, 2, "completed work must be preserved");

    // 4. The scheduler must be able to re-plan the mutated DAG.
    let new_waves = scheduler.plan(&reg).unwrap();
    let total_assigned: usize = new_waves.iter().map(|w| w.assignments.len()).sum();
    assert_eq!(total_assigned, 1, "only the new review task is left to run");

    assert_eq!(sink.replans_for("goal-x").await.unwrap().len(), 1);
}

#[tokio::test]
async fn replan_cannot_delete_completed_work() {
    let mut dag = HeuristicPlanner::new("web_search")
        .decompose("First. Second.")
        .await
        .unwrap();
    let done = dag.tasks().next().unwrap().id;
    dag.set_status(done, TaskStatus::Completed);

    let mut reg = AgentRegistry::new();
    reg.register(AgentInfo {
        name: "a".into(),
        capabilities: HashSet::from(["web_search".into()]),
        retry_policy: RetryPolicy::default(),
    });
    let mut scheduler = Scheduler::new(dag);

    let mut planner = Replanner::new("g", ReplanBudget::default(), None);
    let err = planner
        .replan(
            scheduler.dag_mut(),
            ReplanTrigger::explicit("drop done"),
            |d| {
                d.remove_task(done)?;
                Ok(())
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        tpt_locus_core::dag::replan::ReplanError::Mutation(_)
    ));
    // The DAG is unchanged.
    assert_eq!(scheduler.dag().len(), 2);
    assert_eq!(
        scheduler.dag().node(done).unwrap().status,
        TaskStatus::Completed
    );
    // The agent registry is independent and still usable.
    assert!(!reg.find_available("web_search").is_empty());
    assert_eq!(AgentState::Idle.name(), "idle");
}
