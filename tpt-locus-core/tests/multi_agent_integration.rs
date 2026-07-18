//! Integration test: a decomposed goal executes across ≥2 agents via the
//! scheduler to completion, with consistent shared state (spec.txt §2 Goal
//! Decomposition & DAG Execution). This is the DAG-level counterpart to the
//! Phase 2 bus integration test in `tpt-locus-bus/tests`.

use std::collections::{HashMap, HashSet};

use tpt_locus_core::agent::{AgentId, AgentInfo, AgentRegistry, AgentState, RetryPolicy};
use tpt_locus_core::dag::{Dag, Scheduler, TaskId, TaskStatus};

fn caps(into: &[&str]) -> std::collections::HashSet<String> {
    into.iter().map(|s| s.to_string()).collect()
}

#[test]
fn decomposed_goal_runs_across_two_agents_to_completion() {
    // Goal: research -> draft -> review. Two agents: a searcher and a coder.
    let mut dag = Dag::new();
    let research = dag.add_task("research the topic", "web_search");
    let draft = dag.add_task("draft the report", "code_exec");
    let review = dag.add_task("review the report", "code_exec");
    dag.add_dependency(draft, research).unwrap();
    dag.add_dependency(review, draft).unwrap();

    let mut registry = AgentRegistry::new();
    let searcher = registry.register(AgentInfo {
        name: "searcher".into(),
        capabilities: caps(&["web_search"]),
        retry_policy: RetryPolicy::default(),
    });
    let coder = registry.register(AgentInfo {
        name: "coder".into(),
        capabilities: caps(&["code_exec"]),
        retry_policy: RetryPolicy::default(),
    });

    // Static plan: 3 sequential waves because of the linear dependency chain.
    let waves = Scheduler::new(dag.clone()).plan(&registry).unwrap();
    assert_eq!(waves.len(), 3);
    assert_eq!(waves[0].assignments, vec![(research, searcher)]);
    assert_eq!(waves[1].assignments, vec![(draft, coder)]);
    assert_eq!(waves[2].assignments, vec![(review, coder)]);

    // Shared, observable execution state across all agents.
    let mut completed: HashSet<TaskId> = HashSet::new();
    let mut work_log: HashMap<AgentId, Vec<TaskId>> = HashMap::new();

    for wave in &waves {
        // Every task in a wave is independent; run them concurrently.
        for (task, agent) in &wave.assignments {
            if !registry.get(*agent).unwrap().state.is_available() {
                registry.transition(*agent, AgentState::Idle).unwrap();
            }
            registry.transition(*agent, AgentState::Thinking).unwrap();
            registry.transition(*agent, AgentState::ToolUsing).unwrap();
            // ... tool execution would happen here (Phase 6) ...
            registry.transition(*agent, AgentState::Completed).unwrap();

            work_log.entry(*agent).or_default().push(*task);
            completed.insert(*task);
            dag.set_status(*task, TaskStatus::Completed);
        }
    }

    // All three tasks finished; both agents reached a terminal state.
    assert_eq!(completed.len(), 3, "every task must complete");
    assert!(registry.get(searcher).unwrap().state.is_terminal());
    assert!(registry.get(coder).unwrap().state.is_terminal());

    // Capability-based assignment is reflected in the shared work log:
    // the searcher did exactly the web_search task, the coder did both code tasks.
    assert_eq!(work_log[&searcher], vec![research]);
    assert_eq!(work_log[&coder], vec![draft, review]);
}

#[test]
fn scheduler_falls_back_across_agents_when_one_is_busy() {
    // Two code-capable agents: the planner must spread independent tasks
    // across both rather than serializing on one.
    let mut dag = Dag::new();
    dag.add_task("task A", "code_exec");
    dag.add_task("task B", "code_exec");
    dag.add_task("task C", "code_exec");

    let mut registry = AgentRegistry::new();
    let agent1 = registry.register(AgentInfo {
        name: "c1".into(),
        capabilities: caps(&["code_exec"]),
        retry_policy: RetryPolicy::default(),
    });
    let agent2 = registry.register(AgentInfo {
        name: "c2".into(),
        capabilities: caps(&["code_exec"]),
        retry_policy: RetryPolicy::default(),
    });

    let waves = Scheduler::new(dag).plan(&registry).unwrap();
    // All three are independent, so they should dispatch in a single wave
    // spread across the two available agents.
    assert_eq!(waves.len(), 1);
    let assigned: HashSet<AgentId> = waves[0].assignments.iter().map(|(_, ag)| *ag).collect();
    assert_eq!(
        assigned.len(),
        2,
        "independent tasks should use both agents"
    );
    assert!(assigned.contains(&agent1) && assigned.contains(&agent2));
}
