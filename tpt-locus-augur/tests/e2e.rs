//! Locus-only end-to-end test for the Augur integration (Phase 11).
//!
//! This exercises the *Locus* side of the contract without requiring a running
//! TPT Augur instance (Augur itself has no code yet — see TODO.md Phase 11).
//! The live `AugurBackend` (feature `augur`) and its cross-repo E2E test remain
//! blocked until `tpt-augur` reaches a working prototype. Here we use the
//! always-available [`HeuristicBackend`] so the decision policy, ranking, and
//! fold-back into the blackboard/DAG are fully verified in-tree.

use std::collections::HashSet;
use tpt_locus_augur::{DecisionPolicy, FallbackMode, StrategyScorer};
use tpt_locus_core::agent::{AgentId, AgentInfo, AgentRegistry, RetryPolicy};
use tpt_locus_core::blackboard::{Blackboard, Finding, MemoryBlackboard, ReadFilter};
use tpt_locus_core::dag::Dag;

#[tokio::test]
async fn end_to_end_strategy_selection_and_foldback() {
    // A goal that needs two capabilities executed in sequence.
    let mut reg = AgentRegistry::new();
    let researcher = reg.register(AgentInfo {
        name: "researcher".into(),
        capabilities: HashSet::from(["web_search".into()]),
        retry_policy: RetryPolicy::default(),
    });
    let coder = reg.register(AgentInfo {
        name: "coder".into(),
        capabilities: HashSet::from(["code_exec".into()]),
        retry_policy: RetryPolicy::default(),
    });

    let mut dag = Dag::new();
    let research = dag.add_task("research the API", "web_search");
    let implement = dag.add_task("implement the client", "code_exec");
    dag.add_dependency(implement, research).unwrap();

    let scorer = StrategyScorer::heuristic(DecisionPolicy::default());

    // Rank candidates for each task and fold the chosen decision into the
    // shared blackboard as an observable `strategy_choice` finding — this is
    // how the post-Augur decision re-enters the agent context for Phase 5.
    let bb = MemoryBlackboard::new();
    let mut chosen: Vec<(tpt_locus_core::dag::TaskId, AgentId)> = Vec::new();

    for task in [research, implement] {
        let node = dag.node(task).unwrap().clone();
        let (agent, ranked) = scorer.select(&node, &reg, 0.3).unwrap();
        let agent = agent.expect("a capable agent must be selected");
        assert!(!ranked.is_empty());
        // Probabilities must be a valid posterior in [0, 1] and descending.
        for w in ranked.windows(2) {
            assert!(w[0].probability >= w[1].probability);
            assert!((0.0..=1.0).contains(&w[0].probability));
        }
        let top = &ranked[0];
        let finding = Finding::new(
            agent,
            "strategy_choice",
            format!(
                "task '{}' -> agent {} (p={:.3})",
                node.goal, agent, top.probability
            ),
        );
        bb.post(finding).await.unwrap();
        chosen.push((task, agent));
    }

    // Both tasks were assigned, to distinct capable agents.
    assert_eq!(chosen.len(), 2);
    assert_eq!(chosen[0].1, researcher);
    assert_eq!(chosen[1].1, coder);

    // The fold-back findings are observable on the blackboard.
    let filter = ReadFilter {
        kinds: Some(HashSet::from(["strategy_choice".to_string()])),
        ..Default::default()
    };
    let findings = bb.read(AgentId::new(), &filter).await.unwrap();
    assert_eq!(findings.len(), 2);
}

#[tokio::test]
async fn decision_policy_rejects_below_threshold() {
    // High threshold + Reject => no agent chosen, surfaced as an error.
    let policy = DecisionPolicy {
        threshold: 0.999,
        on_below_threshold: FallbackMode::Reject,
        on_error: FallbackMode::Heuristic,
    };
    let scorer = StrategyScorer::heuristic(policy);
    let mut reg = AgentRegistry::new();
    reg.register(AgentInfo {
        name: "a".into(),
        capabilities: HashSet::from(["cap".into()]),
        retry_policy: RetryPolicy::default(),
    });
    let mut dag = Dag::new();
    let t = dag.add_task("do", "cap");
    let node = dag.node(t).unwrap().clone();
    // Reject mode surfaces the below-threshold decision as an error rather than
    // silently picking an agent.
    let result = scorer.select(&node, &reg, 0.0);
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(format!("{err}").contains("below threshold"));
}
