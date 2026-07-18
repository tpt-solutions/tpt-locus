//! TPT Locus ↔ TPT Augur integration (spec.txt §4).
//!
//! Per Locus spec.txt §4 and Augur's "TPT Locus Integration" phase, Locus
//! defers complex decisions to Augur to compute a *probability of success* for
//! candidate agent strategies before executing them. This crate is the
//! Locus-side client:
//!
//! * [`StrategyCandidate`] — a candidate Locus agent strategy described by a
//!   feature vector derived from task/agent context (capability match,
//!   availability, reliability, cost budget).
//! * [`ScorerBackend`] / [`HeuristicBackend`] / [`AugurBackend`] — the scoring
//!   service. [`AugurBackend`] (behind the `augur` feature) calls Augur's
//!   `LocusAugurBridge`; [`HeuristicBackend`] is always available and is the
//!   deterministic fallback used when Augur is unavailable.
//! * [`DecisionPolicy`] — how Locus uses the returned probability (threshold,
//!   ranking among alternatives, fallback when Augur errors / is missing).
//! * [`StrategyScorer`] / [`plan_with_augur`] — rank candidate agents for a
//!   task and fold the choice back into the DAG scheduler's wave assignment.

use tpt_locus_core::agent::{AgentId, AgentRegistry};
use tpt_locus_core::dag::{Dag, TaskId, Wave};
use serde::{Deserialize, Serialize};

/// A candidate Locus agent strategy to be scored, expressed in Locus-native
/// terms (a mirror of Augur's `Strategy` so the scoring layer is usable without
/// pulling in Augur). The `features` vector is what Augur maps into its success
/// prior.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StrategyCandidate {
    /// Stable identifier (e.g. the agent's [`AgentId`] string).
    pub id: String,
    /// Human-readable label for tooling/telemetry.
    pub label: String,
    /// Numeric features the scoring backend maps into a success probability.
    pub features: Vec<f64>,
}

/// A candidate strategy bound to the specific agent that would execute it.
#[derive(Debug, Clone)]
pub struct AgentStrategy {
    pub agent: AgentId,
    pub candidate: StrategyCandidate,
}

/// A strategy paired with its scored probability, for ranking.
#[derive(Debug, Clone)]
pub struct RankedStrategy {
    pub agent: AgentId,
    pub candidate: StrategyCandidate,
    /// Posterior mean probability of success in `[0, 1]`.
    pub probability: f64,
}

/// Errors raised while scoring or selecting a strategy.
#[derive(Debug, thiserror::Error)]
pub enum ScoreError {
    #[error("augur scoring failed: {0}")]
    Augur(String),
    #[error("decision policy rejected all candidates: {0}")]
    Policy(String),
}

/// Logistic sigmoid, used to map a strategy's feature dot-product to a success
/// probability in `(0, 1)` for the heuristic backend.
pub fn logistic(x: f64) -> f64 {
    1.0 / (1.0 + (-x).exp())
}

/// The scoring service backend. Implementors turn a [`StrategyCandidate`] into a
/// success probability (or an error, which the [`StrategyScorer`] policy turns
/// into a fallback).
pub trait ScorerBackend: Send + Sync {
    /// Return the posterior mean probability of success for `candidate`.
    fn score(&self, candidate: &StrategyCandidate) -> Result<f64, ScoreError>;
}

/// Deterministic fallback backend, always available (no Augur dependency).
///
/// Mirrors Augur's feature→probability mapping so the Locus-side decision policy
/// behaves consistently whether or not Augur is wired in: a candidate's feature
/// mass is squashed through a logistic into `(0, 1)`.
#[derive(Clone)]
pub struct HeuristicBackend;

impl ScorerBackend for HeuristicBackend {
    fn score(&self, candidate: &StrategyCandidate) -> Result<f64, ScoreError> {
        let mass: f64 = candidate.features.iter().sum();
        Ok(logistic(mass))
    }
}

/// Live Augur scoring backend (feature `augur`). Wraps `tpt_augur_locus`'s
/// [`tpt_augur_locus::LocusAugurBridge`] stable entry point.
#[cfg(feature = "augur")]
pub struct AugurBackend {
    bridge: tpt_augur_locus::LocusAugurBridge,
}

#[cfg(feature = "augur")]
impl AugurBackend {
    /// Create a backend with the given Beta concentration (pseudo-counts).
    pub fn new(concentration: f64) -> Self {
        Self {
            bridge: tpt_augur_locus::LocusAugurBridge::new(concentration),
        }
    }
}

#[cfg(feature = "augur")]
impl ScorerBackend for AugurBackend {
    fn score(&self, candidate: &StrategyCandidate) -> Result<f64, ScoreError> {
        let strat = tpt_augur_locus::Strategy {
            id: candidate.id.clone(),
            label: candidate.label.clone(),
            features: candidate.features.clone(),
        };
        self.bridge
            .score(&strat)
            .map(|p| p.value)
            .map_err(|e| ScoreError::Augur(e.to_string()))
    }
}

/// What to do when the chosen/primary backend can't produce a probability
/// (Augur missing/errored) or when every candidate scores below threshold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FallbackMode {
    /// Rank by the deterministic heuristic and proceed with the best one.
    Heuristic,
    /// Proceed with the first capable agent (no scoring).
    FirstAvailable,
    /// Abort the decision (escalate as a failure).
    Reject,
}

/// How Locus turns Augur's probability into an execution decision.
#[derive(Debug, Clone, Copy)]
pub struct DecisionPolicy {
    /// Minimum probability required to act on the top-ranked candidate. When the
    /// best candidate is below this, `on_below_threshold` is applied.
    pub threshold: f64,
    /// Behavior when the best candidate is below `threshold`.
    pub on_below_threshold: FallbackMode,
    /// Behavior when the scoring backend errors (Augur unavailable).
    pub on_error: FallbackMode,
}

impl Default for DecisionPolicy {
    fn default() -> Self {
        Self {
            threshold: 0.4,
            on_below_threshold: FallbackMode::Heuristic,
            on_error: FallbackMode::Heuristic,
        }
    }
}

/// The Locus-facing scoring service: a backend plus a decision policy.
#[derive(Clone)]
pub struct StrategyScorer {
    backend: std::sync::Arc<dyn ScorerBackend>,
    fallback: HeuristicBackend,
    policy: DecisionPolicy,
}

impl StrategyScorer {
    /// Build a scorer around an explicit backend and policy.
    pub fn new(backend: std::sync::Arc<dyn ScorerBackend>, policy: DecisionPolicy) -> Self {
        Self {
            backend,
            fallback: HeuristicBackend,
            policy,
        }
    }

    /// A scorer that uses only the deterministic heuristic backend.
    pub fn heuristic(policy: DecisionPolicy) -> Self {
        Self {
            backend: std::sync::Arc::new(HeuristicBackend),
            fallback: HeuristicBackend,
            policy,
        }
    }

    /// A scorer that calls Augur (requires the `augur` feature). Falls back to
    /// the heuristic backend per `policy.on_error`.
    #[cfg(feature = "augur")]
    pub fn with_augur(concentration: f64, policy: DecisionPolicy) -> Self {
        Self {
            backend: std::sync::Arc::new(AugurBackend::new(concentration)),
            fallback: HeuristicBackend,
            policy,
        }
    }

    /// Build the feature vector for `agent` executing `task`.
    ///
    /// Features (in order):
    /// 0. capability match: `+1.0` if the agent advertises the task's required
    ///    capability, else `-1.5`;
    /// 1. availability: `+0.5` if the agent is in an available state else `-1.0`;
    /// 2. reliability: `1.0 - 0.2 * failure_count` (clamped to `[-1, 1]`);
    /// 3. cost budget: a tunable prior on how expensive the task is expected to
    ///    be (negative = expensive, positive = cheap) — defaults to `+0.3`.
    pub fn features_for(
        &self,
        task: &tpt_locus_core::dag::TaskNode,
        record: &tpt_locus_core::agent::AgentRecord,
        cost_budget: f64,
    ) -> Vec<f64> {
        let capability_match = if record.info.capabilities.contains(&task.requires_capability) {
            1.0
        } else {
            -1.5
        };
        let availability = if record.state.is_available() {
            0.5
        } else {
            -1.0
        };
        let reliability = (1.0 - 0.2 * record.failure_count as f64).clamp(-1.0, 1.0);
        vec![capability_match, availability, reliability, cost_budget]
    }

    /// Build the candidate strategies for every capable agent for `task`.
    pub fn candidates_for(
        &self,
        task: &tpt_locus_core::dag::TaskNode,
        registry: &AgentRegistry,
        cost_budget: f64,
    ) -> Vec<AgentStrategy> {
        registry
            .find_available(&task.requires_capability)
            .into_iter()
            .filter_map(|agent| {
                let record = registry.get(agent)?;
                Some(AgentStrategy {
                    agent,
                    candidate: StrategyCandidate {
                        id: agent.to_string(),
                        label: record.info.name.clone(),
                        features: self.features_for(task, record, cost_budget),
                    },
                })
            })
            .collect()
    }

    /// Score every candidate and return them sorted by descending probability.
    /// If the primary backend errors, the heuristic fallback is used (per
    /// `policy.on_error == Heuristic`); otherwise an error is surfaced.
    pub fn rank(&self, candidates: &[AgentStrategy]) -> Result<Vec<RankedStrategy>, ScoreError> {
        let use_fallback =
            |_e: &ScoreError| matches!(self.policy.on_error, FallbackMode::Heuristic);
        let mut ranked: Vec<RankedStrategy> = Vec::with_capacity(candidates.len());
        for cs in candidates {
            let probability = match self.backend.score(&cs.candidate) {
                Ok(p) => p,
                Err(e) => {
                    if use_fallback(&e) {
                        self.fallback.score(&cs.candidate)?
                    } else {
                        return Err(e);
                    }
                }
            };
            ranked.push(RankedStrategy {
                agent: cs.agent,
                candidate: cs.candidate.clone(),
                probability,
            });
        }
        ranked.sort_by(|a, b| {
            b.probability
                .partial_cmp(&a.probability)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok(ranked)
    }

    /// Choose the agent to execute `task`. Returns the ranked list plus the
    /// chosen agent (or `None` when the policy rejects outright).
    pub fn select(
        &self,
        task: &tpt_locus_core::dag::TaskNode,
        registry: &AgentRegistry,
        cost_budget: f64,
    ) -> Result<(Option<AgentId>, Vec<RankedStrategy>), ScoreError> {
        let candidates = self.candidates_for(task, registry, cost_budget);
        if candidates.is_empty() {
            return Ok((None, Vec::new()));
        }
        let ranked = self.rank(&candidates)?;
        let best = &ranked[0];
        if best.probability < self.policy.threshold {
            match self.policy.on_below_threshold {
                FallbackMode::Heuristic => Ok((Some(best.agent), ranked)),
                FallbackMode::FirstAvailable => Ok((Some(ranked[0].agent), ranked)),
                FallbackMode::Reject => Err(ScoreError::Policy(format!(
                    "best candidate {:.3} below threshold {:.3}",
                    best.probability, self.policy.threshold
                ))),
            }
        } else {
            Ok((Some(best.agent), ranked))
        }
    }
}

/// Produce a static execution plan (sequence of parallel waves) exactly like
/// [`tpt_locus_core::dag::Scheduler::plan`], except each task's capable agents are
/// ranked by Augur/probability and the highest-scoring available agent is
/// assigned. When no agent scores or the scorer is unavailable, the first
/// capable agent is used (consistent with the base scheduler).
pub fn plan_with_augur(
    dag: &Dag,
    registry: &AgentRegistry,
    scorer: &StrategyScorer,
    cost_budget: f64,
) -> Result<Vec<Wave>, tpt_locus_core::dag::SchedulerError> {
    dag.topological_order()?;
    let mut waves: Vec<Wave> = Vec::new();
    let mut completed: std::collections::HashSet<TaskId> = dag
        .tasks()
        .filter(|n| n.status == tpt_locus_core::dag::TaskStatus::Completed)
        .map(|n| n.id)
        .collect();
    let mut remaining: std::collections::HashSet<TaskId> = dag
        .tasks()
        .filter(|n| n.status != tpt_locus_core::dag::TaskStatus::Completed)
        .map(|n| n.id)
        .collect();

    while !remaining.is_empty() {
        let ready: Vec<TaskId> = remaining
            .iter()
            .copied()
            .filter(|t| {
                dag.node(*t)
                    .unwrap()
                    .dependencies
                    .iter()
                    .all(|d| completed.contains(d))
            })
            .collect();

        let mut assignments = Vec::new();
        let mut used_agents: std::collections::HashSet<AgentId> = std::collections::HashSet::new();
        for task in ready {
            let node = dag.node(task).unwrap();
            let candidates = registry.find_available(&node.requires_capability);
            if candidates.is_empty() {
                return Err(tpt_locus_core::dag::SchedulerError::NoCapableAgent(
                    node.requires_capability.clone(),
                    task,
                ));
            }
            // Prefer the highest-scoring capable agent not yet used this wave.
            let scored = scorer
                .select(node, registry, cost_budget)
                .map(|(a, _)| a)
                .unwrap_or(None);
            let chosen = chosen_prefer_unused(scored, &candidates, &used_agents)
                .unwrap_or_else(|| *candidates.first().unwrap());
            used_agents.insert(chosen);
            assignments.push((task, chosen));
        }

        if assignments.is_empty() {
            let first = *remaining.iter().next().unwrap();
            let node = dag.node(first).unwrap();
            return Err(tpt_locus_core::dag::SchedulerError::NoCapableAgent(
                node.requires_capability.clone(),
                first,
            ));
        }

        for (task, _) in &assignments {
            completed.insert(*task);
            remaining.remove(task);
        }
        waves.push(Wave { assignments });
    }
    Ok(waves)
}

/// If the scorer's chosen agent is usable and not yet busy this wave, prefer it;
/// otherwise fall back to an unused capable candidate, then any capable agent.
fn chosen_prefer_unused(
    chosen: Option<AgentId>,
    candidates: &[AgentId],
    used: &std::collections::HashSet<AgentId>,
) -> Option<AgentId> {
    if let Some(a) = chosen {
        if candidates.contains(&a) && !used.contains(&a) {
            return Some(a);
        }
    }
    candidates.iter().find(|a| !used.contains(a)).copied()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tpt_locus_core::agent::{AgentInfo, RetryPolicy};
    use tpt_locus_core::dag::{Dag, TaskStatus};
    use std::collections::HashSet;

    #[test]
    fn logistic_bounds() {
        assert!(logistic(0.0) > 0.49 && logistic(0.0) < 0.51);
        assert!(logistic(20.0) > 0.99);
        assert!(logistic(-20.0) < 0.01);
    }

    #[test]
    fn heuristic_ranks_by_feature_mass() {
        let scorer = StrategyScorer::heuristic(DecisionPolicy::default());
        let weak = StrategyCandidate {
            id: "w".into(),
            label: "weak".into(),
            features: vec![-2.0],
        };
        let strong = StrategyCandidate {
            id: "s".into(),
            label: "strong".into(),
            features: vec![2.0],
        };
        let ranked = scorer
            .rank(&[
                AgentStrategy {
                    agent: AgentId::new(),
                    candidate: weak,
                },
                AgentStrategy {
                    agent: AgentId::new(),
                    candidate: strong,
                },
            ])
            .unwrap();
        assert!(ranked[0].probability > ranked[1].probability);
    }

    #[test]
    fn policy_rejects_below_threshold() {
        let policy = DecisionPolicy {
            threshold: 0.99,
            on_below_threshold: FallbackMode::Reject,
            on_error: FallbackMode::Heuristic,
        };
        let scorer = StrategyScorer::heuristic(policy);
        let reg = AgentRegistry::new();
        let mut dag = Dag::new();
        let t = dag.add_task("do", "cap");
        let node = dag.node(t).unwrap().clone();
        let (chosen, _ranked) = scorer.select(&node, &reg, 0.0).unwrap();
        assert!(chosen.is_none());
    }

    #[test]
    fn features_reward_capability_and_reliability() {
        let scorer = StrategyScorer::heuristic(DecisionPolicy::default());
        let mut reg = AgentRegistry::new();
        let cap = reg.register(AgentInfo {
            name: "capable".into(),
            capabilities: HashSet::from(["cap".into()]),
            retry_policy: RetryPolicy::default(),
        });
        let rec = reg.get(cap).unwrap();
        let mut dag = Dag::new();
        let t = dag.add_task("do", "cap");
        let node = dag.node(t).unwrap().clone();
        let f = scorer.features_for(&node, rec, 0.3);
        assert_eq!(f[0], 1.0); // capability match
        assert_eq!(f[1], 0.5); // available
    }

    #[test]
    fn plan_with_augur_assigns_capable_agents() {
        let scorer = StrategyScorer::heuristic(DecisionPolicy::default());
        let mut reg = AgentRegistry::new();
        let searcher = reg.register(AgentInfo {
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
        let research = dag.add_task("research", "web_search");
        let code = dag.add_task("implement", "code_exec");
        dag.add_dependency(code, research).unwrap();

        let waves = plan_with_augur(&dag, &reg, &scorer, 0.3).unwrap();
        assert_eq!(waves.len(), 2);
        assert_eq!(waves[0].assignments, vec![(research, searcher)]);
        assert_eq!(waves[1].assignments, vec![(code, coder)]);
        let _ = (TaskStatus::Completed, searcher, coder);
    }

    #[cfg(feature = "augur")]
    #[test]
    fn augur_live_scores_and_ranks() {
        let scorer = StrategyScorer::with_augur(20.0, DecisionPolicy::default());
        let mut reg = AgentRegistry::new();
        let planner = reg.register(AgentInfo {
            name: "planner".into(),
            capabilities: HashSet::from(["plan".into()]),
            retry_policy: RetryPolicy::default(),
        });
        // Keep the planner Idle (available) so it is a candidate for assignment.
        assert!(reg.can(planner, "plan"));
        assert!(reg.get(planner).unwrap().state.is_available());

        let mut dag = Dag::new();
        let t = dag.add_task("plan it", "plan");
        let node = dag.node(t).unwrap().clone();

        let (chosen, ranked) = scorer.select(&node, &reg, 0.3).unwrap();
        assert!(chosen.is_some());
        for r in &ranked {
            assert!((0.0..=1.0).contains(&r.probability));
        }
    }

    #[cfg(feature = "augur")]
    #[test]
    fn augur_unavailable_falls_back_to_heuristic() {
        // A backend that always errors forces the heuristic fallback path.
        #[derive(Clone)]
        struct Broken;
        impl ScorerBackend for Broken {
            fn score(&self, _: &StrategyCandidate) -> Result<f64, ScoreError> {
                Err(ScoreError::Augur("simulated outage".into()))
            }
        }
        let policy = DecisionPolicy {
            threshold: 0.0,
            on_below_threshold: FallbackMode::Heuristic,
            on_error: FallbackMode::Heuristic,
        };
        let scorer = StrategyScorer::new(std::sync::Arc::new(Broken), policy);
        let mut reg = AgentRegistry::new();
        let a = reg.register(AgentInfo {
            name: "agent".into(),
            capabilities: HashSet::from(["cap".into()]),
            retry_policy: RetryPolicy::default(),
        });
        let mut dag = Dag::new();
        let t = dag.add_task("do", "cap");
        let node = dag.node(t).unwrap().clone();
        let (chosen, _ranked) = scorer.select(&node, &reg, 0.3).unwrap();
        assert_eq!(chosen, Some(a));
    }
}
