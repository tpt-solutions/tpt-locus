//! High-level goal → task DAG decomposition (spec.txt §2 Goal Decomposition).
//!
//! A [`Planner`] turns a free-form goal into a [`Dag`] of [`TaskNode`]s with
//! capability requirements and dependency edges. The decomposition engine is
//! pluggable: ship a real LLM-backed planner by implementing [`LlmClient`] and
//! feeding it to [`PromptPlanner`], or use [`HeuristicPlanner`] for a
//! dependency-free keyword split when no model is configured.
//!
//! The contract is intentionally engine-agnostic so the LLM backend can be
//! swapped later (spec.txt §2 "initially via a pluggable LLM call, engine
//! swappable later") without touching the scheduler or agent runtime.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use super::Dag;

/// A completion endpoint for an LLM. Implement this for any provider (HTTP API,
/// local model, or a stub in tests) and hand it to [`PromptPlanner`].
#[async_trait::async_trait]
pub trait LlmClient: Send + Sync {
    /// Given a structured decomposition prompt, return the model's raw text.
    async fn complete(&self, prompt: &str) -> Result<String>;
}

/// The planner contract: a goal string in, a validated [`Dag`] out.
#[async_trait::async_trait]
pub trait Planner: Send + Sync {
    async fn decompose(&self, goal: &str) -> Result<Dag>;
}

/// One step in an LLM-produced plan, as emitted by [`PromptPlanner`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanStep {
    /// External, human-readable id used to wire up `depends_on`.
    pub id: String,
    /// What this step should accomplish.
    pub goal: String,
    /// Capability an agent must advertise to run it.
    pub capability: String,
    /// External ids of steps that must complete first.
    #[serde(default)]
    pub depends_on: Vec<String>,
}

/// Wire format the LLM is asked to return.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub tasks: Vec<PlanStep>,
}

impl Plan {
    /// Parse a plan from the model's (JSON) text, tolerating prose around it.
    pub fn parse(text: &str) -> Result<Self> {
        let json = extract_json(text).context("LLM response contained no JSON plan object")?;
        serde_json::from_str(&json).context("failed to parse plan JSON")
    }

    /// Build a validated [`Dag`], mapping external step ids to internal
    /// [`super::TaskId`]s and rejecting cycles via `Dag::add_dependency`.
    pub fn into_dag(self) -> Result<Dag> {
        let mut dag = Dag::new();
        let mut ids: HashMap<String, super::TaskId> = HashMap::new();
        for step in &self.tasks {
            let id = dag.add_task(step.goal.clone(), step.capability.clone());
            ids.insert(step.id.clone(), id);
        }
        for step in &self.tasks {
            let task = ids[&step.id];
            for dep in &step.depends_on {
                let dep_id = ids
                    .get(dep)
                    .ok_or_else(|| anyhow::anyhow!("plan references unknown step '{dep}'"))?;
                dag.add_dependency(task, *dep_id)
                    .map_err(|e| anyhow::anyhow!("invalid plan: {e}"))?;
            }
        }
        Ok(dag)
    }
}

/// Best-effort extraction of the first `{...}` JSON object from a possibly
/// prose-wrapped model response.
fn extract_json(text: &str) -> Option<String> {
    let start = text.find('{')?;
    let mut depth = 0i32;
    for (i, c) in text[start..].char_indices() {
        match c {
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(text[start..start + i + 1].to_string());
                }
            }
            _ => {}
        }
    }
    None
}

/// LLM-backed planner: renders a decomposition prompt, calls the [`LlmClient`],
/// parses the JSON plan, and builds a validated [`Dag`].
pub struct PromptPlanner<C: LlmClient> {
    client: C,
    /// System/instruction text prepended to every goal.
    system_prompt: String,
}

impl<C: LlmClient> PromptPlanner<C> {
    pub fn new(client: C) -> Self {
        Self {
            client,
            system_prompt: default_system_prompt(),
        }
    }

    /// Override the instruction text used to steer the model.
    pub fn with_system_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.system_prompt = prompt.into();
        self
    }
}

/// The prompt shapes what the model returns; keep it in sync with
/// [`Plan`]/[`PlanStep`] so the parser can round-trip.
pub fn default_system_prompt() -> String {
    r#"You are a task planner for a multi-agent system. Given a high-level
goal, break it into ordered steps. Respond with ONLY a JSON object of the form:
{
  "tasks": [
    {"id": "t1", "goal": "...", "capability": "web_search", "depends_on": []},
    {"id": "t2", "goal": "...", "capability": "code_exec", "depends_on": ["t1"]}
  ]
}
Use capability values from this set where possible: web_search, code_exec,
summarize, review, db_query. Only reference ids that exist. No prose."#
        .to_string()
}

#[async_trait::async_trait]
impl<C: LlmClient> Planner for PromptPlanner<C> {
    async fn decompose(&self, goal: &str) -> Result<Dag> {
        let prompt = format!("{}\n\nGoal:\n{}", self.system_prompt, goal);
        let raw = self.client.complete(&prompt).await?;
        let plan = Plan::parse(&raw)?;
        plan.into_dag()
    }
}

/// Dependency-free fallback planner: splits a goal on sentence/line boundaries
/// into one [`TaskNode`] per chunk, all requiring `default_capability`. Useful
/// when no LLM is configured, or as the first cut before a model refines it.
pub struct HeuristicPlanner {
    default_capability: String,
}

impl HeuristicPlanner {
    pub fn new(default_capability: impl Into<String>) -> Self {
        Self {
            default_capability: default_capability.into(),
        }
    }
}

impl Default for HeuristicPlanner {
    fn default() -> Self {
        Self::new("web_search")
    }
}

#[async_trait::async_trait]
impl Planner for HeuristicPlanner {
    async fn decompose(&self, goal: &str) -> Result<Dag> {
        let mut dag = Dag::new();
        let chunks: Vec<&str> = goal
            .split(['\n', '.', ';'])
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        let chunks = if chunks.is_empty() {
            vec![goal.trim()]
        } else {
            chunks
        };
        for chunk in chunks {
            dag.add_task(chunk.to_string(), self.default_capability.clone());
        }
        Ok(dag)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct RecordingLlm {
        response: String,
        calls: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl LlmClient for RecordingLlm {
        async fn complete(&self, _prompt: &str) -> Result<String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.response.clone())
        }
    }

    #[test]
    fn plan_parses_and_builds_dag_with_deps() {
        let plan = Plan {
            tasks: vec![
                PlanStep {
                    id: "t1".into(),
                    goal: "research".into(),
                    capability: "web_search".into(),
                    depends_on: vec![],
                },
                PlanStep {
                    id: "t2".into(),
                    goal: "implement".into(),
                    capability: "code_exec".into(),
                    depends_on: vec!["t1".into()],
                },
            ],
        };
        let dag = plan.into_dag().unwrap();
        assert_eq!(dag.len(), 2);
        let order = dag.topological_order().unwrap();
        let pos = |g: &str| {
            order
                .iter()
                .position(|&id| dag.node(id).unwrap().goal == g)
                .unwrap()
        };
        assert!(pos("research") < pos("implement"));
    }

    #[test]
    fn plan_with_unknown_dep_is_rejected() {
        let plan = Plan {
            tasks: vec![PlanStep {
                id: "t1".into(),
                goal: "x".into(),
                capability: "code_exec".into(),
                depends_on: vec!["ghost".into()],
            }],
        };
        assert!(plan.into_dag().is_err());
    }

    #[test]
    fn extract_json_tolerates_prose() {
        let text = "Sure! Here is the plan:\n{\"tasks\": []}\nHope that helps.";
        assert_eq!(extract_json(text), Some("{\"tasks\": []}".to_string()));
    }

    #[tokio::test]
    async fn prompt_planner_calls_llm_and_returns_dag() {
        let calls = Arc::new(AtomicUsize::new(0));
        let llm = RecordingLlm {
            response: r#"{"tasks":[
                {"id":"a","goal":"search","capability":"web_search","depends_on":[]},
                {"id":"b","goal":"code","capability":"code_exec","depends_on":["a"]}
            ]}"#
            .to_string(),
            calls: calls.clone(),
        };
        let planner = PromptPlanner::new(llm);
        let dag = planner.decompose("build a feature").await.unwrap();
        assert_eq!(dag.len(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // The produced DAG must be acyclic (validated during construction).
        assert!(dag.topological_order().is_ok());
    }

    #[tokio::test]
    async fn heuristic_planner_splits_goal_without_llm() {
        let planner = HeuristicPlanner::default();
        let dag = planner
            .decompose("Research the topic. Implement the solution. Write tests.")
            .await
            .unwrap();
        assert_eq!(dag.len(), 3);
        // No dependencies in the heuristic split.
        assert!(dag.topological_order().unwrap().len() == 3);
    }
}
