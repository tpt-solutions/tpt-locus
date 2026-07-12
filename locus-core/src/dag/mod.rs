//! Goal decomposition → task DAG and dependency-aware scheduling.
//!
//! Implements spec.txt §2 Goal Decomposition & DAG Execution. A [`Dag`] is a
//! directed acyclic graph of [`TaskNode`]s; malformed decompositions are
//! rejected at construction/validation time (cycle detection, §2 "so a
//! malformed decomposition can't produce an invalid DAG"). The [`Scheduler`]
//! resolves dependencies, dispatches independent nodes in parallel waves, and
//! matches each task to a capable agent via the Phase 1 registry.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::instrument;
use uuid::Uuid;

use crate::agent::registry::AgentRegistry;
use crate::agent::AgentId;

pub mod decompose;
pub mod replan;

/// Identifier for a node in a task DAG.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TaskId(pub Uuid);

impl TaskId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for TaskId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for TaskId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Execution status of a single task node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
}

/// A single unit of work in a goal DAG.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskNode {
    pub id: TaskId,
    /// Human/LLM-readable description of the work.
    pub goal: String,
    /// Capability an agent must advertise to be eligible (Phase 1 registry).
    pub requires_capability: String,
    /// Task ids that must complete before this one may run.
    pub dependencies: Vec<TaskId>,
    pub status: TaskStatus,
}

/// Errors produced while building or validating a DAG.
#[derive(Debug, Error, PartialEq)]
pub enum DagError {
    #[error("task '{0}' does not exist in the DAG")]
    UnknownTask(TaskId),
    #[error("adding dependency from '{0}' to '{1}' would create a cycle")]
    CycleDetected(TaskId, TaskId),
    #[error("cannot add dependency on unknown task '{0}'")]
    DanglingDependency(TaskId),
    #[error("cannot remove task '{0}': its work is already completed")]
    CompletedWorkRemoval(TaskId),
    #[error("cannot remove task '{0}': other tasks still depend on it (reparent first)")]
    TaskHasDependents(TaskId),
}

/// A directed acyclic graph of tasks.
#[derive(Debug, Clone, Default)]
pub struct Dag {
    nodes: HashMap<TaskId, TaskNode>,
}

impl Dag {
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert a task (without dependencies). Returns its id.
    pub fn add_task(
        &mut self,
        goal: impl Into<String>,
        requires_capability: impl Into<String>,
    ) -> TaskId {
        let id = TaskId::new();
        self.nodes.insert(
            id,
            TaskNode {
                id,
                goal: goal.into(),
                requires_capability: requires_capability.into(),
                dependencies: Vec::new(),
                status: TaskStatus::Pending,
            },
        );
        id
    }

    /// Declare `task` depends on `dep`. Rejected if it would introduce a cycle
    /// or reference a missing task.
    pub fn add_dependency(&mut self, task: TaskId, dep: TaskId) -> Result<(), DagError> {
        if !self.nodes.contains_key(&task) {
            return Err(DagError::UnknownTask(task));
        }
        if !self.nodes.contains_key(&dep) {
            return Err(DagError::DanglingDependency(dep));
        }
        if self.nodes[&task].dependencies.contains(&dep) {
            return Ok(());
        }
        // Tentatively add and verify acyclicity.
        self.nodes.get_mut(&task).unwrap().dependencies.push(dep);
        if self.has_cycle() {
            self.nodes
                .get_mut(&task)
                .unwrap()
                .dependencies
                .retain(|&d| d != dep);
            return Err(DagError::CycleDetected(task, dep));
        }
        Ok(())
    }

    /// Insert a task with explicit dependencies in a single call. Convenience
    /// wrapper around [`Dag::add_task`] + [`Dag::add_dependency`].
    pub fn add_task_with_deps(
        &mut self,
        goal: impl Into<String>,
        requires_capability: impl Into<String>,
        deps: &[TaskId],
    ) -> Result<TaskId, DagError> {
        let id = self.add_task(goal, requires_capability);
        for &d in deps {
            self.add_dependency(id, d)?;
        }
        Ok(id)
    }

    /// Remove a task from a *live* DAG. Refused if the task is already
    /// `Completed` (so a replanner can never destroy finished work) or if other
    /// tasks still depend on it — callers must [`Dag::reparent`] those first.
    pub fn remove_task(&mut self, id: TaskId) -> Result<(), DagError> {
        if !self.nodes.contains_key(&id) {
            return Err(DagError::UnknownTask(id));
        }
        if self.nodes[&id].status == TaskStatus::Completed {
            return Err(DagError::CompletedWorkRemoval(id));
        }
        if self.nodes.values().any(|n| n.dependencies.contains(&id)) {
            return Err(DagError::TaskHasDependents(id));
        }
        self.nodes.remove(&id);
        Ok(())
    }

    /// Replace a task's dependency set, re-validating existence and acyclicity.
    /// On failure the original dependencies are restored (all-or-nothing).
    pub fn reparent(&mut self, id: TaskId, new_deps: &[TaskId]) -> Result<(), DagError> {
        if !self.nodes.contains_key(&id) {
            return Err(DagError::UnknownTask(id));
        }
        let old = std::mem::take(&mut self.nodes.get_mut(&id).unwrap().dependencies);
        for &d in new_deps {
            if !self.nodes.contains_key(&d) {
                self.nodes.get_mut(&id).unwrap().dependencies = old;
                return Err(DagError::DanglingDependency(d));
            }
            if d == id {
                self.nodes.get_mut(&id).unwrap().dependencies = old;
                return Err(DagError::CycleDetected(id, id));
            }
            self.nodes.get_mut(&id).unwrap().dependencies.push(d);
        }
        if self.has_cycle() {
            self.nodes.get_mut(&id).unwrap().dependencies = old;
            return Err(DagError::CycleDetected(
                id,
                *new_deps.first().unwrap_or(&id),
            ));
        }
        Ok(())
    }

    pub fn node(&self, id: TaskId) -> Option<&TaskNode> {
        self.nodes.get(&id)
    }

    /// Mark a task's execution status (used by the scheduler as work starts and
    /// finishes). Returns `false` if the task is unknown.
    pub fn set_status(&mut self, id: TaskId, status: TaskStatus) -> bool {
        if let Some(n) = self.nodes.get_mut(&id) {
            n.status = status;
            true
        } else {
            false
        }
    }

    pub fn tasks(&self) -> impl Iterator<Item = &TaskNode> {
        self.nodes.values()
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// `true` if the dependency graph contains a cycle.
    pub fn has_cycle(&self) -> bool {
        // White/gray/black DFS for cycle detection.
        let mut color: HashMap<TaskId, u8> = HashMap::new();
        for id in self.nodes.keys() {
            if color.get(id).copied().unwrap_or(0) == 0 && self.dfs_cycle(*id, &mut color) {
                return true;
            }
        }
        false
    }

    fn dfs_cycle(&self, node: TaskId, color: &mut HashMap<TaskId, u8>) -> bool {
        color.insert(node, 1); // gray
        if let Some(n) = self.nodes.get(&node) {
            for &dep in &n.dependencies {
                match color.get(&dep).copied().unwrap_or(0) {
                    0 => {
                        if self.dfs_cycle(dep, color) {
                            return true;
                        }
                    }
                    1 => return true, // back-edge → cycle
                    _ => {}
                }
            }
        }
        color.insert(node, 2); // black
        false
    }

    /// A valid topological order of task ids, or `CycleDetected` if malformed.
    pub fn topological_order(&self) -> Result<Vec<TaskId>, DagError> {
        if self.has_cycle() {
            // Surface a representative cycle edge for the error message.
            if let Some((task, dep)) = self.first_cycle_edge() {
                return Err(DagError::CycleDetected(task, dep));
            }
            return Err(DagError::CycleDetected(
                TaskId::default(),
                TaskId::default(),
            ));
        }
        let mut order = Vec::with_capacity(self.nodes.len());
        let mut visited: HashSet<TaskId> = HashSet::new();
        for id in self.nodes.keys() {
            self.visit_topo(*id, &mut visited, &mut order);
        }
        Ok(order)
    }

    fn first_cycle_edge(&self) -> Option<(TaskId, TaskId)> {
        let mut color: HashMap<TaskId, u8> = HashMap::new();
        for id in self.nodes.keys() {
            if let Some(edge) = self.dfs_cycle_edge(*id, &mut color) {
                return Some(edge);
            }
        }
        None
    }

    fn dfs_cycle_edge(
        &self,
        node: TaskId,
        color: &mut HashMap<TaskId, u8>,
    ) -> Option<(TaskId, TaskId)> {
        color.insert(node, 1);
        if let Some(n) = self.nodes.get(&node) {
            for &dep in &n.dependencies {
                match color.get(&dep).copied().unwrap_or(0) {
                    0 => {
                        if let Some(e) = self.dfs_cycle_edge(dep, color) {
                            return Some(e);
                        }
                    }
                    1 => return Some((node, dep)),
                    _ => {}
                }
            }
        }
        color.insert(node, 2);
        None
    }

    fn visit_topo(&self, node: TaskId, visited: &mut HashSet<TaskId>, out: &mut Vec<TaskId>) {
        if !visited.insert(node) {
            return;
        }
        if let Some(n) = self.nodes.get(&node) {
            for &dep in &n.dependencies {
                self.visit_topo(dep, visited, out);
            }
        }
        out.push(node);
    }

    /// Tasks whose dependencies are all in `completed`, and which are not yet
    /// running/completed — i.e. eligible to be dispatched next.
    pub fn ready_tasks(&self, completed: &HashSet<TaskId>) -> Vec<TaskId> {
        self.nodes
            .values()
            .filter(|n| {
                n.status == TaskStatus::Pending
                    && n.dependencies.iter().all(|d| completed.contains(d))
            })
            .map(|n| n.id)
            .collect()
    }
}

/// A parallel wave: tasks that may execute simultaneously because their
/// dependencies are satisfied and agents are available.
#[derive(Debug, Clone, PartialEq)]
pub struct Wave {
    pub assignments: Vec<(TaskId, AgentId)>,
}

/// Assignment + scheduling of a [`Dag`] onto the agent registry.
#[derive(Debug)]
pub struct Scheduler {
    dag: Dag,
}

/// Errors from scheduling/assignment.
#[derive(Debug, Error, PartialEq)]
pub enum SchedulerError {
    #[error(transparent)]
    Dag(#[from] DagError),
    #[error("no agent advertises capability '{0}' required by task '{1}'")]
    NoCapableAgent(String, TaskId),
}

impl Scheduler {
    pub fn new(dag: Dag) -> Self {
        Self { dag }
    }

    /// Borrow the underlying DAG (useful for inspecting planned task metadata
    /// without consuming the scheduler).
    pub fn dag(&self) -> &Dag {
        &self.dag
    }

    /// Mutable access to the underlying DAG, so the orchestrator can replan
    /// (Phase 4) and then re-run [`Scheduler::plan`].
    pub fn dag_mut(&mut self) -> &mut Dag {
        &mut self.dag
    }

    /// Produce a static execution plan: a sequence of parallel waves. Each
    /// wave assigns every currently-ready task to a capable agent. When there
    /// are more ready tasks than agents, an agent is reused (running its tasks
    /// sequentially) so planning always completes. Tasks with no eligible
    /// agent are reported (rather than silently dropped) so the orchestrator
    /// can replan (Phase 4).
    #[instrument(skip_all, fields(dag_tasks = self.dag.tasks().count()))]
    pub fn plan(&self, registry: &AgentRegistry) -> Result<Vec<Wave>, SchedulerError> {
        self.dag.topological_order()?;
        let mut waves: Vec<Wave> = Vec::new();
        let mut completed: HashSet<TaskId> = self
            .dag
            .tasks()
            .filter(|n| n.status == TaskStatus::Completed)
            .map(|n| n.id)
            .collect();
        let mut remaining: HashSet<TaskId> = self
            .dag
            .tasks()
            .filter(|n| n.status != TaskStatus::Completed)
            .map(|n| n.id)
            .collect();

        while !remaining.is_empty() {
            let ready: Vec<TaskId> = remaining
                .iter()
                .copied()
                .filter(|t| {
                    self.dag
                        .node(*t)
                        .unwrap()
                        .dependencies
                        .iter()
                        .all(|d| completed.contains(d))
                })
                .collect();

            let mut assignments = Vec::new();
            let mut used_agents: HashSet<AgentId> = HashSet::new();
            for task in ready {
                let node = self.dag.node(task).unwrap();
                let candidates = registry.find_available(&node.requires_capability);
                if candidates.is_empty() {
                    return Err(SchedulerError::NoCapableAgent(
                        node.requires_capability.clone(),
                        task,
                    ));
                }
                // Prefer an agent not yet used in this wave; fall back to
                // reusing one so a wave can hold more tasks than there are
                // agents (tasks then run sequentially on that agent).
                let agent = candidates
                    .iter()
                    .find(|a| !used_agents.contains(a))
                    .copied()
                    .unwrap_or_else(|| *candidates.first().unwrap());
                used_agents.insert(agent);
                assignments.push((task, agent));
            }

            if assignments.is_empty() {
                // No progress possible (e.g. all ready tasks blocked on agents)
                // — surface the first remaining task's requirement.
                let first = *remaining.iter().next().unwrap();
                let node = self.dag.node(first).unwrap();
                return Err(SchedulerError::NoCapableAgent(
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::{AgentInfo, RetryPolicy};
    use std::collections::HashSet;

    fn reg_with(caps: &[&str]) -> AgentRegistry {
        let mut r = AgentRegistry::new();
        r.register(AgentInfo {
            name: "agent".into(),
            capabilities: caps.iter().map(|s| s.to_string()).collect(),
            retry_policy: RetryPolicy::default(),
        });
        r
    }

    #[test]
    fn cycle_is_rejected() {
        let mut dag = Dag::new();
        let a = dag.add_task("a", "cap");
        let b = dag.add_task("b", "cap");
        dag.add_dependency(b, a).unwrap(); // valid: b depends on a
                                           // Adding a -> b would close the cycle a -> b -> a.
        assert!(matches!(
            dag.add_dependency(a, b),
            Err(DagError::CycleDetected(..))
        ));
        // The rejected edge is rolled back, so the graph stays acyclic.
        assert!(!dag.has_cycle());
        assert!(dag.node(a).unwrap().dependencies.is_empty());
        assert!(dag.topological_order().is_ok());
    }

    #[test]
    fn topological_order_respects_deps() {
        let mut dag = Dag::new();
        let a = dag.add_task("a", "cap");
        let b = dag.add_task("b", "cap");
        let c = dag.add_task("c", "cap");
        dag.add_dependency(b, a).unwrap();
        dag.add_dependency(c, b).unwrap();
        let order = dag.topological_order().unwrap();
        let pos = |t: TaskId| order.iter().position(|&x| x == t).unwrap();
        assert!(pos(a) < pos(b));
        assert!(pos(b) < pos(c));
    }

    #[test]
    fn ready_tasks_require_completed_deps() {
        let mut dag = Dag::new();
        let a = dag.add_task("a", "cap");
        let b = dag.add_task("b", "cap");
        dag.add_dependency(b, a).unwrap();
        let mut done = HashSet::new();
        assert_eq!(dag.ready_tasks(&done), vec![a]);
        dag.set_status(a, TaskStatus::Completed);
        done.insert(a);
        assert_eq!(dag.ready_tasks(&done), vec![b]);
    }

    #[test]
    fn scheduler_waves_respect_capabilities() {
        let mut dag = Dag::new();
        let research = dag.add_task("research", "web_search");
        let code = dag.add_task("implement", "code_exec");
        dag.add_dependency(code, research).unwrap();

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

        let waves = Scheduler::new(dag).plan(&reg).unwrap();
        assert_eq!(waves.len(), 2);
        assert_eq!(waves[0].assignments, vec![(research, searcher)]);
        assert_eq!(waves[1].assignments, vec![(code, coder)]);
    }

    #[test]
    fn scheduler_fails_without_capable_agent() {
        let mut dag = Dag::new();
        let _t = dag.add_task("needs-special", "exotic_cap");
        let reg = reg_with(&["web_search"]);
        assert!(matches!(
            Scheduler::new(dag).plan(&reg),
            Err(SchedulerError::NoCapableAgent(c, _)) if c == "exotic_cap"
        ));
    }
}
