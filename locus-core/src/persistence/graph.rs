//! Graph engine mapping (spec.txt §4, Phase 10).
//!
//! Models the agent ↔ task ↔ tool ecosystem as a typed, directed graph and
//! answers relationship queries that are awkward as flat relational joins:
//!
//! ```text
//!   Agent --executes--> Task --uses--> Tool
//! ```
//!
//! Edges are derived from the [`RelationalStore`] (Phase 10) foreign keys, so
//! the graph is a query-friendly view over the same durable state. It powers
//! "which agents ran a tool like this", "what did this agent touch", and
//! reachability/path queries for explainability.

use crate::persistence::relational::RelationalRows;
use std::collections::{HashMap, HashSet, VecDeque};

/// The kind of a graph node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum NodeKind {
    Agent,
    Task,
    Tool,
}

impl NodeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            NodeKind::Agent => "agent",
            NodeKind::Task => "task",
            NodeKind::Tool => "tool",
        }
    }
}

/// A typed node in the agent/task/tool graph.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Node {
    pub kind: NodeKind,
    pub id: String,
}

impl Node {
    pub fn new(kind: NodeKind, id: impl Into<String>) -> Self {
        Self {
            kind,
            id: id.into(),
        }
    }

    /// Stable string key, e.g. `"agent:a1"`.
    pub fn key(&self) -> String {
        format!("{}:{}", self.kind.as_str(), self.id)
    }
}

/// The directed relationship between two nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EdgeKind {
    /// Agent executed a Task.
    Executes,
    /// Task used a Tool.
    Uses,
}

impl EdgeKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            EdgeKind::Executes => "executes",
            EdgeKind::Uses => "uses",
        }
    }
}

/// The agent/task/tool relationship graph.
#[derive(Debug, Default)]
pub struct RelationshipGraph {
    /// forward adjacency: node -> (edge, target) list.
    out: HashMap<Node, Vec<(EdgeKind, Node)>>,
    /// reverse adjacency: node -> (edge, source) list.
    inc: HashMap<Node, Vec<(EdgeKind, Node)>>,
    nodes: HashSet<Node>,
}

impl RelationshipGraph {
    /// Build the graph from anything exposing the relational rows — the
    /// default JSONL [`RelationalStore`](crate::persistence::relational::RelationalStore)
    /// or the SQL/Keystone-backed store (feature `keystone`).
    pub fn from_relational<S: RelationalRows + ?Sized>(store: &S) -> Self {
        let mut g = RelationshipGraph::default();

        for agent in store.agents() {
            g.add_node(Node::new(NodeKind::Agent, agent.agent_id));
        }
        for task in store.tasks() {
            let task_node = Node::new(NodeKind::Task, task.task_id);
            g.add_node(task_node.clone());
            // Agent --executes--> Task
            g.add_edge(
                Node::new(NodeKind::Agent, task.agent_id),
                EdgeKind::Executes,
                task_node,
            );
        }
        for call in store.tool_calls() {
            let tool_node = Node::new(NodeKind::Tool, call.tool);
            g.add_node(tool_node.clone());
            // Task --uses--> Tool
            g.add_edge(
                Node::new(NodeKind::Task, call.task_id),
                EdgeKind::Uses,
                tool_node,
            );
        }
        g
    }

    pub fn add_node(&mut self, node: Node) {
        let n = node.clone();
        self.nodes.insert(node);
        self.out.entry(n.clone()).or_default();
        self.inc.entry(n).or_default();
    }

    pub fn add_edge(&mut self, from: Node, kind: EdgeKind, to: Node) {
        self.nodes.insert(from.clone());
        self.nodes.insert(to.clone());
        self.out
            .entry(from.clone())
            .or_default()
            .push((kind, to.clone()));
        self.inc.entry(to).or_default().push((kind, from));
    }

    pub fn nodes(&self) -> impl Iterator<Item = &Node> {
        self.nodes.iter()
    }

    pub fn edges(&self) -> Vec<(Node, EdgeKind, Node)> {
        let mut out = Vec::new();
        for (from, edges) in &self.out {
            for (kind, to) in edges {
                out.push((from.clone(), *kind, to.clone()));
            }
        }
        out
    }

    /// Direct targets of `node` along edges of `kind` (or any kind if `None`).
    pub fn neighbors(&self, node: &Node, kind: Option<EdgeKind>) -> Vec<Node> {
        self.out
            .get(node)
            .map(|es| {
                es.iter()
                    .filter(|(k, _)| kind.is_none_or(|want| *k == want))
                    .map(|(_, n)| n.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Direct sources of `node` along edges of `kind` (or any kind if `None`).
    pub fn sources(&self, node: &Node, kind: Option<EdgeKind>) -> Vec<Node> {
        self.inc
            .get(node)
            .map(|es| {
                es.iter()
                    .filter(|(k, _)| kind.is_none_or(|want| *k == want))
                    .map(|(_, n)| n.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    // --- semantic relationship queries -----------------------------------

    /// Tasks executed by an agent.
    pub fn tasks_for_agent(&self, agent_id: &str) -> Vec<Node> {
        let a = Node::new(NodeKind::Agent, agent_id);
        self.neighbors(&a, Some(EdgeKind::Executes))
    }

    /// Agents that executed a given task.
    pub fn agents_for_task(&self, task_id: &str) -> Vec<Node> {
        let t = Node::new(NodeKind::Task, task_id);
        self.sources(&t, Some(EdgeKind::Executes))
    }

    /// Tools a task used.
    pub fn tools_for_task(&self, task_id: &str) -> Vec<Node> {
        let t = Node::new(NodeKind::Task, task_id);
        self.neighbors(&t, Some(EdgeKind::Uses))
    }

    /// Tools an agent used (transitively, via the tasks it executed).
    pub fn tools_for_agent(&self, agent_id: &str) -> Vec<Node> {
        let mut tools = Vec::new();
        for task in self.tasks_for_agent(agent_id) {
            tools.extend(self.tools_for_task(&task.id));
        }
        tools
    }

    /// Agents that ran at least one task using `tool`.
    pub fn agents_using_tool(&self, tool: &str) -> Vec<Node> {
        let t = Node::new(NodeKind::Tool, tool);
        // tool <- task <- agent
        self.sources(&t, Some(EdgeKind::Uses))
            .into_iter()
            .flat_map(|task| self.agents_for_task(&task.id))
            .collect()
    }

    /// Tasks that used `tool`.
    pub fn tasks_using_tool(&self, tool: &str) -> Vec<Node> {
        let t = Node::new(NodeKind::Tool, tool);
        self.sources(&t, Some(EdgeKind::Uses))
    }

    /// Shortest directed path between two nodes (BFS over node identities,
    /// ignoring edge kinds). Returns `None` if unreachable. Useful for
    /// explainability: "how is agent A connected to tool T?".
    pub fn path_between(&self, from: &Node, to: &Node) -> Option<Vec<Node>> {
        if from == to {
            return Some(vec![from.clone()]);
        }
        let mut prev: HashMap<Node, Node> = HashMap::new();
        let mut q = VecDeque::new();
        q.push_back(from.clone());
        let mut seen = HashSet::new();
        seen.insert(from.clone());

        while let Some(cur) = q.pop_front() {
            for (_kind, next) in self.out.get(&cur).into_iter().flatten() {
                if seen.insert(next.clone()) {
                    prev.insert(next.clone(), cur.clone());
                    if next == to {
                        // Reconstruct.
                        let mut path = vec![next.clone()];
                        let mut p = next.clone();
                        while let Some(pr) = prev.get(&p) {
                            path.push(pr.clone());
                            p = pr.clone();
                        }
                        path.reverse();
                        return Some(path);
                    }
                    q.push_back(next.clone());
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::relational::RelationalStore;
    use std::path::PathBuf;

    fn tmp() -> PathBuf {
        let d = std::env::temp_dir().join(format!("locus_graph_{}.jsonl", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn graph_relationship_queries() {
        let dir = tmp();
        let store = RelationalStore::open(&dir).unwrap();
        store.register_agent("a1", "coder", &[]).unwrap();
        store.register_agent("a2", "researcher", &[]).unwrap();
        store.create_task("t1", "a1", "code", "Idle").unwrap();
        store.create_task("t2", "a1", "more code", "Idle").unwrap();
        store.create_task("t3", "a2", "research", "Idle").unwrap();
        store
            .record_tool_call("c1", "t1", "a1", "code_exec", true)
            .unwrap();
        store
            .record_tool_call("c2", "t3", "a2", "web_search", true)
            .unwrap();

        let g = RelationshipGraph::from_relational(&store);

        // a1 executed t1 and t2.
        let a1_tasks: Vec<String> = g.tasks_for_agent("a1").into_iter().map(|n| n.id).collect();
        assert!(a1_tasks.contains(&"t1".to_string()) && a1_tasks.contains(&"t2".to_string()));

        // code_exec was used by agent a1 only.
        let code_agents: Vec<String> = g
            .agents_using_tool("code_exec")
            .into_iter()
            .map(|n| n.id)
            .collect();
        assert_eq!(code_agents, vec!["a1".to_string()]);

        // Tools a1 touched: code_exec (via t1).
        let a1_tools: Vec<String> = g.tools_for_agent("a1").into_iter().map(|n| n.id).collect();
        assert_eq!(a1_tools, vec!["code_exec".to_string()]);

        // Reachability path a1 -> code_exec.
        let path = g.path_between(
            &Node::new(NodeKind::Agent, "a1"),
            &Node::new(NodeKind::Tool, "code_exec"),
        );
        assert!(path.is_some());
        let path = path.unwrap();
        assert_eq!(path[0].kind, NodeKind::Agent);
        assert_eq!(path[path.len() - 1].kind, NodeKind::Tool);
        assert_eq!(path.len(), 3); // agent -> task -> tool

        let _ = std::fs::remove_dir_all(&dir);
    }
}
