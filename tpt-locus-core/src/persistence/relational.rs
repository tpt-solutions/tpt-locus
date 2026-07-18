//! Relational schema layer for durable Locus state (spec.txt §4, Phase 10).
//!
//! Phase 1 persistence was a minimal append-only transition log. This module
//! hardens that into a proper relational model: agents, tasks, and tool calls
//! are stored as first-class entities in their own collections (one JSONL file
//! each) with explicit foreign-key relationships:
//!
//! * `task.agent_id`     → `agent.agent_id`   (who executed the task)
//! * `tool_call.task_id` → `task.task_id`     (what a task did)
//! * `tool_call.agent_id`→ `agent.agent_id`   (who issued the call)
//!
//! The transition log remains the immutable *audit trail*; these collections
//! are the *source of truth for current state* and support the kinds of
//! queries (tasks-for-agent, tools-used-by-agent, per-tool success rate) that
//! a flat append log cannot answer efficiently.
//!
//! The store is a plain directory of JSONL files, so it can be opened either
//! standalone (handy for tests) or inside a TPT Keystone storage directory —
//! [`crate::persistence::keystone::KeystoneStore`] hosts one at the same path
//! so the relational and Keystone-persisted state share a single durable root.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

const AGENTS_FILE: &str = "locus_agents.jsonl";
const TASKS_FILE: &str = "locus_tasks.jsonl";
const TOOL_CALLS_FILE: &str = "locus_tool_calls.jsonl";

/// Number of milliseconds since the Unix epoch.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// A registered agent (Phase 1 registry, persisted relationally).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AgentRow {
    pub agent_id: String,
    pub name: String,
    pub capabilities: Vec<String>,
    pub registered_at_ms: u64,
}

/// A task assigned to an agent, with its current lifecycle state.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskRow {
    pub task_id: String,
    pub agent_id: String,
    /// Raw lifecycle state string (mirrors `tpt_locus_core::agent::AgentState`).
    pub state: String,
    pub goal: String,
    pub created_at_ms: u64,
    pub completed_at_ms: Option<u64>,
}

/// A single tool invocation tied to a task and agent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCallRow {
    pub call_id: String,
    pub task_id: String,
    pub agent_id: String,
    pub tool: String,
    /// Whether the tool returned successfully.
    pub ok: bool,
    pub at_ms: u64,
}

/// A relational store of agents/tasks/tool-calls backed by JSONL collections.
///
/// All mutations rewrite the owning collection file and update the in-memory
/// cache, so reads are O(1)/O(n)-in-collection-size and never touch disk. The
/// on-disk format is append-friendly JSONL so external tooling (and Keystone's
/// own log tailers) can stream it.
pub struct RelationalStore {
    dir: PathBuf,
    agents: Mutex<Vec<AgentRow>>,
    tasks: Mutex<Vec<TaskRow>>,
    tool_calls: Mutex<Vec<ToolCallRow>>,
}

impl RelationalStore {
    /// Open (creating if needed) the relational collections rooted at `dir`.
    pub fn open(dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(dir)
            .with_context(|| format!("create relational store dir {}", dir.display()))?;
        let agents = load_collection(&dir.join(AGENTS_FILE))?;
        let tasks = load_collection(&dir.join(TASKS_FILE))?;
        let tool_calls = load_collection(&dir.join(TOOL_CALLS_FILE))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            agents: Mutex::new(agents),
            tasks: Mutex::new(tasks),
            tool_calls: Mutex::new(tool_calls),
        })
    }

    fn agents_path(&self) -> PathBuf {
        self.dir.join(AGENTS_FILE)
    }
    fn tasks_path(&self) -> PathBuf {
        self.dir.join(TASKS_FILE)
    }
    fn tool_calls_path(&self) -> PathBuf {
        self.dir.join(TOOL_CALLS_FILE)
    }

    // --- writes -----------------------------------------------------------

    /// Insert a new agent. Re-registering the same `agent_id` updates the
    /// existing row in place (upsert semantics).
    pub fn register_agent(
        &self,
        agent_id: &str,
        name: &str,
        capabilities: &[String],
    ) -> Result<()> {
        let mut agents = self.agents.lock().unwrap();
        if let Some(existing) = agents.iter_mut().find(|a| a.agent_id == agent_id) {
            existing.name = name.to_string();
            existing.capabilities = capabilities.to_vec();
        } else {
            agents.push(AgentRow {
                agent_id: agent_id.to_string(),
                name: name.to_string(),
                capabilities: capabilities.to_vec(),
                registered_at_ms: now_ms(),
            });
        }
        write_collection(&self.agents_path(), &agents)
    }

    /// Insert a new task bound to an agent.
    pub fn create_task(
        &self,
        task_id: &str,
        agent_id: &str,
        goal: &str,
        state: &str,
    ) -> Result<()> {
        let mut tasks = self.tasks.lock().unwrap();
        if tasks.iter().any(|t| t.task_id == task_id) {
            anyhow::bail!("task {task_id} already exists");
        }
        let at = now_ms();
        tasks.push(TaskRow {
            task_id: task_id.to_string(),
            agent_id: agent_id.to_string(),
            state: state.to_string(),
            goal: goal.to_string(),
            created_at_ms: at,
            completed_at_ms: None,
        });
        write_collection(&self.tasks_path(), &tasks)
    }

    /// Update a task's lifecycle state. Transitioning into a terminal state
    /// (`Completed`/`Failed`) stamps `completed_at_ms`.
    pub fn set_task_state(&self, task_id: &str, state: &str) -> Result<()> {
        let mut tasks = self.tasks.lock().unwrap();
        let task = tasks
            .iter_mut()
            .find(|t| t.task_id == task_id)
            .ok_or_else(|| anyhow::anyhow!("unknown task {task_id}"))?;
        task.state = state.to_string();
        if state == "Completed" || state == "Failed" {
            task.completed_at_ms.get_or_insert(now_ms());
        }
        write_collection(&self.tasks_path(), &tasks)
    }

    /// Record a tool call made by a task/agent.
    pub fn record_tool_call(
        &self,
        call_id: &str,
        task_id: &str,
        agent_id: &str,
        tool: &str,
        ok: bool,
    ) -> Result<()> {
        let mut calls = self.tool_calls.lock().unwrap();
        calls.push(ToolCallRow {
            call_id: call_id.to_string(),
            task_id: task_id.to_string(),
            agent_id: agent_id.to_string(),
            tool: tool.to_string(),
            ok,
            at_ms: now_ms(),
        });
        write_collection(&self.tool_calls_path(), &calls)
    }

    // --- reads ------------------------------------------------------------

    pub fn agents(&self) -> Vec<AgentRow> {
        self.agents.lock().unwrap().clone()
    }

    pub fn agent(&self, agent_id: &str) -> Option<AgentRow> {
        self.agents
            .lock()
            .unwrap()
            .iter()
            .find(|a| a.agent_id == agent_id)
            .cloned()
    }

    pub fn tasks(&self) -> Vec<TaskRow> {
        self.tasks.lock().unwrap().clone()
    }

    pub fn task(&self, task_id: &str) -> Option<TaskRow> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.task_id == task_id)
            .cloned()
    }

    /// Every task executed by `agent_id` (foreign-key lookup).
    pub fn tasks_for_agent(&self, agent_id: &str) -> Vec<TaskRow> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.agent_id == agent_id)
            .cloned()
            .collect()
    }

    /// Tasks currently in `state`.
    pub fn tasks_by_state(&self, state: &str) -> Vec<TaskRow> {
        self.tasks
            .lock()
            .unwrap()
            .iter()
            .filter(|t| t.state == state)
            .cloned()
            .collect()
    }

    pub fn tool_calls(&self) -> Vec<ToolCallRow> {
        self.tool_calls.lock().unwrap().clone()
    }

    /// Tool calls issued by a specific task.
    pub fn tool_calls_for_task(&self, task_id: &str) -> Vec<ToolCallRow> {
        self.tool_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.task_id == task_id)
            .cloned()
            .collect()
    }

    /// Tool calls issued by a specific agent (across all its tasks).
    pub fn tool_calls_for_agent(&self, agent_id: &str) -> Vec<ToolCallRow> {
        self.tool_calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.agent_id == agent_id)
            .cloned()
            .collect()
    }

    /// Success rate in [0,1] for a given tool across all recorded calls, or
    /// `None` if the tool has never been called.
    pub fn tool_success_rate(&self, tool: &str) -> Option<f64> {
        let calls = self.tool_calls.lock().unwrap();
        let relevant: Vec<&ToolCallRow> = calls.iter().filter(|c| c.tool == tool).collect();
        if relevant.is_empty() {
            return None;
        }
        let ok = relevant.iter().filter(|c| c.ok).count() as f64;
        Some(ok / relevant.len() as f64)
    }

    /// Build a [`HashMap`] of all recorded tool names → success rate, for
    /// surfacing the healthiest/worst tools in dashboards.
    pub fn tool_success_rates(&self) -> HashMap<String, f64> {
        let calls = self.tool_calls.lock().unwrap();
        let mut totals: HashMap<String, (u64, u64)> = HashMap::new();
        for c in calls.iter() {
            let e = totals.entry(c.tool.clone()).or_insert((0, 0));
            e.0 += 1;
            if c.ok {
                e.1 += 1;
            }
        }
        totals
            .into_iter()
            .map(|(tool, (n, ok))| (tool, ok as f64 / n as f64))
            .collect()
    }
}

/// Common read surface over the agent/task/tool-call rows, implemented by
/// both the default JSONL-backed [`RelationalStore`] and the SQL/Keystone-
/// backed `KeystoneRelationalStore` (feature `keystone`), so graph-mapping
/// code ([`crate::persistence::graph::RelationshipGraph`]) can build its view
/// from either without caring which one is durable.
pub trait RelationalRows {
    fn agents(&self) -> Vec<AgentRow>;
    fn tasks(&self) -> Vec<TaskRow>;
    fn tool_calls(&self) -> Vec<ToolCallRow>;
}

impl RelationalRows for RelationalStore {
    fn agents(&self) -> Vec<AgentRow> {
        RelationalStore::agents(self)
    }
    fn tasks(&self) -> Vec<TaskRow> {
        RelationalStore::tasks(self)
    }
    fn tool_calls(&self) -> Vec<ToolCallRow> {
        RelationalStore::tool_calls(self)
    }
}

fn load_collection<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<Vec<T>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let text = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut out = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        out.push(serde_json::from_str(line).with_context(|| "parse relational row")?);
    }
    Ok(out)
}

fn write_collection<T: Serialize>(path: &Path, rows: &[T]) -> Result<()> {
    let mut buf = String::new();
    for r in rows {
        buf.push_str(&serde_json::to_string(r).context("serialize relational row")?);
        buf.push('\n');
    }
    std::fs::write(path, buf).with_context(|| format!("write {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp() -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("locus_rel_{}.jsonl", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d
    }

    #[test]
    fn relational_foreign_key_queries() {
        let dir = tmp();
        let store = RelationalStore::open(&dir).unwrap();

        store
            .register_agent("a1", "researcher", &["web_search".into()])
            .unwrap();
        store
            .register_agent("a2", "coder", &["code_exec".into()])
            .unwrap();
        store.create_task("t1", "a1", "find facts", "Idle").unwrap();
        store
            .create_task("t2", "a1", "summarize", "Thinking")
            .unwrap();
        store.create_task("t3", "a2", "run code", "Idle").unwrap();

        store
            .record_tool_call("c1", "t1", "a1", "web_search", true)
            .unwrap();
        store
            .record_tool_call("c2", "t1", "a1", "web_search", false)
            .unwrap();
        store
            .record_tool_call("c3", "t3", "a2", "code_exec", true)
            .unwrap();

        assert_eq!(store.tasks_for_agent("a1").len(), 2);
        assert_eq!(store.tasks_for_agent("a2").len(), 1);
        // web_search: 1 ok / 2 calls = 0.5
        assert_eq!(store.tool_success_rate("web_search"), Some(0.5));
        assert_eq!(store.tool_success_rate("code_exec"), Some(1.0));
        assert_eq!(store.tool_success_rate("never"), None);

        // State transitions stamp terminal completion.
        store.set_task_state("t2", "Completed").unwrap();
        let t2 = store.task("t2").unwrap();
        assert_eq!(t2.state, "Completed");
        assert!(t2.completed_at_ms.is_some());
        assert_eq!(store.tasks_by_state("Completed").len(), 1);

        // Re-registering upserts rather than duplicating.
        store.register_agent("a1", "researcher2", &[]).unwrap();
        assert_eq!(store.agents().len(), 2);
        assert_eq!(store.agent("a1").unwrap().name, "researcher2");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
