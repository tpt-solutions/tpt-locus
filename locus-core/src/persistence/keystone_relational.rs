//! SQL-backed relational schema for task/agent state (spec.txt §4, Phase 10).
//!
//! Where [`crate::persistence::relational::RelationalStore`] is a plain
//! directory of JSONL files with in-memory linear-scan lookups,
//! [`KeystoneRelationalStore`] issues real SQL through Keystone's query
//! engine (`tpt_keystone::executor::execute_query`): `CREATE TABLE` for
//! agents/tasks/tool-calls with proper foreign-key columns, `INSERT`/`UPDATE`
//! for writes, and `SELECT ... WHERE` for the foreign-key lookups
//! (tasks-for-agent, tool-calls-for-task, tool success rate, ...) that
//! [`RelationalStore`](crate::persistence::relational::RelationalStore) can only
//! answer with an `O(n)` scan over an in-memory `Vec`.
//!
//! Every task/tool-call write also appends a row to `locus_edges`
//! (`from_key -> to_key`, typed), the substrate the graph engine mapping
//! (`crate::persistence::keystone_graph`) indexes with Keystone's real Plexus
//! graph engine.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use tpt_keystone::storage::database::Database;

use super::keystone_sql::{col, col_bool, col_u64, run, sql_quote};
use super::relational::{AgentRow, RelationalRows, TaskRow, ToolCallRow};
use crate::persistence::relational::now_ms;

const AGENTS_TABLE: &str = "locus_agents";
const TASKS_TABLE: &str = "locus_tasks";
const TOOL_CALLS_TABLE: &str = "locus_tool_calls";
/// Edge substrate for the graph engine mapping (`keystone_graph`): every task
/// creation records an `agent -> task` "executes" edge, every tool call
/// records a `task -> tool` "uses" edge.
pub(super) const EDGES_TABLE: &str = "locus_edges";

/// Relational schema (agents/tasks/tool-calls) backed by Keystone's real SQL
/// executor, sharing the durable object store the rest of `KeystoneStore`
/// lives in.
pub struct KeystoneRelationalStore {
    db: Arc<Database>,
    /// Bumped on every edge-producing write (`create_task`,
    /// `record_tool_call`) so `keystone_graph::KeystoneRelationshipGraph` can
    /// tell when its index needs rebuilding without a dedicated changefeed.
    edge_generation: AtomicU64,
}

impl KeystoneRelationalStore {
    /// Open (creating tables if needed) the relational schema on `db`.
    pub fn open(db: Arc<Database>) -> Result<Self> {
        run(
            &db,
            &format!(
                "CREATE TABLE IF NOT EXISTS {AGENTS_TABLE} (\
                 agent_id TEXT PRIMARY KEY, \
                 name TEXT NOT NULL, \
                 capabilities TEXT NOT NULL, \
                 registered_at_ms INT8 NOT NULL)"
            ),
        )
        .context("create locus_agents table")?;
        run(
            &db,
            &format!(
                "CREATE TABLE IF NOT EXISTS {TASKS_TABLE} (\
                 task_id TEXT PRIMARY KEY, \
                 agent_id TEXT NOT NULL REFERENCES {AGENTS_TABLE}(agent_id), \
                 state TEXT NOT NULL, \
                 goal TEXT NOT NULL, \
                 created_at_ms INT8 NOT NULL, \
                 completed_at_ms INT8)"
            ),
        )
        .context("create locus_tasks table")?;
        run(
            &db,
            &format!(
                "CREATE TABLE IF NOT EXISTS {TOOL_CALLS_TABLE} (\
                 call_id TEXT PRIMARY KEY, \
                 task_id TEXT NOT NULL REFERENCES {TASKS_TABLE}(task_id), \
                 agent_id TEXT NOT NULL REFERENCES {AGENTS_TABLE}(agent_id), \
                 tool TEXT NOT NULL, \
                 ok BOOL NOT NULL, \
                 at_ms INT8 NOT NULL)"
            ),
        )
        .context("create locus_tool_calls table")?;
        run(
            &db,
            &format!(
                "CREATE TABLE IF NOT EXISTS {EDGES_TABLE} (\
                 edge_id TEXT PRIMARY KEY, \
                 from_key TEXT NOT NULL, \
                 to_key TEXT NOT NULL, \
                 edge_type TEXT NOT NULL)"
            ),
        )
        .context("create locus_edges table")?;

        Ok(Self {
            db,
            edge_generation: AtomicU64::new(0),
        })
    }

    /// The underlying `Database`, for the graph/vector engine wiring.
    pub fn db(&self) -> Arc<Database> {
        self.db.clone()
    }

    /// Monotonic counter bumped by every edge-producing write; lets
    /// `keystone_graph` rebuild its index only when the edge table changed.
    pub fn edge_generation(&self) -> u64 {
        self.edge_generation.load(Ordering::Acquire)
    }

    fn insert_edge(&self, from_key: &str, to_key: &str, edge_type: &str) -> Result<()> {
        let edge_id = format!("{from_key}->{to_key}:{edge_type}:{}", now_ms());
        run(
            &self.db,
            &format!(
                "INSERT INTO {EDGES_TABLE} (edge_id, from_key, to_key, edge_type) VALUES ({}, {}, {}, {})",
                sql_quote(&edge_id),
                sql_quote(from_key),
                sql_quote(to_key),
                sql_quote(edge_type),
            ),
        )
        .context("insert graph edge")?;
        self.edge_generation.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    // --- writes -------------------------------------------------------

    /// Insert a new agent, or upsert (update name/capabilities) if it
    /// already exists.
    pub fn register_agent(
        &self,
        agent_id: &str,
        name: &str,
        capabilities: &[String],
    ) -> Result<()> {
        let caps_json = serde_json::to_string(capabilities).context("serialize capabilities")?;
        if self.agent(agent_id).is_some() {
            run(
                &self.db,
                &format!(
                    "UPDATE {AGENTS_TABLE} SET name = {}, capabilities = {} WHERE agent_id = {}",
                    sql_quote(name),
                    sql_quote(&caps_json),
                    sql_quote(agent_id),
                ),
            )
            .context("update agent")?;
        } else {
            run(
                &self.db,
                &format!(
                    "INSERT INTO {AGENTS_TABLE} (agent_id, name, capabilities, registered_at_ms) VALUES ({}, {}, {}, {})",
                    sql_quote(agent_id),
                    sql_quote(name),
                    sql_quote(&caps_json),
                    now_ms(),
                ),
            )
            .context("insert agent")?;
        }
        Ok(())
    }

    /// Insert a new task bound to an agent, recording an `agent -> task`
    /// "executes" edge for the graph engine mapping.
    pub fn create_task(
        &self,
        task_id: &str,
        agent_id: &str,
        goal: &str,
        state: &str,
    ) -> Result<()> {
        if self.task(task_id).is_some() {
            anyhow::bail!("task {task_id} already exists");
        }
        run(
            &self.db,
            &format!(
                "INSERT INTO {TASKS_TABLE} (task_id, agent_id, state, goal, created_at_ms) VALUES ({}, {}, {}, {}, {})",
                sql_quote(task_id),
                sql_quote(agent_id),
                sql_quote(state),
                sql_quote(goal),
                now_ms(),
            ),
        )
        .context("insert task")?;
        self.insert_edge(
            &format!("agent:{agent_id}"),
            &format!("task:{task_id}"),
            "executes",
        )?;
        Ok(())
    }

    /// Update a task's lifecycle state, stamping `completed_at_ms` on
    /// transition into a terminal state.
    pub fn set_task_state(&self, task_id: &str, state: &str) -> Result<()> {
        let existing = self
            .task(task_id)
            .ok_or_else(|| anyhow::anyhow!("unknown task {task_id}"))?;
        if state == "Completed" || state == "Failed" {
            let completed = existing.completed_at_ms.unwrap_or_else(now_ms);
            run(
                &self.db,
                &format!(
                    "UPDATE {TASKS_TABLE} SET state = {}, completed_at_ms = {completed} WHERE task_id = {}",
                    sql_quote(state),
                    sql_quote(task_id),
                ),
            )
        } else {
            run(
                &self.db,
                &format!(
                    "UPDATE {TASKS_TABLE} SET state = {} WHERE task_id = {}",
                    sql_quote(state),
                    sql_quote(task_id),
                ),
            )
        }
        .context("update task state")?;
        Ok(())
    }

    /// Record a tool call, recording a `task -> tool` "uses" edge for the
    /// graph engine mapping.
    pub fn record_tool_call(
        &self,
        call_id: &str,
        task_id: &str,
        agent_id: &str,
        tool: &str,
        ok: bool,
    ) -> Result<()> {
        run(
            &self.db,
            &format!(
                "INSERT INTO {TOOL_CALLS_TABLE} (call_id, task_id, agent_id, tool, ok, at_ms) VALUES ({}, {}, {}, {}, {}, {})",
                sql_quote(call_id),
                sql_quote(task_id),
                sql_quote(agent_id),
                sql_quote(tool),
                if ok { "TRUE" } else { "FALSE" },
                now_ms(),
            ),
        )
        .context("insert tool call")?;
        self.insert_edge(&format!("task:{task_id}"), &format!("tool:{tool}"), "uses")?;
        Ok(())
    }

    // --- reads ----------------------------------------------------------

    pub fn agents(&self) -> Vec<AgentRow> {
        self.select_agents(&format!("SELECT * FROM {AGENTS_TABLE}"))
    }

    pub fn agent(&self, agent_id: &str) -> Option<AgentRow> {
        self.select_agents(&format!(
            "SELECT * FROM {AGENTS_TABLE} WHERE agent_id = {}",
            sql_quote(agent_id)
        ))
        .into_iter()
        .next()
    }

    pub fn tasks(&self) -> Vec<TaskRow> {
        self.select_tasks(&format!("SELECT * FROM {TASKS_TABLE}"))
    }

    pub fn task(&self, task_id: &str) -> Option<TaskRow> {
        self.select_tasks(&format!(
            "SELECT * FROM {TASKS_TABLE} WHERE task_id = {}",
            sql_quote(task_id)
        ))
        .into_iter()
        .next()
    }

    /// Every task executed by `agent_id` — a real `SELECT ... WHERE`
    /// foreign-key lookup, not a linear scan over an in-memory `Vec`.
    pub fn tasks_for_agent(&self, agent_id: &str) -> Vec<TaskRow> {
        self.select_tasks(&format!(
            "SELECT * FROM {TASKS_TABLE} WHERE agent_id = {}",
            sql_quote(agent_id)
        ))
    }

    pub fn tasks_by_state(&self, state: &str) -> Vec<TaskRow> {
        self.select_tasks(&format!(
            "SELECT * FROM {TASKS_TABLE} WHERE state = {}",
            sql_quote(state)
        ))
    }

    pub fn tool_calls(&self) -> Vec<ToolCallRow> {
        self.select_tool_calls(&format!("SELECT * FROM {TOOL_CALLS_TABLE}"))
    }

    pub fn tool_calls_for_task(&self, task_id: &str) -> Vec<ToolCallRow> {
        self.select_tool_calls(&format!(
            "SELECT * FROM {TOOL_CALLS_TABLE} WHERE task_id = {}",
            sql_quote(task_id)
        ))
    }

    pub fn tool_calls_for_agent(&self, agent_id: &str) -> Vec<ToolCallRow> {
        self.select_tool_calls(&format!(
            "SELECT * FROM {TOOL_CALLS_TABLE} WHERE agent_id = {}",
            sql_quote(agent_id)
        ))
    }

    /// Success rate in [0,1] for a tool, computed with `SELECT` over the
    /// real tool_calls table (not an in-memory scan).
    pub fn tool_success_rate(&self, tool: &str) -> Option<f64> {
        let calls = self.tool_calls_for_tool(tool);
        if calls.is_empty() {
            return None;
        }
        let ok = calls.iter().filter(|c| c.ok).count() as f64;
        Some(ok / calls.len() as f64)
    }

    pub fn tool_success_rates(&self) -> std::collections::HashMap<String, f64> {
        let calls = self.tool_calls();
        let mut totals: std::collections::HashMap<String, (u64, u64)> =
            std::collections::HashMap::new();
        for c in calls {
            let e = totals.entry(c.tool).or_insert((0, 0));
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

    fn tool_calls_for_tool(&self, tool: &str) -> Vec<ToolCallRow> {
        self.select_tool_calls(&format!(
            "SELECT * FROM {TOOL_CALLS_TABLE} WHERE tool = {}",
            sql_quote(tool)
        ))
    }

    fn select_agents(&self, sql: &str) -> Vec<AgentRow> {
        let Ok(result) = run(&self.db, sql) else {
            return Vec::new();
        };
        result
            .rows
            .iter()
            .filter_map(|row| {
                let capabilities: Vec<String> =
                    serde_json::from_str(&col(&result, row, "capabilities")?).ok()?;
                Some(AgentRow {
                    agent_id: col(&result, row, "agent_id")?,
                    name: col(&result, row, "name")?,
                    capabilities,
                    registered_at_ms: col_u64(&result, row, "registered_at_ms")?,
                })
            })
            .collect()
    }

    fn select_tasks(&self, sql: &str) -> Vec<TaskRow> {
        let Ok(result) = run(&self.db, sql) else {
            return Vec::new();
        };
        result
            .rows
            .iter()
            .filter_map(|row| {
                Some(TaskRow {
                    task_id: col(&result, row, "task_id")?,
                    agent_id: col(&result, row, "agent_id")?,
                    state: col(&result, row, "state")?,
                    goal: col(&result, row, "goal")?,
                    created_at_ms: col_u64(&result, row, "created_at_ms")?,
                    completed_at_ms: col_u64(&result, row, "completed_at_ms"),
                })
            })
            .collect()
    }

    fn select_tool_calls(&self, sql: &str) -> Vec<ToolCallRow> {
        let Ok(result) = run(&self.db, sql) else {
            return Vec::new();
        };
        result
            .rows
            .iter()
            .filter_map(|row| {
                Some(ToolCallRow {
                    call_id: col(&result, row, "call_id")?,
                    task_id: col(&result, row, "task_id")?,
                    agent_id: col(&result, row, "agent_id")?,
                    tool: col(&result, row, "tool")?,
                    ok: col_bool(&result, row, "ok")?,
                    at_ms: col_u64(&result, row, "at_ms")?,
                })
            })
            .collect()
    }
}

impl RelationalRows for KeystoneRelationalStore {
    fn agents(&self) -> Vec<AgentRow> {
        KeystoneRelationalStore::agents(self)
    }
    fn tasks(&self) -> Vec<TaskRow> {
        KeystoneRelationalStore::tasks(self)
    }
    fn tool_calls(&self) -> Vec<ToolCallRow> {
        KeystoneRelationalStore::tool_calls(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn open_db(dir: &std::path::Path) -> Arc<Database> {
        use std::time::Duration;
        use tpt_keystone::storage::config::{NodeRole, UdfConfig};
        use tpt_keystone::storage::lease::LeaseManager;
        use tpt_keystone::storage::objectstore::{LocalFsObjectStore, ObjectStore};

        std::fs::create_dir_all(dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFsObjectStore::open(dir).unwrap());
        let lease_mgr = LeaseManager::new(
            store.clone(),
            "locus-test",
            format!("locus-test-{:08x}", rand::random::<u32>()),
            Duration::from_secs(30),
        );
        lease_mgr.try_acquire().unwrap();
        let lease = lease_mgr.handle();
        Arc::new(Database::open(dir, store, lease, NodeRole::Writer, UdfConfig::default()).unwrap())
    }

    #[test]
    fn sql_backed_foreign_key_queries() {
        let dir = TempDir::new().unwrap();
        let db = open_db(dir.path());
        let store = KeystoneRelationalStore::open(db).unwrap();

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
        assert_eq!(store.tool_success_rate("web_search"), Some(0.5));
        assert_eq!(store.tool_success_rate("code_exec"), Some(1.0));
        assert_eq!(store.tool_success_rate("never"), None);

        store.set_task_state("t2", "Completed").unwrap();
        let t2 = store.task("t2").unwrap();
        assert_eq!(t2.state, "Completed");
        assert!(t2.completed_at_ms.is_some());
        assert_eq!(store.tasks_by_state("Completed").len(), 1);

        // Re-registering upserts rather than duplicating.
        store.register_agent("a1", "researcher2", &[]).unwrap();
        assert_eq!(store.agents().len(), 2);
        assert_eq!(store.agent("a1").unwrap().name, "researcher2");
    }

    #[test]
    fn quotes_and_apostrophes_survive_round_trip() {
        let dir = TempDir::new().unwrap();
        let db = open_db(dir.path());
        let store = KeystoneRelationalStore::open(db).unwrap();
        store
            .register_agent("a1", "O'Brien's researcher", &[])
            .unwrap();
        assert_eq!(store.agent("a1").unwrap().name, "O'Brien's researcher");
    }
}
