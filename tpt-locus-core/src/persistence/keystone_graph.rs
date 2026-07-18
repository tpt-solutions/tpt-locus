//! Graph engine mapping over agents ↔ tasks ↔ tools (spec.txt §4, Phase 10),
//! backed by Keystone's real Plexus graph engine
//! (`Database::create_graph_index`/`graph_neighbors`/`graph_bfs`/
//! `graph_shortest_path`) rather than an in-process adjacency scan.
//!
//! [`crate::persistence::graph::RelationshipGraph`] already answers these
//! relationship queries by rebuilding a typed graph in memory from the
//! relational rows on every call — fine for the JSONL backend, but it never
//! touches Keystone's own graph engine. [`KeystoneRelationshipGraph`] indexes
//! the same `agent -> task -> tool` edges Keystone [`crate::persistence::
//! keystone_relational::KeystoneRelationalStore`] writes to `locus_edges`
//! with a single Plexus adjacency index, so neighbor/BFS/shortest-path
//! queries run through the real engine.
//!
//! **Scope note**: Keystone's graph index has no incremental per-write
//! maintenance hook exposed publicly — `create_graph_index` (re)builds by
//! backfilling from every row currently in the edge table. This module
//! rebuilds on demand (tracked via `KeystoneRelationalStore::edge_generation`)
//! rather than on every single edge write, so it stays correct without
//! rebuilding on every task/tool-call — but each rebuild re-scans the whole
//! `locus_edges` table and re-appends every edge to the index's on-disk log,
//! so the log grows across rebuilds. That's an honest cost tradeoff of the
//! real API as it exists today, not a simulated graph engine.
//!
//! **Scope note 2**: "shortest path of task handoffs between two agents" is
//! answered as graph reachability between the two agent nodes (via shared
//! tasks/tools, direction-agnostic) — the relational schema has no
//! reassignment/handoff edge (`TaskRow.agent_id` is fixed at creation), so
//! there is no dedicated "handoff" edge type to path over. If task
//! reassignment is added to `RelationalStore` later, a `reassigned` edge type
//! here would make that query literal rather than approximate.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use tpt_keystone::graph::Direction;
use tpt_keystone::storage::database::Database;

use super::keystone_relational::{KeystoneRelationalStore, EDGES_TABLE};

const FROM_COLUMN: &str = "from_key";
const TO_COLUMN: &str = "to_key";
const TYPE_COLUMN: &str = "edge_type";

/// Keystone Plexus-backed view over the agent/task/tool graph.
pub struct KeystoneRelationshipGraph {
    db: Arc<Database>,
    /// `edge_generation` the index was last built from; `None` before the
    /// first build.
    built_at_generation: AtomicU64,
}

const NEVER_BUILT: u64 = u64::MAX;

impl KeystoneRelationshipGraph {
    pub fn new(db: Arc<Database>) -> Self {
        Self {
            db,
            built_at_generation: AtomicU64::new(NEVER_BUILT),
        }
    }

    /// Rebuild the Plexus adjacency index from `locus_edges` if it hasn't
    /// been built yet, or edges were written since the last build.
    fn ensure_built(&self, rel: &KeystoneRelationalStore) -> Result<()> {
        let current = rel.edge_generation();
        if self.built_at_generation.load(Ordering::Acquire) == current {
            return Ok(());
        }
        self.db
            .create_graph_index(EDGES_TABLE, FROM_COLUMN, TO_COLUMN, Some(TYPE_COLUMN))
            .context("build locus_edges graph index")?;
        self.built_at_generation.store(current, Ordering::Release);
        Ok(())
    }

    fn strip_prefix<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
        key.strip_prefix(prefix)
    }

    /// Tools agent `agent_id` has ever routed a task through (agent ->
    /// task -> tool, real 2-hop BFS over the Plexus index).
    pub fn tools_for_agent(
        &self,
        rel: &KeystoneRelationalStore,
        agent_id: &str,
    ) -> Result<Vec<String>> {
        self.ensure_built(rel)?;
        let start = format!("agent:{agent_id}");
        let hits = self
            .db
            .graph_bfs(
                EDGES_TABLE,
                FROM_COLUMN,
                start.as_bytes(),
                2,
                Direction::Out,
            )
            .ok_or_else(|| anyhow::anyhow!("graph index for {EDGES_TABLE} missing"))?;
        let mut tools: Vec<String> = hits
            .into_iter()
            .filter_map(|(key, _depth)| String::from_utf8(key).ok())
            .filter_map(|key| Self::strip_prefix(&key, "tool:").map(str::to_string))
            .collect();
        tools.sort();
        tools.dedup();
        Ok(tools)
    }

    /// Agents that have ever routed a task through `tool` (reverse 2-hop
    /// BFS: tool <- task <- agent).
    pub fn agents_using_tool(
        &self,
        rel: &KeystoneRelationalStore,
        tool: &str,
    ) -> Result<Vec<String>> {
        self.ensure_built(rel)?;
        let start = format!("tool:{tool}");
        let hits = self
            .db
            .graph_bfs(EDGES_TABLE, FROM_COLUMN, start.as_bytes(), 2, Direction::In)
            .ok_or_else(|| anyhow::anyhow!("graph index for {EDGES_TABLE} missing"))?;
        let mut agents: Vec<String> = hits
            .into_iter()
            .filter_map(|(key, _depth)| String::from_utf8(key).ok())
            .filter_map(|key| Self::strip_prefix(&key, "agent:").map(str::to_string))
            .collect();
        agents.sort();
        agents.dedup();
        Ok(agents)
    }

    /// Direct neighbors of a `"agent:x"`/`"task:x"`/`"tool:x"` node key, as
    /// `(neighbor_key, edge_type)` pairs.
    pub fn neighbors(
        &self,
        rel: &KeystoneRelationalStore,
        key: &str,
        dir: Direction,
    ) -> Result<Vec<(String, Option<String>)>> {
        self.ensure_built(rel)?;
        let hits = self
            .db
            .graph_neighbors(EDGES_TABLE, FROM_COLUMN, key.as_bytes(), dir)
            .ok_or_else(|| anyhow::anyhow!("graph index for {EDGES_TABLE} missing"))?;
        Ok(hits
            .into_iter()
            .filter_map(|(k, rel_type)| String::from_utf8(k).ok().map(|k| (k, rel_type)))
            .collect())
    }

    /// Shortest path (direction-agnostic reachability) between two node
    /// keys. `Ok(None)` means the index exists but no path was found;
    /// `Err` means the graph index or an endpoint node doesn't exist.
    pub fn path_between(
        &self,
        rel: &KeystoneRelationalStore,
        from_key: &str,
        to_key: &str,
    ) -> Result<Option<Vec<String>>> {
        self.ensure_built(rel)?;
        let found = self
            .db
            .graph_shortest_path(
                EDGES_TABLE,
                FROM_COLUMN,
                from_key.as_bytes(),
                to_key.as_bytes(),
                Direction::Both,
            )
            .ok_or_else(|| {
                anyhow::anyhow!("graph index or endpoint node missing for {from_key} / {to_key}")
            })?;
        Ok(found.map(|path| {
            path.into_iter()
                .filter_map(|k| String::from_utf8(k).ok())
                .collect()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persistence::keystone_relational::KeystoneRelationalStore;
    use std::time::Duration;
    use tempfile::TempDir;
    use tpt_keystone::storage::config::{NodeRole, UdfConfig};
    use tpt_keystone::storage::lease::LeaseManager;
    use tpt_keystone::storage::objectstore::{LocalFsObjectStore, ObjectStore};

    fn open_db(dir: &std::path::Path) -> Arc<Database> {
        std::fs::create_dir_all(dir).unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFsObjectStore::open(dir).unwrap());
        let lease_mgr = LeaseManager::new(
            store.clone(),
            "locus-graph-test",
            format!("locus-graph-test-{:08x}", rand::random::<u32>()),
            Duration::from_secs(30),
        );
        lease_mgr.try_acquire().unwrap();
        let lease = lease_mgr.handle();
        Arc::new(Database::open(dir, store, lease, NodeRole::Writer, UdfConfig::default()).unwrap())
    }

    #[test]
    fn plexus_graph_answers_relationship_queries() {
        let dir = TempDir::new().unwrap();
        let db = open_db(dir.path());
        let rel = KeystoneRelationalStore::open(db.clone()).unwrap();

        rel.register_agent("a1", "coder", &[]).unwrap();
        rel.register_agent("a2", "researcher", &[]).unwrap();
        rel.create_task("t1", "a1", "code", "Idle").unwrap();
        rel.create_task("t2", "a2", "research", "Idle").unwrap();
        rel.record_tool_call("c1", "t1", "a1", "code_exec", true)
            .unwrap();
        rel.record_tool_call("c2", "t2", "a2", "web_search", true)
            .unwrap();

        let graph = KeystoneRelationshipGraph::new(db);

        assert_eq!(
            graph.tools_for_agent(&rel, "a1").unwrap(),
            vec!["code_exec".to_string()]
        );
        assert_eq!(
            graph.agents_using_tool(&rel, "code_exec").unwrap(),
            vec!["a1".to_string()]
        );

        // a1 -> t1 -> code_exec is reachable (3-node path).
        let path = graph
            .path_between(&rel, "agent:a1", "tool:code_exec")
            .unwrap();
        assert_eq!(path.unwrap().len(), 3);

        // a1 and a2 never share a task/tool, so unreachable.
        let unreachable = graph.path_between(&rel, "agent:a1", "agent:a2").unwrap();
        assert!(unreachable.is_none());
    }

    #[test]
    fn rebuilds_after_new_edges_without_explicit_refresh() {
        let dir = TempDir::new().unwrap();
        let db = open_db(dir.path());
        let rel = KeystoneRelationalStore::open(db.clone()).unwrap();
        rel.register_agent("a1", "coder", &[]).unwrap();
        rel.create_task("t1", "a1", "code", "Idle").unwrap();

        let graph = KeystoneRelationshipGraph::new(db);
        assert!(graph.tools_for_agent(&rel, "a1").unwrap().is_empty());

        rel.record_tool_call("c1", "t1", "a1", "code_exec", true)
            .unwrap();
        // A fresh query call detects the new edge_generation and rebuilds.
        assert_eq!(
            graph.tools_for_agent(&rel, "a1").unwrap(),
            vec!["code_exec".to_string()]
        );
    }
}
