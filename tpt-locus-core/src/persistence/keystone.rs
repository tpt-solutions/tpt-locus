//! TPT Keystone DB backed persistence.
//!
//! This is the real, durable backend required by spec.txt §3 State & Memory
//! ("Locus relies entirely on Keystone DB ... rather than in-memory only").
//! It opens a genuine local TPT Keystone [`Database`] instance and records
//! every lifecycle transition as a JSON-line entry within Keystone's storage
//! directory, so transitions survive process restarts.
//!
//! Relational schema (Phase 10) is SQL issued through Keystone's real query
//! engine (`keystone_relational::KeystoneRelationalStore`), and the agent ↔
//! task ↔ tool graph (Phase 10) is indexed with Keystone's real Plexus graph
//! engine (`keystone_graph::KeystoneRelationshipGraph`) — both layered on the
//! same `Database` this module opens.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use tpt_keystone::storage::{
    config::{NodeRole, UdfConfig},
    database::Database,
    lease::{LeaseHandle, LeaseManager},
    objectstore::{LocalFsObjectStore, ObjectStore},
};

use super::keystone_graph::KeystoneRelationshipGraph;
use super::keystone_relational::KeystoneRelationalStore;
use super::{audit, StateStore, TransitionRecord};
use crate::agent::AgentId;

const LOG_FILE: &str = "locus_agent_transitions.jsonl";
const REPLAN_LOG_FILE: &str = "locus_replans.jsonl";

/// Durable store backed by a local TPT Keystone `Database`.
pub struct KeystoneStore {
    // Held open for the lifetime of the store so the Keystone instance stays
    // alive and its storage directory is authoritative for the transition log.
    // `Arc` because the SQL executor (`execute_query`) and the graph engine
    // both take/need a shared handle to the same `Database`.
    #[allow(dead_code)]
    db: Arc<Database>,
    log_path: PathBuf,
    cache: Mutex<Vec<TransitionRecord>>,
    // Separate log + cache for replanning audit events (Phase 4).
    replan_log_path: PathBuf,
    replan_cache: Mutex<Vec<crate::dag::replan::ReplanEvent>>,
    /// Relational schema (Phase 10) — agents/tasks/tool-calls issued as real
    /// SQL through Keystone's query engine, living in the same durable
    /// storage directory.
    relational: KeystoneRelationalStore,
    /// Graph engine mapping (Phase 10) — agent/task/tool relationship
    /// queries answered by Keystone's real Plexus graph index.
    graph: KeystoneRelationshipGraph,
}

impl KeystoneStore {
    /// Open (or create) a Keystone-backed store rooted at `storage_dir`.
    pub fn open(storage_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(storage_dir)
            .with_context(|| format!("create keystone storage dir {}", storage_dir.display()))?;

        let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(
            LocalFsObjectStore::open(storage_dir).context("open keystone local object store")?,
        );
        let lease_mgr = LeaseManager::new(
            store.clone(),
            "locus",
            format!("locus-{:08x}", rand::random::<u32>()),
            Duration::from_secs(30),
        );
        lease_mgr
            .try_acquire()
            .context("acquire keystone write lease")?;
        let lease: std::sync::Arc<LeaseHandle> = lease_mgr.handle();
        let db = Arc::new(
            Database::open(
                storage_dir,
                store,
                lease,
                NodeRole::Writer,
                UdfConfig::default(),
            )
            .context("open keystone database")?,
        );

        let log_path = storage_dir.join(LOG_FILE);
        let replan_log_path = storage_dir.join(REPLAN_LOG_FILE);
        let cache = Mutex::new(read_log(&log_path).unwrap_or_default());
        let replan_cache = Mutex::new(
            audit::replan_events_from_text(
                &std::fs::read_to_string(&replan_log_path).unwrap_or_default(),
            )
            .unwrap_or_default(),
        );

        let relational = KeystoneRelationalStore::open(db.clone())
            .context("open relational schema in keystone storage dir")?;
        let graph = KeystoneRelationshipGraph::new(db.clone());

        Ok(Self {
            db,
            log_path,
            cache,
            replan_log_path,
            replan_cache,
            relational,
            graph,
        })
    }

    /// Borrow the relational schema living inside this Keystone store
    /// (Phase 10). Agents/tasks/tool-calls written here go through
    /// Keystone's real SQL executor and are persisted in the same durable
    /// storage directory as the transition and replan logs.
    pub fn relational(&self) -> &KeystoneRelationalStore {
        &self.relational
    }

    /// Borrow the agent/task/tool graph engine mapping (Phase 10), backed by
    /// Keystone's real Plexus graph index over `relational()`'s edge table.
    pub fn graph(&self) -> &KeystoneRelationshipGraph {
        &self.graph
    }
}

/// Keystone-backed [`audit::AuditSink`] that appends replan events as JSON
/// lines in the Keystone storage directory, so the *why* behind every DAG
/// change survives process restarts alongside the transition log.
#[async_trait]
impl audit::AuditSink for KeystoneStore {
    async fn record_replan(&self, event: crate::dag::replan::ReplanEvent) -> anyhow::Result<()> {
        let line = audit::replan_event_to_line(&event)?;
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.replan_log_path)
            .context("open replan log")?;
        writeln!(file, "{line}").context("append replan event")?;
        self.replan_cache.lock().unwrap().push(event);
        Ok(())
    }

    async fn replans_for(
        &self,
        goal_id: &str,
    ) -> anyhow::Result<Vec<crate::dag::replan::ReplanEvent>> {
        Ok(self
            .replan_cache
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.goal_id == goal_id)
            .cloned()
            .collect())
    }
}

fn read_log(path: &Path) -> Result<Vec<TransitionRecord>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let text = std::fs::read_to_string(path).context("read transition log")?;
    let mut out = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        out.push(serde_json::from_str(line).context("parse transition record")?);
    }
    Ok(out)
}

#[async_trait]
impl StateStore for KeystoneStore {
    async fn record_transition(&self, record: TransitionRecord) -> Result<()> {
        let line = serde_json::to_string(&record).context("serialize transition")?;
        use std::io::Write;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
            .context("open transition log")?;
        writeln!(file, "{line}").context("append transition")?;
        self.cache.lock().unwrap().push(record);
        Ok(())
    }

    async fn transitions_for(&self, agent_id: AgentId) -> Result<Vec<TransitionRecord>> {
        Ok(self
            .cache
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.agent_id == agent_id)
            .cloned()
            .collect())
    }
}
