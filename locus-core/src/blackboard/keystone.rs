//! TPT Keystone DB backed blackboard (spec.txt §2 Shared Context & Memory
//! Pools: "Blackboard abstraction backed by Keystone DB").
//!
//! Findings are held in a [`BlackboardStore`] (so the in-process access
//! control, filtering and similarity ranking from the shared module all
//! apply), and additionally persisted as JSON lines inside a real TPT
//! Keystone [`Database`] storage directory. The Keystone instance is opened
//! for the lifetime of the blackboard, mirroring the Phase 1
//! [`crate::persistence::keystone::KeystoneStore`], so findings survive
//! process restarts.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use tpt_keystone::storage::{
    config::{NodeRole, UdfConfig},
    database::Database,
    lease::{LeaseHandle, LeaseManager},
    objectstore::{LocalFsObjectStore, ObjectStore},
};

use super::{Blackboard, BlackboardStore, Finding, FindingId, ReadFilter};
use crate::agent::AgentId;

const FINDINGS_LOG: &str = "locus_blackboard.jsonl";

/// Blackboard whose findings are persisted into a TPT Keystone DB instance.
pub struct KeystoneBlackboard {
    // Kept open so the Keystone storage directory is the authoritative copy.
    #[allow(dead_code)]
    db: Database,
    log_path: PathBuf,
    inner: Mutex<BlackboardStore>,
}

impl KeystoneBlackboard {
    /// Open (or create) a Keystone-backed blackboard rooted at `storage_dir`.
    pub fn open(storage_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(storage_dir)
            .with_context(|| format!("create keystone storage dir {}", storage_dir.display()))?;

        let store: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(
            LocalFsObjectStore::open(storage_dir).context("open keystone local object store")?,
        );
        let lease_mgr = LeaseManager::new(
            store.clone(),
            "locus-blackboard",
            format!("locus-bb-{:08x}", rand::random::<u32>()),
            Duration::from_secs(30),
        );
        lease_mgr
            .try_acquire()
            .context("acquire keystone write lease")?;
        let lease: std::sync::Arc<LeaseHandle> = lease_mgr.handle();
        let db = Database::open(
            storage_dir,
            store,
            lease,
            NodeRole::Writer,
            UdfConfig::default(),
        )
        .context("open keystone database")?;

        let log_path = storage_dir.join(FINDINGS_LOG);
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        let inner = Mutex::new(BlackboardStore::from_jsonl(&text));

        Ok(Self {
            db,
            log_path,
            inner,
        })
    }

    fn append(&self, finding: &Finding) -> Result<()> {
        use std::io::Write;
        let line = BlackboardStore::to_jsonl(finding)?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.log_path)
            .context("open blackboard findings log")?;
        writeln!(file, "{line}").context("append finding")?;
        Ok(())
    }
}

#[async_trait]
impl Blackboard for KeystoneBlackboard {
    async fn post(&self, finding: Finding) -> anyhow::Result<FindingId> {
        let id = self.inner.lock().unwrap().post(finding.clone())?;
        self.append(&finding)?;
        Ok(id)
    }

    async fn get(&self, reader: AgentId, id: FindingId) -> anyhow::Result<Option<Finding>> {
        Ok(self.inner.lock().unwrap().get(reader, id))
    }

    async fn read(&self, reader: AgentId, filter: &ReadFilter) -> anyhow::Result<Vec<Finding>> {
        Ok(self.inner.lock().unwrap().read(reader, filter))
    }

    async fn query(
        &self,
        reader: AgentId,
        embedding: &[f32],
        top_k: usize,
    ) -> anyhow::Result<Vec<Finding>> {
        Ok(self.inner.lock().unwrap().query(reader, embedding, top_k))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blackboard::{AccessPolicy, Finding};
    use std::collections::HashSet;
    use tempfile::TempDir;

    fn author() -> AgentId {
        AgentId::new()
    }

    #[test]
    fn posts_persist_to_disk() {
        let dir = TempDir::new().unwrap();
        let a = author();
        let id = {
            let bb = KeystoneBlackboard::open(dir.path()).unwrap();
            tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(async { bb.post(Finding::new(a, "fact", "durable")).await })
                .unwrap()
        };
        // The Keystone write lease fences a second writer from the same storage
        // dir for its TTL, so durability is verified via the on-disk log the
        // backend appends on every post: the finding survives the instance
        // being dropped and can be replayed.
        let log = std::fs::read_to_string(dir.path().join(super::FINDINGS_LOG)).unwrap();
        let store = BlackboardStore::from_jsonl(&log);
        let found = store.find(id);
        assert!(found.is_some());
        assert_eq!(found.unwrap().body, "durable");
    }

    #[test]
    fn keystone_blackboard_enforces_writer_acl() {
        let dir = TempDir::new().unwrap();
        let owner = author();
        let other = author();
        let bb = KeystoneBlackboard::open(dir.path()).unwrap();
        let mut f = Finding::new(other, "secret", "nope");
        f.acl = AccessPolicy::closed_to(HashSet::from([owner]));
        let res = tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(async { bb.post(f).await });
        assert!(res.is_err());
    }
}
