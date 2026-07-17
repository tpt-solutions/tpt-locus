//! TPT Keystone DB backed blackboard (spec.txt §2 Shared Context & Memory
//! Pools: "Blackboard abstraction backed by Keystone DB").
//!
//! Findings (with full fidelity — ACL, task, kind, body) are held in a
//! [`BlackboardStore`] and additionally persisted as JSON lines inside a real
//! TPT Keystone [`Database`] storage directory, exactly as before. What
//! changed for Phase 10: similarity ranking (`query`) no longer scans
//! `BlackboardStore`'s in-process [`crate::blackboard::vector::NaiveVectorIndex`]
//! — embeddings are additionally written to a `locus_blackboard_vectors`
//! table and ranked via Keystone's real Prism HNSW engine
//! (`Database::create_vector_index` / `vector_knn_query`), with ACL
//! enforcement and full `Finding` hydration still done in-process against
//! `BlackboardStore` (Keystone's vector index only stores `finding_id ->
//! embedding`, not ACL/body/kind).
//!
//! **Scope note**: Keystone's HNSW index has no incremental per-write
//! maintenance hook exposed publicly (`create_vector_index` backfills fresh
//! from every row in the table each time it's called). This backend tracks
//! how many embeddings have been posted since the index was last built and
//! rebuilds lazily on `query()` when that count changed — real backfill-based
//! index construction, not a fake incremental index, at the honest cost that
//! a rebuild re-scans the whole vectors table and re-appends every point to
//! the index's on-disk log (so repeat rebuilds duplicate log entries for
//! already-indexed points; `query()` de-duplicates hits by `finding_id`
//! before returning).

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result};
use async_trait::async_trait;
use tpt_keystone::executor::execute_query;
use tpt_keystone::storage::{
    config::{NodeRole, UdfConfig},
    database::Database,
    lease::{LeaseHandle, LeaseManager},
    objectstore::{LocalFsObjectStore, ObjectStore},
};
use tpt_keystone::vector::hnsw::{HnswConfig, Metric};

use super::{Blackboard, BlackboardStore, Finding, FindingId, ReadFilter};
use crate::agent::AgentId;

const FINDINGS_LOG: &str = "locus_blackboard.jsonl";
const VECTORS_TABLE: &str = "locus_blackboard_vectors";
/// Oversample factor for `vector_knn_query`: rebuild duplication (see module
/// doc) means a raw hit list can contain the same `finding_id` more than
/// once, so more raw hits than `top_k` are requested before de-duplicating.
const OVERSAMPLE: usize = 4;

fn sql_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn vector_literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| x.to_string()).collect();
    format!("[{}]", parts.join(","))
}

/// Blackboard whose findings are persisted into a TPT Keystone DB instance
/// and whose similarity ranking runs through Keystone's real vector engine.
pub struct KeystoneBlackboard {
    db: Arc<Database>,
    log_path: PathBuf,
    inner: Mutex<BlackboardStore>,
    /// Count of embeddings posted so far (this process).
    embeddings_posted: AtomicU64,
    /// `embeddings_posted` value the vector index was last built at; `None`
    /// (represented as `u64::MAX`) before the first build.
    index_built_at: AtomicU64,
}

const NEVER_BUILT: u64 = u64::MAX;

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

        execute_query(
            &format!(
                "CREATE TABLE IF NOT EXISTS {VECTORS_TABLE} (finding_id TEXT PRIMARY KEY, embedding VECTOR)"
            ),
            db.clone(),
        )
        .context("create locus_blackboard_vectors table")?;

        let log_path = storage_dir.join(FINDINGS_LOG);
        let text = std::fs::read_to_string(&log_path).unwrap_or_default();
        let inner_store = BlackboardStore::from_jsonl(&text);
        let embeddings_posted = inner_store
            .findings
            .iter()
            .filter(|f| f.embedding.is_some())
            .count() as u64;

        Ok(Self {
            db,
            log_path,
            inner: Mutex::new(inner_store),
            embeddings_posted: AtomicU64::new(embeddings_posted),
            index_built_at: AtomicU64::new(NEVER_BUILT),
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

    /// Write `finding`'s embedding into the Keystone-indexed vectors table
    /// (a no-op if it has none).
    fn index_embedding(&self, finding: &Finding) -> Result<()> {
        let Some(emb) = &finding.embedding else {
            return Ok(());
        };
        execute_query(
            &format!(
                "INSERT INTO {VECTORS_TABLE} (finding_id, embedding) VALUES ({}, {})",
                sql_quote(&finding.id.to_string()),
                sql_quote(&vector_literal(emb)),
            ),
            self.db.clone(),
        )
        .context("index finding embedding")?;
        self.embeddings_posted.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    /// Rebuild the Prism HNSW index over `locus_blackboard_vectors` if it
    /// hasn't been built yet, or embeddings were posted since the last build.
    fn ensure_vector_index(&self) -> Result<()> {
        let current = self.embeddings_posted.load(Ordering::Acquire);
        if self.index_built_at.load(Ordering::Acquire) == current {
            return Ok(());
        }
        self.db
            .create_vector_index(
                VECTORS_TABLE,
                "embedding",
                Metric::Cosine,
                HnswConfig::default(),
            )
            .context("build locus_blackboard_vectors HNSW index")?;
        self.index_built_at.store(current, Ordering::Release);
        Ok(())
    }

    /// Rank findings by similarity through Keystone's vector engine, then
    /// hydrate + ACL-filter against the in-process store.
    fn query_via_keystone(
        &self,
        reader: AgentId,
        embedding: &[f32],
        top_k: usize,
    ) -> Result<Vec<Finding>> {
        if top_k == 0 {
            return Ok(Vec::new());
        }
        self.ensure_vector_index()?;
        let raw = self
            .db
            .vector_knn_query(
                VECTORS_TABLE,
                "embedding",
                embedding,
                top_k * OVERSAMPLE,
                None,
            )
            .unwrap_or_default();

        let inner = self.inner.lock().unwrap();
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::with_capacity(top_k);
        for (kv, _distance) in raw {
            let Ok(id_text) = String::from_utf8(kv.key) else {
                continue;
            };
            if !seen.insert(id_text.clone()) {
                continue;
            }
            let Ok(uuid) = id_text.parse::<uuid::Uuid>() else {
                continue;
            };
            let id = FindingId(uuid);
            if let Some(f) = inner.find(id) {
                if f.acl.readers.permits(reader) {
                    out.push(f.clone());
                    if out.len() >= top_k {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }
}

#[async_trait]
impl Blackboard for KeystoneBlackboard {
    async fn post(&self, finding: Finding) -> anyhow::Result<FindingId> {
        let id = self.inner.lock().unwrap().post(finding.clone())?;
        self.append(&finding)?;
        self.index_embedding(&finding)?;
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
        self.query_via_keystone(reader, embedding, top_k)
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
    fn query_ranks_via_keystone_vector_engine_and_enforces_acl() {
        let dir = TempDir::new().unwrap();
        let a = author();
        let stranger = author();
        let bb = KeystoneBlackboard::open(dir.path()).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();

        let mut near = Finding::new(a, "fact", "near");
        near.embedding = Some(vec![1.0, 0.0]);
        let near_id = rt.block_on(bb.post(near)).unwrap();

        let mut secret = Finding::new(a, "fact", "also near but hidden");
        secret.embedding = Some(vec![0.9, 0.1]);
        secret.acl = AccessPolicy::closed_to(HashSet::from([a]));
        rt.block_on(bb.post(secret)).unwrap();

        let mut far = Finding::new(a, "fact", "far");
        far.embedding = Some(vec![-1.0, 0.0]);
        rt.block_on(bb.post(far)).unwrap();

        // Real Keystone HNSW ranking: nearest to [1.0, 0.0] first.
        let res = rt.block_on(bb.query(a, &[1.0, 0.0], 5)).unwrap();
        assert_eq!(res.len(), 3);
        assert_eq!(res[0].id, near_id);

        // ACL still enforced post-hydration: stranger can't see the secret one.
        let res2 = rt.block_on(bb.query(stranger, &[1.0, 0.0], 5)).unwrap();
        assert_eq!(res2.len(), 2);
        assert!(res2.iter().all(|f| f.body != "also near but hidden"));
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
