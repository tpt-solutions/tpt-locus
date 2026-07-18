//! Shared "blackboard" for inter-agent findings (spec.txt §2 Shared Context
//! & Memory Pools).
//!
//! Agents post findings (facts, questions, partial results); other agents read
//! or vector-query them. Every entry carries an [`AccessPolicy`] so the
//! orchestrator can restrict which agents/tasks see which findings, and an
//! optional embedding for similarity retrieval.
//!
//! [`BlackboardStore`] holds the actual state and ranking logic; the two
//! backends [`MemoryBlackboard`] (default) and
//! [`keystone::KeystoneBlackboard`] (feature `keystone`) wrap it, differing
//! only in whether findings are persisted to a TPT Keystone DB instance.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::agent::AgentId;
use crate::blackboard::vector::VectorIndex;
use crate::dag::TaskId;

pub mod context;
#[cfg(feature = "keystone")]
pub mod keystone;
pub mod vector;

/// Stable id for a blackboard finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FindingId(pub Uuid);

impl FindingId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for FindingId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for FindingId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Who is allowed to read or write a finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum AccessScope {
    /// Any registered agent.
    AnyAgent,
    /// Only the listed agents.
    Agents(HashSet<AgentId>),
}

impl AccessScope {
    pub fn open() -> Self {
        AccessScope::AnyAgent
    }

    pub fn closed_to(agents: HashSet<AgentId>) -> Self {
        AccessScope::Agents(agents)
    }

    /// Whether `agent` is permitted by this scope.
    pub fn permits(&self, agent: AgentId) -> bool {
        match self {
            AccessScope::AnyAgent => true,
            AccessScope::Agents(set) => set.contains(&agent),
        }
    }
}

/// Read/write access control for a single finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessPolicy {
    pub readers: AccessScope,
    pub writers: AccessScope,
}

impl AccessPolicy {
    /// Fully open: any agent may read or write.
    pub fn open() -> Self {
        Self {
            readers: AccessScope::open(),
            writers: AccessScope::open(),
        }
    }

    /// Restrict both readers and writers to a specific agent set.
    pub fn closed_to(agents: HashSet<AgentId>) -> Self {
        Self {
            readers: AccessScope::closed_to(agents.clone()),
            writers: AccessScope::closed_to(agents),
        }
    }
}

/// A single posted finding on the blackboard.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Finding {
    pub id: FindingId,
    pub author: AgentId,
    /// Task this finding pertains to, if any (used for task-scoped reads).
    pub task: Option<TaskId>,
    /// Free-form category ("fact", "question", "result", ...).
    pub kind: String,
    /// The finding payload.
    pub body: String,
    /// Optional embedding for similarity retrieval.
    pub embedding: Option<Vec<f32>>,
    /// Unix epoch milliseconds when posted.
    pub created_ms: u64,
    pub acl: AccessPolicy,
}

impl Finding {
    /// Create a fresh, open-access finding. `created_ms` is stamped now.
    pub fn new(author: AgentId, kind: impl Into<String>, body: impl Into<String>) -> Self {
        Self {
            id: FindingId::new(),
            author,
            task: None,
            kind: kind.into(),
            body: body.into(),
            embedding: None,
            created_ms: now_ms(),
            acl: AccessPolicy::open(),
        }
    }
}

/// Filter for [`Blackboard::read`].
#[derive(Debug, Clone, Default)]
pub struct ReadFilter {
    pub task: Option<TaskId>,
    pub kinds: Option<HashSet<String>>,
    pub limit: Option<usize>,
}

/// The blackboard contract. All methods are async to accommodate the
/// Keystone-backed implementation.
#[async_trait]
pub trait Blackboard: Send + Sync {
    /// Post a finding. The author must be permitted by the finding's
    /// `acl.writers`, otherwise the post is rejected.
    async fn post(&self, finding: Finding) -> anyhow::Result<FindingId>;

    /// Fetch a single finding by id (access-controlled).
    async fn get(&self, reader: AgentId, id: FindingId) -> anyhow::Result<Option<Finding>>;

    /// List findings visible to `reader`, newest first, after applying the
    /// optional task/kind/limit filter.
    async fn read(&self, reader: AgentId, filter: &ReadFilter) -> anyhow::Result<Vec<Finding>>;

    /// Return the `top_k` findings most similar to `embedding` that `reader`
    /// is allowed to see.
    async fn query(
        &self,
        reader: AgentId,
        embedding: &[f32],
        top_k: usize,
    ) -> anyhow::Result<Vec<Finding>>;
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The backend-agnostic store shared by every [`Blackboard`] implementation.
///
/// Holds findings + an in-process vector index and implements the access
/// control, filtering and similarity-ranking logic once. Backends wrap a
/// `Mutex<BlackboardStore>` and differ only in whether/where they persist.
#[derive(Debug, Default)]
pub struct BlackboardStore {
    pub findings: Vec<Finding>,
    pub index: vector::NaiveVectorIndex,
}

impl BlackboardStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Load a store from a JSON-lines findings log (used by the Keystone
    /// backend on open). Missing/empty files yield an empty store.
    pub fn from_jsonl(text: &str) -> Self {
        let mut store = Self::new();
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            if let Ok(f) = serde_json::from_str::<Finding>(line) {
                if let Some(emb) = &f.embedding {
                    store.index.upsert(f.id, emb);
                }
                store.findings.push(f);
            }
        }
        store
    }

    /// Serialize a single finding as one JSON line (used to persist findings
    /// to a log file by the Keystone backend).
    pub fn to_jsonl(finding: &Finding) -> anyhow::Result<String> {
        Ok(serde_json::to_string(finding)?)
    }

    /// Fetch one finding by id regardless of ACL (used by the
    /// Keystone backend to persist after a post).
    pub fn find(&self, id: FindingId) -> Option<&Finding> {
        self.findings.iter().find(|f| f.id == id)
    }

    /// Post a finding. Assigns an id and timestamp if missing, enforces the
    /// writer ACL, and indexes the embedding for later similarity queries.
    pub fn post(&mut self, mut finding: Finding) -> anyhow::Result<FindingId> {
        if !finding.acl.writers.permits(finding.author) {
            anyhow::bail!(
                "agent {} is not permitted to write finding {}",
                finding.author,
                finding.id
            );
        }
        if finding.id == FindingId::default() {
            finding.id = FindingId::new();
        }
        finding.created_ms = now_ms();
        let id = finding.id;
        if let Some(emb) = &finding.embedding {
            self.index.upsert(id, emb);
        }
        self.findings.push(finding);
        Ok(id)
    }

    /// Fetch one finding by id, enforcing the reader ACL.
    pub fn get(&self, reader: AgentId, id: FindingId) -> Option<Finding> {
        self.findings
            .iter()
            .find(|f| f.id == id && f.acl.readers.permits(reader))
            .cloned()
    }

    /// List findings visible to `reader`, newest first, filtered.
    pub fn read(&self, reader: AgentId, filter: &ReadFilter) -> Vec<Finding> {
        let mut out: Vec<Finding> = self
            .findings
            .iter()
            .filter(|f| f.acl.readers.permits(reader))
            .filter(|f| filter.task.is_none_or(|t| f.task == Some(t)))
            .filter(|f| filter.kinds.as_ref().is_none_or(|ks| ks.contains(&f.kind)))
            .cloned()
            .collect();
        out.sort_by_key(|f| std::cmp::Reverse(f.created_ms));
        if let Some(limit) = filter.limit {
            out.truncate(limit);
        }
        out
    }

    /// The `top_k` findings most similar to `embedding` that `reader` may see.
    pub fn query(&self, reader: AgentId, embedding: &[f32], top_k: usize) -> Vec<Finding> {
        let scored = self.index.search(embedding, top_k);
        let mut out = Vec::with_capacity(scored.len());
        for s in scored {
            if let Some(f) = self.findings.iter().find(|f| f.id == s.id) {
                if f.acl.readers.permits(reader) {
                    out.push(f.clone());
                }
            }
        }
        out
    }
}

/// In-memory blackboard used by tests and the single-process demo.
#[derive(Debug, Default)]
pub struct MemoryBlackboard {
    inner: Mutex<BlackboardStore>,
}

impl MemoryBlackboard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Expose the inner store (used by tests/integration).
    pub fn store(&self) -> std::sync::MutexGuard<'_, BlackboardStore> {
        self.inner.lock().unwrap()
    }
}

#[async_trait]
impl Blackboard for MemoryBlackboard {
    async fn post(&self, finding: Finding) -> anyhow::Result<FindingId> {
        self.inner.lock().unwrap().post(finding)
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
    use crate::blackboard::vector::cosine;

    fn agent() -> AgentId {
        AgentId::new()
    }

    #[test]
    fn open_findings_visible_to_anyone() {
        let bb = MemoryBlackboard::new();
        let a = agent();
        let b = agent();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let id = bb
                .post(Finding::new(a, "fact", "the sky is blue"))
                .await
                .unwrap();
            let got = bb.get(b, id).await.unwrap(); // b is a different agent
            assert!(got.is_some());
            let list = bb.read(b, &ReadFilter::default()).await.unwrap();
            assert_eq!(list.len(), 1);
        });
    }

    #[test]
    fn access_control_blocks_unauthorized_readers() {
        let bb = MemoryBlackboard::new();
        let author = agent();
        let stranger = agent();
        let mut f = Finding::new(author, "secret", "do not share");
        f.acl = AccessPolicy::closed_to(HashSet::from([author]));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let id = bb.post(f).await.unwrap();
            assert!(bb.get(stranger, id).await.unwrap().is_none());
            assert!(bb
                .read(stranger, &ReadFilter::default())
                .await
                .unwrap()
                .is_empty());
            // Author can still see it.
            assert!(bb.get(author, id).await.unwrap().is_some());
        });
    }

    #[test]
    fn writer_scope_is_enforced() {
        let bb = MemoryBlackboard::new();
        let author = agent();
        let other = agent();
        let mut f = Finding::new(other, "fact", "should be rejected");
        f.acl = AccessPolicy::closed_to(HashSet::from([author]));
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            assert!(bb.post(f).await.is_err());
        });
    }

    #[test]
    fn read_filters_by_task_kind_and_limit() {
        let bb = MemoryBlackboard::new();
        let a = agent();
        let t1 = TaskId::new();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            bb.post({
                let mut f = Finding::new(a, "fact", "f1");
                f.task = Some(t1);
                f
            })
            .await
            .unwrap();
            bb.post(Finding::new(a, "question", "q1")).await.unwrap();

            let by_task = bb
                .read(
                    a,
                    &ReadFilter {
                        task: Some(t1),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(by_task.len(), 1);

            let by_kind = bb
                .read(
                    a,
                    &ReadFilter {
                        kinds: Some(HashSet::from(["question".into()])),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(by_kind.len(), 1);
            assert_eq!(by_kind[0].kind, "question");

            let limited = bb
                .read(
                    a,
                    &ReadFilter {
                        limit: Some(1),
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            assert_eq!(limited.len(), 1);
        });
    }

    #[test]
    fn query_ranks_by_similarity_and_respects_acl() {
        let bb = MemoryBlackboard::new();
        let a = agent();
        let stranger = agent();
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let mut open = Finding::new(a, "fact", "near");
            open.embedding = Some(vec![1.0, 0.0]);
            let open_id = bb.post(open).await.unwrap();

            let mut secret = Finding::new(a, "fact", "also near but hidden");
            secret.embedding = Some(vec![1.0, 0.05]);
            secret.acl = AccessPolicy::closed_to(HashSet::from([a]));
            bb.post(secret).await.unwrap();

            let res = bb.query(a, &[1.0, 0.0], 5).await.unwrap();
            assert_eq!(res.len(), 2);
            assert_eq!(res[0].id, open_id); // highest similarity first

            let res2 = bb.query(stranger, &[1.0, 0.0], 5).await.unwrap();
            assert_eq!(res2.len(), 1);
            assert_eq!(res2[0].id, open_id);
        });
    }

    #[test]
    fn from_jsonl_round_trips() {
        let a = agent();
        let mut f = Finding::new(a, "fact", "persisted");
        f.embedding = Some(vec![0.0, 1.0]);
        let line = BlackboardStore::to_jsonl(&f).unwrap();
        let store = BlackboardStore::from_jsonl(&line);
        assert_eq!(store.findings.len(), 1);
        assert_eq!(store.findings[0].body, "persisted");
    }

    #[test]
    fn cosine_helper_sanity() {
        assert!((cosine(&[1.0, 0.0], &[1.0, 0.0]) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn access_scope_permits_logic() {
        let a = agent();
        let b = agent();
        assert!(AccessScope::open().permits(a));
        assert!(!AccessScope::closed_to(HashSet::from([a])).permits(b));
        assert!(AccessScope::closed_to(HashSet::from([a, b])).permits(b));
    }
}
