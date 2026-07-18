//! Naive in-memory vector index for blackboard retrieval.
//!
//! Provides cosine-similarity ranking over finding embeddings so the orchestrator
//! can pull the most relevant past interactions into an agent's context. This
//! remains the default (dependency-free) index for `MemoryBlackboard`.
//! `KeystoneBlackboard` (feature `keystone`) no longer uses it for ranking —
//! Phase 10 wired its `query()` through Keystone's real Prism/HNSW vector
//! engine (`Database::create_vector_index`/`vector_knn_query`, see
//! `blackboard::keystone`) instead of this brute-force scan.

use std::collections::HashMap;

use crate::blackboard::FindingId;

/// Cosine similarity in [−1, 1]. Returns `0.0` for degenerate inputs
/// (empty or mismatched-dimension vectors) rather than erroring.
pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || b.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let na = a.iter().map(|x| x * x).sum::<f32>().sqrt();
    let nb = b.iter().map(|x| x * x).sum::<f32>().sqrt();
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        (dot / (na * nb)).clamp(-1.0, 1.0)
    }
}

/// A ranking over findings by embedding similarity.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Scored {
    pub id: FindingId,
    pub score: f32,
}

/// Minimal vector index contract. Cheap enough for in-process use; the
/// Keystone backend can swap in a persistent implementation later.
pub trait VectorIndex: Send + Sync {
    /// Insert or replace a vector for `id`.
    fn upsert(&mut self, id: FindingId, vec: &[f32]);
    /// Drop a vector.
    fn remove(&mut self, id: &FindingId);
    /// Return up to `top_k` (id, score) pairs, highest score first.
    fn search(&self, query: &[f32], top_k: usize) -> Vec<Scored>;
}

/// O(n) brute-force index. Fine for the agent counts Locus handles per
/// goal; replaced by Keystone Prism when that lands.
#[derive(Debug, Default)]
pub struct NaiveVectorIndex {
    vectors: HashMap<FindingId, Vec<f32>>,
}

impl NaiveVectorIndex {
    pub fn new() -> Self {
        Self::default()
    }
}

impl VectorIndex for NaiveVectorIndex {
    fn upsert(&mut self, id: FindingId, vec: &[f32]) {
        self.vectors.insert(id, vec.to_vec());
    }

    fn remove(&mut self, id: &FindingId) {
        self.vectors.remove(id);
    }

    fn search(&self, query: &[f32], top_k: usize) -> Vec<Scored> {
        let mut scored: Vec<Scored> = self
            .vectors
            .iter()
            .map(|(id, v)| Scored {
                id: *id,
                score: cosine(query, v),
            })
            .collect();
        scored.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap());
        scored.truncate(top_k);
        scored
    }
}

// ---------------------------------------------------------------------------
// Phase 10 — vector engine tuning for episodic memory retrieval at scale.
//
// The naive index is O(n) per query. Before delegating to Keystone's Prism
// vector engine (which will own "at scale" retrieval), we expose the tuning
// knobs the orchestrator should be able to dial: the distance metric, whether
// to L2-normalize vectors before scoring (making dot-product equivalent to
// cosine), and the default top-k cap. [`TunableVectorIndex`] applies those
// knobs while reusing the same underlying index, so behavior is consistent
// whether we run in-process or against Keystone.
// ---------------------------------------------------------------------------

/// Distance metric used to rank findings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DistanceMetric {
    /// Cosine similarity in [−1, 1].
    Cosine,
    /// Raw dot product (scale-sensitive; pair with `normalize` for stability).
    Dot,
}

impl DistanceMetric {
    pub fn as_str(&self) -> &'static str {
        match self {
            DistanceMetric::Cosine => "cosine",
            DistanceMetric::Dot => "dot",
        }
    }
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

fn l2_norm(v: &[f32]) -> f32 {
    v.iter().map(|x| x * x).sum::<f32>().sqrt()
}

/// Tuning configuration for vector retrieval (Phase 10).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct VectorIndexConfig {
    /// Default cap on returned results when a query does not specify its own.
    pub top_k: usize,
    /// L2-normalize vectors before scoring (stabilizes dot-product ranking).
    pub normalize: bool,
    /// Distance metric used for ranking.
    pub metric: DistanceMetric,
}

impl Default for VectorIndexConfig {
    fn default() -> Self {
        Self {
            top_k: 10,
            normalize: false,
            metric: DistanceMetric::Cosine,
        }
    }
}

impl VectorIndexConfig {
    /// A config tuned for large episodic stores: normalize for stability and
    /// keep the default top-k modest so per-query payloads stay bounded.
    pub fn scaled(top_k: usize) -> Self {
        Self {
            top_k,
            normalize: true,
            metric: DistanceMetric::Cosine,
        }
    }
}

/// Score `query` against `vec` under the given config.
fn score_under(config: &VectorIndexConfig, query: &[f32], vec: &[f32]) -> f32 {
    if config.normalize {
        let nq = l2_norm(query);
        let nv = l2_norm(vec);
        if nq == 0.0 || nv == 0.0 {
            return 0.0;
        }
        let qn: Vec<f32> = query.iter().map(|x| x / nq).collect();
        let vn: Vec<f32> = vec.iter().map(|x| x / nv).collect();
        match config.metric {
            DistanceMetric::Cosine => cosine(&qn, &vn),
            DistanceMetric::Dot => dot(&qn, &vn),
        }
    } else {
        match config.metric {
            DistanceMetric::Cosine => cosine(query, vec),
            DistanceMetric::Dot => dot(query, vec),
        }
    }
}

/// A [`VectorIndex`] wrapper that applies a [`VectorIndexConfig`] (Phase 10).
#[derive(Debug)]
pub struct TunableVectorIndex {
    config: VectorIndexConfig,
    inner: NaiveVectorIndex,
}

impl TunableVectorIndex {
    pub fn new(config: VectorIndexConfig) -> Self {
        Self {
            config,
            inner: NaiveVectorIndex::new(),
        }
    }

    pub fn config(&self) -> VectorIndexConfig {
        self.config
    }

    /// Search returning at most `top_k` results; if `top_k` is `None` the
    /// configured default is used.
    pub fn search(&self, query: &[f32], top_k: Option<usize>) -> Vec<Scored> {
        let k = top_k.unwrap_or(self.config.top_k);
        let mut scored: Vec<Scored> = self
            .inner
            .vectors
            .iter()
            .map(|(id, v)| Scored {
                id: *id,
                score: score_under(&self.config, query, v),
            })
            .collect();
        scored.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap());
        scored.truncate(k);
        scored
    }

    /// Search using the configured default top-k.
    pub fn retrieve(&self, query: &[f32]) -> Vec<Scored> {
        self.search(query, None)
    }

    /// Expose the underlying index for direct mutation.
    pub fn inner_mut(&mut self) -> &mut NaiveVectorIndex {
        &mut self.inner
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(xs: &[f32]) -> Vec<f32> {
        xs.to_vec()
    }

    #[test]
    fn cosine_of_identical_is_one() {
        let a = v(&[1.0, 0.0, 0.0]);
        assert!((cosine(&a, &a) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn cosine_of_orthogonal_is_zero() {
        let a = v(&[1.0, 0.0]);
        let b = v(&[0.0, 1.0]);
        assert!(cosine(&a, &b).abs() < 1e-6);
    }

    #[test]
    fn degenerate_inputs_yield_zero() {
        assert_eq!(cosine(&[], &[1.0]), 0.0);
        assert_eq!(cosine(&[1.0, 0.0], &[1.0]), 0.0);
    }

    #[test]
    fn index_ranks_by_similarity() {
        let mut idx = NaiveVectorIndex::new();
        let a = FindingId::new();
        let b = FindingId::new();
        let c = FindingId::new();
        // Three distinct directions; query along `a` should rank a > b > c.
        idx.upsert(a, &v(&[1.0, 0.0]));
        idx.upsert(b, &v(&[1.0, 1.0]));
        idx.upsert(c, &v(&[-1.0, 1.0]));
        let res = idx.search(&[1.0, 0.0], 3);
        assert_eq!(res[0].id, a);
        assert_eq!(res[1].id, b);
        assert_eq!(res[2].id, c);
        assert!(res[0].score > res[1].score);
    }

    #[test]
    fn index_respects_top_k_and_remove() {
        let mut idx = NaiveVectorIndex::new();
        let a = FindingId::new();
        let b = FindingId::new();
        idx.upsert(a, &[0.0]);
        idx.upsert(b, &[1.0]);
        assert_eq!(idx.search(&[0.0], 1).len(), 1);
        idx.remove(&a);
        let res = idx.search(&[0.0], 5);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].id, b);
    }

    // --- Phase 10: vector engine tuning at scale --------------------------

    /// Tiny deterministic LCG so the "large" store is reproducible without a
    /// dependency on `rand` in this test.
    fn lcg(state: &mut u64) -> f32 {
        *state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((*state >> 33) as f32 / u32::MAX as f32) - 0.5
    }

    #[test]
    fn tunable_index_respects_config_and_metric() {
        let mut idx = TunableVectorIndex::new(VectorIndexConfig::scaled(3));
        let a = FindingId::new();
        let b = FindingId::new();
        let c = FindingId::new();
        idx.inner_mut().upsert(a, &[1.0, 0.0]);
        idx.inner_mut().upsert(b, &[0.9, 0.1]);
        idx.inner_mut().upsert(c, &[-1.0, 0.0]);
        // exact-match query should rank its own vector first with score ~1.0
        // under the normalized cosine config.
        let res = idx.retrieve(&[1.0, 0.0]);
        assert_eq!(res.len(), 3);
        assert_eq!(res[0].id, a);
        assert!((res[0].score - 1.0).abs() < 1e-5);
    }

    #[test]
    fn dot_metric_without_normalize_is_scale_sensitive() {
        let cfg = VectorIndexConfig {
            top_k: 5,
            normalize: false,
            metric: DistanceMetric::Dot,
        };
        let mut idx = TunableVectorIndex::new(cfg);
        let a = FindingId::new();
        let b = FindingId::new();
        idx.inner_mut().upsert(a, &[1.0, 0.0]);
        idx.inner_mut().upsert(b, &[10.0, 0.0]);
        // With dot product and no normalization, the larger-magnitude vector
        // wins even though both point the same direction.
        let res = idx.search(&[1.0, 0.0], None);
        assert_eq!(res[0].id, b);
    }

    #[test]
    fn retrieval_under_load_stays_correct_and_bounded() {
        // Simulate a large episodic memory store (Phase 5 revisited at scale,
        // Phase 10) and assert retrieval returns the true nearest neighbor and
        // respects the configured top-k cap under load.
        let n = 5_000usize;
        let dim = 16usize;
        let mut idx = TunableVectorIndex::new(VectorIndexConfig::scaled(16));
        let mut state = 0x9e3779b97f4a7c15u64;
        let mut ids = Vec::with_capacity(n);
        let mut stored = Vec::with_capacity(n);
        for _ in 0..n {
            let v: Vec<f32> = (0..dim).map(|_| lcg(&mut state)).collect();
            let id = FindingId::new();
            idx.inner_mut().upsert(id, &v);
            ids.push(id);
            stored.push(v);
        }

        // Query equal to a stored vector -> exact recall, score 1.0.
        let probe = stored[1234].clone();
        let res = idx.retrieve(&probe);
        assert_eq!(res.len(), 16, "top-k must be capped at config value");
        assert_eq!(res[0].id, ids[1234]);
        assert!((res[0].score - 1.0).abs() < 1e-4);

        // Repeated queries to exercise the hot path are bounded in latency;
        // this is a correctness gate, not a micro-benchmark.
        for _ in 0..50 {
            let q: Vec<f32> = (0..dim).map(|_| lcg(&mut state)).collect();
            let r = idx.retrieve(&q);
            assert!(!r.is_empty());
            assert!(r.len() <= 16);
        }
    }
}
