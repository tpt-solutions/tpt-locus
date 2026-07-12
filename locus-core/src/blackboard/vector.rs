//! Naive in-memory vector index for blackboard retrieval.
//!
//! Provides cosine-similarity ranking over finding embeddings so the orchestrator
//! can pull the most relevant past interactions into an agent's context. The
//! [`KeystoneBlackboard`] (feature `keystone`) persists findings to TPT
//! Keystone and, once Keystone's Prism/vector engine is wired in (Phase 10),
//! will delegate ranking there; until then it reuses this same index for
//! in-process query.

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
}
