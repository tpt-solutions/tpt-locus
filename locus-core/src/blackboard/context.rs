//! Context-window budget management for agents (spec.txt §2 Shared Context
//! & Memory Pools: "relevance ranking + truncation strategy so agents don't
//! overflow their context").
//!
//! Findings pulled from the blackboard are ranked by relevance, then greedily
//! packed into a token budget. At least one finding is always retained so an
//! agent never gets an empty context, even when a single finding already
//! exceeds the budget.

use crate::blackboard::Finding;
use std::time::{SystemTime, UNIX_EPOCH};

/// A finding that has been scored for inclusion in an agent's context.
#[derive(Debug, Clone)]
pub struct RankedFinding {
    pub finding: Finding,
    /// Higher is more relevant (e.g. cosine similarity or 0..1 recency).
    pub relevance: f32,
}

/// Governs how many tokens of blackboard context an agent may receive.
#[derive(Debug, Clone, Copy)]
pub struct ContextBudget {
    /// Hard ceiling on estimated tokens for a single agent's context pull.
    pub max_tokens: usize,
    /// Approximation factor: `tokens ≈ chars * tokens_per_char`.
    pub tokens_per_char: f32,
}

impl Default for ContextBudget {
    fn default() -> Self {
        // ~4 chars/token is a reasonable English-ish heuristic.
        Self {
            max_tokens: 2_000,
            tokens_per_char: 0.25,
        }
    }
}

impl ContextBudget {
    pub fn new(max_tokens: usize) -> Self {
        Self {
            max_tokens,
            ..Default::default()
        }
    }

    /// Rough token estimate for a string.
    pub fn estimate_tokens(&self, text: &str) -> usize {
        (text.len() as f32 * self.tokens_per_char).ceil().max(0.0) as usize
    }

    /// Rank findings by relevance (descending) and truncate to the budget.
    ///
    /// Findings should already be in *some* relevance order when passed in;
    /// this method enforces the budget and guarantees determinism by stable
    /// sorting on `relevance`.
    pub fn select(&self, mut ranked: Vec<RankedFinding>) -> Vec<Finding> {
        ranked.sort_by(|a, b| {
            b.relevance
                .partial_cmp(&a.relevance)
                .unwrap()
                .then_with(|| b.finding.created_ms.cmp(&a.finding.created_ms))
        });

        let mut out: Vec<Finding> = Vec::new();
        let mut used = 0usize;
        for rf in ranked {
            let cost = self.estimate_tokens(&rf.finding.body);
            if used + cost <= self.max_tokens || out.is_empty() {
                used += cost;
                out.push(rf.finding);
            } else {
                // Oversized for the remaining budget: skip it but keep scanning
                // so smaller, lower-relevance findings can still be packed in.
                continue;
            }
        }
        out
    }

    /// Convenience: rank by recency (newest first) with a light relevance
    /// boost for findings carrying an embedding (assumed "indexed"/high-value),
    /// then [`ContextBudget::select`].
    pub fn select_by_recency(&self, findings: Vec<Finding>) -> Vec<Finding> {
        let now = now_ms();
        let ranked: Vec<RankedFinding> = findings
            .into_iter()
            .map(|f| {
                let age = now.saturating_sub(f.created_ms) as f32;
                // Newest (age≈0) -> recency≈1; older -> approaches 0.
                let recency = 1.0 / (1.0 + age / 1000.0);
                let boost = if f.embedding.is_some() { 0.05 } else { 0.0 };
                RankedFinding {
                    finding: f,
                    relevance: (recency + boost).clamp(0.0, 1.0),
                }
            })
            .collect();
        self.select(ranked)
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent::AgentId;
    use crate::blackboard::{AccessPolicy, Finding, FindingId};

    fn finding(body: &str, created_ms: u64, with_emb: bool) -> Finding {
        Finding {
            id: FindingId::new(),
            author: AgentId::new(),
            task: None,
            kind: "fact".into(),
            body: body.into(),
            embedding: if with_emb { Some(vec![0.0]) } else { None },
            created_ms,
            acl: AccessPolicy::open(),
        }
    }

    #[test]
    fn estimate_tokens_scales_with_length() {
        let b = ContextBudget::new(1000);
        assert!(b.estimate_tokens("short") < b.estimate_tokens(&"a".repeat(100)));
    }

    #[test]
    fn select_truncates_to_budget() {
        let b = ContextBudget::new(10); // ~40 chars max
        let ranked = vec![
            RankedFinding {
                finding: finding("tiny", 1, false),
                relevance: 1.0,
            },
            RankedFinding {
                finding: finding(&"x".repeat(200), 2, false),
                relevance: 0.5,
            },
            RankedFinding {
                finding: finding("also tiny", 3, false),
                relevance: 0.2,
            },
        ];
        let out = b.select(ranked);
        // Highest relevance first; the 200-char one overflows but the others fit.
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].body, "tiny");
        assert_eq!(out[1].body, "also tiny");
    }

    #[test]
    fn select_always_keeps_at_least_one() {
        let b = ContextBudget::new(1); // even a tiny finding overflows
        let ranked = vec![RankedFinding {
            finding: finding("too big", 1, false),
            relevance: 1.0,
        }];
        let out = b.select(ranked);
        assert_eq!(out.len(), 1);
    }

    #[test]
    fn select_by_recency_ranks_newest_first() {
        let b = ContextBudget::default();
        let out = b.select_by_recency(vec![
            finding("old", 100, false),
            finding("new", 9_999_999, false),
        ]);
        assert_eq!(out[0].body, "new");
    }
}
