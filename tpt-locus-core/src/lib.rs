//! TPT Locus core: the DAG execution engine and the stateful agent lifecycle.
//!
//! This crate is intentionally transport-agnostic. Messaging ([`tpt_locus_bus`])
//! and the user-facing gateway live in sibling crates; `tpt-locus-core` owns the
//! agent state machine, registry, retry policy, and the persistence contract
//! for lifecycle transitions.

pub mod agent;
pub mod blackboard;
pub mod dag;
pub mod error;
pub mod persistence;
pub mod tools;

pub use error::LocusError;
