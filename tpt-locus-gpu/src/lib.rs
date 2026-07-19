//! TPT Locus ↔ TPT GPU integration (spec.txt §4).
//!
//! Per Locus spec.txt §4 and the Locus-side counterpart of `tpt-gpu`'s
//! "TPT Locus Integration" phase, Locus routes *heavy* compute tasks — local
//! model inference, complex tool execution, embeddings — to `tpt-gpu`'s
//! execution layers instead of running them on the agent process.
//!
//! This crate defines the **dispatch contract** and is backend-agnostic:
//!
//! * [`HeavyTask`] — a Locus task annotated with the capability it needs and an
//!   estimated compute cost; [`HeavyTask::is_heavy`] decides what counts as
//!   "heavy" enough to offload.
//! * [`GpuBackend`] — the execution-layer trait. [`LocalGpuBackend`] is an
//!   always-available in-process simulator used by tests and local dev;
//!   [`TptGpuBackend`] (feature `gpu`) shells out to a `tpt-gpu` executable and
//!   parses its JSON result — the real integration seam once `tpt-gpu` publishes
//!   a stable CLI/RPC surface.
//! * [`GpuResult`] — the result returned by a backend, folded back into the
//!   agent's context (shared blackboard) and the DAG node state by
//!   [`GpuDispatcher::route_and_fold`].

use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tpt_locus_core::blackboard::{Blackboard, Finding};
use tpt_locus_core::dag::{Dag, TaskId, TaskStatus};

/// Capabilities that are candidates for GPU offload. A task whose
/// `requires_capability` is one of these is treated as heavy by default.
pub const HEAVY_CAPABILITIES: &[&str] =
    &["model_inference", "embeddings", "complex_tool", "code_exec"];

/// Compute-cost (arbitrary "compute units") at or above which a task is
/// considered heavy regardless of its capability.
pub const HEAVY_COST_THRESHOLD: f64 = 100.0;

/// A Locus task offered to the GPU dispatch layer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HeavyTask {
    /// Stable task id (e.g. the DAG [`TaskId`] string).
    pub id: String,
    /// Human-readable description of the work.
    pub goal: String,
    /// Capability the task requires (matches `TaskNode::requires_capability`).
    pub capability: String,
    /// Opaque task parameters forwarded to the execution layer.
    pub payload: serde_json::Value,
    /// Estimated compute cost in arbitrary units; drives [`HeavyTask::is_heavy`].
    pub estimated_cost: f64,
    /// Dispatch priority (higher runs first when the backend queues).
    pub priority: u8,
}

impl HeavyTask {
    /// Whether this task should be offloaded to a GPU execution layer.
    ///
    /// A task is heavy if its capability is in [`HEAVY_CAPABILITIES`] **or** its
    /// estimated cost meets/exceeds [`HEAVY_COST_THRESHOLD`]. Everything else is
    /// handled locally by the owning agent.
    pub fn is_heavy(&self) -> bool {
        let cap_heavy = HEAVY_CAPABILITIES.contains(&self.capability.as_str());
        let cost_heavy = self.estimated_cost >= HEAVY_COST_THRESHOLD;
        cap_heavy || cost_heavy
    }

    /// Build a [`HeavyTask`] from a DAG node + payload, deriving the cost from a
    /// caller-supplied estimate.
    pub fn from_node(
        id: TaskId,
        goal: impl Into<String>,
        capability: impl Into<String>,
        payload: serde_json::Value,
        estimated_cost: f64,
    ) -> Self {
        Self {
            id: id.to_string(),
            goal: goal.into(),
            capability: capability.into(),
            payload,
            estimated_cost,
            priority: 0,
        }
    }
}

/// The result returned by a GPU execution layer for a dispatched [`HeavyTask`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpuResult {
    /// Echo of the originating task id.
    pub task_id: String,
    /// Execution output, folded back into the agent context.
    pub output: serde_json::Value,
    /// Wall-clock compute time reported by the backend, in milliseconds.
    pub compute_ms: u64,
    /// Human-readable device/backend label (e.g. `"local-cpu"`, `"tpt-gpu:0"`).
    pub device: String,
}

/// Errors raised while dispatching a task to a GPU execution layer.
#[derive(Debug, thiserror::Error)]
pub enum GpuError {
    #[error("gpu backend unavailable: {0}")]
    Unavailable(String),
    #[error("gpu execution failed: {0}")]
    Execution(String),
    #[error("gpu dispatch timed out after {0}ms: {1}")]
    Timeout(u64, String),
}

/// A GPU execution layer Locus can route heavy tasks to.
pub trait GpuBackend: Send + Sync {
    /// Execute `task` and return its [`GpuResult`].
    fn dispatch(&self, task: &HeavyTask) -> Result<GpuResult, GpuError>;
}

/// In-process fallback backend. Simulates execution without touching real GPU
/// hardware — used by tests, the CLI demo, and as the default when `tpt-gpu` is
/// not wired in.
#[derive(Clone, Default)]
pub struct LocalGpuBackend;

impl GpuBackend for LocalGpuBackend {
    fn dispatch(&self, task: &HeavyTask) -> Result<GpuResult, GpuError> {
        Ok(GpuResult {
            task_id: task.id.clone(),
            output: serde_json::json!({
                "echo": task.payload,
                "simulated": true,
                "capability": task.capability,
            }),
            compute_ms: 1,
            device: "local-cpu".to_string(),
        })
    }
}

/// Live `tpt-gpu` backend (feature `gpu`). Dispatches a task by invoking a
/// `tpt-gpu` executable over its JSON CLI and parsing the resulting
/// [`GpuResult`] from stdout. This is the real integration seam; it is activated
/// once `tpt-gpu` publishes a stable CLI/RPC surface.
#[cfg(feature = "gpu")]
pub struct TptGpuBackend {
    /// Path/name of the `tpt-gpu` executable (e.g. `"tpt-gpu"` on `PATH`, or set
    /// via `TPT_GPU_BIN`).
    bin: String,
}

#[cfg(feature = "gpu")]
impl TptGpuBackend {
    /// Use the given executable name/path.
    pub fn new(bin: impl Into<String>) -> Self {
        Self { bin: bin.into() }
    }

    /// Use the executable named by `TPT_GPU_BIN`, falling back to `"tpt-gpu"`.
    pub fn from_env() -> Self {
        Self::new(std::env::var("TPT_GPU_BIN").unwrap_or_else(|_| "tpt-gpu".to_string()))
    }
}

#[cfg(feature = "gpu")]
impl GpuBackend for TptGpuBackend {
    fn dispatch(&self, task: &HeavyTask) -> Result<GpuResult, GpuError> {
        use std::process::Command;
        let input = serde_json::to_string(task)
            .map_err(|e| GpuError::Execution(format!("serialize task: {e}")))?;
        let out = Command::new(&self.bin)
            .arg("dispatch")
            .arg("--json")
            .arg(input)
            .output()
            .map_err(|e| GpuError::Unavailable(format!("{}: {e}", self.bin)))?;
        if !out.status.success() {
            return Err(GpuError::Execution(
                String::from_utf8_lossy(&out.stderr).trim().to_string(),
            ));
        }
        let stdout = String::from_utf8_lossy(&out.stdout);
        serde_json::from_str(stdout.trim())
            .map_err(|e| GpuError::Execution(format!("parse result: {e}")))
    }
}

/// Routes [`HeavyTask`]s to a configured [`GpuBackend`] and folds the result
/// back into the DAG + shared blackboard so the agent's context sees it.
pub struct GpuDispatcher {
    backend: Arc<dyn GpuBackend>,
}

impl GpuDispatcher {
    /// Build a dispatcher around a backend.
    pub fn new(backend: Arc<dyn GpuBackend>) -> Self {
        Self { backend }
    }

    /// A dispatcher backed by the in-process [`LocalGpuBackend`].
    pub fn local() -> Self {
        Self::new(Arc::new(LocalGpuBackend))
    }

    /// Route a single task. Returns `Ok(None)` when the task is not heavy (it
    /// should be handled locally by the owning agent); otherwise the backend's
    /// [`GpuResult`].
    pub fn route(&self, task: &HeavyTask) -> Result<Option<GpuResult>, GpuError> {
        if !task.is_heavy() {
            return Ok(None);
        }
        Ok(Some(self.backend.dispatch(task)?))
    }

    /// Route `task` and, when offloaded, fold the result back: post a
    /// `gpu_result` finding to `bb` (scoped to `task_id`) and mark the DAG node
    /// `Completed` so downstream waves may run. Returns the result (or `None`
    /// when the task was not heavy).
    pub async fn route_and_fold(
        &self,
        task: &HeavyTask,
        task_id: TaskId,
        author: tpt_locus_core::agent::AgentId,
        bb: &dyn Blackboard,
        dag: &mut Dag,
    ) -> Result<Option<GpuResult>, GpuError> {
        let result = match self.route(task)? {
            Some(r) => r,
            None => return Ok(None),
        };
        let mut finding = Finding::new(author, "gpu_result", result.output.to_string());
        finding.task = Some(task_id);
        bb.post(finding)
            .await
            .map_err(|e| GpuError::Execution(e.to_string()))?;
        dag.set_status(task_id, TaskStatus::Completed);
        Ok(Some(result))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classification_by_capability() {
        let heavy = HeavyTask::from_node(
            TaskId::new(),
            "infer",
            "model_inference",
            serde_json::json!({}),
            0.0,
        );
        assert!(heavy.is_heavy());
        let light = HeavyTask::from_node(
            TaskId::new(),
            "search",
            "web_search",
            serde_json::json!({}),
            1.0,
        );
        assert!(!light.is_heavy());
    }

    #[test]
    fn classification_by_cost() {
        let costly = HeavyTask::from_node(
            TaskId::new(),
            "big",
            "web_search",
            serde_json::json!({}),
            500.0,
        );
        assert!(costly.is_heavy());
    }

    #[tokio::test]
    async fn local_backend_routes_and_folds() {
        let dispatcher = GpuDispatcher::local();
        let mut dag = Dag::new();
        let id = dag.add_task("embed", "embeddings");
        let task = HeavyTask::from_node(
            id,
            "embed",
            "embeddings",
            serde_json::json!({"text": "hi"}),
            42.0,
        );
        let bb = tpt_locus_core::blackboard::MemoryBlackboard::new();

        let result = dispatcher
            .route_and_fold(
                &task,
                id,
                tpt_locus_core::agent::AgentId::new(),
                &bb,
                &mut dag,
            )
            .await
            .unwrap();
        let result = result.expect("heavy task must be offloaded");
        assert_eq!(result.task_id, id.to_string());
        assert_eq!(result.device, "local-cpu");
        assert_eq!(dag.node(id).unwrap().status, TaskStatus::Completed);

        // The result is observable on the blackboard, scoped to the task.
        use std::collections::HashSet;
        use tpt_locus_core::blackboard::ReadFilter;
        let filter = ReadFilter {
            kinds: Some(HashSet::from(["gpu_result".to_string()])),
            ..Default::default()
        };
        let findings = bb
            .read(tpt_locus_core::agent::AgentId::new(), &filter)
            .await
            .unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].task, Some(id));
    }

    #[tokio::test]
    async fn light_task_not_offloaded() {
        let dispatcher = GpuDispatcher::local();
        let mut dag = Dag::new();
        let id = dag.add_task("search", "web_search");
        let task = HeavyTask::from_node(id, "search", "web_search", serde_json::json!({}), 1.0);
        let bb = tpt_locus_core::blackboard::MemoryBlackboard::new();
        let result = dispatcher
            .route_and_fold(
                &task,
                id,
                tpt_locus_core::agent::AgentId::new(),
                &bb,
                &mut dag,
            )
            .await
            .unwrap();
        assert!(result.is_none());
    }
}
