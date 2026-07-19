//! Live `tpt-gpu` integration test (Phase 12).
//!
//! Compiled only under `--features gpu`. It dispatches a heavy task to a real
//! `tpt-gpu` executable and folds the result back into the DAG, exactly as the
//! Locus runtime would. If no `tpt-gpu` binary is reachable (e.g. not on `PATH`
//! or `TPT_GPU_BIN` unset), the test skips rather than failing — mirroring the
//! MCP third-party interop harness.

#![cfg(feature = "gpu")]

use std::collections::HashSet;
use tpt_locus_core::agent::AgentId;
use tpt_locus_core::blackboard::{Blackboard, MemoryBlackboard, ReadFilter};
use tpt_locus_core::dag::{Dag, TaskStatus};
use tpt_locus_gpu::{GpuDispatcher, GpuError, HeavyTask, TptGpuBackend};

#[tokio::test]
async fn dispatch_to_live_tpt_gpu_and_fold_back() {
    let backend = TptGpuBackend::from_env();
    let dispatcher = GpuDispatcher::new(std::sync::Arc::new(backend));

    let mut dag = Dag::new();
    let id = dag.add_task("infer a scene", "model_inference");
    let task = HeavyTask::from_node(
        id,
        "infer a scene",
        "model_inference",
        serde_json::json!({"prompt": "a quiet harbor at dusk"}),
        1_000.0,
    );

    let bb = MemoryBlackboard::new();
    let result = match dispatcher
        .route_and_fold(&task, id, AgentId::new(), &bb, &mut dag)
        .await
    {
        Ok(r) => r,
        Err(GpuError::Unavailable(_)) => {
            eprintln!("tpt-gpu unavailable; skipping live integration test");
            return;
        }
        Err(e) => panic!("unexpected gpu error: {e}"),
    };

    let result = result.expect("heavy task must be offloaded to tpt-gpu");
    assert_eq!(result.task_id, id.to_string());
    assert_eq!(dag.node(id).unwrap().status, TaskStatus::Completed);

    let mut filter = ReadFilter::default();
    filter.kinds = Some(HashSet::from(["gpu_result".to_string()]));
    let findings = bb.read(AgentId::new(), &filter).await.unwrap();
    assert_eq!(findings.len(), 1);
    assert_eq!(findings[0].task, Some(id));
}
