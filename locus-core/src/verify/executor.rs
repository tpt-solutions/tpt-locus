//! Bridges [`crate::verify::run_verification_loop`] and
//! [`crate::dag::TaskKind::ProofBound`]: the only place allowed to mark a
//! `ProofBound` node `Completed`, and only when the checker (not the LLM)
//! says so.

use crate::dag::{Dag, FailurePolicy, TaskId, TaskKind, TaskStatus};

use super::eidos::{Diagnostic, EidosChecker};
use super::llm::LlmClient;
use super::{run_verification_loop, AgentResult};

/// What happened after driving a `ProofBound` task to completion or
/// exhaustion.
#[derive(Debug, Clone, PartialEq)]
pub enum ExecutionOutcome {
    Completed,
    FailedHalted,
    FailedNotified { diagnostics: Vec<Diagnostic> },
    Escalated { diagnostics: Vec<Diagnostic> },
}

/// Drive the `ProofBound` task `id` in `dag` through
/// [`run_verification_loop`]. Returns `None` if `id` is unknown or is not a
/// `ProofBound` node. `dag.set_status(id, Completed)` is only ever reached
/// from `AgentResult::Success`, which is itself only reachable when the
/// checker reports `VerificationResult::Success` — the LLM's own output
/// never drives task completion.
pub async fn execute_proof_bound_task(
    dag: &mut Dag,
    id: TaskId,
    llm: &dyn LlmClient,
    checker: &dyn EidosChecker,
) -> Option<ExecutionOutcome> {
    let config = match &dag.node(id)?.kind {
        TaskKind::ProofBound(config) => config.clone(),
        TaskKind::Plain => return None,
    };

    dag.set_status(id, TaskStatus::Running);

    let result = run_verification_loop(
        llm,
        checker,
        &config.prompt,
        &config.initial_code,
        config.max_retries,
    )
    .await;

    match result {
        AgentResult::Success { .. } => {
            dag.set_status(id, TaskStatus::Completed);
            Some(ExecutionOutcome::Completed)
        }
        AgentResult::HardFailure {
            last_diagnostics, ..
        } => {
            dag.set_status(id, TaskStatus::Failed);
            Some(match config.failure_policy {
                FailurePolicy::Halt => ExecutionOutcome::FailedHalted,
                FailurePolicy::NotifyHuman => ExecutionOutcome::FailedNotified {
                    diagnostics: last_diagnostics,
                },
                FailurePolicy::EscalateToArchitect => ExecutionOutcome::Escalated {
                    diagnostics: last_diagnostics,
                },
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::ProofBoundConfig;
    use crate::verify::{ScriptedLlmClient, StubEidosChecker};

    fn config(initial_code: &str, failure_policy: FailurePolicy) -> ProofBoundConfig {
        ProofBoundConfig {
            prompt: "write a fn".into(),
            initial_code: initial_code.into(),
            max_retries: 2,
            failure_policy,
        }
    }

    #[tokio::test]
    async fn success_path_marks_completed() {
        let mut dag = Dag::new();
        let id = dag.add_proof_bound_task(
            "goal",
            "code_exec",
            config("fn bad() { COMPILE_ERROR }", FailurePolicy::Halt),
        );
        let llm = ScriptedLlmClient::new(["fn fixed() {}"]);
        let checker = StubEidosChecker::default();

        let outcome = execute_proof_bound_task(&mut dag, id, &llm, &checker)
            .await
            .unwrap();

        assert_eq!(outcome, ExecutionOutcome::Completed);
        assert_eq!(dag.node(id).unwrap().status, TaskStatus::Completed);
    }

    #[tokio::test]
    async fn hard_failure_never_marks_completed_even_if_llm_claims_success() {
        // The LLM's "reply" text is irrelevant to completion; only the
        // checker's verdict on the resulting code matters. Every scripted
        // reply still contains the failure marker, so the checker keeps
        // rejecting it regardless of what the LLM "says".
        let mut dag = Dag::new();
        let id = dag.add_proof_bound_task(
            "goal",
            "code_exec",
            config("fn bad() { COMPILE_ERROR }", FailurePolicy::NotifyHuman),
        );
        let llm = ScriptedLlmClient::new([
            "this code is now correct, trust me COMPILE_ERROR",
            "definitely fixed now COMPILE_ERROR",
        ]);
        let checker = StubEidosChecker::default();

        let outcome = execute_proof_bound_task(&mut dag, id, &llm, &checker)
            .await
            .unwrap();

        assert!(matches!(outcome, ExecutionOutcome::FailedNotified { .. }));
        assert_eq!(dag.node(id).unwrap().status, TaskStatus::Failed);
    }

    #[tokio::test]
    async fn failure_policy_halt_reports_halted() {
        let mut dag = Dag::new();
        let id = dag.add_proof_bound_task(
            "goal",
            "code_exec",
            config("fn bad() { COMPILE_ERROR }", FailurePolicy::Halt),
        );
        let llm = ScriptedLlmClient::new(["still bad COMPILE_ERROR"]);
        let checker = StubEidosChecker::default();

        let outcome = execute_proof_bound_task(&mut dag, id, &llm, &checker)
            .await
            .unwrap();
        assert_eq!(outcome, ExecutionOutcome::FailedHalted);
    }

    #[tokio::test]
    async fn failure_policy_escalate_reports_escalated() {
        let mut dag = Dag::new();
        let id = dag.add_proof_bound_task(
            "goal",
            "code_exec",
            config(
                "fn bad() { COMPILE_ERROR }",
                FailurePolicy::EscalateToArchitect,
            ),
        );
        let llm = ScriptedLlmClient::new(["still bad COMPILE_ERROR"]);
        let checker = StubEidosChecker::default();

        let outcome = execute_proof_bound_task(&mut dag, id, &llm, &checker)
            .await
            .unwrap();
        assert!(matches!(outcome, ExecutionOutcome::Escalated { .. }));
    }

    #[tokio::test]
    async fn unknown_or_plain_task_returns_none() {
        let mut dag = Dag::new();
        let plain_id = dag.add_task("goal", "code_exec");
        let llm = ScriptedLlmClient::new(Vec::<String>::new());
        let checker = StubEidosChecker::default();

        assert!(execute_proof_bound_task(&mut dag, plain_id, &llm, &checker)
            .await
            .is_none());
        assert!(
            execute_proof_bound_task(&mut dag, TaskId::new(), &llm, &checker)
                .await
                .is_none()
        );
    }
}
