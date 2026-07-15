//! Compiler-in-the-loop verification: an agent must not declare success
//! until a real checker (tpt-eidos, once wired up — see [`eidos`]) agrees.
//!
//! [`run_verification_loop`] is the core primitive: it never trusts the
//! LLM's own claim that code is correct, only [`eidos::VerificationResult::Success`].

pub mod axioms;
pub mod eidos;
pub mod executor;
pub mod llm;
pub mod sandbox;

pub use axioms::fetch_relevant_axioms;
pub use eidos::{Diagnostic, EidosChecker, Severity, StubEidosChecker, VerificationResult};
pub use executor::{execute_proof_bound_task, ExecutionOutcome};
pub use llm::{ChatMessage, ChatRole, LlmClient, LlmError, ScriptedLlmClient};
pub use sandbox::{spawn_ephemeral_sandbox, SandboxError, SandboxSession};

/// Outcome of a [`run_verification_loop`] run.
#[derive(Debug, Clone, PartialEq)]
pub enum AgentResult {
    /// The checker confirmed `code` as `VerificationResult::Success`.
    Success { code: String },
    /// `max_retries` was exhausted without a passing check.
    HardFailure {
        last_diagnostics: Vec<Diagnostic>,
        attempts: u8,
    },
}

fn format_diagnostics(diagnostics: &[Diagnostic]) -> String {
    diagnostics
        .iter()
        .map(|d| match &d.location {
            Some(loc) => format!("[{:?}] {} ({loc})", d.severity, d.message),
            None => format!("[{:?}] {}", d.severity, d.message),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Run the compiler-in-the-loop verification loop.
///
/// Sends `prompt` (and `initial_code`, if non-empty) to `llm`; whenever a
/// code candidate is produced it is routed to `checker.check_snippet_in_context`.
/// On failure, the candidate and its structured [`Diagnostic`]s are appended
/// to the chat history and the LLM is asked to try again. Success is decided
/// exclusively by the checker — the LLM's own assessment never drives the
/// result. After `max_retries` failed attempts, returns
/// [`AgentResult::HardFailure`] with the last diagnostics.
pub async fn run_verification_loop(
    llm: &dyn LlmClient,
    checker: &dyn EidosChecker,
    prompt: &str,
    initial_code: &str,
    max_retries: u8,
) -> AgentResult {
    let mut history = vec![
        ChatMessage::system(
            "You are a code-generation agent. Your code will be verified by a \
         compiler before it is accepted; you must fix any reported errors.",
        ),
        ChatMessage::user(prompt),
    ];

    let mut candidate = if initial_code.is_empty() {
        match llm.complete(&history).await {
            Ok(msg) => msg.content,
            Err(_) => String::new(),
        }
    } else {
        initial_code.to_string()
    };

    let mut attempts: u8 = 0;

    loop {
        attempts += 1;
        match checker.check_snippet_in_context(&candidate, "").await {
            VerificationResult::Success => {
                return AgentResult::Success { code: candidate };
            }
            VerificationResult::Failure { diagnostics } => {
                if attempts >= max_retries {
                    return AgentResult::HardFailure {
                        last_diagnostics: diagnostics,
                        attempts,
                    };
                }
                history.push(ChatMessage::assistant(candidate.clone()));
                history.push(ChatMessage::user(format!(
                    "The compiler rejected that code:\n{}\nPlease fix it and \
                     return corrected code.",
                    format_diagnostics(&diagnostics)
                )));
                candidate = match llm.complete(&history).await {
                    Ok(msg) => msg.content,
                    Err(_) => {
                        return AgentResult::HardFailure {
                            last_diagnostics: diagnostics,
                            attempts,
                        };
                    }
                };
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn succeeds_on_first_try() {
        let llm = ScriptedLlmClient::new(Vec::<String>::new());
        let checker = StubEidosChecker::default();
        let result = run_verification_loop(&llm, &checker, "write a fn", "fn ok() {}", 3).await;
        assert_eq!(
            result,
            AgentResult::Success {
                code: "fn ok() {}".into()
            }
        );
    }

    #[tokio::test]
    async fn retries_then_succeeds() {
        let llm = ScriptedLlmClient::new(["fn fixed() {}"]);
        let checker = StubEidosChecker::default();
        let result = run_verification_loop(
            &llm,
            &checker,
            "write a fn",
            "fn bad() { COMPILE_ERROR }",
            3,
        )
        .await;
        assert_eq!(
            result,
            AgentResult::Success {
                code: "fn fixed() {}".into()
            }
        );
    }

    #[tokio::test]
    async fn hard_failure_after_max_retries() {
        let llm = ScriptedLlmClient::new(["still bad COMPILE_ERROR", "still bad COMPILE_ERROR"]);
        let checker = StubEidosChecker::default();
        let result = run_verification_loop(
            &llm,
            &checker,
            "write a fn",
            "fn bad() { COMPILE_ERROR }",
            3,
        )
        .await;
        match result {
            AgentResult::HardFailure {
                attempts,
                last_diagnostics,
            } => {
                assert_eq!(attempts, 3);
                assert!(!last_diagnostics.is_empty());
            }
            other => panic!("expected HardFailure, got {other:?}"),
        }
    }
}
