//! Checker abstraction for the (not-yet-integrated) tpt-eidos verifier.
//!
//! [`EidosChecker`] is the trait boundary a real tpt-eidos crate implements
//! once it exists (see the `keystone` optional-dependency pattern in
//! [`crate::persistence`] for how that wiring should look). [`StubEidosChecker`]
//! is a dependency-free stand-in for tests and local demos.

use serde::{Deserialize, Serialize};

/// Severity of a single compiler/checker diagnostic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Error,
    Warning,
}

/// A single structured diagnostic emitted by the checker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Diagnostic {
    pub message: String,
    pub severity: Severity,
    pub location: Option<String>,
}

impl Diagnostic {
    pub fn error(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            severity: Severity::Error,
            location: None,
        }
    }
}

/// Outcome of checking a code snippet against tpt-eidos.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum VerificationResult {
    Success,
    Failure { diagnostics: Vec<Diagnostic> },
}

impl VerificationResult {
    pub fn is_success(&self) -> bool {
        matches!(self, Self::Success)
    }
}

/// Backend that checks code snippets and extracts module signatures.
#[async_trait::async_trait]
pub trait EidosChecker: Send + Sync {
    /// Check `code` against tpt-eidos, given surrounding `context` (e.g.
    /// stdlib/module source pulled from a [`crate::verify::sandbox::SandboxSession`]).
    async fn check_snippet_in_context(&self, code: &str, context: &str) -> VerificationResult;

    /// Extract public type/function signatures from a source file's text,
    /// for injection into an agent's system prompt.
    fn extract_module_signatures(&self, source: &str) -> Vec<String>;
}

/// Dependency-free stub. Fails only when `code` contains `fail_marker`, so
/// tests can deterministically drive retry and hard-failure paths without a
/// real compiler.
#[derive(Debug, Clone)]
pub struct StubEidosChecker {
    fail_marker: String,
}

impl StubEidosChecker {
    pub fn new(fail_marker: impl Into<String>) -> Self {
        Self {
            fail_marker: fail_marker.into(),
        }
    }
}

impl Default for StubEidosChecker {
    fn default() -> Self {
        Self::new("COMPILE_ERROR")
    }
}

#[async_trait::async_trait]
impl EidosChecker for StubEidosChecker {
    async fn check_snippet_in_context(&self, code: &str, _context: &str) -> VerificationResult {
        if code.contains(&self.fail_marker) {
            VerificationResult::Failure {
                diagnostics: vec![Diagnostic::error(format!(
                    "snippet contains marker '{}'",
                    self.fail_marker
                ))],
            }
        } else {
            VerificationResult::Success
        }
    }

    fn extract_module_signatures(&self, source: &str) -> Vec<String> {
        source
            .lines()
            .map(str::trim)
            .filter(|line| {
                line.starts_with("pub fn")
                    || line.starts_with("pub struct")
                    || line.starts_with("pub enum")
                    || line.starts_with("pub trait")
            })
            .map(|line| line.to_string())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stub_checker_succeeds_without_marker() {
        let checker = StubEidosChecker::default();
        let result = checker.check_snippet_in_context("fn ok() {}", "").await;
        assert_eq!(result, VerificationResult::Success);
    }

    #[tokio::test]
    async fn stub_checker_fails_with_marker() {
        let checker = StubEidosChecker::default();
        let result = checker
            .check_snippet_in_context("fn bad() { COMPILE_ERROR }", "")
            .await;
        assert!(matches!(result, VerificationResult::Failure { .. }));
    }

    #[test]
    fn extract_module_signatures_finds_pub_items() {
        let checker = StubEidosChecker::default();
        let source = "fn private() {}\npub fn foo() {}\n    pub struct Bar;\n";
        let sigs = checker.extract_module_signatures(source);
        assert_eq!(sigs, vec!["pub fn foo() {}", "pub struct Bar;"]);
    }
}
