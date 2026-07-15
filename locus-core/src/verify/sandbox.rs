//! Ephemeral, isolated sandbox for verification retries, so an agent never
//! mutates the real working directory while iterating.

use std::path::{Path, PathBuf};

use thiserror::Error;

use super::eidos::{EidosChecker, VerificationResult};

/// Errors setting up a [`SandboxSession`].
#[derive(Debug, Error)]
pub enum SandboxError {
    #[error("io error setting up sandbox: {0}")]
    Io(#[from] std::io::Error),
    #[error("context file has no file name: {0}")]
    MissingFileName(PathBuf),
}

/// A temporary, isolated directory holding copied-in context files. Deleted
/// automatically when dropped.
pub struct SandboxSession {
    dir: tempfile::TempDir,
}

/// Create a temp directory and copy `context_files` (e.g. tpt-eidos stdlib
/// and other context) into it.
pub fn spawn_ephemeral_sandbox(context_files: &[PathBuf]) -> Result<SandboxSession, SandboxError> {
    let dir = tempfile::tempdir()?;
    for file in context_files {
        let name = file
            .file_name()
            .ok_or_else(|| SandboxError::MissingFileName(file.clone()))?;
        std::fs::copy(file, dir.path().join(name))?;
    }
    Ok(SandboxSession { dir })
}

impl SandboxSession {
    /// Path to the sandbox directory on disk.
    pub fn path(&self) -> &Path {
        self.dir.path()
    }

    /// Concatenated contents of every file copied into the sandbox.
    pub fn context(&self) -> std::io::Result<String> {
        let mut out = String::new();
        for entry in std::fs::read_dir(self.dir.path())? {
            let entry = entry?;
            if entry.path().is_file() {
                out.push_str(&std::fs::read_to_string(entry.path())?);
                out.push('\n');
            }
        }
        Ok(out)
    }

    /// Check `code` against this sandbox's context.
    pub async fn check_snippet_in_context(
        &self,
        checker: &dyn EidosChecker,
        code: &str,
    ) -> VerificationResult {
        let context = self.context().unwrap_or_default();
        checker.check_snippet_in_context(code, &context).await
    }

    /// Explicitly and visibly tear down the sandbox (equivalent to dropping
    /// it, but makes cleanup timing clear at the call site).
    pub fn close(self) {
        drop(self);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::verify::eidos::StubEidosChecker;

    #[test]
    fn copies_context_files_in() {
        let src_dir = tempfile::tempdir().unwrap();
        let file_path = src_dir.path().join("stdlib.rs");
        std::fs::write(&file_path, "pub fn stdlib_fn() {}\n").unwrap();

        let sandbox = spawn_ephemeral_sandbox(&[file_path]).unwrap();
        assert!(sandbox.path().join("stdlib.rs").exists());
        assert!(sandbox.context().unwrap().contains("stdlib_fn"));
    }

    #[test]
    fn directory_removed_after_close() {
        let sandbox = spawn_ephemeral_sandbox(&[]).unwrap();
        let path = sandbox.path().to_path_buf();
        assert!(path.exists());
        sandbox.close();
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn check_snippet_in_context_delegates_to_checker() {
        let sandbox = spawn_ephemeral_sandbox(&[]).unwrap();
        let checker = StubEidosChecker::default();
        let result = sandbox
            .check_snippet_in_context(&checker, "fn ok() {}")
            .await;
        assert_eq!(result, VerificationResult::Success);
    }
}
