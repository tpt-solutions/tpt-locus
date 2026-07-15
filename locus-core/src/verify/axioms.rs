//! Lightweight keyword-matching RAG: pulls just the type signatures an agent
//! needs into its system prompt, instead of dumping whole source files.

use std::path::{Path, PathBuf};

use super::eidos::{EidosChecker, StubEidosChecker};

const TOP_K: usize = 5;

fn tokenize(s: &str) -> Vec<String> {
    s.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_lowercase())
        .collect()
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn score(task_tokens: &[String], path: &Path) -> usize {
    let path_tokens = tokenize(&path.to_string_lossy());
    task_tokens
        .iter()
        .filter(|t| path_tokens.contains(t))
        .count()
}

/// Scan `codebase_dir` for `.rs` files relevant to `task_description` (by
/// keyword overlap with each file's path), extract their public signatures
/// via `checker`, and return them joined into a single system-prompt-ready
/// string.
pub fn fetch_relevant_axioms_in(
    task_description: &str,
    codebase_dir: &Path,
    checker: &dyn EidosChecker,
) -> String {
    let task_tokens = tokenize(task_description);
    let mut files = Vec::new();
    collect_rs_files(codebase_dir, &mut files);

    let mut scored: Vec<(usize, PathBuf)> = files
        .into_iter()
        .map(|f| (score(&task_tokens, &f), f))
        .filter(|(s, _)| *s > 0)
        .collect();
    scored.sort_by(|a, b| b.0.cmp(&a.0));

    let mut out = String::new();
    for (_, path) in scored.into_iter().take(TOP_K) {
        let Ok(source) = std::fs::read_to_string(&path) else {
            continue;
        };
        let sigs = checker.extract_module_signatures(&source);
        if sigs.is_empty() {
            continue;
        }
        out.push_str(&format!("// file: {}\n", path.display()));
        for sig in sigs {
            out.push_str(&sig);
            out.push('\n');
        }
        out.push('\n');
    }
    out
}

/// Convenience wrapper matching the requested `fetch_relevant_axioms(&str) -> String`
/// signature: scans the current directory using [`StubEidosChecker`]. Prefer
/// [`fetch_relevant_axioms_in`] in real call sites, which lets you choose the
/// codebase directory and checker explicitly.
pub fn fetch_relevant_axioms(task_description: &str) -> String {
    fetch_relevant_axioms_in(
        task_description,
        Path::new("."),
        &StubEidosChecker::default(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_signatures_in_relevant_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("widget.rs"),
            "pub fn make_widget() {}\nfn helper() {}\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("unrelated.rs"), "pub fn other() {}\n").unwrap();

        let checker = StubEidosChecker::default();
        let out = fetch_relevant_axioms_in("build a widget", dir.path(), &checker);
        assert!(out.contains("pub fn make_widget"));
        assert!(!out.contains("pub fn other"));
    }

    #[test]
    fn empty_when_nothing_matches() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("widget.rs"), "pub fn make_widget() {}\n").unwrap();
        let checker = StubEidosChecker::default();
        let out = fetch_relevant_axioms_in("completely unrelated topic", dir.path(), &checker);
        assert!(out.is_empty());
    }
}
