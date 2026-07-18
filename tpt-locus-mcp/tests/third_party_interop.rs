//! Third-party MCP compatibility smoke test (spec.txt §3 Agent Protocol,
//! "Compatibility smoke test against at least one third-party MCP client and
//! server").
//!
//! Unlike `smoke.rs` (which only proves Locus's *own* client/server
//! interoperate over an in-process loopback), this test drives a genuinely
//! independent implementation of the Model Context Protocol: two Python
//! programs in `third_party/` that import no Locus code and no official MCP
//! SDK. We assert interoperability in *both* directions:
//!
//! * Locus `McpClient`  <-> third-party Python `server.py`  (Locus is the client)
//! * third-party Python `client.py` <-> Locus `McpServer` (Locus is the server)
//!
//! The Python interpreter is located at runtime; if none is available the test
//! is skipped (it still passes) rather than failing the suite in bare
//! environments.

use std::path::PathBuf;
use std::sync::Arc;

use tpt_locus_core::tools::{register_builtins, ToolRegistry};
use tpt_locus_mcp::{McpClient, McpServer, StdioTransport, Transport};

fn third_party_dir() -> PathBuf {
    // Tests run with the crate root as the working directory.
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/third_party")
}

/// Try the common interpreter names; return the one that exists on PATH, or
/// `None` if MCP third-party testing can't run here.
fn find_python() -> Option<String> {
    for cand in ["python", "python3", "py"] {
        if std::process::Command::new(cand)
            .arg("--version")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
        {
            return Some(cand.to_string());
        }
    }
    None
}

async fn connect_client_to(transport: Box<dyn Transport>) -> Arc<McpClient> {
    let client = McpClient::new(transport);
    client.connect().await.expect("mcp client connect")
}

#[tokio::test]
async fn locus_client_interoperates_with_third_party_server() {
    let python = match find_python() {
        Some(p) => p,
        None => {
            eprintln!("skipping: no python interpreter found on PATH");
            return;
        }
    };
    let script = third_party_dir().join("server.py");
    let transport = match StdioTransport::spawn(&python, &[script.to_str().unwrap()]) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("skipping: could not spawn third-party server: {e}");
            return;
        }
    };

    let client = connect_client_to(Box::new(transport)).await;

    // The third-party server advertises `add` and `reverse`.
    let tools = client.list_tools().await.expect("list_tools");
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"add"), "expected `add` tool, got {names:?}");
    assert!(
        names.contains(&"reverse"),
        "expected `reverse` tool, got {names:?}"
    );

    let added = client
        .call_tool("add", serde_json::json!({ "a": 2, "b": 3 }))
        .await
        .expect("call add");
    assert!(!added.is_error);
    assert!(
        added.content.contains("5"),
        "expected add(2,3)=5, got '{}'",
        added.content
    );

    let reversed = client
        .call_tool("reverse", serde_json::json!({ "s": "locus" }))
        .await
        .expect("call reverse");
    assert!(!reversed.is_error);
    assert!(reversed.content.contains("sucol"));
}

#[tokio::test]
async fn third_party_client_interoperates_with_locus_server() {
    let python = match find_python() {
        Some(p) => p,
        None => {
            eprintln!("skipping: no python interpreter found on PATH");
            return;
        }
    };
    let script = third_party_dir().join("client.py");

    // The third-party client writes its JSON summary to this temp file (or
    // stderr if unset) so we can assert on the outcome deterministically.
    let summary =
        std::env::temp_dir().join(format!("locus_mcp_interop_{}.json", std::process::id()));
    std::env::set_var("LOCUS_INTEROP_SUMMARY", &summary);
    let _ = std::fs::remove_file(&summary);

    // Spawn the Python client as a child process and *serve* it with Locus's
    // McpServer fronting the built-in tool registry. The server reads requests
    // from the client's stdout and writes responses to the client's stdin.
    let transport = match StdioTransport::spawn(&python, &[script.to_str().unwrap()]) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("skipping: could not spawn third-party client: {e}");
            return;
        }
    };
    let registry = Arc::new({
        let mut r = ToolRegistry::new();
        register_builtins(&mut r);
        r
    });
    let server = McpServer::shared(registry, Box::new(transport));
    // `run` returns when the client disconnects (its stdin closes).
    let _ = server.run().await;

    let text = std::fs::read_to_string(&summary)
        .expect("third-party client should have written a summary file");
    let report: serde_json::Value =
        serde_json::from_str(text.trim()).expect("summary should be valid JSON");
    assert_eq!(
        report.get("ok").and_then(|v| v.as_bool()),
        Some(true),
        "third-party client reported failure: {report}"
    );
    assert!(
        report
            .get("tools")
            .map(|t| t.as_array().map(|a| !a.is_empty()).unwrap_or(false))
            .unwrap_or(false),
        "third-party client saw no tools: {report}"
    );
    // `echo` is a Locus builtin; the client prefers it when present.
    assert_eq!(
        report.get("tool").and_then(|v| v.as_str()),
        Some("echo"),
        "expected third-party client to call `echo`: {report}"
    );
    let _ = std::fs::remove_file(&summary);
}
