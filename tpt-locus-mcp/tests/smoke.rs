//! End-to-end smoke test: a Locus `McpServer` fronting the built-in tool
//! registry is driven by an `McpClient` over an in-process loopback, proving
//! the client/server pair interoperate (spec.txt §3 Agent Protocol,
//! "Compatibility smoke test").

use std::sync::Arc;

use tpt_locus_core::tools::{register_builtins, ToolRegistry};
use tpt_locus_mcp::{channel, McpClient, McpServer};

async fn spawn_server() -> Arc<McpClient> {
    let (client_transport, server_transport) = channel();
    let registry = Arc::new({
        let mut r = ToolRegistry::new();
        register_builtins(&mut r);
        r
    });
    let server = McpServer::shared(registry, server_transport);
    tokio::spawn(async move { server.run().await });
    let client = McpClient::new(client_transport);
    client.connect().await.expect("connect")
}

#[tokio::test]
async fn client_server_roundtrip_over_loopback() {
    let client = spawn_server().await;
    client.ping().await.expect("ping");

    let tools = client.list_tools().await.expect("list_tools");
    let names: Vec<&str> = tools.iter().map(|t| t.name.as_str()).collect();
    assert!(names.contains(&"echo"));
    assert!(names.contains(&"web_search"));

    let result = client
        .call_tool("echo", serde_json::json!({ "input": 42 }))
        .await
        .expect("call_tool");
    assert!(!result.is_error);
    assert!(result.content.contains("42"));

    // Unknown tool yields an MCP error.
    let bad = client.call_tool("nope", serde_json::Value::Null).await;
    assert!(bad.is_err());
}

#[tokio::test]
async fn concurrent_clients_each_get_isolated_session() {
    // Two independent client/server pairs running concurrently exercise the
    // request/response correlation and reader-task machinery under load.
    let (c1, c2) = tokio::join!(spawn_server(), spawn_server());
    let (t1, t2) = tokio::join!(c1.list_tools(), c2.list_tools());
    assert!(!t1.expect("c1 list").is_empty());
    assert!(!t2.expect("c2 list").is_empty());
}
