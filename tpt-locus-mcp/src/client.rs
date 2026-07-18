//! MCP client: lets Locus agents call out to external MCP tool servers
//! (spec.txt §3 Agent Protocol).
//!
//! The client drives the `initialize` handshake, then exposes typed
//! `list_tools` / `call_tool` helpers. Each outgoing request is assigned a
//! monotonically increasing id and the corresponding response is correlated
//! from the inbound stream (MCP responses may arrive out of order relative to
//! notifications, so we match on `id`).

use anyhow::Result;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::protocol::*;
use crate::transport::Transport;

/// A tool discovered on a remote MCP server.
#[derive(Debug, Clone)]
pub struct RemoteTool {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Value,
}

/// The result of invoking a remote tool.
#[derive(Debug, Clone)]
pub struct RemoteToolResult {
    pub content: String,
    pub is_error: bool,
}

/// A connected MCP client.
pub struct McpClient {
    transport: Arc<dyn Transport>,
    next_id: AtomicU64,
    /// Pending request id -> oneshot to deliver the response.
    pending: Arc<Mutex<HashMap<u64, tokio::sync::oneshot::Sender<JsonRpcResponse>>>>,
    server_info: Arc<Mutex<Option<Implementation>>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl McpClient {
    pub fn new(transport: Box<dyn Transport>) -> Self {
        Self {
            transport: transport.into(),
            next_id: AtomicU64::new(1),
            pending: Arc::new(Mutex::new(HashMap::new())),
            server_info: Arc::new(Mutex::new(None)),
            task: Mutex::new(None),
        }
    }

    /// Connect: spawn the inbound reader task and perform `initialize`, storing
    /// the server's reported info. The transport must be ready to send/recv.
    pub async fn connect(self) -> Result<Arc<Self>> {
        let pending = self.pending.clone();
        let server_info = self.server_info.clone();
        let transport = self.transport.clone();
        let reader_task = tokio::spawn(async move {
            Self::reader_loop(transport, pending, server_info).await;
        });
        *self.task.lock().await = Some(reader_task);

        let client = Arc::new(self);
        let result = client
            .request(
                "initialize",
                json!({
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": { "name": "tpt-locus", "version": env!("CARGO_PKG_VERSION") }
                }),
            )
            .await?;
        let init: InitializeResult = serde_json::from_value(result)
            .map_err(|e| anyhow::anyhow!("bad initialize result: {e}"))?;
        info!(server = %init.server_info.name, version = %init.server_info.version, "mcp handshake complete");
        *client.server_info.lock().await = Some(init.server_info);
        // Notify the server we are initialized.
        client
            .notify("notifications/initialized", json!({}))
            .await?;
        Ok(client)
    }

    /// Reported server implementation (after [`McpClient::connect`]).
    pub async fn server_info(&self) -> Option<Implementation> {
        self.server_info.lock().await.clone()
    }

    /// List tools advertised by the remote server.
    pub async fn list_tools(self: &Arc<Self>) -> Result<Vec<RemoteTool>> {
        let result = self.request("tools/list", json!({})).await?;
        let listed: ToolsListResult =
            serde_json::from_value(result).map_err(|e| anyhow::anyhow!("bad tools/list: {e}"))?;
        Ok(listed
            .tools
            .into_iter()
            .map(|t| RemoteTool {
                name: t.name,
                description: t.description,
                input_schema: t.input_schema,
            })
            .collect())
    }

    /// Call a remote tool by name with JSON arguments.
    pub async fn call_tool(
        self: &Arc<Self>,
        name: &str,
        arguments: Value,
    ) -> Result<RemoteToolResult> {
        let result = self
            .request(
                "tools/call",
                json!({ "name": name, "arguments": arguments }),
            )
            .await?;
        let called: ToolsCallResult =
            serde_json::from_value(result).map_err(|e| anyhow::anyhow!("bad tools/call: {e}"))?;
        Ok(RemoteToolResult {
            content: called.text_content(),
            is_error: called.is_error.unwrap_or(false),
        })
    }

    /// Send a `ping` and assert an empty result comes back.
    pub async fn ping(self: &Arc<Self>) -> Result<()> {
        self.request("ping", json!({})).await?;
        Ok(())
    }

    // --- internal helpers ---

    async fn request(self: &Arc<Self>, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let req = JsonRpcRequest {
            jsonrpc: "2.0".into(),
            id: Some(json!(id)),
            method: method.into(),
            params: Some(params),
        };
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        let line = serde_json::to_string(&req)?;
        self.transport.send(&line).await?;
        debug!(id, method, "mcp request sent");

        let resp = tokio::time::timeout(std::time::Duration::from_secs(30), rx)
            .await
            .map_err(|_| anyhow::anyhow!("mcp request {method} timed out"))?
            .map_err(|_| anyhow::anyhow!("mcp response channel dropped"))?;

        if let Some(err) = resp.error {
            anyhow::bail!(
                "mcp error {code}: {msg}",
                code = err.code,
                msg = err.message
            );
        }
        resp.result
            .ok_or_else(|| anyhow::anyhow!("mcp response had no result"))
    }

    async fn notify(&self, method: &str, params: Value) -> Result<()> {
        let note = JsonRpcNotification {
            jsonrpc: "2.0".into(),
            method: method.into(),
            params: Some(params),
        };
        let line = serde_json::to_string(&note)?;
        self.transport.send(&line).await
    }

    async fn reader_loop(
        transport: Arc<dyn Transport>,
        pending: Arc<Mutex<HashMap<u64, tokio::sync::oneshot::Sender<JsonRpcResponse>>>>,
        _server_info: Arc<Mutex<Option<Implementation>>>,
    ) {
        loop {
            let msg = match transport.receive().await {
                Ok(Some(m)) => m,
                Ok(None) => {
                    debug!("mcp client transport closed");
                    break;
                }
                Err(e) => {
                    warn!(error = %e, "mcp client receive error");
                    break;
                }
            };
            let resp: JsonRpcResponse = match serde_json::from_str(&msg) {
                Ok(r) => r,
                Err(e) => {
                    warn!(error = %e, "mcp client: ignoring malformed response");
                    continue;
                }
            };
            // Correlate by id.
            let id = match resp.id.as_u64() {
                Some(id) => id,
                None => {
                    debug!("mcp client: response without numeric id; ignoring");
                    continue;
                }
            };
            if let Some(tx) = pending.lock().await.remove(&id) {
                let _ = tx.send(resp);
            }
        }
        // Fail any still-pending requests so callers don't hang forever.
        let mut map = pending.lock().await;
        for (_id, tx) in map.drain() {
            let _ = tx.send(JsonRpcResponse {
                jsonrpc: "2.0".into(),
                id: Value::Null,
                result: None,
                error: Some(crate::protocol::JsonRpcError {
                    code: McpErrorCode::InternalError.code(),
                    message: "transport closed".into(),
                    data: None,
                }),
            });
        }
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        if let Some(handle) = self.task.get_mut().take() {
            handle.abort();
        }
    }
}
