//! MCP server: exposes a Locus [`ToolRegistry`] (spec.txt §2 Tool-Use Routing)
//! as MCP tools for off-the-shelf models and clients to consume (spec.txt §3
//! Agent Protocol).
//!
//! The server is transport-agnostic — hand it any [`Transport`] and it will
//! service the JSON-RPC loop until the peer disconnects or [`McpServer::stop`]
//! is called.

use anyhow::Result;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::Notify;
use tpt_locus_core::tools::{ToolRegistry, ToolRequest};
use tracing::{debug, info, warn};

use crate::protocol::*;
use crate::transport::Transport;

/// Default server name reported in `initialize`.
pub const SERVER_NAME: &str = "tpt-locus";
/// Default server version (workspace version at build time).
pub const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// An MCP server fronting a [`ToolRegistry`].
pub struct McpServer {
    registry: Arc<ToolRegistry>,
    transport: Box<dyn Transport>,
    stop: Arc<Notify>,
}

impl McpServer {
    pub fn new(registry: Arc<ToolRegistry>, transport: Box<dyn Transport>) -> Self {
        Self {
            registry,
            transport,
            stop: Arc::new(Notify::new()),
        }
    }

    /// Signal the run loop to exit at the next opportunity.
    pub fn stop(&self) {
        self.stop.notify_one();
    }

    /// Build the `initialize` result advertised to clients.
    fn initialize_result(&self) -> InitializeResult {
        InitializeResult {
            protocol_version: PROTOCOL_VERSION.into(),
            capabilities: ServerCapabilities {
                tools: Some(ToolsCapability {
                    list_changed: Some(false),
                }),
                resources: Some(json!({})),
            },
            server_info: Implementation {
                name: SERVER_NAME.into(),
                version: SERVER_VERSION.into(),
            },
            instructions: Some(
                "Locus MCP server. Call tools/list for available tools and \
                 tools/call to invoke one."
                    .into(),
            ),
        }
    }

    /// Handle a single parsed request, returning the JSON-RPC response to send.
    async fn handle_request(&self, req: &JsonRpcRequest) -> JsonRpcResponse {
        let id = req.id.clone().unwrap_or(Value::Null);
        match req.method.as_str() {
            "initialize" => JsonRpcResponse::success(
                id,
                serde_json::to_value(self.initialize_result()).unwrap(),
            ),
            "ping" => JsonRpcResponse::success(id, json!({})),
            "tools/list" => self.handle_tools_list(id),
            "tools/call" => self.handle_tools_call(req, id).await,
            "resources/list" => JsonRpcResponse::success(
                id,
                serde_json::to_value(ResourcesListResult { resources: vec![] }).unwrap(),
            ),
            other => {
                warn!(method = other, "mcp method not found");
                JsonRpcResponse::failure(id, McpErrorCode::MethodNotFound, other)
            }
        }
    }

    fn handle_tools_list(&self, id: Value) -> JsonRpcResponse {
        let tools = self
            .registry
            .names()
            .into_iter()
            .map(|name| {
                // Resolve a tool definition via the registry's public surface.
                let def = self.registry.describe(&name);
                ToolDefinition {
                    name,
                    description: def.as_ref().map(|d| d.description.clone()),
                    input_schema: def
                        .as_ref()
                        .map(|d| d.input_schema.clone())
                        .unwrap_or_else(default_input_schema),
                }
            })
            .collect();
        JsonRpcResponse::success(
            id,
            serde_json::to_value(ToolsListResult {
                tools,
                next_cursor: None,
            })
            .unwrap(),
        )
    }

    async fn handle_tools_call(&self, req: &JsonRpcRequest, id: Value) -> JsonRpcResponse {
        let params: ToolsCallParams = match req
            .params
            .as_ref()
            .and_then(|p| serde_json::from_value(p.clone()).ok())
        {
            Some(p) => p,
            None => {
                return JsonRpcResponse::failure(
                    id,
                    McpErrorCode::InvalidParams,
                    "tools/call requires {name, arguments?}",
                )
            }
        };
        let arguments = params.arguments.unwrap_or(Value::Null);
        if !self.registry.has(&params.name) {
            return JsonRpcResponse::failure(
                id,
                McpErrorCode::ToolNotFound,
                format!("no such tool '{}'", params.name),
            );
        }
        let result = self
            .registry
            .route(ToolRequest::new(params.name.clone(), arguments))
            .await;
        if result.ok {
            let text = serde_json::to_string_pretty(&result.output).unwrap_or_else(|_| "{}".into());
            JsonRpcResponse::success(
                id,
                serde_json::to_value(ToolsCallResult::text(text)).unwrap(),
            )
        } else {
            let msg = result.error.unwrap_or_else(|| "tool failed".into());
            JsonRpcResponse::success(
                id,
                serde_json::to_value(ToolsCallResult::error(msg)).unwrap(),
            )
        }
    }

    /// Run the JSON-RPC service loop. Each received message is dispatched and,
    /// unless it is a notification, a response is sent. Exits when the
    /// transport closes or [`McpServer::stop`] is signalled.
    pub async fn run(self: Arc<Self>) -> Result<()> {
        info!(server = SERVER_NAME, "mcp server starting");
        loop {
            let recv = tokio::select! {
                _ = self.stop.notified() => {
                    debug!("mcp server stop signalled");
                    break;
                }
                msg = self.transport.receive() => msg,
            };
            let msg = match recv {
                Ok(Some(m)) => m,
                Ok(None) => {
                    debug!("mcp transport closed; server exiting");
                    break;
                }
                Err(e) => {
                    warn!(error = %e, "mcp transport receive error");
                    break;
                }
            };

            let parsed: Value = match serde_json::from_str(&msg) {
                Ok(v) => v,
                Err(e) => {
                    let resp = JsonRpcResponse::failure(
                        Value::Null,
                        McpErrorCode::ParseError,
                        format!("invalid JSON-RPC: {e}"),
                    );
                    self.send_json(&resp).await?;
                    continue;
                }
            };

            // Notifications have no `id` and no response.
            if parsed.get("id").is_none() && parsed.get("method").is_some() {
                debug!(
                    method = parsed.get("method").and_then(|m| m.as_str()),
                    "mcp notification"
                );
                continue;
            }

            let req: JsonRpcRequest = match serde_json::from_value(parsed) {
                Ok(r) => r,
                Err(e) => {
                    let resp = JsonRpcResponse::failure(
                        Value::Null,
                        McpErrorCode::InvalidRequest,
                        format!("invalid request: {e}"),
                    );
                    self.send_json(&resp).await?;
                    continue;
                }
            };

            let resp = self.handle_request(&req).await;
            self.send_json(&resp).await?;
        }
        info!("mcp server stopped");
        Ok(())
    }

    async fn send_json(&self, resp: &JsonRpcResponse) -> Result<()> {
        let line = serde_json::to_string(resp)?;
        self.transport.send(&line).await
    }
}

/// Helper so `run` can take `Arc<Self>`.
impl McpServer {
    /// Convenience constructor returning an `Arc<McpServer>` ready for
    /// [`McpServer::run`].
    pub fn shared(registry: Arc<ToolRegistry>, transport: Box<dyn Transport>) -> Arc<Self> {
        Arc::new(Self::new(registry, transport))
    }
}
