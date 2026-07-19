//! TPT Locus MCP (Model Context Protocol) support (spec.txt §3 Agent Protocol).
//!
//! * [`client`] — an MCP client so Locus agents can call external MCP tool
//!   servers (e.g. filesystem, web-browsing, or third-party model wrappers).
//! * [`server`] — an MCP server that fronts a Locus [`ToolRegistry`], letting
//!   off-the-shelf MCP clients drive Locus's tools.
//! * [`protocol`] — the JSON-RPC 2.0 + MCP method types.
//! * [`transport`] — [`Transport`] implementations (in-process loopback for
//!   tests, stdio for client↔child and server-from-stdin).
//!
//! Both client and server are transport-agnostic: hand them any [`Transport`]
//! and they service the JSON-RPC conversation.

pub mod client;
pub mod protocol;
pub mod server;
pub mod transport;

pub use client::{McpClient, RemoteTool, RemoteToolResult};
pub use protocol::{
    ContentBlock, Implementation, InitializeParams, InitializeResult, JsonRpcError,
    JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, McpErrorCode, ResourceDefinition,
    ResourcesListResult, ServerCapabilities, ToolDefinition, ToolsCallParams, ToolsCallResult,
    ToolsCapability, ToolsListResult,
};
pub use server::{McpServer, SERVER_NAME, SERVER_VERSION};
pub use transport::{channel, StdioServerTransport, StdioTransport, Transport};

use anyhow::Result;
use std::sync::Arc;
use tpt_locus_core::tools::ToolRegistry;

/// Convenience: serve a [`ToolRegistry`] over the process's stdio as an MCP
/// server. Blocks until the transport closes. Used by `locus mcp serve`.
pub async fn serve_stdio(registry: Arc<ToolRegistry>) -> Result<()> {
    let transport: Box<dyn Transport> = Box::new(StdioServerTransport::new());
    let server = McpServer::shared(registry, transport);
    server.run().await
}
