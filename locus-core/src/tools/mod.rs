//! Unified tool-use routing (spec.txt §2 Tool-Use Routing).
//!
//! Agents don't call tools directly; they emit a [`ToolRequest`] that the
//! [`ToolRegistry`] routes to the concrete [`Tool`] implementation by name.
//! The registry enforces a per-call timeout and, on timeout/error, walks an
//! ordered list of fallback tools so a single flaky backend doesn't sink a
//! goal. Every call produces a [`ToolResult`] that can be linked into the
//! shared blackboard (and thereby persisted to Keystone DB) via
//! [`ToolRegistry::route_into`].
//!
//! The bundled [`EchoTool`], [`WebSearchTool`], [`CodeExecTool`] and
//! [`DbQueryTool`] are deterministic stand-ins for real backends; swap them
//! for production connectors without touching the routing logic.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tracing::instrument;
use uuid::Uuid;

use crate::agent::AgentId;
use crate::blackboard::{Blackboard, Finding};
use crate::dag::TaskId;

/// Stable id for a single tool invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ToolCallId(pub Uuid);

impl ToolCallId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for ToolCallId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for ToolCallId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// MCP-facing description of a registered tool: its name, human-readable
/// description, and JSON-Schema input definition.
#[derive(Debug, Clone)]
pub struct ToolDescription {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Value,
}

/// A request from an agent for a tool to run.
#[derive(Debug, Clone)]
pub struct ToolRequest {
    pub id: ToolCallId,
    /// Name of the primary tool to invoke (must be registered).
    pub tool: String,
    /// Free-form, tool-specific parameters (typically JSON from an LLM).
    pub params: serde_json::Value,
    /// Per-call timeout. `None` falls back to [`DEFAULT_TIMEOUT`].
    pub timeout: Option<Duration>,
    /// Alternative tool names to try, in order, if the primary call fails or
    /// times out. The first fallback that succeeds wins.
    pub fallbacks: Vec<String>,
}

impl ToolRequest {
    pub fn new(tool: impl Into<String>, params: serde_json::Value) -> Self {
        Self {
            id: ToolCallId::new(),
            tool: tool.into(),
            params,
            timeout: None,
            fallbacks: Vec::new(),
        }
    }

    /// Attach an ordered fallback chain.
    pub fn with_fallbacks(mut self, fallbacks: Vec<String>) -> Self {
        self.fallbacks = fallbacks;
        self
    }

    /// Override the per-call timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

/// The outcome of a routed tool call.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolResult {
    pub id: ToolCallId,
    /// The tool that actually produced this result (may be a fallback).
    pub tool: String,
    pub ok: bool,
    /// Structured output from the tool (on success).
    pub output: serde_json::Value,
    /// Error detail when `ok == false`.
    pub error: Option<String>,
    /// Wall-clock time the (winning) call took, in milliseconds.
    pub elapsed_ms: u64,
    /// True when a fallback tool satisfied the request instead of the primary.
    pub used_fallback: bool,
}

/// A concrete, invocable tool. Implementors encapsulate a single backend
/// (web search, code execution, a DB query, ...).
#[async_trait]
pub trait Tool: Send + Sync {
    /// Unique, stable tool name used for routing.
    fn name(&self) -> &str;

    /// Capability tags this tool advertises (defaults to its name). Used by
    /// the agent registry / DAG scheduler to match tool requirements.
    fn capabilities(&self) -> Vec<String> {
        vec![self.name().to_string()]
    }

    /// Human-readable description, surfaced to MCP clients (spec.txt §3 Agent
    /// Protocol). Defaults to the tool name when not overridden.
    fn description(&self) -> String {
        self.name().to_string()
    }

    /// JSON Schema (draft-07 object) describing this tool's input, surfaced to
    /// MCP clients via `tools/list`. Defaults to a permissive object schema.
    fn input_schema(&self) -> serde_json::Value {
        serde_json::json!({
            "type": "object",
            "properties": {},
            "additionalProperties": true,
        })
    }

    /// Run the tool. Must be cancel-safe with respect to the registry's
    /// timeout: returning promptly on `Err` lets the registry try a fallback.
    async fn invoke(&self, params: serde_json::Value) -> anyhow::Result<serde_json::Value>;
}

/// Default per-call timeout when a [`ToolRequest`] doesn't specify one.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// The routing table. Holds every registered [`Tool`] and is the single
/// entry point agents use to run tools.
#[derive(Default)]
pub struct ToolRegistry {
    tools: HashMap<String, Box<dyn Tool>>,
}

impl ToolRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a tool. Registering a name that already exists replaces it.
    pub fn register(&mut self, tool: Box<dyn Tool>) {
        self.tools.insert(tool.name().to_string(), tool);
    }

    /// Register by value (any `T: Tool + 'static`).
    pub fn register_tool<T: Tool + 'static>(&mut self, tool: T) {
        self.register(Box::new(tool));
    }

    /// All registered tool names.
    pub fn names(&self) -> Vec<String> {
        self.tools.keys().cloned().collect()
    }

    /// True when a tool with `name` is registered.
    pub fn has(&self, name: &str) -> bool {
        self.tools.contains_key(name)
    }

    /// MCP-facing description of a registered tool (name, description, input
    /// schema). Returns `None` for unknown tools.
    pub fn describe(&self, name: &str) -> Option<ToolDescription> {
        self.tools.get(name).map(|t| ToolDescription {
            name: t.name().to_string(),
            description: t.description(),
            input_schema: t.input_schema(),
        })
    }

    /// Capability tags across every registered tool (for scheduler matching).
    pub fn capabilities(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .tools
            .values()
            .flat_map(|t| t.capabilities())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// Route `req` to the primary tool, applying its timeout, then walk any
    /// fallbacks on failure/timeout. Always returns a [`ToolResult`] (even on
    /// total failure) so callers can record and reason about the outcome.
    #[instrument(skip_all, fields(tool = %req.tool, has_fallbacks = !req.fallbacks.is_empty()))]
    pub async fn route(&self, req: ToolRequest) -> ToolResult {
        let candidates: Vec<String> = std::iter::once(req.tool.clone())
            .chain(req.fallbacks.iter().cloned())
            .collect();

        let mut last_error: Option<String> = None;
        for (i, name) in candidates.iter().enumerate() {
            let tool = match self.tools.get(name) {
                Some(t) => t,
                None => {
                    last_error = Some(format!("no such tool '{name}'"));
                    continue;
                }
            };
            let timeout = req.timeout.unwrap_or(DEFAULT_TIMEOUT);
            let start = Instant::now();
            let outcome = tokio::time::timeout(timeout, tool.invoke(req.params.clone())).await;
            match outcome {
                Ok(Ok(output)) => {
                    return ToolResult {
                        id: req.id,
                        tool: name.clone(),
                        ok: true,
                        output,
                        error: None,
                        elapsed_ms: start.elapsed().as_millis() as u64,
                        used_fallback: i > 0,
                    };
                }
                Ok(Err(e)) => {
                    last_error = Some(format!("tool '{name}' failed: {e}"));
                }
                Err(_) => {
                    last_error = Some(format!("tool '{name}' timed out after {timeout:?}"));
                }
            }
        }

        ToolResult {
            id: req.id,
            tool: req.tool.clone(),
            ok: false,
            output: serde_json::Value::Null,
            error: last_error,
            elapsed_ms: 0,
            used_fallback: candidates.len() > 1,
        }
    }

    /// Route `req` and, on completion, link the result into `blackboard` as a
    /// finding authored by `author` (optionally scoped to `task`). When the
    /// blackboard is Keystone-backed this both persists the call and makes it
    /// visible to other agents (spec.txt §2 Tool-Use Routing item 4).
    #[instrument(skip_all, fields(tool = %req.tool, task = ?task))]
    pub async fn route_into(
        &self,
        req: ToolRequest,
        blackboard: &dyn Blackboard,
        author: AgentId,
        task: Option<TaskId>,
    ) -> anyhow::Result<ToolResult> {
        let result = self.route(req).await;
        let kind = if result.ok { "tool_result" } else { "tool_error" };
        let mut finding = Finding::new(
            author,
            kind,
            serde_json::to_string(&result).unwrap_or_else(|_| "{}".to_string()),
        );
        finding.task = task;
        finding.embedding = None;
        blackboard.post(finding).await?;
        Ok(result)
    }
}

// ---------------------------------------------------------------------------
// Bundled, deterministic stand-in tools.
//
// These let the routing layer be exercised end-to-end (and the gateway/CLI
// demo) without external network access. Replace with production connectors
// (real search API, sandboxed code runner, DB client) as they land.
// ---------------------------------------------------------------------------

/// Echoes its `input` param back as the output. Useful for tests and as a
/// trivial capability probe.
pub struct EchoTool;

#[async_trait]
impl Tool for EchoTool {
    fn name(&self) -> &str {
        "echo"
    }

    async fn invoke(&self, params: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        Ok(serde_json::json!({ "echo": params.get("input").cloned().unwrap_or(serde_json::Value::Null) }))
    }
}

/// Stand-in web search: returns deterministic mock hits derived from the
/// `query` param. Swap for a real search backend later.
pub struct WebSearchTool;

#[async_trait]
impl Tool for WebSearchTool {
    fn name(&self) -> &str {
        "web_search"
    }

    async fn invoke(&self, params: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let query = params
            .get("query")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Ok(serde_json::json!({
            "query": query,
            "hits": [
                { "title": format!("Result 1 for {query}"), "url": "https://example.com/1" },
                { "title": format!("Result 2 for {query}"), "url": "https://example.com/2" }
            ]
        }))
    }
}

/// Stand-in code execution: echoes the `code` param as if it ran. Replace with
/// a sandboxed runner (e.g. routed to `tpt-gpu` in Phase 12).
pub struct CodeExecTool;

#[async_trait]
impl Tool for CodeExecTool {
    fn name(&self) -> &str {
        "code_exec"
    }

    async fn invoke(&self, params: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let code = params
            .get("code")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Ok(serde_json::json!({
            "ran": code,
            "stdout": format!("(stub) executed {code}"),
            "exit_code": 0
        }))
    }
}

/// Stand-in DB query: returns a mock row set for the `sql` param.
pub struct DbQueryTool;

#[async_trait]
impl Tool for DbQueryTool {
    fn name(&self) -> &str {
        "db_query"
    }

    async fn invoke(&self, params: serde_json::Value) -> anyhow::Result<serde_json::Value> {
        let sql = params
            .get("sql")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        Ok(serde_json::json!({
            "sql": sql,
            "rows": [ { "id": 1, "note": "stub row" } ],
            "row_count": 1
        }))
    }
}

/// Register the bundled stand-in tools into `registry`.
pub fn register_builtins(registry: &mut ToolRegistry) {
    registry.register_tool(EchoTool);
    registry.register_tool(WebSearchTool);
    registry.register_tool(CodeExecTool);
    registry.register_tool(DbQueryTool);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blackboard::MemoryBlackboard;

    /// Test tool that always fails, to exercise fallback selection.
    struct FailTool;
    #[async_trait]
    impl Tool for FailTool {
        fn name(&self) -> &str {
            "always_fail"
        }
        async fn invoke(&self, _: serde_json::Value) -> anyhow::Result<serde_json::Value> {
            anyhow::bail!("intentional failure")
        }
    }

    /// Test tool that sleeps longer than its timeout, to exercise timeout.
    struct SlowTool;
    #[async_trait]
    impl Tool for SlowTool {
        fn name(&self) -> &str {
            "slow"
        }
        async fn invoke(&self, _: serde_json::Value) -> anyhow::Result<serde_json::Value> {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(serde_json::Value::Null)
        }
    }

    #[tokio::test]
    async fn routes_to_primary_tool() {
        let mut reg = ToolRegistry::new();
        reg.register_tool(EchoTool);
        let res = reg
            .route(ToolRequest::new("echo", serde_json::json!({ "input": 42 })))
            .await;
        assert!(res.ok);
        assert_eq!(res.tool, "echo");
        assert!(!res.used_fallback);
        assert_eq!(res.output["echo"], 42);
    }

    #[tokio::test]
    async fn unknown_tool_reports_error() {
        let reg = ToolRegistry::new();
        let res = reg
            .route(ToolRequest::new("nope", serde_json::Value::Null))
            .await;
        assert!(!res.ok);
        assert!(res.error.unwrap().contains("no such tool"));
    }

    #[tokio::test]
    async fn fallback_used_when_primary_fails() {
        let mut reg = ToolRegistry::new();
        reg.register_tool(FailTool);
        reg.register_tool(EchoTool);
        let res = reg
            .route(
                ToolRequest::new("always_fail", serde_json::Value::Null)
                    .with_fallbacks(vec!["echo".into()]),
            )
            .await;
        assert!(res.ok);
        assert_eq!(res.tool, "echo");
        assert!(res.used_fallback);
    }

    #[tokio::test]
    async fn timeout_triggers_fallback() {
        let mut reg = ToolRegistry::new();
        reg.register_tool(SlowTool);
        reg.register_tool(EchoTool);
        let res = reg
            .route(
                ToolRequest::new("slow", serde_json::Value::Null)
                    .with_timeout(Duration::from_millis(50))
                    .with_fallbacks(vec!["echo".into()]),
            )
            .await;
        assert!(res.ok);
        assert_eq!(res.tool, "echo");
        assert!(res.used_fallback);
        // Slept tool must not have actually consumed 10s.
        assert!(res.elapsed_ms < 5_000);
    }

    #[tokio::test]
    async fn all_candidates_failing_yields_error() {
        let mut reg = ToolRegistry::new();
        reg.register_tool(FailTool);
        let res = reg
            .route(
                ToolRequest::new("always_fail", serde_json::Value::Null)
                    .with_fallbacks(vec!["always_fail".into()]),
            )
            .await;
        assert!(!res.ok);
        assert!(res.error.is_some());
        assert!(res.used_fallback);
    }

    #[tokio::test]
    async fn route_into_links_result_to_blackboard() {
        let mut reg = ToolRegistry::new();
        reg.register_tool(EchoTool);
        reg.register_tool(WebSearchTool);
        let bb = MemoryBlackboard::new();
        let author = AgentId::new();
        let task = TaskId::new();

        let res = reg
            .route_into(
                ToolRequest::new("web_search", serde_json::json!({ "query": "rust" })),
                &bb,
                author,
                Some(task),
            )
            .await
            .unwrap();
        assert!(res.ok);

        let findings = bb
            .read(author, &Default::default())
            .await
            .unwrap();
        assert_eq!(findings.len(), 1);
        assert_eq!(findings[0].kind, "tool_result");
        assert_eq!(findings[0].task, Some(task));
    }

    #[test]
    fn builtins_register_all_four() {
        let mut reg = ToolRegistry::new();
        register_builtins(&mut reg);
        let mut names = reg.names();
        names.sort();
        assert_eq!(
            names,
            vec!["code_exec", "db_query", "echo", "web_search"]
        );
    }
}
