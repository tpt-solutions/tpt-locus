//! MCP conformance checks against the JSON-RPC 2.0 envelope and MCP error
//! semantics (spec.txt §3 Agent Protocol, "Conformance tests against the
//! published MCP spec").

use tpt_locus_mcp::protocol::*;
use serde_json::json;

#[test]
fn envelope_is_jsonrpc_2_0() {
    let resp = JsonRpcResponse::success(json!(1), json!({ "ok": true }));
    let v = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["jsonrpc"], "2.0");
    assert_eq!(v["id"], 1);
    assert!(v.get("result").is_some());
    assert!(v.get("error").is_none());
}

#[test]
fn failure_carries_standard_code() {
    let resp = JsonRpcResponse::failure(json!(2), McpErrorCode::ToolNotFound, "missing");
    let v = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["error"]["code"], -32001);
    assert_eq!(v["error"]["message"], "missing");
}

#[test]
fn standard_rfc_error_codes() {
    assert_eq!(McpErrorCode::ParseError.code(), -32700);
    assert_eq!(McpErrorCode::InvalidRequest.code(), -32600);
    assert_eq!(McpErrorCode::MethodNotFound.code(), -32601);
    assert_eq!(McpErrorCode::InvalidParams.code(), -32602);
    assert_eq!(McpErrorCode::InternalError.code(), -32603);
}

#[test]
fn tool_call_result_serializes_correctly() {
    let ok = ToolsCallResult::text("hello");
    let v = serde_json::to_value(&ok).unwrap();
    assert_eq!(v["content"][0]["type"], "text");
    assert_eq!(v["content"][0]["text"], "hello");
    assert_eq!(v["isError"], false);

    let err = ToolsCallResult::error("boom");
    let v = serde_json::to_value(&err).unwrap();
    assert_eq!(v["content"][0]["text"], "boom");
    assert_eq!(v["isError"], true);
    assert_eq!(err.text_content(), "boom");
}

#[test]
fn initialize_result_has_protocol_and_caps() {
    let r = InitializeResult {
        protocol_version: PROTOCOL_VERSION.into(),
        capabilities: ServerCapabilities {
            tools: Some(ToolsCapability {
                list_changed: Some(false),
            }),
            resources: Some(json!({})),
        },
        server_info: Implementation {
            name: "x".into(),
            version: "1".into(),
        },
        instructions: None,
    };
    let v = serde_json::to_value(&r).unwrap();
    assert_eq!(v["protocolVersion"], PROTOCOL_VERSION);
    assert!(v["capabilities"]["tools"].is_object());
}

#[test]
fn request_without_id_is_notification_shaped() {
    let note = JsonRpcNotification {
        jsonrpc: "2.0".into(),
        method: "notifications/initialized".into(),
        params: Some(json!({})),
    };
    let s = serde_json::to_string(&note).unwrap();
    assert!(!s.contains("\"id\""));
}
