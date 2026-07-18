#!/usr/bin/env python3
"""Standalone, dependency-free MCP server for the Locus third-party
compatibility smoke test (spec.txt §3 Agent Protocol, "Compatibility smoke
test against at least one third-party MCP client and server").

This is an *independent* implementation of the Model Context Protocol: it does
not import any Locus code or the official Python `mcp` SDK. It speaks JSON-RPC
2.0 with line-delimited messages over stdio, exactly as a real third-party
tool server would, so that `tpt-locus-mcp`'s `McpClient` can be proven to
interoperate with an implementation it did not author.

Tools exposed:
  * ``add``      -- add two numbers (floats)
  * ``reverse``  -- reverse a string

Run as ``python server.py``; it reads requests on stdin and writes responses
to stdout, one JSON object per line, until stdin closes.
"""

import json
import sys

PROTOCOL_VERSION = "2024-11-05"
SERVER_NAME = "third-party-mcp-server"
SERVER_VERSION = "0.0.1"


def _read_message() -> dict | None:
    line = sys.stdin.readline()
    if not line:
        return None
    line = line.strip()
    if not line:
        return None
    return json.loads(line)


def _write_message(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def _success(req_id, result):
    _write_message(
        {"jsonrpc": "2.0", "id": req_id, "result": result}
    )


def _error(req_id, code, message):
    _write_message(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": code, "message": message},
        }
    )


def _handle_initialize(req_id, params):
    # Echo back the negotiated protocol version; a real server would pick the
    # highest version it and the client both support.
    _success(
        req_id,
        {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
        },
    )


def _handle_ping(req_id, params):
    _success(req_id, {})


def _handle_tools_list(req_id, params):
    _success(
        req_id,
        {
            "tools": [
                {
                    "name": "add",
                    "description": "Add two numbers a and b.",
                    "input_schema": {
                        "type": "object",
                        "properties": {
                            "a": {"type": "number"},
                            "b": {"type": "number"},
                        },
                        "required": ["a", "b"],
                    },
                },
                {
                    "name": "reverse",
                    "description": "Reverse the given string.",
                    "input_schema": {
                        "type": "object",
                        "properties": {"s": {"type": "string"}},
                        "required": ["s"],
                    },
                },
            ]
        },
    )


def _handle_tools_call(req_id, params):
    name = params.get("name")
    arguments = params.get("arguments") or {}
    try:
        if name == "add":
            a = float(arguments.get("a", 0))
            b = float(arguments.get("b", 0))
            result = str(a + b)
        elif name == "reverse":
            result = str(arguments.get("s", ""))[::-1]
        else:
            _error(req_id, -32001, f"tool not found: {name}")
            return
    except Exception as exc:  # noqa: BLE001 - surface any tool failure as MCP error
        _success(
            req_id,
            {
                "content": [{"type": "text", "text": f"tool error: {exc}"}],
                "isError": True,
            },
        )
        return

    _success(
        req_id,
        {
            "content": [{"type": "text", "text": result}],
            "isError": False,
        },
    )


HANDLERS = {
    "initialize": _handle_initialize,
    "ping": _handle_ping,
    "tools/list": _handle_tools_list,
    "tools/call": _handle_tools_call,
}

# JSON-RPC standard error codes.
METHOD_NOT_FOUND = -32601


def main() -> int:
    while True:
        msg = _read_message()
        if msg is None:
            return 0
        req_id = msg.get("id")
        method = msg.get("method")
        params = msg.get("params") or {}

        # Notifications (no id) require no response. The most common is
        # "notifications/initialized"; we simply ignore them.
        if req_id is None:
            continue

        handler = HANDLERS.get(method)
        if handler is None:
            _error(req_id, METHOD_NOT_FOUND, f"method not found: {method}")
            continue

        handler(req_id, params)


if __name__ == "__main__":
    sys.exit(main())
