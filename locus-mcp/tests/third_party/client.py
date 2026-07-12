#!/usr/bin/env python3
"""Standalone, dependency-free MCP client for the Locus third-party
compatibility smoke test (spec.txt §3 Agent Protocol).

Like ``server.py`` this is an *independent* implementation: no Locus imports,
no official MCP SDK. It drives whatever server is attached to its stdio
(in our test, that is Locus's own ``McpServer`` fronting the built-in tool
registry), performing the full handshake (``initialize`` ->
``notifications/initialized``), ``tools/list``, and a ``tools/call``, then
emits a single JSON summary line on stderr and exits 0 on success or non-zero
on any protocol failure. Using stderr for the summary (rather than stdout)
keeps the JSON-RPC stream on stdout clean.

Run as ``python client.py``.
"""

import json
import os
import sys

PROTOCOL_VERSION = "2024-11-05"
CLIENT_NAME = "third-party-mcp-client"
CLIENT_VERSION = "0.0.1"


def _send(obj: dict) -> None:
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()


def _notify(method: str, params: dict | None = None) -> None:
    msg = {"jsonrpc": "2.0", "method": method}
    if params is not None:
        msg["params"] = params
    _send(msg)


def _request(req_id, method: str, params: dict | None = None) -> None:
    msg = {"jsonrpc": "2.0", "id": req_id, "method": method}
    if params is not None:
        msg["params"] = params
    _send(msg)


def emit(summary: dict) -> None:
    # Prefer writing the summary to a file named by LOCUS_INTEROP_SUMMARY so a
    # harness can assert on it deterministically; otherwise fall back to stderr
    # (keeping stdout reserved for the JSON-RPC stream).
    payload = json.dumps(summary)
    path = os.environ.get("LOCUS_INTEROP_SUMMARY")
    if path:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(payload + "\n")
    else:
        print(payload, file=sys.stderr)


def main() -> int:
    next_id = 1

    def read_response():
        while True:
            line = sys.stdin.readline()
            if not line:
                return None
            line = line.strip()
            if not line:
                continue
            msg = json.loads(line)
            # Ignore unsolicited notifications from the server.
            if "id" not in msg or msg.get("id") is None:
                continue
            return msg

    # 1. initialize
    _request(
        next_id,
        "initialize",
        {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": {"name": CLIENT_NAME, "version": CLIENT_VERSION},
        },
    )
    resp = read_response()
    if resp is None or "result" not in resp:
        emit({"ok": False, "stage": "initialize", "detail": "no response"})
        return 1
    if resp["result"].get("protocolVersion") != PROTOCOL_VERSION:
        emit({"ok": False, "stage": "initialize", "detail": "protocol version mismatch"})
        return 1

    # 2. notify initialized
    _notify("notifications/initialized")

    # 3. tools/list
    next_id += 1
    _request(next_id, "tools/list")
    resp = read_response()
    if resp is None or "result" not in resp:
        emit({"ok": False, "stage": "tools/list", "detail": "no response"})
        return 1
    tools = [t["name"] for t in resp["result"].get("tools", [])]
    if not tools:
        emit({"ok": False, "stage": "tools/list", "detail": "empty tool list"})
        return 1

    # 4. tools/call -- pick a tool and verify, preferring "echo" (Locus
    #    builtins) and falling back to the first available.
    target = "echo" if "echo" in tools else tools[0]
    args = {"input": "interop"} if target == "echo" else {}
    next_id += 1
    _request(next_id, "tools/call", {"name": target, "arguments": args})
    resp = read_response()
    if resp is None or "result" not in resp:
        emit({"ok": False, "stage": "tools/call", "detail": "no response"})
        return 1
    call_result = resp["result"]
    if call_result.get("isError"):
        emit({"ok": False, "stage": "tools/call",
              "detail": "tool returned error",
              "tool": target})
        return 1

    emit({
        "ok": True,
        "tool": target,
        "tools": tools,
        "content": call_result.get("content"),
    })
    return 0


if __name__ == "__main__":
    sys.exit(main())
