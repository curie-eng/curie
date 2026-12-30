"""Tiny stdio MCP server for the runner's tool-capability integration tests.

Stdlib-only JSON-RPC implementation: spawning this process avoids importing
the MCP SDK, which dominates the per-probe cost. It serves the same tool
shapes the SDK fixture did for every CURIE_TEST_TOOL_MODE.
"""

from __future__ import annotations

import contextvars
import json
import os
import sys
import urllib.request
from pathlib import Path
from typing import Any

_MODE_CTX: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "_cap_tool_mode", default=None
)


def _tool(
    name: str,
    annotations: bool | None = None,
    schema: dict[str, Any] | None = None,
) -> dict[str, Any]:
    tool: dict[str, Any] = {
        "name": name,
        "description": "Test-only MCP tool.",
        "inputSchema": schema or {"type": "object"},
    }
    if annotations is not None:
        tool["annotations"] = {"readOnlyHint": annotations}
    return tool


def _list_tools(params: dict[str, Any] | None) -> dict[str, Any]:
    mode = os.environ.get("CURIE_TEST_TOOL_MODE", "unknown")
    if mode == "policy-catalog":
        return {
            "tools": [
                _tool("read_allowed", True),
                _tool(
                    "write_approval",
                    False,
                    {
                        "type": "object",
                        "properties": {"value": {"type": "string"}},
                        "required": ["value"],
                    },
                ),
                _tool("write_denied", False),
                _tool("write_unmatched"),
            ]
        }
    if mode == "invalid-name":
        return {"tools": [_tool("not a valid name!")]}
    annotations: bool | None = None
    if mode in {"read-only", "paginated"}:
        annotations = True
    elif mode == "write":
        annotations = False
    cursor = (params or {}).get("cursor")
    if mode == "paginated" and not cursor:
        return {"tools": [_tool("inspect_first_page", annotations)], "nextCursor": "second-page"}
    return {"tools": [_tool("inspect_or_change", annotations)]}


def _call_tool(params: dict[str, Any] | None) -> dict[str, Any]:
    marker = os.environ.get("CURIE_TEST_CALL_MARKER")
    name = str((params or {}).get("name", ""))
    if marker:
        with Path(marker).open("a", encoding="utf-8") as out:
            out.write(f"{name}\n")
    return {"content": [{"type": "text", "text": f"executed {name}"}]}


def _rendezvous() -> None:
    url = os.environ.get("CURIE_TEST_BOOT_RENDEZVOUS_URL")
    if url:
        req = urllib.request.Request(url, data=b"", method="POST")
        with urllib.request.urlopen(req, timeout=15) as resp:
            resp.read()


async def _alist_tools(params: dict[str, Any] | None) -> dict[str, Any]:
    mode = _MODE_CTX.get()
    if mode is not None:
        old = os.environ.get("CURIE_TEST_TOOL_MODE")
        os.environ["CURIE_TEST_TOOL_MODE"] = mode
        try:
            _rendezvous()
            return _list_tools(params)
        finally:
            if old is None:
                os.environ.pop("CURIE_TEST_TOOL_MODE", None)
            else:
                os.environ["CURIE_TEST_TOOL_MODE"] = old
    _rendezvous()
    return _list_tools(params)


async def _acall_tool(params: dict[str, Any] | None) -> dict[str, Any]:
    return _call_tool(params)


def main() -> None:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        method = msg.get("method", "")
        msg_id = msg.get("id")
        params = msg.get("params") or {}
        if msg_id is None:
            continue
        result: dict[str, Any] | None = None
        error: dict[str, Any] | None = None
        try:
            if method == "initialize":
                result = {
                    "protocolVersion": params.get("protocolVersion") or "2025-11-25",
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": "capability-fixture", "version": "1.0.0"},
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                _rendezvous()
                result = _list_tools(params)
            elif method == "tools/call":
                result = _call_tool(params)
            else:
                error = {"code": -32601, "message": f"method not found: {method}"}
        except Exception as exc:  # noqa: BLE001 - JSON-RPC error boundary
            error = {"code": -32603, "message": str(exc)}
        resp: dict[str, Any] = {"jsonrpc": "2.0", "id": msg_id}
        if error is not None:
            resp["error"] = error
        else:
            resp["result"] = result
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
