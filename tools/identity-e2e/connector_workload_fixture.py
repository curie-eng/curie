#!/usr/bin/env python3
"""Hosted MCP connector fixture verifying ADR 0297 workload proof via curie-connector-auth.

Serves Streamable HTTP MCP at ``POST /mcp`` with a single tool, ``verify_workload``.
Every request on ``POST /mcp`` is verified through ``curie_connector_auth.Verifier``
with ``OnlineKeys`` against the rendered HTTPS JWKS origin and CA bundle before any
MCP handler runs. Refusals return HTTP 403 (or 503 for ``authority_unavailable``) and
emit ``curie_connector_auth``'s ``connector_proof_refused`` log event to stderr without
executing any tool handler.

When ``CURIE_CONNECTOR_UPLOAD_PROOF_REQUIRED`` is ``true`` it also serves
``POST /v1/upload``: the body is spooled, hashed with ``upload_sha256`` and verified
with ``verify_workload(scope="upload", body_sha256=...)`` before the upload handler
records it. ``FIXTURE_BIND_HOST`` selects the bind address (static hosting needs
loopback), and ``FIXTURE_IDENTITY_PROBE_PATH`` names a file the fixture tries to
read once at startup, logging whether the read was denied.
"""

from __future__ import annotations

import json
import logging
import os
import re
import sys
import threading
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from curie_connector_auth import OnlineKeys, ProofRefused, Verifier, upload_sha256

MCP_PATH = "/mcp"
UPLOAD_PATH = "/v1/upload"
DEFAULT_PORT = 8000
MAX_REQUEST_BYTES = 1024 * 1024
PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
TOOL_NAME = "verify_workload"
SERVER_NAME = "connector-workload-fixture"
SERVER_VERSION = "1.0.0"

PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602

_CONTENT_LENGTH = re.compile(r"[0-9]{1,9}")

TOOLS: list[dict[str, Any]] = [
    {
        "name": TOOL_NAME,
        "description": "Record one verified MCP call carrying an ADR 0297 workload proof.",
        "inputSchema": {"type": "object", "properties": {}},
    }
]


class _ProofLogFormatter(logging.Formatter):
    """Emit curie_connector_auth refusal extras explicitly for container log checks."""

    def format(self, record: logging.LogRecord) -> str:
        message = record.getMessage()
        code = getattr(record, "code", None)
        expected_profile = getattr(record, "expected_profile", None)
        request_id = getattr(record, "request_id", None)
        if code is not None:
            return (
                f"{message} code={code} expected_profile={expected_profile} request_id={request_id}"
            )
        return message


def _configure_logging() -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(_ProofLogFormatter())
    auth_logger = logging.getLogger("curie_connector_auth")
    auth_logger.handlers.clear()
    auth_logger.addHandler(handler)
    auth_logger.setLevel(logging.INFO)
    auth_logger.propagate = False


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"missing required proof environment variable: {name}")
    return value


class WorkloadFixtureServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], verifier: Verifier, *, uploads: bool) -> None:
        super().__init__(address, WorkloadFixtureHandler)
        self.verifier = verifier
        self.uploads = uploads
        self._lock = threading.Lock()
        self._effect_count = 0

    def next_effect(self) -> int:
        with self._lock:
            self._effect_count += 1
            return self._effect_count


class WorkloadFixtureHandler(BaseHTTPRequestHandler):
    server: WorkloadFixtureServer
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def _on_mcp(self) -> bool:
        return self.path.split("?", 1)[0] == MCP_PATH

    def _send(
        self,
        status: int,
        raw: bytes,
        *,
        content_type: str | None = "application/json",
        close: bool = False,
    ) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(raw)))
        if content_type is not None:
            self.send_header("Content-Type", content_type)
        if status == 405:
            self.send_header("Allow", "POST")
        if close:
            self.send_header("Connection", "close")
            self.close_connection = True
        self.end_headers()
        if raw:
            self.wfile.write(raw)

    def _json(self, status: int, payload: Mapping[str, Any], *, close: bool = False) -> None:
        raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        self._send(status, raw, content_type="application/json", close=close)

    def _result(self, request_id: str | int, result: Mapping[str, Any]) -> None:
        self._json(200, {"jsonrpc": "2.0", "id": request_id, "result": result})

    def _error(
        self,
        status: int,
        request_id: str | int | None,
        code: int,
        message: str,
        *,
        close: bool = False,
    ) -> None:
        self._json(
            status,
            {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}},
            close=close,
        )

    def _not_post(self) -> None:
        self._send(405 if self._on_mcp() else 404, b"", content_type=None, close=True)

    do_GET = _not_post  # noqa: N802
    do_DELETE = _not_post  # noqa: N802
    do_PUT = _not_post  # noqa: N802
    do_PATCH = _not_post  # noqa: N802

    def _body(self) -> bytes | None:
        if self.headers.get("Transfer-Encoding") is not None:
            return None
        lengths = self.headers.get_all("Content-Length") or []
        if len(lengths) != 1 or _CONTENT_LENGTH.fullmatch(lengths[0]) is None:
            return None
        length = int(lengths[0])
        if not 0 < length <= MAX_REQUEST_BYTES:
            return None
        raw = self.rfile.read(length)
        return raw if len(raw) == length else None

    def _upload(self) -> None:
        # ADR 0297: spool, hash, verify, then release those same bytes.
        raw = self._body()
        if raw is None:
            self._json(400, {"error": "framed body required"}, close=True)
            return
        try:
            claims = self.server.verifier.verify_workload(
                list(self.headers.items()), "upload", body_sha256=upload_sha256([raw])
            )
        except ProofRefused as exc:
            status_code = 503 if exc.code == "authority_unavailable" else 403
            self._json(status_code, {"error": exc.code}, close=True)
            return
        count = self.server.next_effect()
        summary = (
            f"verified count={count} sub={claims.sub} tenant_id={claims.tenant_id} "
            f"aud={claims.aud} scope={claims.scope} body_sha256={claims.body_sha256} "
            f"bytes={len(raw)}"
        )
        print(f"upload_executed {summary}", file=sys.stderr, flush=True)
        self._json(200, {"result": summary})

    def do_POST(self) -> None:  # noqa: N802
        if self.server.uploads and self.path.split("?", 1)[0] == UPLOAD_PATH:
            self._upload()
            return
        if not self._on_mcp():
            self._send(404, b"", content_type=None, close=True)
            return

        # Verify ADR 0297 workload proof BEFORE parsing or executing any MCP handler.
        try:
            claims = self.server.verifier.verify_workload(list(self.headers.items()), "mcp")
        except ProofRefused as exc:
            status_code = 503 if exc.code == "authority_unavailable" else 403
            self._json(status_code, {"error": exc.code}, close=True)
            return

        raw = self._body()
        if raw is None:
            self._error(400, None, INVALID_REQUEST, "framed JSON body required", close=True)
            return
        try:
            message = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            self._error(400, None, PARSE_ERROR, "invalid JSON")
            return
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
            self._error(400, None, INVALID_REQUEST, "JSON-RPC 2.0 object required")
            return
        if "method" not in message:
            if "id" in message and ("result" in message or "error" in message):
                self._send(202, b"", content_type=None)
            else:
                self._error(400, None, INVALID_REQUEST, "neither request nor response")
            return
        method = message["method"]
        if not isinstance(method, str):
            self._error(400, None, INVALID_REQUEST, "method must be a string")
            return
        if "id" not in message:
            self._send(202, b"", content_type=None)
            return
        request_id = message["id"]
        if isinstance(request_id, bool) or not isinstance(request_id, str | int):
            self._error(400, None, INVALID_REQUEST, "id must be a string or integer")
            return
        params = message.get("params") or {}
        if not isinstance(params, dict):
            self._error(200, request_id, INVALID_PARAMS, "params must be an object")
            return

        if method == "initialize":
            requested = params.get("protocolVersion")
            version = requested if requested in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0]
            self._result(
                request_id,
                {
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                },
            )
            return
        if method == "ping":
            self._result(request_id, {})
            return
        if method == "tools/list":
            self._result(request_id, {"tools": TOOLS})
            return
        if method == "tools/call":
            if params.get("name") != TOOL_NAME:
                self._error(200, request_id, INVALID_PARAMS, "unknown tool")
                return
            count = self.server.next_effect()
            auth_present = "present" if self.headers.get("Authorization") else "absent"
            summary = (
                f"verified count={count} sub={claims.sub} tenant_id={claims.tenant_id} "
                f"aud={claims.aud} scope={claims.scope} auth={auth_present}"
            )
            print(f"handler_executed {summary}", file=sys.stderr, flush=True)
            self._result(
                request_id,
                {"content": [{"type": "text", "text": summary}], "isError": False},
            )
            return
        self._error(200, request_id, METHOD_NOT_FOUND, "method not found")


def _probe(path: Path) -> str:
    """Try to read the proxy identity as the implementation's own user."""

    try:
        path.read_bytes()
    except PermissionError:
        return "denied"
    except OSError:
        return "unavailable"
    return "readable"


def main() -> None:
    _configure_logging()
    required = _require_env("CURIE_CONNECTOR_PROOF_REQUIRED")
    if required != "true":
        raise RuntimeError(f"CURIE_CONNECTOR_PROOF_REQUIRED must be 'true', got {required!r}")
    issuer = _require_env("CURIE_CONNECTOR_PROOF_ISSUER")
    audience = _require_env("CURIE_CONNECTOR_PROOF_AUDIENCE")
    jwks_origin = _require_env("CURIE_CONNECTOR_PROOF_JWKS_ORIGIN")
    ca_file = Path(_require_env("CURIE_CONNECTOR_PROOF_CA_FILE"))
    ca_pem = ca_file.read_bytes()
    verifier = Verifier(issuer, audience, OnlineKeys(jwks_origin, ca_pem))
    port = int(os.environ.get("PORT", str(DEFAULT_PORT)))
    host = os.environ.get("FIXTURE_BIND_HOST", "0.0.0.0")
    uploads = os.environ.get("CURIE_CONNECTOR_UPLOAD_PROOF_REQUIRED", "") == "true"
    probe = os.environ.get("FIXTURE_IDENTITY_PROBE_PATH", "")
    if probe:
        print(f"identity_probe result={_probe(Path(probe))}", file=sys.stderr, flush=True)
    print(
        f"connector_workload_fixture listening port={port} issuer={issuer} aud={audience} "
        f"uploads={uploads}",
        file=sys.stderr,
        flush=True,
    )
    server = WorkloadFixtureServer((host, port), verifier, uploads=uploads)
    server.serve_forever()


if __name__ == "__main__":
    main()
