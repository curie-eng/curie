#!/usr/bin/env python3
"""Receiving connector B for ADR 0297 run 6: verifies direct and peer workload proof.

Serves ``POST /mcp`` and, on a static host's upload listener, ``POST`` of
``PEER_FIXTURE_UPLOAD_PATH``. Every request is verified with
``curie_connector_auth.Verifier`` before any handler runs, MCP calls with
scope ``mcp`` and uploads with scope ``upload`` bound to the SHA-256 of the
received bytes. Each verified request logs one ``call`` JSON line naming the
token's subject and actor.

``read_entry`` is ungated. When a peer calls it, B tries to exchange the peer
token it received for a token addressed to its own first peer target (a second
hop) and logs the ``second_hop`` outcome; the API must refuse it.
``post_entry`` is an approval tool: its effect runs only after
``Verifier.consume_approval`` accepts the call's approval assertion, and each
applied call logs one ``effect`` line.
"""

from __future__ import annotations

import hashlib
import json
import os
import ssl
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from uuid import UUID

from curie_connector_auth import (
    OnlineKeys,
    Policy,
    ProofRefused,
    Verifier,
    mcp_args_sha256,
    upload_sha256,
)

MCP_PATH = "/mcp"
MAX_REQUEST_BYTES = 1024 * 1024
PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
READ_TOOL = "read_entry"
APPROVAL_POLICY = Policy(
    allowed_approver_kinds=frozenset({"slack", "oidc", "operator"}),
    distinct_people=False,
    required_source_revision=None,
)


def emit(kind: str, payload: Mapping[str, Any]) -> None:
    print(
        f"{kind} {json.dumps(payload, sort_keys=True, separators=(',', ':'))}",
        file=sys.stderr,
        flush=True,
    )


class MemoryReplayStore:
    def __init__(self) -> None:
        self._held: dict[tuple[str, str, UUID], int] = {}
        self._lock = threading.Lock()

    def reserve(self, issuer: str, audience: str, nonce: UUID, retain_until: int) -> bool:
        with self._lock:
            key = (issuer, audience, nonce)
            if self._held.get(key, 0) > time.time():
                return False
            self._held[key] = retain_until
            return True


def second_hop(token: str) -> dict[str, Any]:
    """Exchange a received peer token again; the API must refuse it."""

    credential_file = os.environ.get("CURIE_CONNECTOR_PEER_CREDENTIAL_FILE", "")
    targets = json.loads(os.environ.get("CURIE_CONNECTOR_PEER_TARGETS", "{}") or "{}")
    if not credential_file or not targets:
        return {"status": None, "code": "no_peer_target"}
    target = targets[sorted(targets)[0]]
    credential = Path(credential_file).read_text(encoding="ascii").strip()
    context = ssl.create_default_context(cafile=os.environ["CURIE_CONNECTOR_PROOF_CA_FILE"])
    request = urllib.request.Request(
        os.environ["CURIE_CONNECTOR_PEER_EXCHANGE_URL"],
        data=json.dumps({"aud": target["audience"], "scope": "mcp"}).encode(),
        method="POST",
        headers={
            "Authorization": f"Bearer {credential}",
            "X-Curie-Workload": token,
            "Content-Type": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=20, context=context) as answer:
            return {"status": answer.status, "code": None}
    except urllib.error.HTTPError as error:
        try:
            code = json.loads(error.read()).get("detail")
        except ValueError:
            code = None
        return {"status": error.code, "code": code}


class Handler(BaseHTTPRequestHandler):
    server: Server
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def _json(self, status: int, payload: Mapping[str, Any]) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _body(self) -> bytes | None:
        lengths = self.headers.get_all("Content-Length") or []
        if self.headers.get("Transfer-Encoding") is not None or len(lengths) != 1:
            return None
        length = int(lengths[0]) if lengths[0].isdigit() else -1
        if not 0 < length <= MAX_REQUEST_BYTES:
            return None
        raw = self.rfile.read(length)
        return raw if len(raw) == length else None

    def do_POST(self) -> None:  # noqa: N802
        path = self.path.split("?", 1)[0]
        upload = path == self.server.upload_path
        if path != MCP_PATH and not upload:
            self._json(404, {"error": "not_found"})
            return
        headers = list(self.headers.items())
        raw = self._body()
        if raw is None:
            self._json(400, {"error": "framed body required"})
            return
        token = next((v for k, v in headers if k.lower() == "x-curie-workload"), "")
        try:
            if upload:
                workload = self.server.verifier.verify_workload(
                    headers, "upload", upload_sha256([raw])
                )
            else:
                workload = self.server.verifier.verify_workload(headers, "mcp")
        except ProofRefused as refusal:
            emit("refused", {"code": refusal.code, "path": path})
            self._json(
                503 if refusal.code == "authority_unavailable" else 403,
                {"curie_proof": refusal.code},
            )
            return
        actor = workload.act.sub if workload.act is not None else None
        call = {"path": path, "sub": workload.sub, "act": actor, "aud": workload.aud}
        if upload:
            emit("call", {**call, "scope": "upload", "sha256": hashlib.sha256(raw).hexdigest()})
            self._json(200, {"stored": len(raw)})
            return
        message = json.loads(raw)
        request_id, method = message.get("id"), message.get("method")
        params = message.get("params") or {}
        if method == "initialize":
            requested = params.get("protocolVersion")
            version = requested if requested in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0]
            self._result(
                request_id,
                {
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "connector-peer-fixture-b", "version": "1"},
                },
            )
            return
        tools = [READ_TOOL, *sorted(self.server.approval_tools)]
        if method == "tools/list":
            self._result(
                request_id,
                {"tools": [{"name": n, "inputSchema": {"type": "object"}} for n in tools]},
            )
            return
        if method != "tools/call" or params.get("name") not in tools:
            self._result(request_id, {})
            return
        tool = str(params["name"])
        emit("call", {**call, "scope": "mcp", "tool": tool})
        if tool == READ_TOOL:
            hop = second_hop(token) if actor is not None else None
            if hop is not None:
                emit("second_hop", hop)
            self._text(
                request_id, json.dumps({"sub": workload.sub, "act": actor, "second_hop": hop})
            )
            return
        try:
            proof = self.server.verifier.consume_approval(
                headers, workload, tool, mcp_args_sha256(raw), APPROVAL_POLICY, self.server.replay
            )
        except ProofRefused as refusal:
            emit("approval_outcome", {"tool": tool, "code": refusal.code})
            self._json(403, {"curie_proof": refusal.code})
            return
        emit("effect", {"tool": tool, "approval_id": proof.approval_id, "sub": workload.sub})
        self._text(request_id, f"applied {tool}")

    def _text(self, request_id: Any, text: str) -> None:
        self._result(request_id, {"content": [{"type": "text", "text": text}], "isError": False})

    def _result(self, request_id: Any, result: Mapping[str, Any]) -> None:
        self._json(200, {"jsonrpc": "2.0", "id": request_id, "result": result})


class Server(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], verifier: Verifier) -> None:
        super().__init__(address, Handler)
        self.verifier = verifier
        raw = os.environ.get("CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS", "").strip()
        self.approval_tools = frozenset(json.loads(raw)) if raw else frozenset()
        self.upload_path = os.environ.get("PEER_FIXTURE_UPLOAD_PATH") or None
        self.replay = MemoryReplayStore()


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    host = os.environ.get("PEER_FIXTURE_BIND_HOST", "0.0.0.0")
    if os.environ.get("CURIE_CONNECTOR_PROOF_REQUIRED", "").strip() != "true":
        # Until proof is required, answer 501 to everything rather than serve unproved calls.
        emit("unconfigured", {"port": port})
        ThreadingHTTPServer((host, port), BaseHTTPRequestHandler).serve_forever()
        return
    keys = OnlineKeys(
        os.environ["CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"],
        Path(os.environ["CURIE_CONNECTOR_PROOF_CA_FILE"]).read_bytes(),
    )
    verifier = Verifier(
        os.environ["CURIE_CONNECTOR_PROOF_ISSUER"],
        os.environ["CURIE_CONNECTOR_PROOF_AUDIENCE"],
        keys,
    )
    emit("listening", {"port": port})
    Server((host, port), verifier).serve_forever()


if __name__ == "__main__":
    main()
