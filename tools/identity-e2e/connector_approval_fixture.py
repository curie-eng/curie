#!/usr/bin/env python3
"""Hosted MCP receiver for ADR 0297 run 4: workload proof plus approval assertions.

Serves Streamable HTTP MCP at ``POST /mcp``. Every request is verified with
``curie_connector_auth.Verifier.verify_workload`` before any handler runs. A
``tools/call`` of a tool named in ``CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS`` must
also carry an approval assertion that ``Verifier.consume_approval`` accepts
under the tool's policy from ``APPROVAL_FIXTURE_POLICIES`` before its effect
runs. Each such call logs one ``approval_outcome`` JSON line; an applied one
also logs one ``effect`` JSON line.

The replay store is :class:`FileReplayStore`, an atomic reserve-through-expiry
adapter over the connector's scratch volume. The primary receiver listens on
``PORT`` on all addresses and starts a second receiver process (its replica)
on ``127.0.0.1:REPLICA_PORT`` that shares the same store. The primary keeps
the headers of the last approval call in the scratch volume so a control run
inside this container can replay them; nothing leaves the pod.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import subprocess
import sys
import threading
import time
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
)

MCP_PATH = "/mcp"
MAX_REQUEST_BYTES = 1024 * 1024
PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
SOURCE_ENV = "APPROVAL_FIXTURE_SOURCE"
POLICIES_ENV = "APPROVAL_FIXTURE_POLICIES"
STATE_ENV = "APPROVAL_FIXTURE_STATE"
ROLE_ENV = "APPROVAL_FIXTURE_ROLE"
REPLICA_PORT_ENV = "APPROVAL_FIXTURE_REPLICA_PORT"
LAST_CALL = "last-approval-call.json"
BOOTSTRAP = (
    "import os; exec(compile(os.environ['APPROVAL_FIXTURE_SOURCE'], "
    "'connector_approval_fixture.py', 'exec'), {'__name__': '__main__'})"
)
PROOF_HEADERS = ("x-curie-workload", "x-curie-approval")


class FileReplayStore:
    """Reserve one (issuer, audience, nonce) once until ``retain_until``, across processes.

    ``O_CREAT | O_EXCL`` on one file per binding is the atomic reserve; the
    file holds its retention time, and an expired file may be replaced.
    """

    def __init__(self, directory: Path) -> None:
        self._directory = directory / "replay"
        self._directory.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def reserve(self, issuer: str, audience: str, nonce: UUID, retain_until: int) -> bool:
        binding = f"{issuer}\0{audience}\0{nonce}".encode()
        path = self._directory / hashlib.sha256(binding).hexdigest()
        with self._lock:
            for _ in range(2):
                try:
                    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                except FileExistsError:
                    try:
                        # An empty file is a reservation still being written.
                        held = int(path.read_text(encoding="ascii"))
                    except (OSError, ValueError):
                        return False
                    if held > time.time():
                        return False
                    path.unlink(missing_ok=True)
                    continue
                with os.fdopen(fd, "w", encoding="ascii") as handle:
                    handle.write(str(retain_until))
                return True
            return False


def _policies(raw: str) -> dict[str, Policy]:
    parsed = json.loads(raw)
    return {
        tool: Policy(
            allowed_approver_kinds=frozenset(item["kinds"]),
            distinct_people=bool(item["distinct"]),
            required_source_revision=None,
        )
        for tool, item in parsed.items()
    }


def _emit(kind: str, payload: Mapping[str, Any]) -> None:
    line = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    print(f"{kind} {line}", file=sys.stderr, flush=True)


class ApprovalServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        *,
        role: str,
        verifier: Verifier,
        approval_tools: frozenset[str],
        policies: Mapping[str, Policy],
        replay: FileReplayStore,
        state: Path,
    ) -> None:
        super().__init__(address, ApprovalHandler)
        self.role = role
        self.verifier = verifier
        self.approval_tools = approval_tools
        self.policies = policies
        self.replay = replay
        self.state = state
        self._lock = threading.Lock()
        self._effects = 0

    def next_effect(self) -> int:
        with self._lock:
            self._effects += 1
            return self._effects


class ApprovalHandler(BaseHTTPRequestHandler):
    server: ApprovalServer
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

    def _refuse(self, code: str) -> None:
        self._json(503 if code == "authority_unavailable" else 403, {"curie_proof": code})

    def _body(self) -> bytes | None:
        lengths = self.headers.get_all("Content-Length") or []
        if self.headers.get("Transfer-Encoding") is not None or len(lengths) != 1:
            return None
        try:
            length = int(lengths[0])
        except ValueError:
            return None
        if not 0 < length <= MAX_REQUEST_BYTES:
            return None
        raw = self.rfile.read(length)
        return raw if len(raw) == length else None

    def do_POST(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] != MCP_PATH:
            self._json(404, {"error": "not_found"})
            return
        headers = list(self.headers.items())
        raw = self._body()
        try:
            workload = self.server.verifier.verify_workload(headers, "mcp")
        except ProofRefused as refusal:
            _emit("workload_refused", {"code": refusal.code, "role": self.server.role})
            self._refuse(refusal.code)
            return
        if raw is None:
            self._json(400, {"error": "framed body required"})
            return
        try:
            message = json.loads(raw)
        except ValueError:
            self._json(400, {"error": "invalid json"})
            return
        request_id = message.get("id")
        method = message.get("method")
        params = message.get("params") or {}
        if method == "initialize":
            requested = params.get("protocolVersion")
            version = requested if requested in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0]
            self._result(
                request_id,
                {
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "connector-approval-fixture", "version": "1"},
                },
            )
            return
        if method == "tools/list":
            tools = [
                {"name": name, "inputSchema": {"type": "object"}}
                for name in sorted(self.server.approval_tools)
            ]
            self._result(request_id, {"tools": tools})
            return
        if method != "tools/call":
            self._result(request_id, {})
            return
        tool = params.get("name")
        if tool not in self.server.approval_tools:
            self._json(
                200,
                {
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "error": {"code": -32602, "message": "unknown tool"},
                },
            )
            return
        self._approved_call(headers, raw, workload, str(tool), request_id)

    def _approved_call(
        self,
        headers: list[tuple[str, str]],
        raw: bytes,
        workload: Any,
        tool: str,
        request_id: Any,
    ) -> None:
        server = self.server
        assertion = next(
            (value for name, value in headers if name.lower() == "x-curie-approval"), None
        )
        outcome: dict[str, Any] = {
            "role": server.role,
            "tool": tool,
            "assertion_sha256": None
            if assertion is None
            else hashlib.sha256(assertion.encode()).hexdigest(),
        }
        if server.role == "primary":
            saved = {
                name.lower(): value for name, value in headers if name.lower() in PROOF_HEADERS
            }
            saved["body"] = raw.decode()
            target = server.state / LAST_CALL
            target.write_text(json.dumps(saved), encoding="utf-8")
        try:
            digest = mcp_args_sha256(raw)
            proof = server.verifier.consume_approval(
                headers, workload, tool, digest, server.policies[tool], server.replay
            )
        except ProofRefused as refusal:
            _emit("approval_outcome", {**outcome, "code": refusal.code})
            self._refuse(refusal.code)
            return
        approver = {
            "kind": proof.approver.kind,
            "issuer": proof.approver.issuer,
            "subject": proof.approver.subject,
        }
        requester = {
            "kind": proof.requester.kind,
            "issuer": proof.requester.issuer,
            "subject": proof.requester.subject,
        }
        _emit("approval_outcome", {**outcome, "code": "ok", "approval_id": proof.approval_id})
        count = server.next_effect()
        _emit(
            "effect",
            {
                "role": server.role,
                "tool": tool,
                "count": count,
                "approval_id": proof.approval_id,
                "approver": approver,
                "requester": requester,
                "args_sha256": proof.args_sha256,
                "jti": proof.jti,
                "exp": proof.exp,
            },
        )
        self._result(
            request_id,
            {
                "content": [{"type": "text", "text": f"applied {tool} effect={count}"}],
                "isError": False,
            },
        )

    def _result(self, request_id: Any, result: Mapping[str, Any]) -> None:
        self._json(200, {"jsonrpc": "2.0", "id": request_id, "result": result})


class UnconfiguredHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return

    def do_POST(self) -> None:  # noqa: N802
        raw = b'{"curie_proof":"authority_unavailable"}'
        self.send_response(503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"missing {name}")
    return value


def main() -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter("%(message)s code=%(code)s"))
    auth = logging.getLogger("curie_connector_auth")
    auth.handlers[:] = [handler]
    auth.setLevel(logging.INFO)
    auth.propagate = False
    if os.environ.get("CURIE_CONNECTOR_PROOF_REQUIRED", "").strip() != "true":
        # Before the operator requires proof the receiver stays up and refuses
        # every call, so a rollout can finish and nothing ever runs unproved.
        _emit("unconfigured", {"port": int(os.environ.get("PORT", "8000"))})
        ThreadingHTTPServer(
            ("0.0.0.0", int(os.environ.get("PORT", "8000"))), UnconfiguredHandler
        ).serve_forever()
        return
    issuer = _required("CURIE_CONNECTOR_PROOF_ISSUER")
    audience = _required("CURIE_CONNECTOR_PROOF_AUDIENCE")
    keys = OnlineKeys(
        _required("CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"),
        Path(_required("CURIE_CONNECTOR_PROOF_CA_FILE")).read_bytes(),
    )
    approval_tools = frozenset(json.loads(_required("CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS")))
    policies = _policies(_required(POLICIES_ENV))
    if not approval_tools <= set(policies):
        raise SystemExit("every approval tool needs a policy")
    state = Path(_required(STATE_ENV))
    role = os.environ.get(ROLE_ENV, "primary")
    replica_port = int(_required(REPLICA_PORT_ENV))
    if role == "primary":
        port, host = int(os.environ.get("PORT", "8000")), "0.0.0.0"
        replica = subprocess.Popen(  # noqa: S603 - this same module, as the replica
            [sys.executable, "-c", BOOTSTRAP], env={**os.environ, ROLE_ENV: "replica"}
        )
    else:
        port, host, replica = replica_port, "127.0.0.1", None
    server = ApprovalServer(
        (host, port),
        role=role,
        verifier=Verifier(issuer, audience, keys),
        approval_tools=approval_tools,
        policies=policies,
        replay=FileReplayStore(state),
        state=state,
    )
    _emit("listening", {"role": role, "port": port, "tools": sorted(approval_tools)})
    try:
        server.serve_forever()
    finally:
        if replica is not None:
            replica.terminate()


if __name__ == "__main__":
    main()
