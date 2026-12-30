#!/usr/bin/env python3
"""Hosted MCP receiver for ADR 0297 run 5: signed preparation and source acknowledgement.

Serves Streamable HTTP MCP at ``POST /mcp``. Every request is verified with
``curie_connector_auth.Verifier.verify_workload`` before any handler runs.

``SOURCE_FIXTURE_PREPARE_TOOL`` is the preparation tool. It signs a ``cat2``
ticket with the Ed25519 seed in ``SOURCE_FIXTURE_SIGNER_SEED`` for the tool,
arguments, requester, approvers and source flag the call names, takes the
tenant and agent from the verified workload proof, logs one ``prepared`` JSON
line and returns the ticket as its only text. A real connector would know its
requester and source document from its own context; this fixture takes them
from the call so a scenario can steer every case.

A tool named in ``CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS`` must carry its own
valid ticket at ``approval_ticket`` and an approval assertion that
``Verifier.consume_approval`` accepts. The policy requires the ticket's flagged
source revision, so a flagged request runs only with that exact revision
acknowledged. Each such call logs one ``approval_outcome`` line; an applied one
also logs one ``effect`` line with the acknowledged revision.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import secrets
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
from curie_internal.approver_ticket import (
    TicketError,
    execution_arguments_sha256,
    parse_ticket,
    sign_ticket,
)
from nacl.signing import SigningKey

MCP_PATH = "/mcp"
MAX_REQUEST_BYTES = 1024 * 1024
PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
TICKET_LIFETIME_S = 300
AGENT_SUBJECT_PREFIX = "urn:curie:agent:"


class FileReplayStore:
    """Reserve one (issuer, audience, nonce) once until ``retain_until``."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory / "replay"
        self._directory.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()

    def reserve(self, issuer: str, audience: str, nonce: UUID, retain_until: int) -> bool:
        binding = f"{issuer}\0{audience}\0{nonce}".encode()
        path = self._directory / hashlib.sha256(binding).hexdigest()
        with self._lock:
            try:
                fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                return False
            with os.fdopen(fd, "w", encoding="ascii") as handle:
                handle.write(str(retain_until))
            return True


def _emit(kind: str, payload: Mapping[str, Any]) -> None:
    line = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    print(f"{kind} {line}", file=sys.stderr, flush=True)


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


class SourceServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        *,
        verifier: Verifier,
        approval_tools: frozenset[str],
        prepare_tool: str,
        connector: str,
        route: str,
        key_id: str,
        signing_key: SigningKey,
        kinds: frozenset[str],
        replay: FileReplayStore,
    ) -> None:
        super().__init__(address, SourceHandler)
        self.verifier = verifier
        self.approval_tools = approval_tools
        self.prepare_tool = prepare_tool
        self.connector = connector
        self.route = route
        self.key_id = key_id
        self.signing_key = signing_key
        self.kinds = kinds
        self.replay = replay
        self._lock = threading.Lock()
        self._effects = 0

    def next_effect(self) -> int:
        with self._lock:
            self._effects += 1
            return self._effects


class SourceHandler(BaseHTTPRequestHandler):
    server: SourceServer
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

    def _result(self, request_id: Any, result: Mapping[str, Any]) -> None:
        self._json(200, {"jsonrpc": "2.0", "id": request_id, "result": result})

    def _tool_error(self, request_id: Any, message: str) -> None:
        self._json(
            200,
            {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32602, "message": message}},
        )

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
            _emit("workload_refused", {"code": refusal.code})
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
                    "serverInfo": {"name": "connector-source-ack-fixture", "version": "1"},
                },
            )
            return
        if method == "tools/list":
            names = sorted({self.server.prepare_tool, *self.server.approval_tools})
            self._result(
                request_id,
                {"tools": [{"name": name, "inputSchema": {"type": "object"}} for name in names]},
            )
            return
        if method != "tools/call":
            self._result(request_id, {})
            return
        tool = params.get("name")
        arguments = params.get("arguments")
        if tool == self.server.prepare_tool and isinstance(arguments, dict):
            self._prepare(workload, arguments, request_id)
        elif tool in self.server.approval_tools and isinstance(arguments, dict):
            self._approved_call(headers, raw, workload, str(tool), arguments, request_id)
        else:
            self._tool_error(request_id, "unknown tool")

    def _prepare(self, workload: Any, arguments: Mapping[str, Any], request_id: Any) -> None:
        server = self.server
        subject = str(workload.sub)
        if not subject.startswith(AGENT_SUBJECT_PREFIX):
            self._tool_error(request_id, "the caller is not an agent")
            return
        tenant_id, _, agent_id = subject.removeprefix(AGENT_SUBJECT_PREFIX).partition(":")
        if tenant_id != workload.tenant_id or not agent_id:
            self._tool_error(request_id, "the caller subject names another tenant")
            return
        try:
            requester = arguments["requester"]
            flagged = arguments["ai_transcribed"]
            now = int(time.time())
            claims = {
                "version": 2,
                "purpose": "approval_request",
                "tenant_id": tenant_id,
                "agent_id": agent_id,
                "connector": server.connector,
                "tool": arguments["tool"],
                "route": server.route,
                "key_id": server.key_id,
                "requester": {
                    "tenant_id": tenant_id,
                    "issuer": requester["issuer"],
                    "subject": requester["subject"],
                },
                "nonce": _b64url(secrets.token_bytes(32)),
                "issued_at": now,
                "expires_at": now + TICKET_LIFETIME_S,
                "arguments_sha256": execution_arguments_sha256(dict(arguments["arguments"])),
                "approvers": [
                    {"tenant_id": tenant_id, "issuer": who["issuer"], "subject": who["subject"]}
                    for who in arguments.get("approvers") or []
                ],
                "ai_transcribed": flagged,
                "source_revision": arguments.get("source_revision") if flagged else None,
            }
            ticket = sign_ticket(claims, signing_key=server.signing_key)
        except (KeyError, TypeError, ValueError, TicketError) as error:
            self._tool_error(request_id, f"cannot prepare: {type(error).__name__}")
            return
        _emit("prepared", {"ticket": ticket, "claims": claims})
        self._result(
            request_id,
            {"content": [{"type": "text", "text": ticket}], "isError": False},
        )

    def _approved_call(
        self,
        headers: list[tuple[str, str]],
        raw: bytes,
        workload: Any,
        tool: str,
        arguments: Mapping[str, Any],
        request_id: Any,
    ) -> None:
        server = self.server
        outcome: dict[str, Any] = {"tool": tool}
        token = arguments.get("approval_ticket")
        try:
            if not isinstance(token, str):
                raise TicketError("missing")
            ticket = parse_ticket(token, public_key=server.signing_key.verify_key)
            if ticket.tool != tool or ticket.connector != server.connector:
                raise TicketError("scope_mismatch")
        except TicketError as error:
            _emit("approval_outcome", {**outcome, "code": f"ticket_{error.code}"})
            self._refuse("binding_mismatch")
            return
        required = getattr(ticket, "flagged_revision", None)
        policy = Policy(
            allowed_approver_kinds=server.kinds,  # type: ignore[arg-type]
            distinct_people=False,
            required_source_revision=required,
        )
        try:
            proof = server.verifier.consume_approval(
                headers, workload, tool, mcp_args_sha256(raw), policy, server.replay
            )
        except ProofRefused as refusal:
            _emit("approval_outcome", {**outcome, "code": refusal.code})
            self._refuse(refusal.code)
            return
        acknowledged = None if proof.source_ack is None else proof.source_ack.source_revision
        _emit("approval_outcome", {**outcome, "code": "ok", "approval_id": proof.approval_id})
        count = server.next_effect()
        _emit(
            "effect",
            {
                "tool": tool,
                "count": count,
                "approval_id": proof.approval_id,
                "approver": {
                    "kind": proof.approver.kind,
                    "issuer": proof.approver.issuer,
                    "subject": proof.approver.subject,
                },
                "requester": {
                    "kind": proof.requester.kind,
                    "issuer": proof.requester.issuer,
                    "subject": proof.requester.subject,
                },
                "args_sha256": proof.args_sha256,
                "required_source_revision": required,
                "source_ack": acknowledged,
            },
        )
        self._result(
            request_id,
            {
                "content": [{"type": "text", "text": f"applied {tool} effect={count}"}],
                "isError": False,
            },
        )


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
    port = int(os.environ.get("PORT", "8000"))
    if os.environ.get("CURIE_CONNECTOR_PROOF_REQUIRED", "").strip() != "true":
        # Before the operator requires proof the receiver refuses every call.
        _emit("unconfigured", {"port": port})
        ThreadingHTTPServer(("0.0.0.0", port), UnconfiguredHandler).serve_forever()
        return
    keys = OnlineKeys(
        _required("CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"),
        Path(_required("CURIE_CONNECTOR_PROOF_CA_FILE")).read_bytes(),
    )
    approval_tools = frozenset(
        json.loads(os.environ.get("CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS") or "[]")
    )
    server = SourceServer(
        ("0.0.0.0", port),
        verifier=Verifier(
            _required("CURIE_CONNECTOR_PROOF_ISSUER"),
            _required("CURIE_CONNECTOR_PROOF_AUDIENCE"),
            keys,
        ),
        approval_tools=approval_tools,
        prepare_tool=_required("SOURCE_FIXTURE_PREPARE_TOOL"),
        connector=_required("SOURCE_FIXTURE_CONNECTOR"),
        route=_required("SOURCE_FIXTURE_ROUTE"),
        key_id=_required("SOURCE_FIXTURE_KEY_ID"),
        signing_key=SigningKey(bytes.fromhex(_required("SOURCE_FIXTURE_SIGNER_SEED"))),
        kinds=frozenset(json.loads(_required("SOURCE_FIXTURE_KINDS"))),
        replay=FileReplayStore(Path(_required("SOURCE_FIXTURE_STATE"))),
    )
    _emit("listening", {"port": port, "tools": sorted(approval_tools)})
    server.serve_forever()


if __name__ == "__main__":
    main()
