#!/usr/bin/env python3
"""Calling connector A for ADR 0297 run 6: hosted peer calls with its own HTTP client.

Serves ``POST /mcp``. Every request is verified with
``curie_connector_auth.Verifier.verify_workload`` before any handler runs. Its
one tool, ``battery``, takes the agent workload token its proxy forwarded and,
for the peer named in its arguments, exchanges it at the API's peer exchange
with A's own credential (``CURIE_CONNECTOR_PEER_CREDENTIAL_FILE``) and calls B:

1. ``read_entry`` over MCP, then an upload to B's upload URL;
2. the exchange with A's own audience and with an unknown connector (refused);
3. the B-bound token at A's own caller proxy (refused, wrong audience);
4. B's gated tool with no approval header, then with the approval assertion
   passed in the arguments (both refused ``peer_gated_tool``).

It logs one ``battery`` JSON line with every step's status and proof code and
returns the same JSON as the tool result. No token or credential is logged.
"""

from __future__ import annotations

import hashlib
import json
import os
import ssl
import sys
import urllib.error
import urllib.request
import uuid
from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from curie_connector_auth import OnlineKeys, ProofRefused, Verifier

MCP_PATH = "/mcp"
MAX_REQUEST_BYTES = 1024 * 1024
PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
TOOL = "battery"


def emit(kind: str, payload: Mapping[str, Any]) -> None:
    line = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    print(f"{kind} {line}", file=sys.stderr, flush=True)


def _code(raw: bytes, *names: str) -> str | None:
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    if not isinstance(parsed, dict):
        return None
    for name in names:
        if isinstance(parsed.get(name), str):
            return str(parsed[name])
    data = (
        (parsed.get("error") or {}).get("data") if isinstance(parsed.get("error"), dict) else None
    )
    return data.get("curie_proof") if isinstance(data, dict) else None


def _post(
    url: str, body: bytes, headers: Mapping[str, str], context: ssl.SSLContext | None = None
) -> tuple[int, bytes]:
    request = urllib.request.Request(url, data=body, method="POST", headers=dict(headers))
    try:
        with urllib.request.urlopen(request, timeout=30, context=context) as answer:
            return answer.status, answer.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


class PeerClient:
    def __init__(self) -> None:
        self.credential = (
            Path(os.environ["CURIE_CONNECTOR_PEER_CREDENTIAL_FILE"]).read_text("ascii").strip()
        )
        self.exchange_url = os.environ["CURIE_CONNECTOR_PEER_EXCHANGE_URL"]
        self.targets: dict[str, dict[str, Any]] = json.loads(
            os.environ["CURIE_CONNECTOR_PEER_TARGETS"]
        )
        self.tls = ssl.create_default_context(cafile=os.environ["CURIE_CONNECTOR_PROOF_CA_FILE"])

    def exchange(
        self, parent: str, aud: str, scope: str, body_sha256: str | None = None
    ) -> tuple[int, str | None, str | None]:
        """(status, refusal code, peer token) for one peer exchange."""

        payload: dict[str, Any] = {"aud": aud, "scope": scope}
        if body_sha256 is not None:
            payload["body_sha256"] = body_sha256
        status, raw = _post(
            self.exchange_url,
            json.dumps(payload).encode(),
            {
                "Authorization": f"Bearer {self.credential}",
                "X-Curie-Workload": parent,
                "Content-Type": "application/json",
            },
            self.tls,
        )
        if status != 200:
            return status, _code(raw, "detail"), None
        return status, None, str(json.loads(raw)["workload_token"])


def _mcp(tool: str, arguments: Mapping[str, Any]) -> bytes:
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": tool, "arguments": dict(arguments)},
        },
        separators=(",", ":"),
    ).encode()


_MCP_HEADERS = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}


def battery(parent: str, args: Mapping[str, Any]) -> dict[str, Any]:
    client = PeerClient()
    target = client.targets[str(args["target"])]
    aud = str(target["audience"])
    steps: dict[str, Any] = {}

    status, code, token = client.exchange(parent, aud, "mcp")
    steps["exchange_mcp"] = {"status": status, "code": code}
    if token is not None:
        status, raw = _post(
            target["mcp_url"],
            _mcp(str(args["read_tool"]), {}),
            {**_MCP_HEADERS, "X-Curie-Workload": token},
        )
        steps["peer_mcp"] = {"status": status, "code": _code(raw), "body": raw.decode()[:2000]}
        status, raw = _post(
            f"http://127.0.0.1:{int(args['own_proxy_port'])}/mcp",
            _mcp(TOOL, {}),
            {**_MCP_HEADERS, "X-Curie-Workload": token},
        )
        steps["own_proxy"] = {"status": status, "code": _code(raw)}

    body = str(args["upload_body"]).encode()
    digest = hashlib.sha256(body).hexdigest()
    status, code, token = client.exchange(parent, aud, "upload", digest)
    steps["exchange_upload"] = {"status": status, "code": code}
    if token is not None and target.get("upload_url"):
        status, raw = _post(
            target["upload_url"],
            body,
            {"Content-Type": "application/octet-stream", "X-Curie-Workload": token},
        )
        steps["peer_upload"] = {"status": status, "code": _code(raw), "sha256": digest}

    own = str(args["own_audience"])
    tenant = own.split(":")[3]
    for name, other in (
        ("exchange_self", own),
        ("exchange_unknown", f"urn:curie:connector:{tenant}:{uuid.uuid4()}"),
    ):
        status, code, _ = client.exchange(parent, other, "mcp")
        steps[name] = {"status": status, "code": code}

    gated = _mcp(str(args["gated_tool"]), dict(args["gated_args"]))
    for name, extra in (
        ("gated_bare", {}),
        ("gated_assertion", {"X-Curie-Approval": str(args["assertion"])}),
    ):
        status, code, token = client.exchange(parent, aud, "mcp")
        if token is None:
            steps[name] = {"status": status, "code": code, "exchange": False}
            continue
        status, raw = _post(
            target["mcp_url"], gated, {**_MCP_HEADERS, "X-Curie-Workload": token, **extra}
        )
        steps[name] = {"status": status, "code": _code(raw)}
    return steps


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

    def do_POST(self) -> None:  # noqa: N802
        if self.path.split("?", 1)[0] != MCP_PATH:
            self._json(404, {"error": "not_found"})
            return
        lengths = self.headers.get_all("Content-Length") or []
        length = int(lengths[0]) if len(lengths) == 1 and lengths[0].isdigit() else -1
        if not 0 < length <= MAX_REQUEST_BYTES:
            self._json(400, {"error": "framed body required"})
            return
        raw = self.rfile.read(length)
        headers = list(self.headers.items())
        try:
            workload = self.server.verifier.verify_workload(headers, "mcp")
        except ProofRefused as refusal:
            emit("refused", {"code": refusal.code})
            status = 503 if refusal.code == "authority_unavailable" else 403
            self._json(status, {"curie_proof": refusal.code})
            return
        parent = next(v for k, v in headers if k.lower() == "x-curie-workload")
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
                    "serverInfo": {"name": "connector-peer-fixture-a", "version": "1"},
                },
            )
            return
        if method == "tools/list":
            self._result(request_id, {"tools": [{"name": TOOL, "inputSchema": {"type": "object"}}]})
            return
        if method != "tools/call" or params.get("name") != TOOL:
            self._result(request_id, {})
            return
        actor = workload.act.sub if workload.act is not None else None
        emit("call", {"sub": workload.sub, "act": actor, "aud": workload.aud})
        try:
            steps = battery(parent, params.get("arguments") or {})
        except Exception as error:  # noqa: BLE001 - reported to the scenario, never hidden
            steps = {"error": f"{type(error).__name__}: {error}"}
        emit("battery", steps)
        text = json.dumps(steps, sort_keys=True)
        self._result(request_id, {"content": [{"type": "text", "text": text}], "isError": False})

    def _result(self, request_id: Any, result: Mapping[str, Any]) -> None:
        self._json(200, {"jsonrpc": "2.0", "id": request_id, "result": result})


class Server(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address: tuple[str, int], verifier: Verifier) -> None:
        super().__init__(address, Handler)
        self.verifier = verifier


def main() -> None:
    port = int(os.environ.get("PORT", "8000"))
    if os.environ.get("CURIE_CONNECTOR_PROOF_REQUIRED", "").strip() != "true":
        # Until proof is required, answer 501 to everything rather than serve unproved calls.
        emit("unconfigured", {"port": port})
        ThreadingHTTPServer(("0.0.0.0", port), BaseHTTPRequestHandler).serve_forever()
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
    Server(("0.0.0.0", port), verifier).serve_forever()


if __name__ == "__main__":
    main()
