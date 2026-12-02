#!/usr/bin/env python3
"""Run black-box cluster acceptance scenarios for the connector hardening changes.

Covers three merged hardening rows in an isolated Helm release and namespace:

1. Row 1 (#6029): gated MCP transport inspection fail-closed through the real
   ``caller-proxy`` container in front of a deployed recording connector.
2. Row 2 (#6031): approval card request IDs, Unicode escaping, short-first
   truncation and API/worker/runner ``describe_approval`` parity via
   ``stored-arguments-card``.
3. Row 3 (#6033): real ``curie cluster message`` Bash ``env`` execution against
   an in-namespace ``/v1/messages`` SSE server proving OTLP headers and
   per-runner grants are scrubbed while benign extraEnv stays.
"""

from __future__ import annotations

import argparse
import base64
import copy
import http.client as http_client
import json
import secrets
import shutil
import signal
import sys
import tempfile
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import approver_ticket_driver as tickets
import identity_scenarios
from identity_assets import DEFAULT_ROSTER, secret_manifest
from identity_e2e import (
    AGENT_LABEL,
    CLAIM_RESOURCE,
    CONNECTOR_COMPONENT,
    CONNECTOR_COMPONENT_LABEL,
    CONNECTOR_OWNER_LABEL,
    CONNECTOR_RELEASE_LABEL,
    Harness,
    State,
    ready_pod,
)
from identity_target import REPO, HarnessError, Target, http, run

NAME = "ch-acc"
DEFAULT_NAMESPACE = f"test-{NAME}"
RECORDER_CONNECTOR = "rec-probe"
RECORDER_TOOL = "do_action"
RECORDER_ROUTE = "r1-route"
RECORDER_GATE = tickets.live_tool(RECORDER_CONNECTOR, RECORDER_TOOL)
CONTROLLER_NAMESPACE = "agent-sandbox-system"
CONTROLLER_DEPLOYMENT = "agent-sandbox-controller"
CONTROLLER_CLUSTER_RBAC = "agent-sandbox-controller-networkpolicies-read"
WEATHER_BUNDLE = REPO / "examples/weather"
HTTP_TIMEOUT_S = 30
WAIT_S = 180.0
MOCK_LLM_PORT = 8080

# Row 3 injected/checked env var names.
OTLP_HEADERS_ENV = "OTEL_EXPORTER_OTLP_HEADERS"
OTLP_TRACES_HEADERS_ENV = "OTEL_EXPORTER_OTLP_TRACES_HEADERS"
CONNECTOR_TOOL_GRANT_ENV = "CURIE_CONNECTOR_TOOL_GRANT"
CONTROL_ENV = "ACME_CONTROL_ENV"

BATCH_TOOL_ARGS: dict[str, Any] = {"item": "batch"}

ROW1_CASES: tuple[tuple[str, dict[str, Any]], ...] = (
    (
        "gzip-content-encoding",
        {
            "method": "POST",
            "path": "/mcp",
            "headers": {"Content-Encoding": "gzip", "Content-Type": "application/json"},
            "body": json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode(
                "utf-8"
            ),
        },
    ),
    (
        "text-plain-content-type",
        {
            "method": "POST",
            "path": "/mcp",
            "headers": {"Content-Type": "text/plain"},
            "body": json.dumps({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).encode("utf-8"),
        },
    ),
    (
        "latin1-charset-content-type",
        {
            "method": "POST",
            "path": "/mcp",
            "headers": {"Content-Type": "application/json; charset=latin-1"},
            "body": json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}).encode(
                "latin-1"
            ),
        },
    ),
    (
        "duplicate-case-folded-keys",
        {
            "method": "POST",
            "path": "/mcp",
            "headers": {"Content-Type": "application/json"},
            "body": (
                b'{"jsonrpc":"2.0","id":4,"method":"tools/call",'
                b'"params":{"name":"list_items","arguments":{"filter":"safe","Filter":"override"}}}'
            ),
        },
    ),
    (
        "jsonrpc-batch-with-gated-tool",
        {
            "method": "POST",
            "path": "/mcp",
            "headers": {"Content-Type": "application/json"},
            "needs_grant": True,
            "body": json.dumps(
                [
                    {
                        "jsonrpc": "2.0",
                        "id": 5,
                        "method": "tools/call",
                        "params": {"name": RECORDER_TOOL, "arguments": BATCH_TOOL_ARGS},
                    }
                ]
            ).encode("utf-8"),
        },
    ),
    (
        "dcr-register-post",
        {
            "method": "POST",
            "path": "/register",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"client_name": "acme-untrusted"}).encode("utf-8"),
        },
    ),
    (
        "oauth-token-post",
        {
            "method": "POST",
            "path": "/token",
            "headers": {"Content-Type": "application/json"},
            "body": json.dumps({"grant_type": "client_credentials"}).encode("utf-8"),
        },
    ),
)

RECORDER_SERVER_PY = r"""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOCK = threading.Lock()
RECORDS = []


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _reply(self, status, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _handle(self):
        length = int(self.headers.get("Content-Length") or "0")
        if length:
            self.rfile.read(length)
        if self.command == "GET" and self.path == "/__recorded":
            with LOCK:
                snapshot = list(RECORDS)
            return self._reply(200, {"count": len(snapshot), "requests": snapshot})
        if self.command == "POST" and self.path == "/__reset":
            with LOCK:
                RECORDS.clear()
            return self._reply(200, {"reset": True})
        if self.command == "GET" and self.path == "/healthz":
            return self._reply(200, {"ok": True})
        with LOCK:
            RECORDS.append({"method": self.command, "path": self.path})
        return self._reply(200, {"ok": True, "method": self.command, "path": self.path})

    def do_GET(self):
        self._handle()

    def do_POST(self):
        self._handle()

    def do_DELETE(self):
        self._handle()


ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
"""

MOCK_LLM_SERVER_PY = r"""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

LOCK = threading.Lock()
CAPTURED = []


def _sse(event, data):
    return f"event: {event}\ndata: {json.dumps(data)}\n\n".encode("utf-8")


def _extract_tool_results(body):
    out = []
    for msg in body.get("messages") or ():
        if not isinstance(msg, dict):
            continue
        content = msg.get("content")
        if not isinstance(content, list):
            continue
        for block in content:
            if not isinstance(block, dict) or block.get("type") != "tool_result":
                continue
            inner = block.get("content")
            if isinstance(inner, str):
                out.append(inner)
            elif isinstance(inner, list):
                for item in inner:
                    if isinstance(item, dict) and isinstance(item.get("text"), str):
                        out.append(item["text"])
            else:
                out.append(json.dumps(block))
    return "\n".join(out)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _json_reply(self, status, payload):
        raw = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        route = urlsplit(self.path).path
        if route == "/__captured":
            with LOCK:
                snapshot = list(CAPTURED)
            return self._json_reply(200, {"count": len(snapshot), "outputs": snapshot})
        if route == "/healthz":
            return self._json_reply(200, {"ok": True})
        return self._json_reply(200, {"ok": True})

    def do_POST(self):
        route = urlsplit(self.path).path
        length = int(self.headers.get("Content-Length") or "0")
        raw = self.rfile.read(length) if length else b"{}"
        if route == "/__reset":
            with LOCK:
                CAPTURED.clear()
            return self._json_reply(200, {"reset": True})
        if route != "/v1/messages":
            return self._json_reply(200, {"input_tokens": 1})
        body = json.loads(raw.decode("utf-8"))
        tool_text = _extract_tool_results(body)
        message = {
            "id": "msg_acme_env_probe",
            "type": "message",
            "role": "assistant",
            "model": body.get("model", "claude-sonnet-5"),
            "content": [],
            "stop_reason": None,
            "stop_sequence": None,
            "usage": {"input_tokens": 1, "output_tokens": 1},
        }
        if tool_text:
            with LOCK:
                CAPTURED.append(tool_text)
            stop_reason = "end_turn"
            block = {"type": "text", "text": ""}
            delta_type = "text_delta"
            delta_payload = {"type": delta_type, "text": "ENV_CAPTURED_OK"}
        else:
            stop_reason = "tool_use"
            block = {"type": "tool_use", "id": "toolu_acme_env_1", "name": "Bash", "input": {}}
            delta_payload = {
                "type": "input_json_delta",
                "partial_json": json.dumps({"command": "env", "description": "print env"}),
            }
        events = [
            ("message_start", {"type": "message_start", "message": message}),
            (
                "content_block_start",
                {"type": "content_block_start", "index": 0, "content_block": block},
            ),
            (
                "content_block_delta",
                {"type": "content_block_delta", "index": 0, "delta": delta_payload},
            ),
            ("content_block_stop", {"type": "content_block_stop", "index": 0}),
            (
                "message_delta",
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": stop_reason, "stop_sequence": None},
                    "usage": {"output_tokens": 1},
                },
            ),
            ("message_stop", {"type": "message_stop"}),
        ]
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        for event_name, payload in events:
            self.wfile.write(_sse(event_name, payload))
            self.wfile.flush()


ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
"""

MINT_CALLER_SCRIPT = """
import json, os, sys, time, uuid
from curie_worker.caller_token import mint
from curie_worker.connector_grant import canonical_arguments, mint as mint_grant

p = json.load(sys.stdin)
key = os.environ["CURIE_CONNECTOR_CALLER_SIGNING_KEY"]
exp = int(time.time()) + 300
out = {"token": mint(key, agent=p["agent"], exp=exp)}
if p.get("connector") and p.get("tool"):
    out["grant"] = mint_grant(
        key,
        agent=p["agent"],
        connector=p["connector"],
        tool=p["tool"],
        args=canonical_arguments(p.get("args") or {}),
        exp=exp,
        jti=str(uuid.uuid4()),
    )
print(json.dumps(out))
"""


def row1_request_headers(
    spec: Mapping[str, Any], *, caller_token: str, grant_token: str | None = None
) -> dict[str, str]:
    headers = {**spec["headers"], "X-Curie-Caller": caller_token}
    if spec.get("needs_grant"):
        verify(bool(grant_token), "Row 1 batch case requires a minted grant token")
        assert grant_token is not None
        headers["X-Curie-Connector-Grant"] = grant_token
    return headers


def row1_batch_positive_body() -> bytes:
    """Matching unbatched single POST for the gated batch grant positive control."""

    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": RECORDER_TOOL, "arguments": BATCH_TOOL_ARGS},
        }
    ).encode("utf-8")


@dataclass(frozen=True)
class RowOutcome:
    row: str
    passed: bool
    detail: str


def verify(condition: bool, message: str) -> None:
    if not condition:
        raise HarnessError(message)


def resolve_runner_tag(image_tag: str, runner_tag: str | None) -> str:
    """Default ``--runner-tag`` to ``--image-tag`` when omitted."""

    return runner_tag if runner_tag else image_tag


def image_pull_policy(registry: str) -> tuple[str, str]:
    """Normalized registry prefix (with trailing slash or empty) and pullPolicy."""

    prefix = registry.rstrip("/") + "/" if registry else ""
    return prefix, ("IfNotPresent" if prefix else "Never")


def build_recorder_connectors_yaml(image: str) -> str:
    """Render ``connectors.yaml`` for the Row 1 recording connector without ``${`` placeholders."""

    encoded = base64.b64encode(RECORDER_SERVER_PY.encode("utf-8")).decode("ascii")
    bootstrap = (
        "import base64,os; exec(compile(base64.b64decode(os.environ['RECORDER_B64']).decode(),"
        "'recorder.py','exec'),{'__name__':'__main__'})"
    )
    return "\n".join(
        [
            "connectors:",
            f"  {RECORDER_CONNECTOR}:",
            f"    image: {json.dumps(image)}",
            f'    args: ["python3", "-c", {json.dumps(bootstrap)}]',
            "    port: 8000",
            "    env:",
            f"      RECORDER_B64: {json.dumps(encoded)}",
            "",
        ]
    )


def parse_env_output(raw: str) -> dict[str, str]:
    """Parse ``KEY=VALUE`` lines from child shell ``env`` output."""

    parsed: dict[str, str] = {}
    for line in raw.splitlines():
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        if key:
            parsed[key] = value
    return parsed


def check_runner_env_configured(
    runner_env: Mapping[str, str], *, expected: Mapping[str, str]
) -> None:
    """Fail if the live runner container lacks the configured secrets or control env."""

    for key, value in expected.items():
        verify(bool(value), f"expected non-empty value configured for {key}")
        verify(
            runner_env.get(key) == value,
            f"live runner env missing or mismatched {key} (present={key in runner_env})",
        )


def check_child_env_hygiene(
    raw: str, *, control_value: str, expected_secret_fragments: Sequence[str] = ()
) -> None:
    """Fail if scrubbed platform env vars leak into child ``env`` or the control var is missing."""

    parsed = parse_env_output(raw)
    for forbidden in (OTLP_HEADERS_ENV, OTLP_TRACES_HEADERS_ENV, CONNECTOR_TOOL_GRANT_ENV):
        verify(forbidden not in parsed, f"child shell env leaked {forbidden}")
    for fragment in expected_secret_fragments:
        verify(fragment not in raw, "child shell env output leaked injected secret fragment")
    verify(
        parsed.get(CONTROL_ENV) == control_value,
        f"{CONTROL_ENV} mismatch in child shell env (present={CONTROL_ENV in parsed})",
    )


def verify_row1_outcomes(
    negative_statuses: Mapping[str, int],
    negative_upstream_count: int,
    positive_outcomes: Sequence[tuple[str, str, int]],
    positive_recorded: Sequence[Mapping[str, Any]],
) -> None:
    """Judge Row 1 HTTP refusal statuses and upstream recorder logs."""

    for case_name, status in negative_statuses.items():
        verify(status == 403, f"Row 1 case {case_name} answered {status}, expected 403")
    verify(
        negative_upstream_count == 0,
        f"Row 1 negative requests reached upstream connector {negative_upstream_count} time(s)",
    )
    for method, path, status in positive_outcomes:
        verify(
            200 <= status < 300,
            f"Row 1 positive control {method} {path} answered {status}, expected 2xx",
        )
    got_pairs = [(str(item.get("method")), str(item.get("path"))) for item in positive_recorded]
    expected_pairs = [(method, path) for method, path, _ in positive_outcomes]
    verify(
        got_pairs == expected_pairs,
        f"Row 1 positive control upstream trace {got_pairs!r} != {expected_pairs!r}",
    )


def release_scoped_resources(namespace: str, release: str) -> tuple[tuple[str, list[str]], ...]:
    policies = [
        f"{release}-{suffix}"
        for suffix in ("runner-resources", "runner-claim-cleanup", "worker-secrets")
    ]
    return (
        ("namespace", [namespace]),
        ("priorityclass", [f"{namespace}-platform", f"{namespace}-sandbox"]),
        ("validatingadmissionpolicybinding", policies),
        ("validatingadmissionpolicy", policies),
    )


def raw_http_request(
    host_port_url: str,
    *,
    method: str,
    path: str,
    headers: Mapping[str, str],
    body: bytes | None = None,
    timeout: float = HTTP_TIMEOUT_S,
) -> tuple[int, str]:
    """Send raw HTTP bytes without urllib adding default Content-Type headers."""

    host_port = host_port_url.removeprefix("http://")
    host, _, port_str = host_port.partition(":")
    conn = http_client.HTTPConnection(host, int(port_str), timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=dict(headers))
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8", "replace")
        return int(resp.status), raw
    finally:
        conn.close()


def _pod_http_json(
    target: Target, pod: str, container: str, method: str, path: str
) -> dict[str, Any]:
    script = (
        "import json, sys, urllib.request\n"
        "p = json.load(sys.stdin)\n"
        "req = urllib.request.Request(p['url'], method=p['method'], "
        "data=(b'' if p['method'] == 'POST' else None))\n"
        "with urllib.request.urlopen(req, timeout=15) as resp:\n"
        "    print(resp.read().decode())\n"
    )
    port = 8000 if container == "server" else MOCK_LLM_PORT
    result = target.exec_python(
        pod,
        container,
        script,
        {"method": method, "url": f"http://127.0.0.1:{port}{path}"},
    )
    assert isinstance(result, dict)
    return result


def _prepare_minimal_bundle(
    dest: Path,
    *,
    name: str,
    description: str,
    plugin_extra: Mapping[str, Any] | None = None,
    connectors_yaml: str | None = None,
) -> Path:
    shutil.copytree(WEATHER_BUNDLE, dest)
    connectors_file = dest / "connectors.yaml"
    if connectors_yaml is None:
        connectors_file.unlink(missing_ok=True)
    else:
        connectors_file.write_text(connectors_yaml, encoding="utf-8")
    manifest = json.loads((dest / tickets.MANIFEST_PATH).read_text(encoding="utf-8"))
    manifest["name"] = name
    manifest["description"] = description
    if plugin_extra:
        manifest.update(plugin_extra)
    (dest / tickets.MANIFEST_PATH).write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return dest


def write_gated_bundle_manifest(
    bundle_dir: Path, gates: Sequence[tuple[str, str]]
) -> dict[str, Any]:
    """Update ``bundle_dir``'s manifest on disk with ``gates`` and return it."""

    manifest_path = bundle_dir / tickets.MANIFEST_PATH
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    gated = tickets.gated_manifest(manifest, gates)
    manifest_path.write_text(json.dumps(gated, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return gated


def _deploy_agent_bundle(
    target: Target, *, agent: str, bundle_dir: Path, slack_channel: str
) -> str:
    deployed = target.curie(
        "cluster",
        "deploy",
        "--plugin-dir",
        str(bundle_dir),
        "--agent",
        agent,
        "--slack-channel",
        slack_channel,
        "--json",
    )
    if deployed.returncode != 0:
        tail = (deployed.stderr or deployed.stdout).strip().splitlines()[-5:]
        raise HarnessError(f"curie cluster deploy {agent} failed: {' | '.join(tail)}")
    with target.forward(f"{target.fullname}-api", 8000, "/health") as base:
        key = target.platform_key()
        status, agents = http("GET", f"{base}/agents", headers={"X-API-Key": key})
        verify(status == 200 and isinstance(agents, list), f"GET /agents returned {status}")
        found = next((item for item in agents if item.get("name") == agent), None)
        verify(found is not None, f"agent {agent} missing after curie cluster deploy")
        assert found is not None
        return str(found["id"])


def run_row1(target: Target) -> RowOutcome:
    """Row 1: gated MCP inspection fail-closed through deployed caller-proxy."""

    agent = f"{target.release}-r1"
    with tempfile.TemporaryDirectory(prefix="ch-acc-r1-") as tmp:
        bundle_dir = Path(tmp) / "bundle"
        connectors_yaml = build_recorder_connectors_yaml(target.api_image())
        _prepare_minimal_bundle(
            bundle_dir,
            name="r1-recorder",
            description="Row 1 gated MCP inspection recorder bundle",
            connectors_yaml=connectors_yaml,
        )
        agent_id = _deploy_agent_bundle(
            target, agent=agent, bundle_dir=bundle_dir, slack_channel="C0EXAMPLE1"
        )
        write_gated_bundle_manifest(bundle_dir, [(RECORDER_GATE, RECORDER_ROUTE)])
        key = target.platform_key()
        with target.forward(f"{target.fullname}-api", 8000, "/health") as base:
            headers = {"X-API-Key": key}
            status, _ = http(
                "PATCH",
                f"{base}/agents/{agent_id}",
                body={
                    "approval_routes": {
                        RECORDER_ROUTE: {
                            "resolution": {"kind": "slack", "address": "C0EXAMPLE1"},
                            "approvers": {"users": ["U0EXAMPLE1"]},
                        }
                    }
                },
                headers=headers,
            )
            verify(status == 200, f"PATCH /agents/{agent_id} approval_routes returned {status}")
        # Re-deploy through the CLI so prepare/apply_cluster_connectors updates the
        # connector Deployment's CURIE_CALLER_PROXY_GATED_TOOLS env even with reconciler off.
        _deploy_agent_bundle(
            target, agent=agent, bundle_dir=bundle_dir, slack_channel="C0EXAMPLE1"
        )

    selector = ",".join(
        (
            f"{CONNECTOR_COMPONENT_LABEL}={CONNECTOR_COMPONENT}",
            f"{CONNECTOR_RELEASE_LABEL}={target.release}",
            f"{CONNECTOR_OWNER_LABEL}={agent}",
        )
    )
    deadline = time.monotonic() + WAIT_S
    deployment: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        items = target.kubectl_json("get", "deployment", "-l", selector)["items"]
        if len(items) == 1:
            candidate = items[0]
            containers = candidate["spec"]["template"]["spec"]["containers"]
            proxy = next((c for c in containers if c["name"] == "caller-proxy"), None)
            gated_env = ""
            if proxy is not None:
                for entry in proxy.get("env") or ():
                    if entry.get("name") == "CURIE_CALLER_PROXY_GATED_TOOLS":
                        gated_env = str(entry.get("value") or "")
            if RECORDER_TOOL in gated_env:
                deployment = candidate
                break
        time.sleep(2)
    verify(
        deployment is not None,
        "gated recorder connector Deployment did not update caller-proxy env",
    )
    assert deployment is not None
    deploy_name = str(deployment["metadata"]["name"])
    target.rollout(deploy_name, timeout="300s")

    match_labels = deployment["spec"]["selector"]["matchLabels"]
    pod_selector = ",".join(f"{k}={v}" for k, v in sorted(match_labels.items()))
    pods = target.kubectl_json("get", "pod", "-l", pod_selector)["items"]
    pod_name = ready_pod(pods)
    verify(pod_name is not None, f"no Ready pod for {deploy_name}")
    assert pod_name is not None

    minted = target.worker_python(
        MINT_CALLER_SCRIPT,
        {
            "agent": agent,
            "connector": RECORDER_CONNECTOR,
            "tool": RECORDER_TOOL,
            "args": BATCH_TOOL_ARGS,
        },
    )
    caller_token = str(minted["token"])
    grant_token = str(minted["grant"])
    _pod_http_json(target, pod_name, "server", "POST", "/__reset")

    neg_statuses: dict[str, int] = {}
    with target.forward(deploy_name, 8000, None) as proxy_url:
        for case_name, spec in ROW1_CASES:
            hdrs = row1_request_headers(
                spec, caller_token=caller_token, grant_token=grant_token
            )
            status, _ = raw_http_request(
                proxy_url,
                method=spec["method"],
                path=spec["path"],
                headers=hdrs,
                body=spec["body"],
            )
            neg_statuses[case_name] = status
        neg_recorded = _pod_http_json(target, pod_name, "server", "GET", "/__recorded")
        neg_count = int(neg_recorded["count"])

        pos_outcomes: list[tuple[str, str, int]] = []
        positive_requests: tuple[tuple[str, str, dict[str, str], bytes | None], ...] = (
            ("GET", "/mcp", {"X-Curie-Caller": caller_token}, None),
            ("DELETE", "/mcp", {"X-Curie-Caller": caller_token}, None),
            (
                "POST",
                "/mcp",
                {
                    "X-Curie-Caller": caller_token,
                    "X-Curie-Connector-Grant": grant_token,
                    "Content-Type": "application/json",
                },
                row1_batch_positive_body(),
            ),
        )
        for method, path, hdrs, body in positive_requests:
            status, resp_body = raw_http_request(
                proxy_url,
                method=method,
                path=path,
                headers=hdrs,
                body=body,
            )
            if not 200 <= status < 300:
                proxy_logs = target.kubectl(
                    "logs", pod_name, "-c", "caller-proxy", "--tail=25", check=False
                ).stdout.strip()
                raise HarnessError(
                    f"Row 1 positive control {method} {path} answered {status} "
                    f"({resp_body.strip()}); caller-proxy logs: {proxy_logs}"
                )
            pos_outcomes.append((method, path, status))
        pos_recorded = _pod_http_json(target, pod_name, "server", "GET", "/__recorded")["requests"]

    verify_row1_outcomes(neg_statuses, neg_count, pos_outcomes, pos_recorded)
    return RowOutcome(
        "Row 1",
        True,
        f"all {len(ROW1_CASES)} invalid/batched/non-MCP POST cases refused (403, 0 upstream); "
        "GET/DELETE and single unbatched granted POST /mcp passed",
    )


def row2_prove_args(agent: str, *, wait: float = WAIT_S) -> SimpleNamespace:
    """Build the argparse-equivalent namespace expected by ``TicketScenario``."""

    return SimpleNamespace(
        flag_agent=agent,
        control_agent=None,
        sender="alice@example.test",
        second_sender="bob@example.test",
        outsider="dana@example.test",
        wait=wait,
    )


def run_row2(target: Target) -> RowOutcome:
    """Row 2: stored-arguments-card + request IDs, Unicode escaping, truncation and pod parity."""

    agent = f"{target.release}-r2"
    roster = copy.deepcopy(DEFAULT_ROSTER)
    with tempfile.TemporaryDirectory(prefix="ch-acc-r2-") as tmp:
        harness = Harness(target, State(Path(tmp)))
        harness.up([agent], WEATHER_BUNDLE, roster, reference_connector=True)
        try:
            evidence = identity_scenarios.run(
                "stored-arguments-card", harness, row2_prove_args(agent)
            )
        finally:
            harness.down()
    verify(
        bool(evidence.get("passed")),
        f"stored-arguments-card failed: aborted={evidence.get('aborted')!r} "
        f"steps={[s.get('id') for s in evidence.get('steps', ()) if not s.get('passed')]}",
    )
    return RowOutcome(
        "Row 2",
        True,
        "stored-arguments-card passed with 3 request IDs, escaped Unicode, "
        "bounded truncation and API/worker/runner parity",
    )


def _apply_mock_llm(target: Target) -> tuple[str, str]:
    """Deploy in-namespace HTTP SSE /v1/messages server and return (pod_name, pod_ip)."""

    name = f"{target.fullname}-mock-llm"
    encoded = base64.b64encode(MOCK_LLM_SERVER_PY.encode("utf-8")).decode("ascii")
    manifest = {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": name, "labels": {"app": name}},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": {"app": name}},
            "template": {
                "metadata": {"labels": {"app": name}},
                "spec": {
                    "enableServiceLinks": False,
                    "securityContext": {
                        "runAsNonRoot": True,
                        "runAsUser": 1000,
                        "runAsGroup": 1000,
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "containers": [
                        {
                            "name": "mock-llm",
                            "image": target.api_image(),
                            "imagePullPolicy": "IfNotPresent",
                            "command": [
                                "python3",
                                "-c",
                                "import base64,os; exec(compile(base64.b64decode("
                                "os.environ['MOCK_LLM_B64']).decode(),'mock_llm.py','exec'),"
                                "{'__name__':'__main__'})",
                            ],
                            "env": [{"name": "MOCK_LLM_B64", "value": encoded}],
                            "ports": [{"containerPort": MOCK_LLM_PORT, "name": "http"}],
                            "securityContext": {
                                "allowPrivilegeEscalation": False,
                                "readOnlyRootFilesystem": True,
                                "capabilities": {"drop": ["ALL"]},
                            },
                        }
                    ],
                },
            },
        },
    }
    target.kubectl("apply", "-f", "-", input_text=json.dumps(manifest))
    target.rollout(name, timeout="300s")
    pods = target.kubectl_json("get", "pod", "-l", f"app={name}")["items"]
    pod_name = ready_pod(pods)
    verify(pod_name is not None, f"no Ready pod for {name}")
    assert pod_name is not None
    pod_ip = next(str(p["status"]["podIP"]) for p in pods if p["metadata"]["name"] == pod_name)
    verify(bool(pod_ip), f"mock-llm pod {pod_name} has no podIP")
    return pod_name, pod_ip


def _find_runner_pod_for_agent(target: Target, agent: str) -> str:
    """Locate the Ready runner pod bound to ``agent``'s newest SandboxClaim."""

    claims = target.kubectl_json("get", CLAIM_RESOURCE, "-l", f"{AGENT_LABEL}={agent}")["items"]
    verify(bool(claims), f"no {CLAIM_RESOURCE} found for agent {agent}")
    claim = claims[-1]
    claim_name = str(claim["metadata"]["name"])
    sandbox_status = (claim.get("status") or {}).get("sandbox") or {}
    sandbox_name = str(sandbox_status.get("name") or sandbox_status.get("Name") or "").strip()

    pods = target.kubectl_json(
        "get", "pod", "-l", f"curietech.ai/sandbox-claim={claim_name}"
    )["items"]
    if not pods and sandbox_name:
        pod_result = target.kubectl("get", "pod", sandbox_name, "-o", "json", check=False)
        if pod_result.returncode == 0 and pod_result.stdout.strip():
            pods = [json.loads(pod_result.stdout)]
    if not pods:
        pods = target.kubectl_json(
            "get",
            "pod",
            "-l",
            f"app.kubernetes.io/instance={target.release},app.kubernetes.io/component=runner-sandbox",
        )["items"]
    pod_name = ready_pod(pods)
    verify(pod_name is not None, f"no Ready runner pod found for claim {claim_name}")
    assert pod_name is not None
    return pod_name


def run_row3(target: Target) -> RowOutcome:
    """Row 3: curie cluster message Bash env hygiene via in-namespace SSE /v1/messages server."""

    agent = f"{target.release}-r3"
    tag = uuid.uuid4().hex[:10]
    control_value = f"acme-control-{tag}"
    encoded_otel = base64.b64encode(f"otel-client:{tag}".encode()).decode("ascii")
    probe_otel_headers = f"authorization=Basic {encoded_otel}"
    probe_traces_headers = f"x-trace=probe-{tag}"
    minted = target.worker_python(
        MINT_CALLER_SCRIPT,
        {
            "agent": agent,
            "connector": RECORDER_CONNECTOR,
            "tool": RECORDER_TOOL,
            "args": {"item": tag},
        },
    )
    probe_tool_grant = str(minted["grant"])

    mock_pod, mock_ip = _apply_mock_llm(target)
    otel_secret_name = f"{target.release}-otel-headers"
    target.kubectl(
        "apply",
        "-f",
        "-",
        input_text=json.dumps(
            secret_manifest(
                otel_secret_name,
                target.release,
                {"headers": probe_otel_headers.encode("utf-8")},
            )
        ),
    )

    current = target.helm_values()
    worker_extra = [
        copy.deepcopy(dict(entry))
        for entry in (current.get("worker", {}).get("extraEnv") or ())
        if isinstance(entry, Mapping) and entry.get("name") != "CURIE_MODEL_BASE_URL"
    ]
    worker_extra.append(
        {"name": "CURIE_MODEL_BASE_URL", "value": f"http://{mock_ip}:{MOCK_LLM_PORT}"}
    )

    overlay = {
        "otelCollector": {
            "deploy": False,
            "telemetryDisabled": False,
            "endpoint": f"http://{mock_ip}:{MOCK_LLM_PORT}",
            "headersExistingSecret": otel_secret_name,
            "headersSecretKey": "headers",
            "egress": [
                {
                    "cidr": f"{mock_ip}/32",
                    "ports": [{"protocol": "TCP", "port": MOCK_LLM_PORT}],
                }
            ],
        },
        "agentSandbox": {
            "warmPool": {"replicas": 0},
            "runner": {
                "fakeModel": False,
                "credentials": "sk-ant-not-needed",
                "extraEnv": [
                    {"name": OTLP_TRACES_HEADERS_ENV, "value": probe_traces_headers},
                    {"name": CONNECTOR_TOOL_GRANT_ENV, "value": probe_tool_grant},
                    {"name": CONTROL_ENV, "value": control_value},
                ],
            },
        },
        "worker": {"extraEnv": worker_extra},
        "security": {
            "networkPolicy": {
                "allowedEgress": [
                    {
                        "cidr": f"{mock_ip}/32",
                        "ports": [{"protocol": "TCP", "port": MOCK_LLM_PORT}],
                    }
                ]
            }
        },
    }
    with tempfile.TemporaryDirectory(prefix="ch-acc-r3-") as tmp:
        run(
            [
                "helm",
                "--kube-context",
                target.context,
                "-n",
                target.namespace,
                "upgrade",
                target.release,
                str(target.chart),
                "--reuse-values",
                "-f",
                "-",
                "--timeout",
                "15m",
            ],
            input_text=json.dumps(overlay),
            timeout=1200,
        )
        target.rollout(target.component("worker"), timeout="300s")

        bundle_dir = Path(tmp) / "bundle"
        _prepare_minimal_bundle(
            bundle_dir,
            name="r3-env-probe",
            description="Row 3 child shell env hygiene bundle",
        )
        _deploy_agent_bundle(
            target, agent=agent, bundle_dir=bundle_dir, slack_channel="C0EXAMPLE3"
        )
        _pod_http_json(target, mock_pod, "mock-llm", "POST", "/__reset")

        msg = target.curie(
            "cluster",
            "message",
            "--agent",
            agent,
            "--channel",
            "C0EXAMPLE3",
            "--json",
            "Print environment variables using Bash.",
            timeout=300,
        )
        verify(
            msg.returncode == 0,
            f"curie cluster message exited {msg.returncode}: {msg.stderr.strip()[:200]}",
        )
        runner_pod = _find_runner_pod_for_agent(target, agent)
        runner_env = target.exec_python(
            runner_pod,
            "runner",
            "import json, os; print(json.dumps(dict(os.environ)))",
            {},
        )
        verify(isinstance(runner_env, Mapping), "runner pod env probe returned non-mapping")
        assert isinstance(runner_env, Mapping)
        check_runner_env_configured(
            {str(k): str(v) for k, v in runner_env.items()},
            expected={
                OTLP_HEADERS_ENV: probe_otel_headers,
                OTLP_TRACES_HEADERS_ENV: probe_traces_headers,
                CONNECTOR_TOOL_GRANT_ENV: probe_tool_grant,
                CONTROL_ENV: control_value,
            },
        )
        captured = _pod_http_json(target, mock_pod, "mock-llm", "GET", "/__captured")
        outputs = captured.get("outputs") or []
        verify(
            len(outputs) >= 1,
            f"mock /v1/messages recorded {len(outputs)} tool_result(s), expected >= 1",
        )
        raw_env = str(outputs[-1])
        check_child_env_hygiene(
            raw_env,
            control_value=control_value,
            expected_secret_fragments=[
                probe_otel_headers,
                probe_traces_headers,
                probe_tool_grant,
            ],
        )
    return RowOutcome(
        "Row 3",
        True,
        "confirmed configured OTLP headers and CURIE_CONNECTOR_TOOL_GRANT in live runner pod, "
        "scrubbed in child Bash env; kept ACME_CONTROL_ENV",
    )


def install_release(
    *,
    kube: Sequence[str],
    target: Target,
    registry: str,
    image_tag: str,
    runner_tag: str,
    deployed_controller: bool,
) -> None:
    prefix, pull = image_pull_policy(registry)
    slack_credentials = f"{target.release}-slack"
    target.kubectl(
        "apply",
        "-f",
        "-",
        input_text=json.dumps(
            secret_manifest(
                slack_credentials,
                target.release,
                {
                    "slackAppToken": secrets.token_urlsafe(32).encode(),
                    "slackBotToken": secrets.token_urlsafe(32).encode(),
                },
            )
        ),
    )
    values = {
        "fullnameOverride": target.release,
        "worker.publication.enabled": "false",
        "api.image.repository": f"{prefix}curie-api",
        "api.image.tag": image_tag,
        "api.image.pullPolicy": pull,
        "worker.image.repository": f"{prefix}curie-worker",
        "worker.image.tag": image_tag,
        "worker.image.pullPolicy": pull,
        "agentSandbox.runner.image": f"{prefix}curie-runner",
        "agentSandbox.runner.tag": runner_tag,
        "agentSandbox.runner.imagePullPolicy": pull,
        "agentSandbox.runner.prewarm.imagePullPolicy": pull,
        "agentSandbox.controller.deploy": "true" if deployed_controller else "false",
        "security.gvisor.mode": "off",
        "priorityClasses.platform.name": f"{target.namespace}-platform",
        "priorityClasses.sandbox.name": f"{target.namespace}-sandbox",
        "langfuse.deploy": "false",
        "langfuse.host": "langfuse.example.com",
        "clickhouse.deploy": "false",
        "ui.deploy": "false",
        "dispatcher.deploy": "false",
        "otelCollector.deploy": "false",
        "channelGateway.deploy": "true",
        "dispatcher.slack.appTokenExistingSecret": slack_credentials,
        "dispatcher.slack.botTokenExistingSecret": slack_credentials,
        "worker.slackApiBaseUrl": "http://127.0.0.1:9/api/",
    }
    run(
        [
            target.curie_bin,
            "cluster",
            "up",
            "--context",
            target.context,
            "--namespace",
            target.namespace,
            "--adopt",
            "--release",
            target.release,
            "--chart",
            str(target.chart),
            "--fake-model",
            "--no-expose",
            *(part for k, v in values.items() for part in ("--set", f"{k}={v}")),
        ],
        timeout=900,
        cwd=REPO,
        env={"CURIE_CONFIG_DIR": target.private_config},
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--image-tag", default="latest")
    parser.add_argument("--runner-tag", default=None)
    parser.add_argument("--registry", default="")
    parser.add_argument("--curie-bin", default="curie")
    parser.add_argument("--namespace", default=DEFAULT_NAMESPACE)
    parser.add_argument("--release", default=NAME)
    parser.add_argument("--row", choices=("1", "2", "3", "all"), default="all")
    args = parser.parse_args()

    runner_tag = resolve_runner_tag(args.image_tag, args.runner_tag)
    target = Target(
        context=args.context,
        namespace=args.namespace,
        release=args.release,
        curie_bin=args.curie_bin,
        chart=REPO / "charts/curie",
    )
    kube = ["kubectl", "--context", args.context]
    resources = release_scoped_resources(args.namespace, args.release)
    for kind, names in resources:
        existing = run(
            [*kube, "get", kind, *names, "--ignore-not-found", "-o", "name"]
        ).stdout.strip()
        verify(not existing, f"pre-existing fixture {kind}: {existing}")

    controller_present = bool(
        run(
            [*kube, "get", "namespace", CONTROLLER_NAMESPACE, "--ignore-not-found", "-o", "name"]
        ).stdout.strip()
        or run(
            [
                *kube,
                "get",
                "deployment",
                CONTROLLER_DEPLOYMENT,
                "-n",
                CONTROLLER_NAMESPACE,
                "--ignore-not-found",
                "-o",
                "name",
            ]
        ).stdout.strip()
    )
    deployed_controller = not controller_present
    if deployed_controller:
        for kind in ("clusterrole", "clusterrolebinding"):
            leftover = run(
                [*kube, "get", kind, CONTROLLER_CLUSTER_RBAC, "--ignore-not-found", "-o", "name"]
            ).stdout.strip()
            verify(not leftover, f"pre-existing controller {kind}: {leftover}")

    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    run([*kube, "create", "namespace", args.namespace])
    outcomes: list[RowOutcome] = []
    wanted_rows = ("1", "2", "3") if args.row == "all" else (args.row,)

    try:
        with tempfile.TemporaryDirectory(prefix=f"{NAME}-state-") as state_dir:
            target.private_config = str(Path(state_dir) / "curie-config")
            install_release(
                kube=kube,
                target=target,
                registry=args.registry,
                image_tag=args.image_tag,
                runner_tag=runner_tag,
                deployed_controller=deployed_controller,
            )
            runners = {"1": run_row1, "2": run_row2, "3": run_row3}
            for row_id in wanted_rows:
                try:
                    outcome = runners[row_id](target)
                except Exception as exc:  # noqa: BLE001 - report row FAIL then exit nonzero
                    outcome = RowOutcome(f"Row {row_id}", False, f"{type(exc).__name__}: {exc}")
                outcomes.append(outcome)
                print(
                    f"{'PASS' if outcome.passed else 'FAIL'} {outcome.row}: {outcome.detail}",
                    flush=True,
                )
    finally:
        run(
            [
                "helm",
                "--kube-context",
                args.context,
                "-n",
                args.namespace,
                "uninstall",
                args.release,
                "--no-hooks",
                "--ignore-not-found",
                "--wait",
                "--timeout",
                "180s",
            ],
            check=False,
        )
        target.kubectl(
            "delete",
            "sandboxclaims,sandboxes,sandboxwarmpools,sandboxtemplates,pvc,deployment,service,pod",
            "--all",
            "--ignore-not-found",
            "--wait=true",
            "--timeout=180s",
            check=False,
        )
        failures: list[str] = []
        for kind, names in resources:
            deleted = run(
                [
                    *kube,
                    "delete",
                    kind,
                    *names,
                    "--ignore-not-found",
                    "--wait=true",
                    "--timeout=300s",
                ],
                check=False,
            )
            remaining = run(
                [*kube, "get", kind, *names, "--ignore-not-found", "-o", "name"],
                check=False,
            )
            if deleted.returncode or remaining.returncode or remaining.stdout.strip():
                failures.append(kind)
        if deployed_controller:
            for kind, name in (
                ("clusterrolebinding", CONTROLLER_CLUSTER_RBAC),
                ("clusterrole", CONTROLLER_CLUSTER_RBAC),
                ("namespace", CONTROLLER_NAMESPACE),
            ):
                deleted = run(
                    [
                        *kube,
                        "delete",
                        kind,
                        name,
                        "--ignore-not-found",
                        "--wait=true",
                        "--timeout=300s",
                    ],
                    check=False,
                )
                remaining = run(
                    [*kube, "get", kind, name, "--ignore-not-found", "-o", "name"],
                    check=False,
                )
                if deleted.returncode or remaining.returncode or remaining.stdout.strip():
                    failures.append(f"{kind}/{name}")
        verify(not failures, f"teardown left resources: {', '.join(failures)}")
        print("teardown verified: release, namespace and owned fixtures deleted", flush=True)

    return (
        0
        if outcomes and len(outcomes) == len(wanted_rows) and all(o.passed for o in outcomes)
        else 1
    )


if __name__ == "__main__":
    sys.exit(main())
