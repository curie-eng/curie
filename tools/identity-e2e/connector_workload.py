"""Prove ADR 0297 workload proof on hosted MCP calls and static-host uploads.

Load the source-built API, worker, runner, and workload-fixture images
(``tools/identity-e2e/connector_workload_fixture.Dockerfile``) and the Valkey
image into a disposable Kubernetes context before running this scenario. The
scenario installs its own Helm release, creates two agents sharing one
connector name and fixture image, drives real agent tool calls through
``curie cluster message``, exercises direct missing/expired/wrong-audience
refusals and signer-unavailable ``503 authority_unavailable`` semantics, checks
immutable UUID preservation across ``helm upgrade``, and removes the release and
namespace on exit. On a verified kind context it first scales CoreDNS to one replica, and
restores the original count on exit, because kindnet's NetworkPolicy
enforcement loses DNS answers for policy selected pods when two replicas serve
them (see ``Scenario.kind_coredns_pinned``).

Run 2b adds a static connector host (``curie_connector_proxy.hosting``) for the
first agent's connector, with a proof-required upload listener and a TLS Valkey
grant store. It reuses the reconciled connector's proxy identity, so the API
exchange authenticates it, and checks that the implementation cannot read that
identity, that a verified upload reaches the handler, that direct uploads with
no token, an expired token, the wrong audience or changed bytes are refused,
and that with the signer down no upload reaches the handler.

Every acceptance row prints one ``PASS <row>`` line; the first failure prints
``FAIL <row>: <reason>`` and the scenario exits nonzero.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import http.client
import io
import json
import os
import re
import signal
import socket
import subprocess
import tarfile
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "charts" / "curie"
NAME = "connector-proof-workload"
FULLNAME = f"{NAME}-curie"
NAMESPACE = f"test-{NAME}"
API_SERVICE = f"{FULLNAME}-api"
WORKER_DEPLOYMENT = f"{FULLNAME}-worker"
CHART_SECRET = f"{FULLNAME}-secrets"
PRIORITY_CLASSES = tuple(f"{NAMESPACE}-{purpose}" for purpose in ("platform", "sandbox"))
CONNECTOR_NAME = "workload"
TOOL_NAME = "verify_workload"
ALPHA_AGENT = "acme-alpha"
BETA_AGENT = "acme-beta"
ALPHA_CHANNEL = "C0EXAMPLE1"
BETA_CHANNEL = "C0EXAMPLE2"

MINT_PROBES = """
import json
import math
import sys
import time
from uuid import UUID, uuid4
from curie_api.config import get_settings
from curie_api.connector_proofs import ConnectorProofSigner
from curie_connector_auth._wire import TYPES, b64encode

req = json.loads(sys.stdin.read())
signer = ConnectorProofSigner(get_settings())
tenant = UUID(req["tenant_id"])
alpha_aud = req["alpha_audience"]
beta_aud = req["beta_audience"]
alpha_sub = req["alpha_subject"]

wrong_aud = signer.mint_workload(
    tenant_id=tenant, audience=beta_aud, subject=alpha_sub, scope="mcp"
).token

now = math.floor(time.time())
keyset = signer._keysets()["workload"]
header = {"alg": "EdDSA", "typ": TYPES["workload"], "kid": keyset.keys[0]["kid"]}
claims = {
    "iss": signer.issuer,
    "tenant_id": str(tenant),
    "aud": alpha_aud,
    "sub": alpha_sub,
    "act": None,
    "iat": now - 120,
    "exp": now - 60,
    "jti": str(uuid4()),
    "scope": "mcp",
}
encoded_header = b64encode(json.dumps(header, separators=(",", ":")).encode())
encoded_claims = b64encode(json.dumps(claims, separators=(",", ":")).encode())
signing_input = f"{encoded_header}.{encoded_claims}"
sig = b64encode(keyset.active.sign(signing_input.encode("ascii")))
expired = f"{signing_input}.{sig}"

print(json.dumps({"wrong_audience": wrong_aud, "expired": expired, "issuer": signer.issuer}))
"""

MINT_UPLOAD_PROBES = """
import json
import math
import sys
import time
from uuid import UUID, uuid4
from curie_api.config import get_settings
from curie_api.connector_proofs import ConnectorProofSigner
from curie_connector_auth._wire import TYPES, b64encode

req = json.loads(sys.stdin.read())
signer = ConnectorProofSigner(get_settings())
tenant = UUID(req["tenant_id"])
digest = req["body_sha256"]


def mint(audience):
    return signer.mint_workload(
        tenant_id=tenant,
        audience=audience,
        subject=req["subject"],
        scope="upload",
        body_sha256=digest,
    ).token


now = math.floor(time.time())
keyset = signer._keysets()["workload"]
header = {"alg": "EdDSA", "typ": TYPES["workload"], "kid": keyset.keys[0]["kid"]}
claims = {
    "iss": signer.issuer,
    "tenant_id": str(tenant),
    "aud": req["audience"],
    "sub": req["subject"],
    "act": None,
    "iat": now - 120,
    "exp": now - 60,
    "jti": str(uuid4()),
    "scope": "upload",
    "body_sha256": digest,
}
encoded = ".".join(
    b64encode(json.dumps(part, separators=(",", ":")).encode()) for part in (header, claims)
)
expired = f"{encoded}.{b64encode(keyset.active.sign(encoded.encode('ascii')))}"
print(
    json.dumps(
        {
            "valid": mint(req["audience"]),
            "wrong_audience": mint(req["other_audience"]),
            "expired": expired,
        }
    )
)
"""

MINT_CCU = """
import json
import os
import sys
import time
from curie_worker import caller_token

req = json.loads(sys.stdin.read())
seed = os.environ["CURIE_CONNECTOR_CALLER_SIGNING_KEY"].strip()
tok = caller_token.mint_upload(
    seed, agent=req["agent"], connector=req["connector"], exp=int(time.time()) + 300
)
print(json.dumps({"ccu": tok}))
"""

# Lists each process's user IDs inside the static host, as root via kubectl exec.
PROCESS_IDS = """
import json
import pathlib

rows = []
for proc in pathlib.Path("/proc").iterdir():
    if not proc.name.isdigit():
        continue
    try:
        cmdline = (proc / "cmdline").read_bytes().replace(b"\\0", b" ").decode().strip()
        status = (proc / "status").read_text()
    except OSError:
        continue
    uids = next(line.split()[1:] for line in status.splitlines() if line.startswith("Uid:"))
    rows.append({"cmdline": cmdline, "uids": [int(uid) for uid in uids]})
print(json.dumps(rows))
"""

STATIC_HOST = "static-workload-host"
STATIC_VALKEY = "static-valkey"
STATIC_SECRET = "static-workload-host-config"
STATIC_GRANT_USER = "workload"
UPLOAD_PATH = "/v1/upload"
IMPLEMENTATION_UID = 65532
PROXY_UID = 65531

MINT_CCT = """
import json
import os
import sys
import time
from curie_worker import caller_token

req = json.loads(sys.stdin.read())
seed = os.environ["CURIE_CONNECTOR_CALLER_SIGNING_KEY"].strip()
now = int(time.time())
tok = caller_token.mint(seed, agent=req["agent"], exp=now + 180)
print(json.dumps({"cct": tok}))
"""


def run(*args: str, data: bytes | None = None, timeout: int = 180, private: bool = False) -> bytes:
    proc = subprocess.run(args, input=data, capture_output=True, timeout=timeout, check=False)
    if proc.returncode:
        detail = (
            ""
            if private
            else proc.stdout.decode(errors="replace") + proc.stderr.decode(errors="replace")
        )
        raise RuntimeError(f"{args[0]} exited {proc.returncode}\n{detail}")
    return proc.stdout


def _split_image(image: str, flag: str) -> tuple[str, str]:
    repository, separator, tag = image.rpartition(":")
    if not separator or not repository or not tag:
        raise ValueError(f"{flag} must be passed as repository:tag (got {image!r})")
    return repository, tag


def _generate_caller_keypair() -> tuple[str, str]:
    """Generate an Ed25519 keypair encoded as raw 32-byte standard base64 seed and public key."""
    pem = run("openssl", "genpkey", "-algorithm", "ED25519", private=True)
    priv_der = run("openssl", "pkey", "-outform", "DER", data=pem, private=True)
    pub_der = run("openssl", "pkey", "-pubout", "-outform", "DER", data=pem, private=True)
    priv_prefix = bytes.fromhex("302e020100300506032b657004220420")
    pub_prefix = bytes.fromhex("302a300506032b6570032100")
    assert priv_der.startswith(priv_prefix) and len(priv_der) == len(priv_prefix) + 32
    assert pub_der.startswith(pub_prefix) and len(pub_der) == len(pub_prefix) + 32
    seed_b64 = base64.b64encode(priv_der[len(priv_prefix) :]).decode("ascii")
    pub_b64 = base64.b64encode(pub_der[len(pub_prefix) :]).decode("ascii")
    return seed_b64, pub_b64


def _build_bundle_tar_gz(fixture_image: str) -> bytes:
    """Build a minimal valid plugin bundle declaring the hosted workload fixture connector."""
    plugin_json = json.dumps(
        {
            "name": "acme-workload-bundle",
            "version": "0.1.0",
            "description": "ADR 0297 workload proof e2e fixture bundle",
        },
        indent=2,
    ).encode("utf-8")
    claude_md = b"# Acme Workload Fixture Bundle\n"
    connectors_yaml = (
        "connectors:\n"
        f"  {CONNECTOR_NAME}:\n"
        f"    image: {json.dumps(fixture_image)}\n"
        "    port: 8000\n"
        "    workload_proof_verification: true\n"
        '    args: ["python3", "/app/connector_workload_fixture.py"]\n'
    ).encode()
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        for rel_path, content in (
            (".claude-plugin/plugin.json", plugin_json),
            ("CLAUDE.md", claude_md),
            ("connectors.yaml", connectors_yaml),
        ):
            info = tarfile.TarInfo(name=rel_path)
            info.size = len(content)
            info.mode = 0o644
            tar.addfile(info, io.BytesIO(content))
    return buf.getvalue()


def _multipart_bundle(bundle_bytes: bytes) -> tuple[bytes, str]:
    boundary = f"curie-{uuid4().hex}"
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="bundle.tar.gz"\r\n'
        "Content-Type: application/gzip\r\n\r\n"
    ).encode("ascii") + bundle_bytes + f"\r\n--{boundary}--\r\n".encode("ascii")
    return body, f"multipart/form-data; boundary={boundary}"


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _settings(
    *,
    api_image: str,
    worker_image: str,
    runner_image: str,
    signing_key: str,
    verify_key: str,
    deploy_controller: bool,
) -> dict[str, Any]:
    api_repo, api_tag = _split_image(api_image, "--api-image")
    worker_repo, worker_tag = _split_image(worker_image, "--worker-image")
    runner_repo, runner_tag = _split_image(runner_image, "--runner-image")
    return {
        "security": {"allowDevDefaults": True, "gvisor": {"mode": "off"}},
        "connectorCaller": {"signingKey": signing_key, "verifyKey": verify_key},
        "api": {
            "apiKey": f"cpw-{uuid4().hex}",
            "image": {"repository": api_repo, "tag": api_tag, "pullPolicy": "Never"},
        },
        "worker": {
            "deploy": True,
            "image": {"repository": worker_repo, "tag": worker_tag, "pullPolicy": "Never"},
            "connectorReconciler": {"enabled": True, "intervalSeconds": 2},
        },
        "agentSandbox": {
            "deploy": True,
            "poolAgents": [ALPHA_AGENT, BETA_AGENT],
            "controller": {"deploy": deploy_controller},
            "warmPool": {"replicas": 0},
            "runner": {
                "fakeModel": True,
                "image": runner_repo,
                "tag": runner_tag,
                "imagePullPolicy": "Never",
                "prewarm": {"enabled": False},
            },
        },
        "priorityClasses": {
            purpose: {"name": name}
            for purpose, name in zip(("platform", "sandbox"), PRIORITY_CLASSES, strict=True)
        },
        "langfuse": {"deploy": False, "host": "langfuse.example.com"},
        "otelCollector": {"deploy": False, "telemetryDisabled": True},
        "preflights": {
            name: {"enabled": False}
            for name in ("avxCheck", "controllerReady", "networkPolicyProbe")
        },
        **{
            name: {"deploy": False}
            for name in ("clickhouse", "dispatcher", "inference", "mailAdapter", "ui")
        },
        **{name: {"persistence": {"enabled": False}} for name in ("postgres", "valkey", "rustfs")},
    }


def _mcp_tool_call_body(req_id: int = 1) -> bytes:
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "tools/call",
            "params": {"name": TOOL_NAME, "arguments": {}},
        }
    ).encode("utf-8")


def _http_post_raw(
    port: int, path: str, body: bytes, headers: dict[str, str]
) -> tuple[int, dict[str, Any]]:
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        conn.request("POST", path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        payload = json.loads(raw.decode("utf-8")) if raw else {}
        return resp.status, payload
    finally:
        conn.close()


@contextmanager
def row(name: str) -> Iterator[None]:
    """Print one PASS or FAIL line for an acceptance row; a failure stops the run."""
    try:
        yield
    except BaseException as exc:
        reason = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
        print(f"FAIL {name}: {reason}", flush=True)
        raise
    print(f"PASS {name}", flush=True)


def _http_post_upload(
    port: int, body: bytes, headers: dict[str, str]
) -> tuple[int, dict[str, Any]]:
    return _http_post_raw(
        port, UPLOAD_PATH, body, {"Content-Type": "application/octet-stream", **headers}
    )


def _generate_valkey_tls(directory: Path) -> None:
    """A CA and a leaf for the static Valkey Service, valid under strict X.509 checks."""
    run(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-noenc",
        "-days",
        "1",
        "-subj",
        "/CN=static-valkey-ca",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        str(directory / "ca-key.pem"),
        "-out",
        str(directory / "ca.pem"),
        private=True,
    )
    run(
        "openssl",
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-noenc",
        "-subj",
        f"/CN={STATIC_VALKEY}",
        "-addext",
        f"subjectAltName=DNS:{STATIC_VALKEY}",
        "-addext",
        "keyUsage=critical,digitalSignature",
        "-addext",
        "extendedKeyUsage=serverAuth",
        "-keyout",
        str(directory / "key.pem"),
        "-out",
        str(directory / "leaf.csr"),
        private=True,
    )
    run(
        "openssl",
        "x509",
        "-req",
        "-in",
        str(directory / "leaf.csr"),
        "-CA",
        str(directory / "ca.pem"),
        "-CAkey",
        str(directory / "ca-key.pem"),
        "-CAcreateserial",
        "-days",
        "1",
        "-copy_extensions",
        "copy",
        "-out",
        str(directory / "cert.pem"),
        private=True,
    )


def _env_value(container: dict[str, Any], name: str) -> str:
    for item in container.get("env", []):
        if item.get("name") == name and "value" in item:
            return str(item["value"])
    raise AssertionError(f"rendered container has no {name}")


def _mount_as(container: dict[str, Any], volume: str, name: str) -> dict[str, Any]:
    """The container's mount of ``volume`` (path and subPath kept) under ``name``."""
    for mount in container.get("volumeMounts", []):
        if mount["name"] == volume:
            return {**mount, "name": name, "readOnly": True}
    raise AssertionError(f"rendered container does not mount {volume}")


class Scenario:
    def __init__(self, context: str, *, curie_bin: str) -> None:
        self.context = context
        self.curie_bin = curie_bin

    def cluster(self, *args: str, **kwargs: Any) -> bytes:
        return run("kubectl", "--context", self.context, *args, **kwargs)

    def kube(self, *args: str, **kwargs: Any) -> bytes:
        return self.cluster("--namespace", NAMESPACE, *args, **kwargs)

    def helm(self, *args: str, **kwargs: Any) -> bytes:
        return run(
            "helm", "--kube-context", self.context, "--namespace", NAMESPACE, *args, **kwargs
        )

    def has_sandbox_controller(self) -> bool:
        proc = subprocess.run(
            [
                "kubectl",
                "--context",
                self.context,
                "-n",
                "agent-sandbox-system",
                "get",
                "deployment",
                "agent-sandbox-controller",
                "-o",
                "name",
            ],
            capture_output=True,
            timeout=30,
            check=False,
        )
        return proc.returncode == 0 and bool(proc.stdout.strip())

    def kind_cluster_name(self) -> str:
        """The kind cluster this context reaches, proved by its nodes and kubeconfig.

        kind's kubelets carry ``kind://<provider>/<cluster>/<node>`` as their
        provider ID and kind names the kubeconfig cluster ``kind-<cluster>``.
        Both must agree, so a context that is merely named like kind, or a
        cluster that only happens to run kindnet, is refused.
        """
        nodes = json.loads(self.cluster("get", "nodes", "-o", "json"))["items"]
        names: set[str | None] = set()
        for node in nodes:
            provider_id = str(node.get("spec", {}).get("providerID", ""))
            parts = provider_id.removeprefix("kind://").split("/")
            if not provider_id.startswith("kind://") or len(parts) != 3 or not parts[1]:
                names.add(None)
            else:
                names.add(parts[1])
        kubeconfig = json.loads(
            run("kubectl", "config", "view", "--minify", "--context", self.context, "-o", "json")
        )
        contexts = kubeconfig.get("contexts") or [{}]
        cluster = str(contexts[0].get("context", {}).get("cluster", ""))
        if not nodes or None in names or len(names) != 1:
            raise RuntimeError(
                f"context {self.context} runs kindnet but its nodes do not all carry a "
                "kind:// provider ID for one cluster; refusing to change kube-system/coredns"
            )
        name = str(next(iter(names)))
        if cluster != f"kind-{name}":
            raise RuntimeError(
                f"context {self.context} points at kubeconfig cluster {cluster!r}, not "
                f"'kind-{name}' as its nodes report; refusing to change kube-system/coredns"
            )
        return name

    def coredns_status(self) -> tuple[int, int, int, int]:
        """CoreDNS spec, ready and available replicas, and its pod count."""
        deployment = json.loads(
            self.cluster("-n", "kube-system", "get", "deployment", "coredns", "-o", "json")
        )
        pods = json.loads(
            self.cluster("-n", "kube-system", "get", "pods", "-l", "k8s-app=kube-dns", "-o", "json")
        )["items"]
        status = deployment.get("status", {})
        return (
            int(deployment["spec"].get("replicas", 1)),
            int(status.get("readyReplicas", 0)),
            int(status.get("availableReplicas", 0)),
            len(pods),
        )

    def scale_coredns(self, replicas: int, *, timeout_s: float) -> None:
        """Scale CoreDNS and wait until spec, ready, available and pods all equal ``replicas``."""
        self.cluster(
            "-n", "kube-system", "scale", "deployment", "coredns", f"--replicas={replicas}"
        )
        deadline = time.monotonic() + timeout_s
        while True:
            observed = self.coredns_status()
            if observed == (replicas, replicas, replicas, replicas):
                return
            if time.monotonic() >= deadline:
                spec, ready, available, pods = observed
                raise RuntimeError(
                    f"CoreDNS did not settle at {replicas} replica(s) within {timeout_s}s "
                    f"(spec={spec} ready={ready} available={available} pods={pods})"
                )
            time.sleep(2)

    @contextmanager
    def kind_coredns_pinned(self, *, timeout_s: float = 120.0) -> Iterator[None]:
        """On kind, run CoreDNS as one replica for the scenario, then restore it.

        kind's CNI, kindnet, enforces NetworkPolicy by queueing each packet of
        a policy-selected pod to a userspace verdict between DNAT and conntrack
        confirm. glibc sends a lookup's A and AAAA queries together from one
        socket. With two CoreDNS replicas those two queries can be translated
        to different replicas and one answer is lost, so lookups from the
        hosted connector pod and the runner sandbox, both policy selected,
        stall or fail. The caller proxy then cannot reach the exchange and
        answers 503 ``authority_unavailable``, and the runner's dial to the
        proxy times out. One replica gives both queries the same translation.
        Clusters without kindnet enforce policy in the kernel and are left
        alone. The scenario never creates the cluster, so the original replica
        count is restored and verified on every exit, including a failure or
        an interrupt.
        """
        kindnet = subprocess.run(
            ["kubectl", "--context", self.context, "-n", "kube-system"]
            + ["get", "daemonset", "kindnet", "--ignore-not-found", "-o", "name"],
            capture_output=True,
            timeout=30,
            check=False,
        )
        if kindnet.returncode != 0:
            raise RuntimeError(
                f"could not read kube-system/daemonset kindnet on {self.context}: "
                + kindnet.stderr.decode(errors="replace").strip()
            )
        if not kindnet.stdout.strip():
            yield
            return
        original = self.coredns_status()[0]
        if original <= 1:
            yield
            return
        self.kind_cluster_name()
        try:
            self.scale_coredns(1, timeout_s=timeout_s)
            print(
                f"Scaled kind CoreDNS from {original} to one replica so policy-selected "
                "pods resolve reliably",
                flush=True,
            )
            yield
        finally:
            self.scale_coredns(original, timeout_s=timeout_s)
            print(f"Restored kind CoreDNS to {original} replicas", flush=True)

    def wait_platform(self) -> None:
        self.kube("rollout", "status", f"deployment/{API_SERVICE}", "--timeout=240s", timeout=250)
        self.kube(
            "rollout", "status", f"deployment/{WORKER_DEPLOYMENT}", "--timeout=240s", timeout=250
        )

    @contextmanager
    def port_forward(self, service: str, remote_port: int, *, kind: str = "svc") -> Iterator[int]:
        local_port = _free_port()
        proc = subprocess.Popen(
            [
                "kubectl",
                "--context",
                self.context,
                "--namespace",
                NAMESPACE,
                "port-forward",
                f"{kind}/{service}",
                f"{local_port}:{remote_port}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            deadline = time.monotonic() + 30.0
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    err = (proc.stderr.read() if proc.stderr else b"").decode(errors="replace")
                    raise RuntimeError(f"port-forward {kind}/{service} exited early: {err}")
                try:
                    with socket.create_connection(("127.0.0.1", local_port), timeout=0.5):
                        break
                except OSError:
                    time.sleep(0.1)
            else:
                raise RuntimeError(f"timed out waiting for port-forward {kind}/{service}")
            yield local_port
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    def release_credentials(self) -> tuple[str, str]:
        secret = json.loads(self.kube("get", "secret", CHART_SECRET, "-o", "json", private=True))
        api_key = base64.b64decode(secret["data"]["apiKey"]).decode("utf-8").strip()
        valkey_password = base64.b64decode(secret["data"]["valkeyPassword"]).decode("utf-8").strip()
        return api_key, valkey_password

    def api_json(
        self,
        port: int,
        api_key: str,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        raw_body: bytes | None = None,
        content_type: str = "application/json",
    ) -> Any:
        url = f"http://127.0.0.1:{port}{path}"
        headers = {"X-API-Key": api_key}
        data: bytes | None = None
        if raw_body is not None:
            data = raw_body
            headers["Content-Type"] = content_type
        elif payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                raw = resp.read()
                return json.loads(raw.decode("utf-8")) if raw else None
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")
            raise RuntimeError(f"API {method} {path} returned {exc.code}: {detail}") from exc

    def wait_connector_ready(self, deployment_name: str, *, timeout_s: int = 180) -> dict[str, Any]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            proc = subprocess.run(
                [
                    "kubectl",
                    "--context",
                    self.context,
                    "--namespace",
                    NAMESPACE,
                    "get",
                    "deployment",
                    deployment_name,
                    "-o",
                    "json",
                ],
                capture_output=True,
                timeout=30,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                break
            time.sleep(2)
        else:
            worker_logs = self.kube("logs", f"deployment/{WORKER_DEPLOYMENT}", "--tail=80")
            raise RuntimeError(
                f"connector deployment/{deployment_name} not reconciled within {timeout_s}s\n"
                + worker_logs.decode(errors="replace")
            )
        self.kube(
            "rollout",
            "status",
            f"deployment/{deployment_name}",
            f"--timeout={timeout_s}s",
            timeout=timeout_s + 15,
        )
        deployment: dict[str, Any] = json.loads(
            self.kube("get", "deployment", deployment_name, "-o", "json")
        )
        return deployment

    def server_logs(self, deployment_name: str) -> str:
        return self.kube("logs", f"deployment/{deployment_name}", "-c", "server").decode(
            errors="replace"
        )

    def count_handler_executions(self, logs: str) -> int:
        return sum(1 for line in logs.splitlines() if line.startswith("handler_executed "))

    def setup_agent(
        self,
        port: int,
        api_key: str,
        *,
        agent_name: str,
        channel: str,
        bundle_bytes: bytes,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        agent = self.api_json(
            port,
            api_key,
            "POST",
            "/agents",
            {"name": agent_name, "channel": {"kind": "slack", "address": channel}},
        )
        agent_id = agent["id"]
        version = self.api_json(
            port,
            api_key,
            "POST",
            f"/agents/{agent_id}/versions",
            {"version_label": "0.1.0", "created_by": "connector-workload-e2e"},
        )
        version_id = version["id"]
        multipart_body, multipart_ct = _multipart_bundle(bundle_bytes)
        self.api_json(
            port,
            api_key,
            "PUT",
            f"/agents/{agent_id}/versions/{version_id}/bundle",
            raw_body=multipart_body,
            content_type=multipart_ct,
        )
        reg = self.api_json(
            port,
            api_key,
            "PUT",
            f"/agents/{agent_id}/connectors/{CONNECTOR_NAME}",
            {"proof_required": True},
        )
        self.api_json(
            port,
            api_key,
            "POST",
            "/deployments",
            {"agent_id": agent_id, "version_id": version_id, "environment": "prod"},
        )
        return agent, reg

    def cluster_message(
        self, agent: str, channel: str, text: str, *, api_key: str, valkey_password: str
    ) -> dict[str, Any]:
        env = dict(os.environ)
        env["CURIE_API_KEY"] = api_key
        env["CURIE_VALKEY_PASSWORD"] = valkey_password
        with TemporaryDirectory(prefix="curie-msg-cfg-") as cfg_dir:
            env["XDG_CONFIG_HOME"] = cfg_dir
            proc = subprocess.run(
                [
                    self.curie_bin,
                    "cluster",
                    "message",
                    "--context",
                    self.context,
                    "--namespace",
                    NAMESPACE,
                    "--release",
                    NAME,
                    "--agent",
                    agent,
                    "--channel",
                    channel,
                    "--timeout-secs",
                    "180",
                    "--json",
                    text,
                ],
                capture_output=True,
                timeout=240,
                env=env,
                check=False,
            )
        if proc.returncode != 0:
            raise RuntimeError(
                f"curie cluster message exited {proc.returncode}\n"
                f"stdout: {proc.stdout.decode(errors='replace')}\n"
                f"stderr: {proc.stderr.decode(errors='replace')}"
            )
        result: dict[str, Any] = json.loads(proc.stdout.decode("utf-8"))
        return result

    def mint_probe_tokens(
        self, *, tenant_id: str, alpha_audience: str, beta_audience: str, alpha_subject: str
    ) -> dict[str, str]:
        payload = json.dumps(
            {
                "tenant_id": tenant_id,
                "alpha_audience": alpha_audience,
                "beta_audience": beta_audience,
                "alpha_subject": alpha_subject,
            }
        ).encode("utf-8")
        out = self.kube(
            "exec",
            "-i",
            f"deployment/{API_SERVICE}",
            "--",
            "python3",
            "-c",
            MINT_PROBES,
            data=payload,
            private=True,
        )
        probes: dict[str, str] = json.loads(out.decode("utf-8"))
        return probes

    def mint_cct(self, agent: str) -> str:
        out = self.kube(
            "exec",
            "-i",
            f"deployment/{WORKER_DEPLOYMENT}",
            "--",
            "python3",
            "-c",
            MINT_CCT,
            data=json.dumps({"agent": agent}).encode("utf-8"),
            private=True,
        )
        return str(json.loads(out.decode("utf-8"))["cct"])

    def mint_ccu(self, agent: str) -> str:
        out = self.kube(
            "exec",
            "-i",
            f"deployment/{WORKER_DEPLOYMENT}",
            "--",
            "python3",
            "-c",
            MINT_CCU,
            data=json.dumps({"agent": agent, "connector": CONNECTOR_NAME}).encode("utf-8"),
            private=True,
        )
        return str(json.loads(out.decode("utf-8"))["ccu"])

    def mint_upload_probes(
        self, *, tenant_id: str, audience: str, other_audience: str, subject: str, body: bytes
    ) -> dict[str, str]:
        out = self.kube(
            "exec",
            "-i",
            f"deployment/{API_SERVICE}",
            "--",
            "python3",
            "-c",
            MINT_UPLOAD_PROBES,
            data=json.dumps(
                {
                    "tenant_id": tenant_id,
                    "audience": audience,
                    "other_audience": other_audience,
                    "subject": subject,
                    "body_sha256": hashlib.sha256(body).hexdigest(),
                }
            ).encode("utf-8"),
            private=True,
        )
        probes: dict[str, str] = json.loads(out.decode("utf-8"))
        return probes

    def static_logs(self) -> str:
        return self.kube("logs", f"pod/{STATIC_HOST}").decode(errors="replace")

    def count_uploads(self) -> int:
        return sum(
            1 for line in self.static_logs().splitlines() if line.startswith("upload_executed ")
        )

    def wait_pod_ready(self, name: str, *, timeout_s: int = 180) -> None:
        try:
            self.kube(
                "wait",
                "--for=condition=Ready",
                f"pod/{name}",
                f"--timeout={timeout_s}s",
                timeout=timeout_s + 15,
            )
        except RuntimeError:
            logs = subprocess.run(
                ["kubectl", "--context", self.context, "-n", NAMESPACE, "logs", f"pod/{name}"],
                capture_output=True,
                timeout=30,
                check=False,
            )
            raise RuntimeError(
                f"pod/{name} not ready\n{logs.stdout.decode(errors='replace')[-3000:]}"
                f"{logs.stderr.decode(errors='replace')[-1000:]}"
            ) from None

    def deploy_static_host(
        self, hosted: dict[str, Any], *, fixture_image: str, valkey_image: str, verify_key: str
    ) -> None:
        """Serve the first agent's connector from a static host with proof-required uploads.

        The proof settings, CA ConfigMap and reconciled proxy identity Secret are
        read from the hosted Deployment, so the exchange authenticates this host
        as the same registration. The host starts as root and must run the
        implementation as a separate user that cannot read that identity.
        """
        pod_spec = hosted["spec"]["template"]["spec"]
        containers = {c["name"]: c for c in pod_spec["containers"]}
        proxy, receiver = containers["caller-proxy"], containers["server"]
        volumes = {v["name"]: v for v in pod_spec["volumes"]}
        ca_mount = _mount_as(proxy, "connector-proof-ca", "proof-ca")
        identity_mount = _mount_as(proxy, "connector-proxy-identity", "identity")
        ca_file = _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_CA_FILE")
        identity_file = _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_IDENTITY_FILE")
        password = uuid4().hex
        serve = {
            "version": 1,
            "connector": CONNECTOR_NAME,
            "listener": {"host": "0.0.0.0", "port": 8080, "insecure_http": True},
            "implementation": {
                "command": ["python3", "/app/connector_workload_fixture.py"],
                "port": 8000,
            },
            "public_keys": [verify_key],
            "admits": [ALPHA_AGENT],
            "gated_tools": [],
            "grant_store": {
                "host": STATIC_VALKEY,
                "port": 6379,
                "username": STATIC_GRANT_USER,
                "ca_file": "/config/valkey/ca.pem",
            },
            "upload": {
                "listener": {"host": "0.0.0.0", "port": 8081, "insecure_http": True},
                "upstream_port": 8000,
                "path": UPLOAD_PATH,
                "max_body_bytes": 65536,
                "proof_required": True,
            },
            "proof_required": True,
            "proof": {
                "issuer": _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_ISSUER"),
                "audience": _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_AUDIENCE"),
                "jwks_origin": _env_value(receiver, "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"),
                "exchange_url": _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_EXCHANGE_URL"),
                "ca_file": ca_file,
                "proxy_identity_file": identity_file,
            },
        }
        with TemporaryDirectory(prefix="static-valkey-") as tmp:
            directory = Path(tmp)
            _generate_valkey_tls(directory)
            files = {
                "serve.json": json.dumps(serve),
                "ca.pem": (directory / "ca.pem").read_text(),
                "cert.pem": (directory / "cert.pem").read_text(),
                "key.pem": (directory / "key.pem").read_text(),
                "users.acl": (
                    "user default off\n"
                    f"user {STATIC_GRANT_USER} on >{password} "
                    f"~connector-grant:{CONNECTOR_NAME}:* +set\n"
                ),
                "valkey.conf": (
                    "port 0\ntls-port 6379\n"
                    "tls-cert-file /config/valkey/cert.pem\n"
                    "tls-key-file /config/valkey/key.pem\n"
                    "tls-ca-cert-file /config/valkey/ca.pem\ntls-auth-clients no\n"
                    'aclfile /config/valkey/users.acl\nsave ""\nappendonly no\n'
                ),
            }
        secret = {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {"name": STATIC_SECRET},
            "stringData": {**files, "password": password},
        }
        labels = {"app.kubernetes.io/name": STATIC_VALKEY}
        valkey_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": STATIC_VALKEY, "labels": labels},
            "spec": {
                "containers": [
                    {
                        "name": "valkey",
                        "image": valkey_image,
                        "imagePullPolicy": "IfNotPresent",
                        "args": ["valkey-server", "/config/valkey/valkey.conf"],
                        "volumeMounts": [
                            {"name": "config", "mountPath": "/config/valkey", "readOnly": True}
                        ],
                    }
                ],
                "volumes": [{"name": "config", "secret": {"secretName": STATIC_SECRET}}],
            },
        }
        valkey_service = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": STATIC_VALKEY},
            "spec": {"selector": labels, "ports": [{"port": 6379, "targetPort": 6379}]},
        }
        host_labels = {"app.kubernetes.io/name": STATIC_HOST}
        host_pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": STATIC_HOST, "labels": host_labels},
            "spec": {
                "terminationGracePeriodSeconds": 30,
                "containers": [
                    {
                        "name": "host",
                        "image": fixture_image,
                        "imagePullPolicy": "Never",
                        "command": ["python3", "-m", "curie_connector_proxy.hosting"],
                        # The host opens its listeners only after the
                        # implementation is up, so Ready means both run.
                        "readinessProbe": {
                            "tcpSocket": {"port": 8081},
                            "periodSeconds": 2,
                            "failureThreshold": 90,
                        },
                        # Static hosting with proof starts as root only to run the
                        # implementation and the proxy as two separate users.
                        "securityContext": {
                            "runAsUser": 0,
                            "runAsGroup": 0,
                            "runAsNonRoot": False,
                            "allowPrivilegeEscalation": False,
                            "capabilities": {"drop": ["ALL"], "add": ["SETUID", "SETGID"]},
                        },
                        "env": [
                            {
                                "name": "CURIE_CONNECTOR_SERVE_CONFIG",
                                "value": "/config/serve/serve.json",
                            },
                            {
                                "name": "CURIE_CONNECTOR_GRANT_STORE_PASSWORD",
                                "valueFrom": {
                                    "secretKeyRef": {"name": STATIC_SECRET, "key": "password"}
                                },
                            },
                            {"name": "PORT", "value": "8000"},
                            {"name": "FIXTURE_BIND_HOST", "value": "127.0.0.1"},
                            {"name": "FIXTURE_IDENTITY_PROBE_PATH", "value": identity_file},
                        ],
                        "volumeMounts": [
                            {"name": "serve", "mountPath": "/config/serve", "readOnly": True},
                            {"name": "valkey", "mountPath": "/config/valkey", "readOnly": True},
                            ca_mount,
                            identity_mount,
                        ],
                    }
                ],
                "volumes": [
                    {
                        "name": "serve",
                        "secret": {
                            "secretName": STATIC_SECRET,
                            "items": [{"key": "serve.json", "path": "serve.json"}],
                        },
                    },
                    {
                        "name": "valkey",
                        "secret": {
                            "secretName": STATIC_SECRET,
                            "items": [{"key": "ca.pem", "path": "ca.pem"}],
                            "defaultMode": 0o444,
                        },
                    },
                    {"name": "proof-ca", "configMap": volumes["connector-proof-ca"]["configMap"]},
                    {
                        "name": "identity",
                        "secret": {
                            "secretName": volumes["connector-proxy-identity"]["secret"][
                                "secretName"
                            ],
                            "defaultMode": 0o400,
                        },
                    },
                ],
            },
        }
        host_service = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": STATIC_HOST},
            "spec": {
                "selector": host_labels,
                "ports": [
                    {"name": "mcp", "port": 8080, "targetPort": 8080},
                    {"name": "upload", "port": 8081, "targetPort": 8081},
                ],
            },
        }
        for manifest in (secret, valkey_pod, valkey_service):
            self.kube("apply", "-f", "-", data=json.dumps(manifest).encode("utf-8"), private=True)
        self.wait_pod_ready(STATIC_VALKEY)
        for manifest in (host_pod, host_service):
            self.kube("apply", "-f", "-", data=json.dumps(manifest).encode("utf-8"))
        self.wait_pod_ready(STATIC_HOST)

    def static_process_ids(self) -> list[dict[str, Any]]:
        out = self.kube("exec", f"pod/{STATIC_HOST}", "--", "python3", "-c", PROCESS_IDS)
        rows: list[dict[str, Any]] = json.loads(out.decode("utf-8"))
        return rows

    def upload_rows(
        self,
        *,
        tenant_id: str,
        alpha_audience: str,
        beta_audience: str,
        alpha_subject: str,
    ) -> None:
        """Run 2b: proof-required uploads through the static host."""
        with row("static host keeps the proxy identity unreadable by the implementation"):
            logs = self.static_logs()
            assert "identity_probe result=denied" in logs, logs[-2000:]
            processes = self.static_process_ids()
            implementation = [p for p in processes if "connector_workload_fixture" in p["cmdline"]]
            proxy = [p for p in processes if "curie_connector_proxy.hosting" in p["cmdline"]]
            assert [p["uids"] for p in implementation] == [[IMPLEMENTATION_UID] * 4], processes
            assert [p["uids"] for p in proxy] == [
                [IMPLEMENTATION_UID, PROXY_UID, PROXY_UID, PROXY_UID]
            ], processes

        body = (
            b"--acme\r\nContent-Disposition: form-data; name=file\r\n\r\nid,amount\r\n--acme--\r\n"
        )
        digest = hashlib.sha256(body).hexdigest()
        ccu = self.mint_ccu(ALPHA_AGENT)
        with row("proxied upload verified at the receiver (agent, audience, body digest)"):
            with self.port_forward(STATIC_HOST, 8081) as port:
                status, payload = _http_post_upload(port, body, {"X-Curie-Caller": ccu})
            assert status == 200, (status, payload)
            result = str(payload["result"])
            for needle in (
                "verified count=1",
                f"sub={alpha_subject}",
                f"tenant_id={tenant_id}",
                f"aud={alpha_audience}",
                "scope=upload",
                f"body_sha256={digest}",
            ):
                assert needle in result, result
            assert self.count_uploads() == 1

        probes = self.mint_upload_probes(
            tenant_id=tenant_id,
            audience=alpha_audience,
            other_audience=beta_audience,
            subject=alpha_subject,
            body=body,
        )
        changed = body.replace(b"id,amount", b"id,AMOUNT")
        cases = (
            ("direct upload with no workload token refused", body, {}, "missing"),
            (
                "direct upload with an expired workload token refused",
                body,
                {"X-Curie-Workload": probes["expired"]},
                "expired",
            ),
            (
                "direct upload with a wrong-audience workload token refused",
                body,
                {"X-Curie-Workload": probes["wrong_audience"]},
                "wrong_audience",
            ),
            (
                "direct upload with changed bytes refused",
                changed,
                {"X-Curie-Workload": probes["valid"]},
                "digest_mismatch",
            ),
        )
        with self.port_forward(STATIC_HOST, 8000, kind="pod") as direct:
            for name, sent, headers, code in cases:
                with row(name):
                    status, payload = _http_post_upload(direct, sent, headers)
                    assert (status, payload) == (403, {"error": code}), (status, payload)
                    assert re.search(
                        rf"connector_proof_refused\b.*code={code}\b.*expected_profile=workload",
                        self.static_logs(),
                    )
                    assert self.count_uploads() == 1, "a refused upload reached the handler"
            with row("direct upload with the genuine token and its own bytes accepted"):
                status, payload = _http_post_upload(
                    direct, body, {"X-Curie-Workload": probes["valid"]}
                )
                assert status == 200, (status, payload)
                assert self.count_uploads() == 2

    def execute(
        self,
        values: Path,
        *,
        fixture_image: str,
        valkey_image: str,
        verify_key: str,
        skip_upgrade: bool,
    ) -> None:
        for name in PRIORITY_CLASSES:
            assert not self.cluster(
                "get", "priorityclass", name, "--ignore-not-found", "-o", "name"
            )
        owner = uuid4().hex
        namespace = {
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": NAMESPACE, "annotations": {"curietech.ai/test-run": owner}},
        }
        try:
            self.cluster("create", "-f", "-", data=json.dumps(namespace).encode("utf-8"))
            self.helm("install", NAME, str(CHART), "-f", str(values), timeout=720)
            self.wait_platform()
            api_key, valkey_password = self.release_credentials()
            bundle_bytes = _build_bundle_tar_gz(fixture_image)

            with self.port_forward(API_SERVICE, 8000) as api_port:
                alpha_agent, alpha_reg = self.setup_agent(
                    api_port,
                    api_key,
                    agent_name=ALPHA_AGENT,
                    channel=ALPHA_CHANNEL,
                    bundle_bytes=bundle_bytes,
                )
                beta_agent, beta_reg = self.setup_agent(
                    api_port,
                    api_key,
                    agent_name=BETA_AGENT,
                    channel=BETA_CHANNEL,
                    bundle_bytes=bundle_bytes,
                )

            assert alpha_reg["proof_required"] is True
            assert beta_reg["proof_required"] is True
            assert str(UUID(alpha_reg["id"])) == alpha_reg["id"]
            assert str(UUID(beta_reg["id"])) == beta_reg["id"]
            assert alpha_reg["id"] != beta_reg["id"], "shared name/image must get distinct UUIDs"
            assert alpha_reg["audience"] != beta_reg["audience"]
            tenant_id = alpha_reg["tenant_id"]
            assert alpha_reg["audience"] == f"urn:curie:connector:{tenant_id}:{alpha_reg['id']}"
            assert beta_reg["audience"] == f"urn:curie:connector:{tenant_id}:{beta_reg['id']}"
            alpha_subject = f"urn:curie:agent:{tenant_id}:{alpha_agent['id']}"
            print(
                f"Allocated distinct immutable connector UUIDs for {ALPHA_AGENT} and {BETA_AGENT}",
                flush=True,
            )

            alpha_dep_name = f"{NAME}-{ALPHA_AGENT}-mcp-{CONNECTOR_NAME}"
            beta_dep_name = f"{NAME}-{BETA_AGENT}-mcp-{CONNECTOR_NAME}"
            alpha_dep = self.wait_connector_ready(alpha_dep_name)
            self.wait_connector_ready(beta_dep_name)

            # Assert container secret isolation: proxy identity mounts ONLY in caller-proxy.
            containers = {
                c["name"]: c for c in alpha_dep["spec"]["template"]["spec"]["containers"]
            }
            server_mounts = {m["name"] for m in containers["server"].get("volumeMounts", [])}
            proxy_mounts = {m["name"] for m in containers["caller-proxy"].get("volumeMounts", [])}
            assert "connector-proof-ca" in server_mounts
            assert "connector-proxy-identity" not in server_mounts
            assert {"connector-proof-ca", "connector-proxy-identity"} <= proxy_mounts
            print(
                "Reconciled both connector Deployments with proxy-only identity mount", flush=True
            )

            # Row 1: curie cluster message drives real agent MCP call verified via Verifier.
            directive = f"[fake:connector-tool {CONNECTOR_NAME} {TOOL_NAME} {{}}]"
            reply = self.cluster_message(
                ALPHA_AGENT,
                ALPHA_CHANNEL,
                directive,
                api_key=api_key,
                valkey_password=valkey_password,
            )
            reply_text = str(reply.get("reply") or "")
            expected_tokens = (
                f"connector-tool {CONNECTOR_NAME}/{TOOL_NAME}: ok verified count=1",
                f"sub={alpha_subject}",
                f"tenant_id={tenant_id}",
                f"aud={alpha_reg['audience']}",
                "scope=mcp",
            )
            for needle in expected_tokens:
                if needle not in reply_text:
                    proxy_logs = self.kube(
                        "logs", f"deployment/{alpha_dep_name}", "-c", "caller-proxy", "--tail=60"
                    ).decode(errors="replace")
                    srv_logs = self.server_logs(alpha_dep_name)
                    raise AssertionError(
                        f"missing {needle!r} in reply: {reply_text!r}\n"
                        f"--- caller-proxy logs ---\n{proxy_logs}\n"
                        f"--- server logs ---\n{srv_logs}"
                    )
            logs = self.server_logs(alpha_dep_name)
            assert self.count_handler_executions(logs) == 1, logs
            print(
                "curie cluster message verified workload proof (subject, tenant, audience)",
                flush=True,
            )

            # Mint live expired + wrong-audience tokens while API is up.
            probes = self.mint_probe_tokens(
                tenant_id=tenant_id,
                alpha_audience=alpha_reg["audience"],
                beta_audience=beta_reg["audience"],
                alpha_subject=alpha_subject,
            )
            alpha_cct = self.mint_cct(ALPHA_AGENT)

            # Rows 2-4: direct requests (no token, expired token, wrong audience) refused 403.
            direct_svc = f"{alpha_dep_name}-direct"
            with self.port_forward(direct_svc, 8000) as direct_port:
                base_headers = {"Content-Type": "application/json"}
                status_missing, body_missing = _http_post_raw(
                    direct_port, "/mcp", _mcp_tool_call_body(2), base_headers
                )
                assert status_missing == 403 and body_missing == {"error": "missing"}, (
                    status_missing,
                    body_missing,
                )

                status_expired, body_expired = _http_post_raw(
                    direct_port,
                    "/mcp",
                    _mcp_tool_call_body(3),
                    {**base_headers, "X-Curie-Workload": probes["expired"]},
                )
                assert status_expired == 403 and body_expired == {"error": "expired"}, (
                    status_expired,
                    body_expired,
                )

                status_wrong_aud, body_wrong_aud = _http_post_raw(
                    direct_port,
                    "/mcp",
                    _mcp_tool_call_body(4),
                    {**base_headers, "X-Curie-Workload": probes["wrong_audience"]},
                )
                assert status_wrong_aud == 403 and body_wrong_aud == {"error": "wrong_audience"}, (
                    status_wrong_aud,
                    body_wrong_aud,
                )

            logs = self.server_logs(alpha_dep_name)
            assert self.count_handler_executions(logs) == 1, logs
            for code in ("missing", "expired", "wrong_audience"):
                assert re.search(rf"connector_proof_refused\b.*code={code}\b", logs), (
                    f"missing connector_proof_refused code={code} in server logs:\n{logs}"
                )
            print(
                "Direct missing (403), expired (403), and wrong-audience (403) refused and logged",
                flush=True,
            )

            # Run 2b rows: proof-required uploads through a static connector host.
            with row("static host starts with proof-required uploads"):
                self.deploy_static_host(
                    alpha_dep,
                    fixture_image=fixture_image,
                    valkey_image=valkey_image,
                    verify_key=verify_key,
                )
            self.upload_rows(
                tenant_id=tenant_id,
                alpha_audience=alpha_reg["audience"],
                beta_audience=beta_reg["audience"],
                alpha_subject=alpha_subject,
            )
            upload_ccu = self.mint_ccu(ALPHA_AGENT)

            expected_count = 1
            if not skip_upgrade:
                self.helm("upgrade", NAME, str(CHART), "-f", str(values), timeout=720)
                self.wait_platform()
                with self.port_forward(API_SERVICE, 8000) as api_port:
                    regs = self.api_json(
                        api_port, api_key, "GET", f"/agents/{alpha_agent['id']}/connectors"
                    )
                by_name = {r["connector"]: r for r in regs}
                assert by_name[CONNECTOR_NAME]["id"] == alpha_reg["id"]
                assert by_name[CONNECTOR_NAME]["audience"] == alpha_reg["audience"]
                reply2 = self.cluster_message(
                    ALPHA_AGENT,
                    ALPHA_CHANNEL,
                    directive,
                    api_key=api_key,
                    valkey_password=valkey_password,
                )
                expected_count = 2
                assert f"ok verified count={expected_count}" in str(reply2.get("reply") or ""), (
                    reply2
                )
                print("Helm upgrade preserved immutable connector UUID and MCP path", flush=True)

            # Row 5: signer unavailable -> proxy refuses 503 authority_unavailable; 0 handler hits.
            self.kube("scale", f"deployment/{API_SERVICE}", "--replicas=0")
            self.kube(
                "wait",
                "--for=delete",
                "pod",
                "-l",
                "app.kubernetes.io/component=api",
                "--timeout=120s",
                timeout=130,
            )
            try:
                with self.port_forward(alpha_dep_name, 8000) as proxy_port:
                    status_unavail, body_unavail = _http_post_raw(
                        proxy_port,
                        "/mcp",
                        _mcp_tool_call_body(5),
                        {
                            "Content-Type": "application/json",
                            "X-Curie-Caller": alpha_cct,
                            "Authorization": "Bearer acme-provider-probe",
                        },
                    )
                assert status_unavail == 503, (status_unavail, body_unavail)
                assert (
                    body_unavail.get("error", {}).get("data", {}).get("curie_proof")
                    == "authority_unavailable"
                ), body_unavail
                logs_during_outage = self.server_logs(alpha_dep_name)
                assert self.count_handler_executions(logs_during_outage) == expected_count, (
                    logs_during_outage
                )
                print(
                    "Signer unavailable refused by proxy (503 authority_unavailable); "
                    "zero protected requests reached handler",
                    flush=True,
                )
                with row("signer down: proxied upload refused and nothing reaches the handler"):
                    uploads_before = self.count_uploads()
                    with self.port_forward(STATIC_HOST, 8081) as upload_port:
                        status_up, body_up = _http_post_upload(
                            upload_port, b"signer-down-upload", {"X-Curie-Caller": upload_ccu}
                        )
                    assert status_up == 503, (status_up, body_up)
                    assert (
                        body_up.get("error", {}).get("data", {}).get("curie_proof")
                        == "authority_unavailable"
                    ), body_up
                    assert self.count_uploads() == uploads_before
            finally:
                self.kube("scale", f"deployment/{API_SERVICE}", "--replicas=1")
                self.kube(
                    "rollout",
                    "status",
                    f"deployment/{API_SERVICE}",
                    "--timeout=240s",
                    timeout=250,
                )

            # Row 6: recovery + provider Authorization header preserved alongside X-Curie-Workload.
            with self.port_forward(alpha_dep_name, 8000) as proxy_port:
                status_ok, body_ok = _http_post_raw(
                    proxy_port,
                    "/mcp",
                    _mcp_tool_call_body(6),
                    {
                        "Content-Type": "application/json",
                        "X-Curie-Caller": alpha_cct,
                        "Authorization": "Bearer acme-provider-probe",
                    },
                )
            assert status_ok == 200, (status_ok, body_ok)
            result_text = body_ok["result"]["content"][0]["text"]
            assert f"verified count={expected_count + 1}" in result_text, result_text
            assert "auth=present" in result_text, result_text
            assert f"aud={alpha_reg['audience']}" in result_text, result_text
            print(
                "Signer recovery verified workload proof and preserved provider Authorization",
                flush=True,
            )
        finally:
            ns_raw = self.cluster("get", "namespace", NAMESPACE, "--ignore-not-found", "-o", "json")
            if ns_raw:
                annotations = json.loads(ns_raw)["metadata"].get("annotations", {})
                if annotations.get("curietech.ai/test-run") == owner:
                    self.cleanup()

    def cleanup(self) -> None:
        admission_names = (
            f"{FULLNAME}-runner-resources",
            f"{FULLNAME}-runner-claim-cleanup",
            f"{FULLNAME}-worker-secrets",
        )
        try:
            uninstall = self.helm("list", "--all", "--filter", f"^{NAME}$", "--short")
            if uninstall.strip():
                self.helm("uninstall", NAME, "--no-hooks", timeout=120)
        finally:
            try:
                self.cluster(
                    "delete",
                    "namespace",
                    NAMESPACE,
                    "--ignore-not-found",
                    "--timeout=180s",
                    timeout=190,
                )
            finally:
                self.cluster("delete", "priorityclass", *PRIORITY_CLASSES, "--ignore-not-found")
                self.cluster(
                    "delete",
                    "validatingadmissionpolicybinding",
                    *admission_names,
                    "--ignore-not-found",
                )
                self.cluster(
                    "delete",
                    "validatingadmissionpolicy",
                    *admission_names,
                    "--ignore-not-found",
                )
        assert not self.cluster("get", "namespace", NAMESPACE, "--ignore-not-found", "-o", "name")
        assert not self.cluster(
            "get", "priorityclass", *PRIORITY_CLASSES, "--ignore-not-found", "-o", "name"
        )
        assert not self.cluster(
            "get", "validatingadmissionpolicy", *admission_names, "--ignore-not-found", "-o", "name"
        )
        print(
            "Teardown verified for namespace, priority classes, and admission policies", flush=True
        )


def _stop(_signal: int, _frame: Any) -> None:
    raise SystemExit("connector workload scenario interrupted")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="Explicit disposable Kubernetes context")
    parser.add_argument("--api-image", default="curie-api:connector-proof-workload")
    parser.add_argument("--worker-image", default="curie-worker:connector-proof-workload")
    parser.add_argument("--runner-image", default="ghcr.io/curie-eng/curie-runner:0.17.5")
    parser.add_argument("--fixture-image", default="curie-connector-workload-fixture:e2e")
    parser.add_argument("--valkey-image", default="valkey/valkey:8.1.10-alpine")
    parser.add_argument("--curie-bin", default="curie")
    parser.add_argument("--skip-upgrade", action="store_true")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, _stop)
    scenario = Scenario(args.context, curie_bin=args.curie_bin)
    with scenario.kind_coredns_pinned():
        deploy_controller = not scenario.has_sandbox_controller()
        signing_key, verify_key = _generate_caller_keypair()
        with TemporaryDirectory(prefix="connector-workload-") as tmp:
            values = Path(tmp) / "values.json"
            values.write_text(
                json.dumps(
                    _settings(
                        api_image=args.api_image,
                        worker_image=args.worker_image,
                        runner_image=args.runner_image,
                        signing_key=signing_key,
                        verify_key=verify_key,
                        deploy_controller=deploy_controller,
                    )
                ),
                encoding="utf-8",
            )
            scenario.execute(
                values,
                fixture_image=args.fixture_image,
                valkey_image=args.valkey_image,
                verify_key=verify_key,
                skip_upgrade=args.skip_upgrade,
            )


if __name__ == "__main__":
    main()
