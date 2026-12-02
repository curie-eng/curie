#!/usr/bin/env bash
# ADR 0297 Run 2a chart assertions: API internal TLS Secret + public-only CA
# ConfigMap, per-installation proxy identity seed Secret, connectorProofRequired,
# BYO overrides, --reuse-values compatibility, and strict Python TLS handshake.
set -euo pipefail
CHART="$(cd "$(dirname "$0")/.." && pwd)"
python3 - "$CHART" <<'PY'
import base64
import pathlib
import socket
import ssl
import subprocess
import sys
import tempfile
import threading

import yaml

chart = pathlib.Path(sys.argv[1])


def render(*args, ok=True):
    result = subprocess.run(
        ["helm", "template", "acme", str(chart), "-f", str(chart / "values-dev.yaml"),
         "--namespace", "acme-ns", *args],
        text=True,
        capture_output=True,
    )
    if ok:
        assert result.returncode == 0, result.stderr
    return result


def docs(result):
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def find(documents, kind, name):
    matches = [d for d in documents if d.get("kind") == kind and d["metadata"]["name"] == name]
    assert len(matches) == 1, f"expected one {kind}/{name}, found {len(matches)}"
    return matches[0]


# 1. Default render emits TLS Secret, public-only CA ConfigMap,
#    API Service https port 8443, and API env/mounts (no shared proxy seed Secret).
default_docs = docs(render())
tls_secret = find(default_docs, "Secret", "acme-curie-api-connector-proof-tls")
ca_cm = find(default_docs, "ConfigMap", "acme-curie-connector-proof-ca")
api_svc = find(default_docs, "Service", "acme-curie-api")
api_dep = find(default_docs, "Deployment", "acme-curie-api")

assert tls_secret["type"] == "kubernetes.io/tls"
assert set(tls_secret["data"]) == {"ca.crt", "tls.crt", "tls.key"}
# Public-only ConfigMap must hold ONLY ca.crt and never tls.key.
assert set(ca_cm["data"]) == {"ca.crt"}
assert "PRIVATE KEY" not in ca_cm["data"]["ca.crt"]
assert ca_cm["data"]["ca.crt"].strip() == base64.b64decode(tls_secret["data"]["ca.crt"]).decode().strip()

# No shared proxy identity seed Secret is rendered or mounted on the API.
assert all(d["metadata"]["name"] != "acme-curie-connector-proxy-identity" for d in default_docs)

# Single API Service exposes both http (8000) and https (8443).
api_services = [
    d for d in default_docs
    if d.get("kind") == "Service"
    and d["metadata"].get("labels", {}).get("app.kubernetes.io/component") == "api"
]
assert len(api_services) == 1
svc_ports = {p["name"]: p["port"] for p in api_svc["spec"]["ports"]}
assert svc_ports["https"] == 8443

api_pod = api_dep["spec"]["template"]["spec"]
api_ctr = next(c for c in api_pod["containers"] if c["name"] == "api")
env = {e["name"]: e.get("value") for e in api_ctr["env"]}
assert env["CURIE_API_TLS_PORT"] == "8443"
assert env["CURIE_API_TLS_CERT_FILE"] == "/var/run/curie/api-tls/tls.crt"
assert env["CURIE_API_TLS_KEY_FILE"] == "/var/run/curie/api-tls/tls.key"
assert env["CURIE_CONNECTOR_PROOF_JWKS_ORIGIN"] == "https://acme-curie-api.acme-ns.svc.cluster.local:8443"
assert env["CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME"] == "acme-curie-connector-proof-ca"
assert env["CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_KEY"] == "ca.crt"
assert "CURIE_CONNECTOR_PROXY_IDENTITY_SEED_FILE" not in env
assert env["CURIE_CONNECTOR_PROOF_REQUIRED"] == "false"

# Neither init containers nor worker/dispatcher mount the API TLS key.
for init in api_pod.get("initContainers", []):
    mounts = {m["name"] for m in init.get("volumeMounts", [])}
    assert "api-connector-proof-tls" not in mounts
for d in default_docs:
    if d.get("kind") == "Deployment" and d["metadata"]["name"] != "acme-curie-api":
        text = yaml.safe_dump(d)
        assert "acme-curie-api-connector-proof-tls" not in text

# 2. Live Python ssl.VERIFY_X509_STRICT handshake against the Helm-generated CA + leaf cert.
with tempfile.TemporaryDirectory() as tmp:
    ca_path = pathlib.Path(tmp) / "ca.crt"
    cert_path = pathlib.Path(tmp) / "tls.crt"
    key_path = pathlib.Path(tmp) / "tls.key"
    ca_path.write_text(ca_cm["data"]["ca.crt"], encoding="ascii")
    cert_path.write_bytes(base64.b64decode(tls_secret["data"]["tls.crt"]))
    key_path.write_bytes(base64.b64decode(tls_secret["data"]["tls.key"]))

    srv_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    srv_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    srv_ctx.load_cert_chain(str(cert_path), str(key_path))

    cli_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    cli_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    cli_ctx.verify_flags |= ssl.VERIFY_X509_STRICT
    cli_ctx.load_verify_locations(cafile=str(ca_path))

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    port = sock.getsockname()[1]
    err = []

    def serve():
        try:
            conn, _ = sock.accept()
            with srv_ctx.wrap_socket(conn, server_side=True) as tls_conn:
                tls_conn.recv(16)
                tls_conn.sendall(b"ok")
        except Exception as exc:  # noqa: BLE001
            err.append(exc)
        finally:
            sock.close()

    t = threading.Thread(target=serve)
    t.start()
    with socket.create_connection(("127.0.0.1", port)) as raw:
        with cli_ctx.wrap_socket(
            raw, server_hostname="acme-curie-api.acme-ns.svc.cluster.local"
        ) as tls_raw:
            tls_raw.sendall(b"hi")
            assert tls_raw.recv(16) == b"ok"
    t.join(timeout=5)
    assert not err, err

# 3. Cluster-wide connectorProofRequired=true renders CURIE_CONNECTOR_PROOF_REQUIRED="true".
req_docs = docs(render("--set", "connectorProofRequired=true"))
req_api = next(
    c for c in find(req_docs, "Deployment", "acme-curie-api")["spec"]["template"]["spec"]["containers"]
    if c["name"] == "api"
)
assert {e["name"]: e.get("value") for e in req_api["env"]}["CURIE_CONNECTOR_PROOF_REQUIRED"] == "true"

# 4. BYO TLS omits managed Secret/ConfigMap; misconfigurations fail closed.
byo_docs = docs(render(
    "--set-string", "api.connectorProofTls.existingSecret=byo-api-tls",
    "--set-string", "api.connectorProofTls.caConfigMapName=byo-proof-ca",
))
assert all(d["metadata"]["name"] != "acme-curie-api-connector-proof-tls" for d in byo_docs)
assert all(d["metadata"]["name"] != "acme-curie-connector-proof-ca" for d in byo_docs)

# Fail closed when existingSecret lacks caConfigMapName, or caConfigMapName lacks existingSecret.
bad1 = render("--set-string", "api.connectorProofTls.existingSecret=byo-api-tls", ok=False)
assert bad1.returncode != 0 and "caConfigMapName" in bad1.stderr
bad2 = render("--set-string", "api.connectorProofTls.caConfigMapName=byo-proof-ca", ok=False)
assert bad2.returncode != 0 and "existingSecret" in bad2.stderr

# 5. --reuse-values upgrades from pre-2a releases pass null cleanly.
reuse = render(
    "--set", "connectorProofRequired=null",
    "--set", "api.connectorProofTls=null",
)
assert reuse.returncode == 0

# 6. extraEnv cannot shadow chart-owned workload proof env vars.
for name in (
    "CURIE_API_TLS_PORT",
    "CURIE_API_TLS_CERT_FILE",
    "CURIE_API_TLS_KEY_FILE",
    "CURIE_CONNECTOR_PROOF_JWKS_ORIGIN",
    "CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_NAME",
    "CURIE_CONNECTOR_PROOF_CA_CONFIGMAP_KEY",
    "CURIE_CONNECTOR_PROOF_REQUIRED",
):
    shadow = render(
        "--set", f"api.extraEnv[0].name={name}",
        "--set-string", "api.extraEnv[0].value=shadow",
        ok=False,
    )
    assert shadow.returncode != 0 and name in shadow.stderr, shadow.stderr

# 7. worker-secrets admission policy admits -proxy-identity Opaque Secrets ONLY when connectorReconciler is enabled.
reconciler_docs = docs(
    render(
        "--kube-version", "1.31.0",
        "--set", "agentSandbox.deploy=true",
        "--set", "worker.connectorReconciler.enabled=true",
    )
)
reconciler_vap = find(reconciler_docs, "ValidatingAdmissionPolicy", "acme-curie-worker-secrets")
reconciler_expr = reconciler_vap["spec"]["validations"][0]["expression"]
assert "-proxy-identity" in reconciler_expr and "curie.dev/connector-owner" in reconciler_expr, reconciler_expr
# ADR 0297 hosted peer calls: the reconciler also writes -peer-credential Secrets.
assert "-peer-credential" in reconciler_expr, reconciler_expr
plain_sandbox_docs = docs(
    render(
        "--kube-version", "1.31.0",
        "--set", "agentSandbox.deploy=true",
    )
)
default_vap = find(plain_sandbox_docs, "ValidatingAdmissionPolicy", "acme-curie-worker-secrets")
default_expr = default_vap["spec"]["validations"][0]["expression"]
assert "-proxy-identity" not in default_expr and "-tokens" in default_expr, default_expr
assert "-peer-credential" not in default_expr, default_expr

# 8. CLI reconciler preflight contract: worker Deployment carries instance + component=worker labels
#    and exposes CURIE_CONNECTOR_RECONCILE_INTERVAL_S iff worker.connectorReconciler.enabled=true.
reconciler_worker = find(reconciler_docs, "Deployment", "acme-curie-worker")
assert reconciler_worker["metadata"]["labels"]["app.kubernetes.io/instance"] == "acme"
assert reconciler_worker["metadata"]["labels"]["app.kubernetes.io/component"] == "worker"
reconciler_worker_env = {
    e["name"]: e.get("value")
    for e in next(
        c for c in reconciler_worker["spec"]["template"]["spec"]["containers"] if c["name"] == "worker"
    )["env"]
}
assert reconciler_worker_env.get("CURIE_CONNECTOR_RECONCILE_INTERVAL_S"), reconciler_worker_env

default_worker = find(default_docs, "Deployment", "acme-curie-worker")
assert default_worker["metadata"]["labels"]["app.kubernetes.io/instance"] == "acme"
assert default_worker["metadata"]["labels"]["app.kubernetes.io/component"] == "worker"
default_worker_env = {
    e["name"]: e.get("value")
    for e in next(
        c for c in default_worker["spec"]["template"]["spec"]["containers"] if c["name"] == "worker"
    )["env"]
}
assert "CURIE_CONNECTOR_RECONCILE_INTERVAL_S" not in default_worker_env, default_worker_env

print("OK: connector proof workload TLS, public CA ConfigMap, strict TLS handshake, BYO, reuse-values, reserved-env, and worker-secrets admission assertions passed")
PY
