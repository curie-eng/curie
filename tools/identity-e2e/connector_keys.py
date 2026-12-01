"""Prove connector signing key and wheel behavior on a disposable Kubernetes context.

Load the source-built API image into the context before running this scenario.
The scenario installs its own Helm release and removes the release and fixture.
"""

import argparse
import base64
import hashlib
import json
import re
import signal
import subprocess
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
CHART = ROOT / "charts" / "curie"
FIXTURE = Path(__file__).with_name("connector_keys_fixture.py")
NAME = "connector-proof-keys"
NAMESPACE = f"test-{NAME}"
API_SERVICE = f"{NAME}-api"
PRIORITY_CLASSES = tuple(f"{NAMESPACE}-{purpose}" for purpose in ("platform", "sandbox"))
PROFILES = ("workload", "approval")
SIGN = """
import hashlib
import json
import time
from uuid import UUID, uuid4
from curie_api.config import get_settings
from curie_api.connector_proofs import ConnectorProofSigner, Principal

signer = ConnectorProofSigner(get_settings())
tenant = UUID("11111111-1111-4111-8111-111111111111")
audience = f"urn:curie:connector:{tenant}:22222222-2222-4222-8222-222222222222"
subject = f"urn:curie:agent:{tenant}:33333333-3333-4333-8333-333333333333"
digest = hashlib.sha256(b"{}").hexdigest()
issuer = "https://identity.example.com"
workload = signer.mint_workload(
    tenant_id=tenant, audience=audience, subject=subject, scope="mcp"
)
approval = signer.mint_approval(
    tenant_id=tenant, audience=audience, subject=subject, approval_id=uuid4(),
    approved_at=int(time.time())-360, tool="write", args_sha256=digest,
    approver=Principal("oidc", issuer, "fixture-approver"),
    requester=Principal("slack", issuer, "fixture-requester"), source_revision=None,
)
print(json.dumps({
    "issuer": signer.issuer, "audience": audience, "subject": subject,
    "digest": digest, "workload": workload.token, "approval": approval.token,
    "redis_dsn": get_settings().valkey_dsn(),
}))
"""


def run(*args, data=None, timeout=120, private=False):
    proc = subprocess.run(args, input=data, capture_output=True, timeout=timeout, check=False)
    if proc.returncode:
        detail = (
            ""
            if private
            else proc.stdout.decode(errors="replace") + proc.stderr.decode(errors="replace")
        )
        raise RuntimeError(f"{args[0]} exited {proc.returncode}\n{detail}")
    return proc.stdout


def _certificates(directory):
    for ca in ("ca", "wrong-ca"):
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
            f"/CN=fixture-{ca}",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-keyout",
            str(directory / f"{ca}-key.pem"),
            "-out",
            str(directory / f"{ca}.pem"),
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
        "/CN=localhost",
        "-addext",
        "subjectAltName=DNS:localhost",
        "-keyout",
        str(directory / "leaf-key.pem"),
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
        str(directory / "leaf.pem"),
        private=True,
    )


def _pod():
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": NAME,
            "labels": {
                "app.kubernetes.io/part-of": NAME,
                "app.kubernetes.io/component": "mcp-connector",
            },
        },
        "spec": {
            "automountServiceAccountToken": False,
            "restartPolicy": "Never",
            "containers": [
                {
                    "name": "receiver",
                    "image": "python:3.13.15-slim",
                    "command": ["python3", "/fixture/connector_keys_fixture.py", "serve"],
                    "env": [{"name": "API_SERVICE", "value": API_SERVICE}],
                    "readinessProbe": {"tcpSocket": {"port": 8443}},
                    "resources": {"requests": {"cpu": "20m", "memory": "64Mi"}},
                    "volumeMounts": [
                        {"name": "script", "mountPath": "/fixture", "readOnly": True},
                        {"name": "tls", "mountPath": "/tls", "readOnly": True},
                    ],
                }
            ],
            "volumes": [
                {"name": "script", "configMap": {"name": NAME}},
                {"name": "tls", "secret": {"secretName": NAME}},
            ],
        },
    }


def _settings(image):
    repository, separator, tag = image.rpartition(":")
    if not separator or not repository or not tag:
        raise ValueError("pass the preloaded source-built API image as repository:tag")
    return {
        "fullnameOverride": NAME,
        "security": {"allowDevDefaults": True, "gvisor": {"mode": "off"}},
        "api": {"image": {"repository": repository, "tag": tag, "pullPolicy": "Never"}},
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
            for name in (
                "agentSandbox",
                "clickhouse",
                "dispatcher",
                "inference",
                "mailAdapter",
                "ui",
                "worker",
            )
        },
        **{name: {"persistence": {"enabled": False}} for name in ("postgres", "valkey", "rustfs")},
    }


def _key_id(token):
    header = token.partition(".")[0]
    return json.loads(base64.urlsafe_b64decode(header + "=" * (-len(header) % 4)))["kid"]


def _key_ids(keyset):
    return {key["kid"] for key in keyset["keys"]}


def _new_signer_key():
    pem = run("openssl", "genpkey", "-algorithm", "ED25519", private=True)
    der = run("openssl", "pkey", "-pubout", "-outform", "DER", data=pem, private=True)
    prefix = bytes.fromhex("302a300506032b6570032100")
    assert der.startswith(prefix) and len(der) == len(prefix) + 32
    return pem.decode(), base64.urlsafe_b64encode(der[len(prefix) :]).rstrip(b"=").decode()


class Scenario:
    def __init__(self, context):
        self.context = context

    def cluster(self, *args, **kwargs):
        return run("kubectl", "--context", self.context, *args, **kwargs)

    def kube(self, *args, **kwargs):
        return self.cluster("--namespace", NAMESPACE, *args, **kwargs)

    def helm(self, *args, **kwargs):
        return run(
            "helm", "--kube-context", self.context, "--namespace", NAMESPACE, *args, **kwargs
        )

    def wait_api(self):
        self.kube("rollout", "status", f"deployment/{API_SERVICE}", "--timeout=180s", timeout=190)

    def fixture(self, *args, data=None):
        return self.kube(
            "exec",
            "-i",
            NAME,
            "--",
            "python3",
            "/fixture/connector_keys_fixture.py",
            *args,
            data=None if data is None else json.dumps(data).encode(),
            private=data is not None,
        )

    def jwks(self):
        keysets = json.loads(self.fixture("jwks"))
        assert set(keysets) == set(PROFILES)
        for keyset in keysets.values():
            for key in keyset["keys"]:
                assert set(key) == {"kty", "crv", "alg", "use", "kid", "x"}
                assert (key["kty"], key["crv"], key["alg"], key["use"]) == (
                    "OKP",
                    "Ed25519",
                    "EdDSA",
                    "sig",
                )
        assert _key_ids(keysets["workload"]).isdisjoint(_key_ids(keysets["approval"]))
        return keysets

    def sign(self):
        return json.loads(
            self.kube(
                "exec", f"deployment/{API_SERVICE}", "--", "python3", "-c", SIGN, private=True
            )
        )

    def check(self, proof, expected="verified", **conditions):
        data = {key: value for key, value in proof.items() if key != "redis_dsn"}
        result = json.loads(self.fixture("verify", data={**data, **conditions}))
        assert result == {"outcome": expected}, result

    def install_fixture(self, directory, wheel):
        self.kube("create", "configmap", NAME, f"--from-file={FIXTURE}")
        self.kube(
            "create",
            "secret",
            "generic",
            NAME,
            *(
                f"--from-file={filename}={directory / filename}"
                for filename in ("ca.pem", "wrong-ca.pem", "leaf.pem", "leaf-key.pem")
            ),
            private=True,
        )
        self.kube("create", "-f", "-", data=json.dumps(_pod()).encode())
        self.kube("wait", "--for=condition=Ready", f"pod/{NAME}", "--timeout=120s", timeout=130)
        target = f"/tmp/{wheel.name}"
        self.kube("cp", str(wheel), f"{NAME}:{target}")
        self.kube(
            "exec",
            NAME,
            "--",
            "python3",
            "-m",
            "pip",
            "install",
            "--disable-pip-version-check",
            "--no-cache-dir",
            target,
            "redis",
            timeout=120,
        )
        print(
            f"Installed {wheel.name} with SHA-256 {hashlib.sha256(wheel.read_bytes()).hexdigest()}",
            flush=True,
        )

    def rotate(self, before):
        secret = f"{NAME}-connector-proof-approval"
        data = json.loads(self.kube("get", "secret", secret, "-o", "json", private=True))["data"]
        old = json.loads(base64.b64decode(data["keyset.json"]))
        old_public = before["approval"]["keys"][0]
        new_pem, new_public = _new_signer_key()

        def update(active, overlap):
            record = json.dumps({"active_private_key_pem": active, "overlap_public_keys": overlap})
            patch = {"data": {"keyset.json": base64.b64encode(record.encode()).decode()}}
            self.kube(
                "patch",
                "secret",
                secret,
                "--type=merge",
                "--patch-file=/dev/stdin",
                data=json.dumps(patch).encode(),
                private=True,
            )
            self.kube("rollout", "restart", f"deployment/{API_SERVICE}")
            self.wait_api()

        update(old["active_private_key_pem"], [new_public])
        staged = self.jwks()
        assert staged["workload"] == before["workload"]
        staged_keys = {key["x"]: key["kid"] for key in staged["approval"]["keys"]}
        assert set(staged_keys) == {new_public, old_public["x"]}
        assert _key_id(self.sign()["approval"]) == old_public["kid"]
        print("Published the next approval key while the original key still signs", flush=True)
        time.sleep(60)

        old_proof = self.sign()
        update(new_pem, [old_public["x"]])
        active = self.jwks()
        assert active["workload"] == before["workload"]
        assert _key_ids(active["approval"]) == _key_ids(staged["approval"])
        new_proof = self.sign()
        assert _key_id(new_proof["approval"]) == staged_keys[new_public]
        self.check(old_proof)
        self.check(new_proof)
        print("Verified both approval keys in overlap", flush=True)
        time.sleep(65)

        update(new_pem, [])
        retired = self.jwks()
        assert retired["workload"] == before["workload"]
        assert _key_ids(retired["approval"]) == {staged_keys[new_public]}
        self.check(self.sign())
        self.check(old_proof, "unknown_key")
        print("Retired the original approval key after token expiry and skew", flush=True)

    def use_existing_secrets(self, values):
        expected = self.jwks()
        settings = json.loads(values.read_text())
        refs = {}
        encoded_keys = []
        for profile in PROFILES:
            managed = f"{NAME}-connector-proof-{profile}"
            name = f"{NAME}-operator-{profile}"
            key = f"{profile}.json"
            secret = json.loads(self.kube("get", "secret", managed, "-o", "json", private=True))
            encoded = secret["data"]["keyset.json"]
            encoded_keys.append(encoded.encode())
            record = {
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {"name": name},
                "type": "Opaque",
                "data": {key: encoded},
            }
            self.kube("create", "-f", "-", data=json.dumps(record).encode(), private=True)
            refs[profile] = {"existingSecret": name, "existingSecretKey": key}
        settings["api"]["connectorProofKeys"] = refs
        existing_values = values.with_name("existing-values.json")
        existing_values.write_text(json.dumps(settings))
        self.helm("upgrade", NAME, str(CHART), "-f", str(existing_values), timeout=720)
        self.wait_api()
        manifest = self.helm("get", "manifest", NAME, private=True)
        assert all(encoded not in manifest for encoded in encoded_keys)
        assert self.jwks() == expected
        self.check(self.sign())
        print(
            "Both existing Secret references signed without key bytes in the Helm manifest",
            flush=True,
        )

    def execute(self, directory, wheel, values):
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
            self.cluster("create", "-f", "-", data=json.dumps(namespace).encode())
            self.helm("install", NAME, str(CHART), "--skip-crds", "-f", str(values), timeout=720)
            self.wait_api()
            self.install_fixture(directory, wheel)
            before = self.jwks()
            assert all(len(before[profile]["keys"]) == 1 for profile in PROFILES)
            original = self.sign()
            self.check(original, redis_dsn=original["redis_dsn"])
            self.check(original, "replay", redis_dsn=original["redis_dsn"])
            print("Verified Valkey replay protection across receiver processes", flush=True)
            self.check(original, "authority_unavailable", wrong_ca=True)
            self.check(original, "authority_unavailable", wrong_host=True)
            print(
                "Both JWKS and proof profiles verified over pinned TLS, wrong CA and host refused",
                flush=True,
            )
            self.helm("upgrade", NAME, str(CHART), "-f", str(values), timeout=720)
            self.wait_api()
            assert self.jwks() == before
            self.check(self.sign())
            print("Helm upgrade preserved both signing keys", flush=True)
            self.rotate(before)
            self.use_existing_secrets(values)
        finally:
            namespace = self.cluster(
                "get", "namespace", NAMESPACE, "--ignore-not-found", "-o", "json"
            )
            if namespace:
                annotations = json.loads(namespace)["metadata"].get("annotations", {})
                if annotations.get("curietech.ai/test-run") == owner:
                    self.cleanup()

    def cleanup(self):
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
        assert not self.cluster("get", "namespace", NAMESPACE, "--ignore-not-found", "-o", "name")
        assert not self.cluster(
            "get", "priorityclass", *PRIORITY_CLASSES, "--ignore-not-found", "-o", "name"
        )
        print("Teardown verified for the namespace and owned priority classes", flush=True)


def _stop(_signal, _frame):
    raise SystemExit("connector keys scenario interrupted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="Explicit disposable Kubernetes context")
    parser.add_argument("--api-image", default="curie-api:connector-proof-keys")
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, _stop)
    scenario = Scenario(args.context)
    with TemporaryDirectory(prefix="connector-keys-") as tmp:
        directory = Path(tmp)
        values = directory / "values.json"
        values.write_text(json.dumps(_settings(args.api_image)))
        _certificates(directory)
        metadata = scenario.helm("show", "chart", str(CHART)).decode()
        version = re.search(r"^version: (\S+)$", metadata, flags=re.MULTILINE)[1]
        filename = (
            run(
                "python3",
                str(ROOT / "release" / "build_connector_wheel.py"),
                "--version",
                version,
                "--dist",
                str(directory),
            )
            .decode()
            .strip()
        )
        scenario.execute(directory, directory / filename, values)


if __name__ == "__main__":
    main()
