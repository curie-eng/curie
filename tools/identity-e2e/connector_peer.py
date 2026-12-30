#!/usr/bin/env python3
"""ADR 0297 run 6 acceptance: hosted peer calls between two connectors of one agent.

Installs its own release in a fresh namespace of the disposable ``--context``
and deploys one agent with two proof-required hosted connectors on the
candidate worker image: ``relay`` (A, ``connector_peer_fixture_a.py``) and
``ledger`` (B, ``connector_peer_fixture_b.py``). Each names the other as a
peer caller, so the reconciler provisions both peer credentials, and B's
uploads are served by a static host running B's registration identity at B's
configured ``peer_upload_url``. B's ``post_entry`` is gated by an approval
route that requires proof.

The run first approves one direct agent call to ``post_entry`` (signed Slack
requester, operator resolution) and dispatches it through B's caller proxy, so
the API redeems a genuine B-bound direct-agent assertion. It then drives one
agent turn at A whose tool runs the peer battery against B with A's own
credential and that assertion. Prints one PASS or FAIL line per acceptance
row, removes everything it created, and exits nonzero when any row failed.

Images: ``<registry>curie-api:<tag>``, ``<registry>curie-worker:<tag>`` and
``<registry>curie-runner:<tag>`` built from the candidate commit must be
pullable (or preloaded, with no ``--registry``); ``valkey/valkey:8.1.10-alpine``
must be pullable or preloaded for the static host's grant store. On kind,
scale CoreDNS to one replica first.
"""

from __future__ import annotations

import argparse
import copy
import json
import secrets
import shutil
import signal
import tempfile
import time
import traceback
import uuid
from pathlib import Path
from typing import Any

import approver_ticket_driver as tickets
from connector_approval import (
    PROXY_CALL,
    Rows,
    digest,
    grant_claims,
    mcp_call,
    proof_code,
    sandbox_controller_present,
    token_claims,
    verify,
)
from connector_decision import SlackDirectory, signed_request
from connector_workload import STATIC_VALKEY, _env_value, _generate_valkey_tls, _mount_as
from curie_channel_gateway.slack.http_receiver import (
    HttpReceiverBindingV1,
    HttpReceiverScopeV1,
    build_http_receiver_runtime,
)
from identity_assets import (
    DEFAULT_ROSTER,
    DM_ACCOUNT,
    DM_BOT_USER,
    DM_IDENTITY,
    SLACK_APPROVER,
    secret_manifest,
)
from identity_e2e import (
    CALLER_PROXY_CONTAINER,
    Harness,
    HarnessError,
    State,
    connector_server_container,
    ready_pod,
)
from identity_target import REPO, Api, Target, b64url_decode, http, run
from slack_sdk.signature import SignatureVerifier

NAME = "connector-peer"
NAMESPACE = f"test-{NAME}"
CHANNEL = "C0EXAMPLEPEER"
OPERATOR = "U0EXAMPLEPEEROPR"
INSTALLATION = "urn:curie:installation:7b2d4e1a-5c3f-4a8b-9d6e-2f1a0c3b5e74"
ROUTE = "connector-peer"
CALLER = "relay"
RECEIVER = "ledger"
READ_TOOL = "read_entry"
GATED_TOOL = "post_entry"
GATES = [tickets.live_tool(RECEIVER, GATED_TOOL)]
ARGS = {"entry": "acme-7", "units": 2}
UPLOAD_HOST = f"{NAME}-upload"
# The shared TLS helper issues its leaf for this one Service name.
UPLOAD_VALKEY = STATIC_VALKEY
UPLOAD_SECRET = f"{NAME}-upload-config"
UPLOAD_GRANT_USER = "ledger"
UPLOAD_PATH = "/v1/upload"
UPLOAD_URL = f"http://{UPLOAD_HOST}.{NAMESPACE}.svc.cluster.local:8081{UPLOAD_PATH}"
UPLOAD_BODY = "id,amount\n1,10.00\n"
VALKEY_IMAGE = "valkey/valkey:8.1.10-alpine"
BUNDLE = REPO / "examples/weather"
FIXTURES = {
    CALLER: Path(__file__).with_name("connector_peer_fixture_a.py"),
    RECEIVER: Path(__file__).with_name("connector_peer_fixture_b.py"),
}
BOOTSTRAP = (
    "import os; exec(compile(os.environ['PEER_FIXTURE_SOURCE'], "
    "'connector_peer_fixture.py', 'exec'), {'__name__': '__main__'})"
)


class PeerHarness(Harness):
    """The approval harness's Slack requester binding, for this scenario's channel."""

    def _dm_receivers(self, api: Api, tenant_id: str) -> list[dict[str, Any]]:
        installation = api.ok(
            "POST",
            "/provider-installations",
            {"provider": "slack", "external_account_id": DM_ACCOUNT, "tenant_id": tenant_id},
        )
        declared = api.ok("GET", f"/channel-identities?provider=slack&tenant_id={tenant_id}")
        identity = next(item for item in declared if item["name"] == DM_IDENTITY)
        api.ok(
            "PATCH",
            f"/channel-identities/{identity['id']}",
            {"provider_installation_id": installation["id"], "status": "active"},
        )
        receivers = super()._dm_receivers(api, tenant_id)
        agent_id = self.agent_entry(NAME)["agent_id"]
        api.ok(
            "POST",
            f"/agents/{agent_id}/channels",
            {"kind": "slack", "address": CHANNEL, "adapter": DM_IDENTITY},
        )
        (rows,) = self.target.sql(
            (
                "SELECT id::text AS id FROM curie.agent_channels WHERE agent_id::text = :a "
                "AND kind = 'slack' AND address = :channel",
                {"a": agent_id, "channel": CHANNEL},
            )
        )
        verify(len(rows) == 1, "expected one Slack requester binding")
        self.data["decision_receiver"] = receivers[0]
        registration = receivers[0]["registration"]
        registration["binding_ids"] = [rows[0]["id"]]
        self.target.sql(
            (
                "INSERT INTO curie.identity_namespaces "
                "(id, tenant_id, provider, authority, kind, key, status) "
                "VALUES (CAST(:id AS uuid), CAST(:tenant AS uuid), 'slack', '', "
                "'slack_workspace', :account, 'active')",
                {"id": registration["namespace"]["id"], "tenant": tenant_id, "account": DM_ACCOUNT},
            )
        )
        return receivers


def fixture_bundle(directory: Path, image: str) -> Path:
    """The weather bundle with its connectors replaced by the two peer fixtures."""

    dest = directory / "bundle"
    shutil.copytree(BUNDLE, dest)
    connectors = {}
    for name, path in FIXTURES.items():
        source = path.read_text(encoding="utf-8")
        verify("${" not in source, f"{path.name} carries a renderer placeholder")
        connectors[name] = {
            "image": image,
            "args": ["python3", "-c", BOOTSTRAP],
            "port": 8000,
            "workload_proof_verification": True,
            "env": {"PEER_FIXTURE_SOURCE": source},
        }
    # JSON is YAML; the renderer reads this file like any connectors.yaml.
    (dest / "connectors.yaml").write_text(
        json.dumps({"connectors": connectors}, indent=2), encoding="utf-8"
    )
    return dest


def configure(harness: PeerHarness, api: Api, bundle: Path) -> dict[str, dict[str, Any]]:
    """Require proof on both connectors, make each the other's peer, gate B's tool, deploy."""

    agent_id = harness.agent_entry(NAME)["agent_id"]
    registrations = {
        CALLER: api.ok(
            "PUT",
            f"/agents/{agent_id}/connectors/{CALLER}",
            {"proof_required": True, "peer_callers": [{"agent": NAME, "connector": RECEIVER}]},
        ),
        RECEIVER: api.ok(
            "PUT",
            f"/agents/{agent_id}/connectors/{RECEIVER}",
            {
                "proof_required": True,
                "peer_callers": [{"agent": NAME, "connector": CALLER}],
                "peer_upload_url": UPLOAD_URL,
            },
        ),
    }
    verify(
        registrations[RECEIVER]["peer_callers"] == [registrations[CALLER]["audience"]],
        "B does not list A as its peer caller",
    )
    api.ok(
        "PATCH",
        f"/agents/{agent_id}",
        {
            "approval_routes": {
                ROUTE: {
                    "resolution": {"kind": "slack", "address": CHANNEL},
                    "approvers": {"users": [OPERATOR]},
                    "proof_required_tools": GATES,
                }
            }
        },
    )
    manifest = json.loads((bundle / tickets.MANIFEST_PATH).read_text())
    data = tickets.bundle_archive(
        bundle, tickets.gated_manifest(manifest, [(gate, ROUTE) for gate in GATES])
    )
    version = api.ok(
        "POST", f"/agents/{agent_id}/versions", {"version_label": NAME, "created_by": NAME}
    )
    body, content_type = tickets.multipart("file", "bundle.tar.gz", data, "application/gzip")
    status, _ = http(
        "PUT",
        f"{api.base}/agents/{agent_id}/versions/{version['id']}/bundle",
        raw=body,
        headers={"X-API-Key": harness.target.platform_key(), "Content-Type": content_type},
    )
    verify(status == 201, f"uploading the gated bundle returned {status}")
    api.ok(
        "POST",
        "/deployments",
        {"agent_id": agent_id, "version_id": version["id"], "environment": "prod"},
    )
    return registrations


def slack_receiver(harness: PeerHarness, api: Api) -> Any:
    saved = harness.data["decision_receiver"]
    registration = saved["registration"]
    token = api.ok(
        "POST",
        "/channels/token",
        {"kind": "slack", "address": CHANNEL, "adapter": DM_IDENTITY, "ttl_s": 3600},
    )["token"]
    (rows,) = harness.target.sql(
        (
            "SELECT generation FROM curie.agent_channels WHERE id::text = :b",
            {"b": registration["binding_ids"][0]},
        )
    )
    scope = HttpReceiverScopeV1.model_validate(
        {
            **{
                name: registration[name]
                for name in HttpReceiverScopeV1.model_fields
                if name != "receiver_generation"
            },
            "receiver_generation": registration["generation"],
        }
    )
    binding = HttpReceiverBindingV1(
        schema_version=1,
        native_channel_id=CHANNEL,
        binding_id=registration["binding_ids"][0],
        binding_generation=rows[0]["generation"],
        channel_credential=token,
    )
    return build_http_receiver_runtime(
        scope,
        (binding,),
        receiver_key=b64url_decode(saved["key"]),
        web_client=SlackDirectory(),
        api_base_url=api.base,
    )


def container_env(deployment: dict[str, Any], container: str) -> dict[str, str]:
    for item in deployment["spec"]["template"]["spec"]["containers"]:
        if item["name"] == container:
            return {e["name"]: e["value"] for e in item.get("env") or [] if "value" in e}
    return {}


class Scenario:
    def __init__(self, harness: PeerHarness, api: Api, image: str, pull: str) -> None:
        self.harness = harness
        self.target = harness.target
        self.api = api
        self.image = image
        self.pull = pull
        self.signature = SignatureVerifier(secrets.token_hex(32))
        self.receiver: Any = None
        self.registrations: dict[str, dict[str, Any]] = {}
        self.state: dict[str, Any] = {}

    @property
    def origin(self) -> str:
        tenant = self.harness.data["tenant_id"]
        return f"urn:curie:agent:{tenant}:{self.harness.agent_entry(NAME)['agent_id']}"

    # --- cluster reads -----------------------------------------------------------------

    def _converged(self, connector: str, deployment: dict[str, Any]) -> bool:
        server = container_env(deployment, connector_server_container(deployment))
        proxy = container_env(deployment, CALLER_PROXY_CONTAINER)
        other = RECEIVER if connector == CALLER else CALLER
        targets = json.loads(server.get("CURIE_CONNECTOR_PEER_TARGETS") or "{}")
        callers = json.loads(proxy.get("CURIE_CALLER_PROXY_PEER_CALLERS") or "[]")
        converged = f"{NAME}/{other}" in targets and callers == [
            self.registrations[other]["audience"]
        ]
        if connector == RECEIVER:
            converged = (
                converged
                and server.get("CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS") == f'["{GATED_TOOL}"]'
            )
        else:
            converged = converged and targets[f"{NAME}/{other}"].get("upload_url") == UPLOAD_URL
        return converged

    def connector_pod(self, connector: str) -> tuple[dict[str, Any], str]:
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            try:
                deployment = self.harness.connector_deployment(NAME, connector)
            except HarnessError:
                time.sleep(3)
                continue
            pods = self.harness._pods(deployment)
            pod = ready_pod(pods)
            current = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
            if self._converged(connector, deployment) and pod and len(current) == 1:
                return deployment, pod
            time.sleep(3)
        raise HarnessError(f"connector {connector} never served its peer configuration")

    def lines(self, connector: str | None) -> list[dict[str, Any]]:
        """The JSON log lines of a connector's server, or of the static upload host."""

        if connector is None:
            logs = self.target.kubectl("logs", f"pod/{UPLOAD_HOST}", "-c", "host").stdout
        else:
            deployment, pod = self.connector_pod(connector)
            logs = self.target.kubectl(
                "logs", pod, "-c", connector_server_container(deployment)
            ).stdout
        found = []
        for line in logs.splitlines():
            kind, _, payload = line.partition(" ")
            if kind in ("call", "effect", "second_hop", "battery", "approval_outcome", "refused"):
                try:
                    found.append({"kind": kind, **json.loads(payload)})
                except ValueError:
                    continue
        return found

    def effects(self) -> list[dict[str, Any]]:
        return [line for line in self.lines(RECEIVER) if line["kind"] == "effect"]

    def redemptions(self) -> dict[str, int]:
        (rows,) = self.target.sql(
            (
                "SELECT count(*) AS total, count(redeemed_at) AS redeemed, "
                "count(assertion) AS issued FROM curie.connector_approval_redemptions",
                {},
            )
        )
        return {key: int(value) for key, value in rows[0].items()}

    # --- the static upload host ---------------------------------------------------------

    def deploy_upload_host(self) -> None:
        """Serve B's uploads from a static host with B's registration identity."""

        hosted, _pod = self.connector_pod(RECEIVER)
        pod_spec = hosted["spec"]["template"]["spec"]
        containers = {c["name"]: c for c in pod_spec["containers"]}
        proxy = containers[CALLER_PROXY_CONTAINER]
        receiver = containers[connector_server_container(hosted)]
        volumes = {v["name"]: v for v in pod_spec["volumes"]}
        password = uuid.uuid4().hex
        public_keys = [
            key for key in _env_value(proxy, "CURIE_CALLER_PROXY_PUBLIC_KEYS").split(",") if key
        ]
        serve = {
            "version": 1,
            "connector": RECEIVER,
            "listener": {"host": "0.0.0.0", "port": 8080, "insecure_http": True},
            "implementation": {"command": ["python3", "-c", BOOTSTRAP], "port": 8000},
            "public_keys": public_keys,
            "admits": [NAME],
            "gated_tools": [],
            "grant_store": {
                "host": UPLOAD_VALKEY,
                "port": 6379,
                "username": UPLOAD_GRANT_USER,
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
                "ca_file": _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_CA_FILE"),
                "proxy_identity_file": _env_value(proxy, "CURIE_CALLER_PROXY_PROOF_IDENTITY_FILE"),
            },
            "peer_callers": json.loads(_env_value(proxy, "CURIE_CALLER_PROXY_PEER_CALLERS")),
            "peer_admits": json.loads(_env_value(proxy, "CURIE_CALLER_PROXY_PEER_ADMITS")),
        }
        with tempfile.TemporaryDirectory(prefix="peer-valkey-") as tmp:
            directory = Path(tmp)
            _generate_valkey_tls(directory)
            files = {
                "serve.json": json.dumps(serve),
                **{
                    name: (directory / name).read_text()
                    for name in ("ca.pem", "cert.pem", "key.pem")
                },
                "users.acl": (
                    "user default off\n"
                    f"user {UPLOAD_GRANT_USER} on >{password} "
                    f"~connector-grant:{RECEIVER}:* +set\n"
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
            "metadata": {"name": UPLOAD_SECRET},
            "stringData": {**files, "password": password},
        }
        valkey_labels = {"app.kubernetes.io/name": UPLOAD_VALKEY}
        host_labels = {"app.kubernetes.io/name": UPLOAD_HOST}
        manifests = [
            secret,
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"name": UPLOAD_VALKEY, "labels": valkey_labels},
                "spec": {
                    "containers": [
                        {
                            "name": "valkey",
                            "image": VALKEY_IMAGE,
                            "imagePullPolicy": "IfNotPresent",
                            "args": ["valkey-server", "/config/valkey/valkey.conf"],
                            "volumeMounts": [
                                {"name": "config", "mountPath": "/config/valkey", "readOnly": True}
                            ],
                        }
                    ],
                    "volumes": [{"name": "config", "secret": {"secretName": UPLOAD_SECRET}}],
                },
            },
            {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": {"name": UPLOAD_VALKEY},
                "spec": {"selector": valkey_labels, "ports": [{"port": 6379, "targetPort": 6379}]},
            },
        ]
        for manifest in manifests:
            self.target.kubectl("apply", "-f", "-", input_text=json.dumps(manifest))
        self.wait_pod(UPLOAD_VALKEY)
        host = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": UPLOAD_HOST, "labels": host_labels},
            "spec": {
                "terminationGracePeriodSeconds": 30,
                "containers": [
                    {
                        "name": "host",
                        "image": self.image,
                        "imagePullPolicy": self.pull,
                        "command": ["python3", "-m", "curie_connector_proxy.hosting"],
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
                                    "secretKeyRef": {"name": UPLOAD_SECRET, "key": "password"}
                                },
                            },
                            {"name": "PORT", "value": "8000"},
                            {"name": "PEER_FIXTURE_BIND_HOST", "value": "127.0.0.1"},
                            {"name": "PEER_FIXTURE_UPLOAD_PATH", "value": UPLOAD_PATH},
                            {
                                "name": "PEER_FIXTURE_SOURCE",
                                "value": FIXTURES[RECEIVER].read_text(encoding="utf-8"),
                            },
                        ],
                        "volumeMounts": [
                            {"name": "serve", "mountPath": "/config/serve", "readOnly": True},
                            {"name": "valkey", "mountPath": "/config/valkey", "readOnly": True},
                            _mount_as(proxy, "connector-proof-ca", "proof-ca"),
                            _mount_as(proxy, "connector-proxy-identity", "identity"),
                        ],
                    }
                ],
                "volumes": [
                    {
                        "name": "serve",
                        "secret": {
                            "secretName": UPLOAD_SECRET,
                            "items": [{"key": "serve.json", "path": "serve.json"}],
                        },
                    },
                    {
                        "name": "valkey",
                        "secret": {
                            "secretName": UPLOAD_SECRET,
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
        service = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": UPLOAD_HOST},
            "spec": {
                "selector": host_labels,
                "ports": [
                    {"name": "mcp", "port": 8080, "targetPort": 8080},
                    {"name": "upload", "port": 8081, "targetPort": 8081},
                ],
            },
        }
        for manifest in (host, service):
            self.target.kubectl("apply", "-f", "-", input_text=json.dumps(manifest))
        self.wait_pod(UPLOAD_HOST)

    def wait_pod(self, name: str) -> None:
        result = self.target.kubectl(
            "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=240s", check=False
        )
        verify(result.returncode == 0, f"pod {name} never became ready")

    # --- turns and the approval ---------------------------------------------------------

    def turn(self, text: str) -> str:
        conversation = f"{time.time():.6f}"
        event = {
            "type": "app_mention",
            "channel": CHANNEL,
            "user": SLACK_APPROVER,
            "user_team": DM_ACCOUNT,
            "ts": conversation,
            "thread_ts": conversation,
            "text": f"<@{DM_BOT_USER}> {text}",
        }
        payload = signed_request(
            self.signature,
            {
                "type": "event_callback",
                "event_id": "Ev" + uuid.uuid4().hex,
                "team_id": DM_ACCOUNT,
                "is_ext_shared_channel": False,
                "authorizations": [{"team_id": DM_ACCOUNT, "user_id": DM_BOT_USER, "is_bot": True}],
                "event": event,
            },
        )
        result = self.receiver.submit(
            body=payload,
            event=payload["event"],
            slack_identity=DM_IDENTITY,
            bot_user_id=DM_BOT_USER,
        )
        verify(result.status == "accepted" and not result.duplicate, "signed ingress refused")
        return conversation

    def approval(self) -> str:
        args = json.dumps(ARGS, separators=(",", ":"))
        conversation = self.turn(f"[fake:gated-connector-tool {RECEIVER} {GATED_TOOL} {args}]")
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            (rows,) = self.target.sql(
                (
                    "SELECT id::text AS id, status FROM curie.approvals "
                    "WHERE conversation_id = :thread",
                    {"thread": conversation},
                )
            )
            if rows:
                verify(len(rows) == 1 and rows[0]["status"] == "pending", "expected one pending")
                return str(rows[0]["id"])
            time.sleep(2)
        raise HarnessError("the signed gated turn did not create an approval")

    def operator(self, approval_id: str) -> None:
        minted = self.target.curie(
            "cluster", "approvals", NAME, "--mint-operator-principal", OPERATOR, "--json"
        )
        verify(minted.returncode == 0, "the CLI could not mint the operator credential")
        token = json.loads(minted.stdout)["operator_principal"]["token"]
        target = self.target
        resolved = run(
            [
                target.curie_bin,
                "cluster",
                "approvals",
                NAME,
                "--resolve",
                approval_id,
                "--json",
                "--context",
                target.context,
                "--namespace",
                target.namespace,
                "--release",
                target.release,
            ],
            check=False,
            env={
                "CURIE_API_KEY": target.platform_key(),
                "CURIE_CONFIG_DIR": target.private_config,
                "CURIE_APPROVAL_PRINCIPAL_TOKEN": token,
            },
            cwd=REPO,
        )
        verify(resolved.returncode == 0, "the listed operator could not resolve")

    def resume_credentials(self, approval_id: str, since: float) -> dict[str, Any]:
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            for claim in reversed(self.harness.claims(NAME, since)):
                grant, _ = self.harness.connector_tool_grant(claim["name"])
                caller = self.harness.caller_token(claim["name"])
                if grant is None or caller is None:
                    continue
                claims = grant_claims(grant)
                (rows,) = self.target.sql(
                    (
                        "SELECT grant_jti::text AS jti FROM curie.connector_approval_redemptions "
                        "WHERE approval_id::text = :a",
                        {"a": approval_id},
                    )
                )
                if rows and rows[0]["jti"] == claims["jti"]:
                    return {"grant": grant, "caller": caller, "claims": claims}
            time.sleep(3)
        raise HarnessError("no approved resume registered its execution grant")

    def direct_call(self, credentials: dict[str, Any], body: str) -> dict[str, Any]:
        _deployment, pod = self.connector_pod(RECEIVER)
        result = self.target.exec_python(
            pod,
            CALLER_PROXY_CONTAINER,
            PROXY_CALL,
            {"caller": credentials["caller"], "grant": credentials["grant"], "bodies": [body]},
            timeout=120,
        )
        verify(isinstance(result, list) and len(result) == 1, "the direct proxy call failed")
        return dict(result[0])

    # --- rows ----------------------------------------------------------------------------

    def setup(self, bundle: Path) -> None:
        self.registrations = configure(self.harness, self.api, bundle)
        self.receiver = slack_receiver(self.harness, self.api)
        self.connector_pod(RECEIVER)
        self.connector_pod(CALLER)
        self.deploy_upload_host()

    def assertion_row(self, rows: Rows) -> None:
        with rows.row("a direct approved call redeems a genuine B-bound direct-agent assertion"):
            approval_id = self.approval()
            decided = time.time()
            self.operator(approval_id)
            credentials = self.resume_credentials(approval_id, decided - 2)
            before = len(self.effects())
            answer = self.direct_call(credentials, mcp_call(GATED_TOOL, ARGS))
            verify(
                answer["status"] == 200 and proof_code(answer["body"]) is None,
                f"the approved direct call was refused: {answer['status']} {answer['body'][:300]}",
            )
            verify(len(self.effects()) == before + 1, "the direct call had no single effect")
            (stored,) = self.target.sql(
                (
                    "SELECT assertion FROM curie.connector_approval_redemptions "
                    "WHERE approval_id::text = :a AND assertion IS NOT NULL",
                    {"a": approval_id},
                )
            )
            verify(len(stored) == 1, "no redeemed assertion was stored")
            assertion = str(stored[0]["assertion"])
            claims = token_claims(assertion)
            verify(claims["aud"] == self.registrations[RECEIVER]["audience"], "not B-bound")
            verify(claims["sub"] == self.origin and claims.get("act") is None, "not direct-agent")
            verify(claims["args_sha256"] == digest(ARGS), "bound to other arguments")
            self.state["assertion"] = assertion

    def battery(self) -> dict[str, Any]:
        """One agent turn at A whose tool runs the peer battery against B."""

        deployment, _pod = self.connector_pod(CALLER)
        own_port = container_env(deployment, CALLER_PROXY_CONTAINER)["CURIE_CALLER_PROXY_PORT"]
        self.state["before"] = {
            "redemptions": self.redemptions(),
            "effects": len(self.effects()),
            "gated_calls": len(
                [
                    line
                    for line in self.lines(RECEIVER)
                    if line["kind"] == "call" and line.get("tool") == GATED_TOOL
                ]
            ),
        }
        arguments = {
            "target": f"{NAME}/{RECEIVER}",
            "read_tool": READ_TOOL,
            "gated_tool": GATED_TOOL,
            "gated_args": ARGS,
            "assertion": self.state.get("assertion", "missing.assertion.value"),
            "own_proxy_port": int(own_port),
            "own_audience": self.registrations[CALLER]["audience"],
            "upload_body": UPLOAD_BODY,
        }
        text = json.dumps(arguments, separators=(",", ":"))
        self.turn(f"[fake:connector-tool {CALLER} battery {text}]")
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            found = [line for line in self.lines(CALLER) if line["kind"] == "battery"]
            if found:
                steps = dict(found[-1])
                verify("error" not in steps, f"the battery failed: {steps.get('error')}")
                return steps
            time.sleep(3)
        raise HarnessError("the agent turn never ran A's battery")

    def peer_rows(self, rows: Rows) -> None:
        steps: dict[str, Any] = {}
        failure = ""
        try:
            steps = self.battery()
        except Exception as error:  # noqa: BLE001 - reported on every peer row
            failure = str(error).splitlines()[0] if str(error) else type(error).__name__
        a_aud = self.registrations[CALLER]["audience"]

        def step(name: str, status: int, code: str | None) -> None:
            verify(not failure, failure or "the battery did not run")
            got = steps.get(name) or {}
            verify(
                got.get("status") == status and got.get("code") == code,
                f"{name}: got {got.get('status')} {got.get('code')}",
            )

        with rows.row("the agent turn reaches A with a direct agent token"):
            verify(not failure, failure)
            calls = [line for line in self.lines(CALLER) if line["kind"] == "call"]
            verify(
                calls and calls[-1]["sub"] == self.origin and calls[-1]["act"] is None,
                "A did not verify a direct token for the originating agent",
            )
        with rows.row("B verifies A's subject and the originating agent over MCP"):
            step("exchange_mcp", 200, None)
            step("peer_mcp", 200, None)
            calls = [
                line
                for line in self.lines(RECEIVER)
                if line["kind"] == "call" and line.get("tool") == READ_TOOL
            ]
            verify(calls, "B logged no peer call")
            verify(calls[-1]["sub"] == a_aud, f"B saw subject {calls[-1]['sub']}")
            verify(calls[-1]["act"] == self.origin, f"B saw actor {calls[-1]['act']}")
        with rows.row("B verifies A's subject and the originating agent on upload"):
            step("exchange_upload", 200, None)
            step("peer_upload", 200, None)
            uploads = [
                line
                for line in self.lines(None)
                if line["kind"] == "call" and line.get("scope") == "upload"
            ]
            verify(uploads, "the upload host logged no peer upload")
            verify(uploads[-1]["sub"] == a_aud, f"the upload subject was {uploads[-1]['sub']}")
            verify(uploads[-1]["act"] == self.origin, f"the upload actor was {uploads[-1]['act']}")
            verify(
                uploads[-1]["sha256"] == steps["peer_upload"]["sha256"],
                "B stored other bytes than A sent",
            )
        with rows.row("a second exchange hop is refused"):
            verify(not failure, failure)
            hops = [line for line in self.lines(RECEIVER) if line["kind"] == "second_hop"]
            verify(hops, "B made no second-hop attempt")
            verify(
                hops[-1]["status"] == 403 and hops[-1]["code"] == "binding_mismatch",
                f"the second hop got {hops[-1]['status']} {hops[-1]['code']}",
            )
        with rows.row("an exchange for A itself or an unknown connector is refused wrong_audience"):
            step("exchange_self", 403, "wrong_audience")
            step("exchange_unknown", 403, "wrong_audience")
        with rows.row("a B-bound peer token is refused wrong_audience at A's own proxy"):
            step("own_proxy", 403, "wrong_audience")
        with rows.row("a peer call to B's gated tool with no approval header gets peer_gated_tool"):
            step("gated_bare", 403, "peer_gated_tool")
        with rows.row(
            "a peer call with a genuine B-bound direct-agent assertion gets peer_gated_tool"
        ):
            verify("assertion" in self.state, "no genuine assertion was obtained")
            step("gated_assertion", 403, "peer_gated_tool")
        with rows.row("the refused gated peer calls add no redemption and no effect"):
            verify(not failure, failure)
            before = self.state["before"]
            verify(self.redemptions() == before["redemptions"], "a redemption changed")
            verify(len(self.effects()) == before["effects"], "B had an effect")
            gated_calls = [
                line
                for line in self.lines(RECEIVER)
                if line["kind"] == "call" and line.get("tool") == GATED_TOOL
            ]
            verify(len(gated_calls) == before["gated_calls"], "a gated peer call reached B")


def scenario(harness: PeerHarness, image: str, pull: str, rows: Rows) -> None:
    roster = copy.deepcopy(DEFAULT_ROSTER)
    roster["senders"][SLACK_APPROVER.lower()] = roster["senders"]["alice@example.test"]
    with tempfile.TemporaryDirectory(prefix=NAME) as directory:
        bundle = fixture_bundle(Path(directory), image)
        harness.up([NAME], bundle, roster)
        with harness.api() as api:
            run_ = Scenario(harness, api, image, pull)
            run_.setup(bundle)
            print("installed: A and B peer connectors and B's static upload host", flush=True)
            run_.assertion_row(rows)
            run_.peer_rows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="a disposable Kubernetes context")
    parser.add_argument("--curie-bin", default="curie", help="a curie CLI built from the candidate")
    parser.add_argument("--image-tag", default=NAME, help="tag of the candidate images")
    parser.add_argument("--registry", default="", help="candidate image registry prefix")
    args = parser.parse_args()
    target = Target(
        context=args.context,
        namespace=NAMESPACE,
        release=NAME,
        curie_bin=args.curie_bin,
        chart=REPO / "charts/curie",
    )
    kube = ["kubectl", "--context", args.context]
    policies = [
        f"{NAME}-{name}" for name in ("runner-resources", "runner-claim-cleanup", "worker-secrets")
    ]
    resources = (
        ("namespace", [NAMESPACE]),
        ("priorityclass", [f"{NAMESPACE}-platform", f"{NAMESPACE}-sandbox"]),
        ("validatingadmissionpolicybinding", policies),
        ("validatingadmissionpolicy", policies),
    )
    for kind, names in resources:
        verify(
            not run(
                [*kube, "get", kind, *names, "--ignore-not-found", "-o", "name"]
            ).stdout.strip(),
            f"fixture {kind} already exists",
        )
    deploy_controller = not sandbox_controller_present(args.context)
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    rows = Rows()
    run([*kube, "create", "namespace", NAMESPACE])
    try:
        with tempfile.TemporaryDirectory(prefix=NAME) as directory:
            harness = PeerHarness(target, State(Path(directory)))
            registry = args.registry.rstrip("/") + "/" if args.registry else ""
            pull = "IfNotPresent" if registry else "Never"
            slack_credentials = f"{NAME}-slack"
            target.kubectl(
                "apply",
                "-f",
                "-",
                input_text=json.dumps(
                    secret_manifest(
                        slack_credentials,
                        NAME,
                        {
                            "slackAppToken": secrets.token_urlsafe(32).encode(),
                            "slackBotToken": secrets.token_urlsafe(32).encode(),
                        },
                    )
                ),
            )
            values = {
                "fullnameOverride": NAME,
                "worker.publication.enabled": "false",
                "api.image.repository": registry + "curie-api",
                "api.image.tag": args.image_tag,
                "api.image.pullPolicy": pull,
                "api.extraEnv[0].name": "CURIE_CONNECTOR_PROOF_ISSUER",
                "api.extraEnv[0].value": INSTALLATION,
                "worker.image.repository": registry + "curie-worker",
                "worker.image.tag": args.image_tag,
                "worker.image.pullPolicy": pull,
                # The runner must read the candidate's connectors.yaml keys.
                "agentSandbox.runner.image": registry + "curie-runner",
                "agentSandbox.runner.tag": args.image_tag,
                "agentSandbox.runner.imagePullPolicy": pull,
                "agentSandbox.runner.prewarm.enabled": "false",
                "worker.connectorReconciler.enabled": "true",
                "worker.connectorReconciler.intervalSeconds": "5",
                "agentSandbox.controller.deploy": str(deploy_controller).lower(),
                "security.gvisor.mode": "off",
                "priorityClasses.platform.name": f"{NAMESPACE}-platform",
                "priorityClasses.sandbox.name": f"{NAMESPACE}-sandbox",
                "langfuse.deploy": "false",
                "langfuse.host": "langfuse.example.com",
                "clickhouse.deploy": "false",
                "ui.deploy": "false",
                "dispatcher.deploy": "false",
                "otelCollector.deploy": "false",
                "channelGateway.deploy": "true",
                "dispatcher.slack.appTokenExistingSecret": slack_credentials,
                "dispatcher.slack.botTokenExistingSecret": slack_credentials,
                "dispatcher.slack.identities[0].name": DM_IDENTITY,
                "dispatcher.slack.identities[0].appTokenExistingSecret": slack_credentials,
                "dispatcher.slack.identities[0].botTokenExistingSecret": slack_credentials,
                "worker.slackApiBaseUrl": harness.authority_url + "/api/",
                "worker.slackTrustedOrigins": harness.authority_url,
            }
            run(
                [
                    target.curie_bin,
                    "cluster",
                    "up",
                    "--context",
                    args.context,
                    "--namespace",
                    NAMESPACE,
                    "--adopt",
                    "--release",
                    NAME,
                    "--chart",
                    str(target.chart),
                    "--fake-model",
                    "--no-expose",
                    *(
                        part
                        for key, value in values.items()
                        for part in ("--set", f"{key}={value}")
                    ),
                ],
                timeout=900,
                cwd=REPO,
                env={"CURIE_CONFIG_DIR": target.private_config},
            )
            scenario(harness, f"{registry}curie-worker:{args.image_tag}", pull, rows)
    except Exception as error:  # noqa: BLE001 - setup failures fail the run, not one row
        rows.failed.append("setup")
        print(f"FAIL setup: {str(error).splitlines()[0] if str(error) else error!r}", flush=True)
        traceback.print_exc()
    finally:
        run(
            [
                "helm",
                "--kube-context",
                args.context,
                "-n",
                NAMESPACE,
                "uninstall",
                NAME,
                "--no-hooks",
                "--ignore-not-found",
                "--wait",
                "--timeout",
                "120s",
            ],
            check=False,
        )
        target.kubectl(
            "delete",
            "sandboxclaims,sandboxes,sandboxwarmpools,sandboxtemplates,pvc",
            "--all",
            "--ignore-not-found",
            "--wait=true",
            "--timeout=180s",
            check=False,
        )
        target.kubectl("delete", "pods", "--all", "--wait=true", "--timeout=180s", check=False)
        failures = []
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
                [*kube, "get", kind, *names, "--ignore-not-found", "-o", "name"], check=False
            )
            if deleted.returncode or remaining.returncode or remaining.stdout.strip():
                failures.append(kind)
        if failures:
            rows.failed.append("teardown")
            print(f"FAIL teardown left resources: {', '.join(failures)}", flush=True)
        else:
            print(
                "PASS teardown: namespace and cluster-scoped fixture resources deleted", flush=True
            )
    if rows.failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
