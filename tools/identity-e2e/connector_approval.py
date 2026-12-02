#!/usr/bin/env python3
"""ADR 0297 run 4 acceptance: approved execution of a proof-gated hosted connector tool.

Installs its own release in a fresh namespace of the disposable ``--context``,
deploys an agent whose hosted connector runs ``connector_approval_fixture.py``
on the candidate worker image, binds an approval route whose
``proof_required_tools`` names two of the connector's tools, and drives each
approval from a signed Slack requester turn (the gateway's signed-request test
surface; no live Slack). Each approved resume's execution grant is presented
to the caller proxy with the resumed sandbox's own credentials, the proxy
redeems it for the signed approval assertion, and the receiver verifies it with
``curie_connector_auth``. Prints one PASS or FAIL line per acceptance row,
removes everything it created, and exits nonzero when any row failed.

Images: ``<registry>curie-api:<tag>``, ``<registry>curie-worker:<tag>`` and
``<registry>curie-runner:<tag>`` built from the candidate commit must be
pullable (or preloaded, with no ``--registry``). The agent-sandbox controller
is deployed by this release when the context has none.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import secrets
import shutil
import signal
import tempfile
import time
import traceback
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import approver_ticket_driver as tickets
from connector_decision import SlackDirectory, signed_request
from curie_channel_gateway.slack.approval_actions import (
    APPROVE_ACTION_ID,
    resolve_approval_action,
)
from curie_channel_gateway.slack.http_receiver import (
    HttpReceiverBindingV1,
    HttpReceiverScopeV1,
    SelectedApprovalAnswers,
    build_http_receiver_runtime,
)
from identity_assets import (
    DEFAULT_ROSTER,
    DM_ACCOUNT,
    DM_BOT_USER,
    DM_IDENTITY,
    ISSUER,
    SLACK_APPROVER,
    SLACK_OTHER,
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
from identity_target import POD_PRELUDE, REPO, Api, Target, b64url_decode, http, run
from slack_sdk.signature import SignatureVerifier

NAME = "connector-approval"
NAMESPACE = f"test-{NAME}"
CHANNEL = "C0EXAMPLEAPPROVAL"
OPERATOR = "U0EXAMPLEAPPROVALOPR"
INSTALLATION = "urn:curie:installation:3f0c6a52-8d1e-4f57-9c2b-6a1d8e4b7c90"
OPERATOR_ISSUER = INSTALLATION + ":operator"
ROUTE = "connector-approval"
CONNECTOR = "ledger"
OPEN_TOOL = "apply_change"
STRICT_TOOL = "apply_two_person"
GATES = [tickets.live_tool(CONNECTOR, tool) for tool in (OPEN_TOOL, STRICT_TOOL)]
ARGS = {"change": "acme-42", "units": 3}
OTHER_ARGS = {"change": "acme-43", "units": 3}
POLICIES = {
    OPEN_TOOL: {"kinds": ["slack", "oidc", "operator"], "distinct": False},
    STRICT_TOOL: {"kinds": ["slack", "oidc"], "distinct": True},
}
STATE_PATH = "/fixture-state"
REPLICA_PORT = 8001
BUNDLE = REPO / "examples/weather"
FIXTURE = Path(__file__).with_name("connector_approval_fixture.py")
ALICE = DEFAULT_ROSTER["senders"]["alice@example.test"]["subject"]
BOB = DEFAULT_ROSTER["senders"]["bob@example.test"]["subject"]
DANA = DEFAULT_ROSTER["senders"]["dana@example.test"]["subject"]
REQUESTER = {"kind": "slack", "issuer": ISSUER, "subject": ALICE}


def verify(condition: bool, stage: str) -> None:
    if not condition:
        raise HarnessError(stage)


def digest(arguments: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(arguments, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


class Rows:
    """One PASS or FAIL line per acceptance row; a failed row never stops the next."""

    def __init__(self) -> None:
        self.failed: list[str] = []

    @contextmanager
    def row(self, title: str) -> Iterator[None]:
        try:
            yield
        except Exception as error:  # noqa: BLE001 - every row reports its own failure
            self.failed.append(title)
            detail = str(error).splitlines()[0] if str(error) else type(error).__name__
            print(f"FAIL {title}: {detail}", flush=True)
            traceback.print_exc()
        else:
            print(f"PASS {title}", flush=True)


class ApprovalHarness(Harness):
    def _dm_receivers(self, api: Api, tenant_id: str) -> list[dict[str, Any]]:
        installation = api.ok(
            "POST",
            "/provider-installations",
            {
                "provider": "slack",
                "external_account_id": DM_ACCOUNT,
                "tenant_id": tenant_id,
            },
        )
        declared = api.ok("GET", f"/channel-identities?provider=slack&tenant_id={tenant_id}")
        identity = next(item for item in declared if item["name"] == DM_IDENTITY)
        api.ok(
            "PATCH",
            f"/channel-identities/{identity['id']}",
            {
                "provider_installation_id": installation["id"],
                "status": "active",
            },
        )
        receivers = super()._dm_receivers(api, tenant_id)
        agent_id = self.agent_entry(NAME)["agent_id"]
        api.ok(
            "POST",
            f"/agents/{agent_id}/channels",
            {
                "kind": "slack",
                "address": CHANNEL,
                "adapter": DM_IDENTITY,
            },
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
    """The weather bundle with its connectors replaced by the approval receiver."""

    source = FIXTURE.read_text(encoding="utf-8")
    verify("${" not in source, "the fixture source carries a renderer placeholder")
    dest = directory / "bundle"
    shutil.copytree(BUNDLE, dest)
    spec = {
        "image": image,
        "args": [
            "python3",
            "-c",
            (
                "import os; exec(compile(os.environ['APPROVAL_FIXTURE_SOURCE'], "
                "'connector_approval_fixture.py', 'exec'), {'__name__': '__main__'})"
            ),
        ],
        "port": 8000,
        "workload_proof_verification": True,
        "scratch": {"path": STATE_PATH, "size_limit": "16Mi"},
        "env": {
            "APPROVAL_FIXTURE_SOURCE": source,
            "APPROVAL_FIXTURE_POLICIES": json.dumps(POLICIES, sort_keys=True),
            "APPROVAL_FIXTURE_STATE": STATE_PATH,
            "APPROVAL_FIXTURE_REPLICA_PORT": str(REPLICA_PORT),
        },
    }
    # JSON is YAML; the renderer reads this file like any connectors.yaml.
    (dest / "connectors.yaml").write_text(
        json.dumps({"connectors": {CONNECTOR: spec}}, indent=2), encoding="utf-8"
    )
    return dest


def deploy_gate(harness: ApprovalHarness, api: Api, bundle: Path) -> dict[str, Any]:
    target = harness.target
    agent_id = harness.agent_entry(NAME)["agent_id"]
    registration = api.ok(
        "PUT", f"/agents/{agent_id}/connectors/{CONNECTOR}", {"proof_required": True}
    )
    verify(registration["proof_required"] is True, "the connector did not require proof")
    api.ok(
        "PATCH",
        f"/agents/{agent_id}",
        {
            "approval_routes": {
                ROUTE: {
                    "resolution": {"kind": "slack", "address": CHANNEL},
                    "approvers": {
                        "users": [
                            OPERATOR,
                            SLACK_OTHER,
                            f"oidc:{ISSUER} {DANA}",
                            f"oidc:{ISSUER} {ALICE}",
                        ]
                    },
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
        "POST",
        f"/agents/{agent_id}/versions",
        {
            "version_label": NAME,
            "created_by": "identity-e2e",
        },
    )
    body, content_type = tickets.multipart("file", "bundle.tar.gz", data, "application/gzip")
    status, _ = http(
        "PUT",
        f"{api.base}/agents/{agent_id}/versions/{version['id']}/bundle",
        raw=body,
        headers={"X-API-Key": target.platform_key(), "Content-Type": content_type},
    )
    verify(status == 201, f"uploading the gated bundle returned {status}")
    api.ok(
        "POST",
        "/deployments",
        {
            "agent_id": agent_id,
            "version_id": version["id"],
            "environment": "prod",
        },
    )
    return registration


def slack_receiver(harness: ApprovalHarness, api: Api) -> Any:
    saved = harness.data["decision_receiver"]
    registration = saved["registration"]
    token = api.ok(
        "POST",
        "/channels/token",
        {
            "kind": "slack",
            "address": CHANNEL,
            "adapter": DM_IDENTITY,
            "ttl_s": 3600,
        },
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


PROXY_CALL = """
import json, os, sys, urllib.error, urllib.request
P = json.load(sys.stdin)
port = os.environ["CURIE_CALLER_PROXY_PORT"]
out = []
for body in P["bodies"]:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/mcp", data=body.encode(), method="POST", headers={
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "X-Curie-Caller": P["caller"], "X-Curie-Connector-Grant": P["grant"],
        })
    try:
        with urllib.request.urlopen(request, timeout=30) as answer:
            status, raw = answer.status, answer.read()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read()
    out.append({"status": status, "body": raw.decode(errors="replace")[:4000]})
print(json.dumps(out))
"""

DIRECT_CALLS = """
import json, sys, urllib.error, urllib.request
P = json.load(sys.stdin)
with open(P["state"] + "/last-approval-call.json", encoding="utf-8") as handle:
    last = json.load(handle)
values = {"workload": last["x-curie-workload"], "approval": last["x-curie-approval"],
          **P["tokens"]}
out = []
for case in P["cases"]:
    headers = {"Content-Type": "application/json"}
    for name, source in case["headers"].items():
        headers[name] = values[source]
    body = last["body"] if case["body"] is None else case["body"]
    request = urllib.request.Request(
        f"http://127.0.0.1:{case['port']}/mcp", data=body.encode(), method="POST",
        headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=30) as answer:
            status, raw = answer.status, answer.read()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read()
    try:
        code = json.loads(raw).get("curie_proof")
    except ValueError:
        code = None
    out.append({"case": case["id"], "status": status, "code": code})
print(json.dumps({"results": out, "workload": last["x-curie-workload"]}))
"""

MINT = (
    POD_PRELUDE
    + """
import base64, math, time
from uuid import UUID, uuid4
from curie_api.connector_proofs import ConnectorProofSigner
from curie_connector_auth._wire import TYPES, Principal, b64encode

signer = ConnectorProofSigner(get_settings())
fresh = signer.mint_approval(
    tenant_id=UUID(P["tenant_id"]), audience=P["aud"], subject=P["sub"],
    approval_id=UUID(P["approval_id"]), approved_at=P["approved_at"], tool=P["tool"],
    args_sha256=P["args_sha256"], approver=Principal(**P["approver"]),
    requester=Principal(**P["requester"]), source_revision=None,
).token
header64, payload64, _ = fresh.split(".")
claims = json.loads(base64.urlsafe_b64decode(payload64 + "=" * (-len(payload64) % 4)))
now = math.floor(time.time())
claims.update(iat=now - 120, exp=now - 60, jti=str(uuid4()))
# An approval is never issued before its decision (parse_approval refuses it).
claims["approved_at"] = min(claims["approved_at"], now - 120)
keyset = signer._keysets()["approval"]
header = json.loads(base64.urlsafe_b64decode(header64 + "=" * (-len(header64) % 4)))
encoded_header = b64encode(json.dumps(header, separators=(",", ":")).encode())
encoded_claims = b64encode(json.dumps(claims, separators=(",", ":")).encode())
signing_input = f"{encoded_header}.{encoded_claims}"
expired = signing_input + "." + b64encode(keyset.active.sign(signing_input.encode("ascii")))
emit({"fresh": fresh, "expired": expired})
"""
)

CONSOLE = (
    POD_PRELUDE
    + """
from sqlalchemy import select
from curie_api.crud.console import create_principal_console_session
from curie_api.models import Principal

async def mint(session):
    person = (await session.execute(select(Principal).where(
        Principal.tenant_id == uuid.UUID(P["tenant"]), Principal.idp_issuer == P["issuer"],
        Principal.idp_subject == P["subject"]))).scalar_one_or_none()
    if person is None:
        person = Principal(tenant_id=uuid.UUID(P["tenant"]), idp_issuer=P["issuer"],
                           idp_subject=P["subject"], status="active", type="human")
        session.add(person)
        await session.commit()
    token, _ = await create_principal_console_session(session, person)
    return token

emit(asyncio.run(_with_session(mint)))
"""
)


def mcp_call(tool: str, arguments: dict[str, Any], request_id: int = 1) -> str:
    return json.dumps(
        {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": "tools/call",
            "params": {"name": tool, "arguments": arguments},
        },
        separators=(",", ":"),
    )


def proof_code(body: str) -> str | None:
    try:
        parsed = json.loads(body)
    except ValueError:
        return None
    if not isinstance(parsed, dict):
        return None
    if isinstance(parsed.get("curie_proof"), str):
        return str(parsed["curie_proof"])
    data = (
        (parsed.get("error") or {}).get("data") if isinstance(parsed.get("error"), dict) else None
    )
    return data.get("curie_proof") if isinstance(data, dict) else None


def grant_claims(grant: str) -> dict[str, Any]:
    parts = grant.split(".")
    verify(len(parts) == 3 and parts[0] == "ccg", "the resume grant is not a ccg grant")
    return dict(json.loads(b64url_decode(parts[1])))


def token_claims(token: str) -> dict[str, Any]:
    return dict(json.loads(b64url_decode(token.split(".")[1])))


class Scenario:
    def __init__(self, harness: ApprovalHarness, api: Api, pending_s: float) -> None:
        self.harness = harness
        self.target = harness.target
        self.api = api
        self.pending_s = pending_s
        self.signature = SignatureVerifier(secrets.token_hex(32))
        self.receiver: Any = None
        self.registration: dict[str, Any] = {}
        self.state: dict[str, Any] = {}

    # --- cluster reads -----------------------------------------------------------------

    def connector_pod(self) -> tuple[dict[str, Any], str]:
        deadline = time.monotonic() + 300
        wanted = json.dumps(sorted((OPEN_TOOL, STRICT_TOOL)), separators=(",", ":"))
        while time.monotonic() < deadline:
            try:
                deployment = self.harness.connector_deployment(NAME, CONNECTOR)
            except HarnessError:
                time.sleep(3)
                continue
            server = connector_server_container(deployment)
            containers = deployment["spec"]["template"]["spec"]["containers"]
            env = {
                item["name"]: item.get("value")
                for container in containers
                if container["name"] == server
                for item in container.get("env") or []
            }
            pods = self.harness._pods(deployment)
            pod = ready_pod(pods)
            current = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
            if (
                env.get("CURIE_CONNECTOR_PROOF_APPROVAL_TOOLS") == wanted
                and pod
                and len(current) == 1
            ):
                return deployment, pod
            time.sleep(3)
        raise HarnessError("the approval connector never served both approval tools")

    def fixture_lines(self) -> list[dict[str, Any]]:
        deployment, pod = self.connector_pod()
        logs = self.target.kubectl("logs", pod, "-c", connector_server_container(deployment)).stdout
        lines = []
        for line in logs.splitlines():
            kind, _, payload = line.partition(" ")
            if kind in ("effect", "approval_outcome"):
                lines.append({"kind": kind, **json.loads(payload)})
        return lines

    def effects(self) -> list[dict[str, Any]]:
        return [line for line in self.fixture_lines() if line["kind"] == "effect"]

    # --- approvals ---------------------------------------------------------------------

    def pending(self, tool: str) -> tuple[str, float]:
        conversation = f"{time.time():.6f}"
        event = {
            "type": "app_mention",
            "channel": CHANNEL,
            "user": SLACK_APPROVER,
            "user_team": DM_ACCOUNT,
            "ts": conversation,
            "thread_ts": conversation,
            "text": f"<@{DM_BOT_USER}> [fake:gated-connector-tool "
            f"{CONNECTOR} {tool} {json.dumps(ARGS, separators=(',', ':'))}]",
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
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            (rows,) = self.target.sql(
                (
                    "SELECT id::text AS id, status, "
                    "extract(epoch from created_at)::float AS created FROM curie.approvals "
                    "WHERE conversation_id = :thread",
                    {"thread": conversation},
                )
            )
            if rows:
                verify(len(rows) == 1 and rows[0]["status"] == "pending", "expected one pending")
                return str(rows[0]["id"]), float(rows[0]["created"])
            time.sleep(2)
        raise HarnessError("the signed gated turn did not create an approval")

    def operator(self, approval_id: str) -> int:
        minted = self.target.curie(
            "cluster",
            "approvals",
            NAME,
            "--mint-operator-principal",
            OPERATOR,
            "--json",
        )
        verify(minted.returncode == 0, "the CLI could not mint the operator credential")
        token = json.loads(minted.stdout)["operator_principal"]["token"]
        target = self.target
        return run(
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
        ).returncode

    def console(self, approval_id: str, subject: str) -> None:
        cookie = self.target.pod_python(
            CONSOLE,
            {
                "tenant": self.harness.data["tenant_id"],
                "issuer": ISSUER,
                "subject": subject,
            },
        )
        status, _ = http(
            "POST",
            f"{self.api.base}/approvals/{approval_id}/resolve",
            body={"decision": "approved"},
            headers={
                "Origin": self.api.base,
                "Cookie": f"__Host-curie_console_session={cookie}",
            },
        )
        verify(status == 200, f"the OIDC console resolve returned {status}")

    def slack(self, approval_id: str) -> None:
        action = signed_request(
            self.signature,
            {
                "type": "block_actions",
                "user": {"id": SLACK_OTHER, "team_id": DM_ACCOUNT},
                "team": {"id": DM_ACCOUNT},
                "channel": {"id": CHANNEL},
                "actions": [{"action_id": APPROVE_ACTION_ID, "value": approval_id}],
                "message": {"ts": f"{time.time():.6f}"},
            },
        )
        secret = self.target.pod_python(
            POD_PRELUDE + "\nemit(get_settings().approval_chat_attester_secret)",
            {},
        )
        click = resolve_approval_action(
            body=action,
            decision="approved",
            resolver=SelectedApprovalAnswers(self.receiver, secret),
        )
        verify(click is not None and click.outcome.status_code == 200, "Slack decision refused")

    def decision(self, approval_id: str) -> dict[str, Any]:
        (rows,) = self.target.sql(
            (
                "SELECT status, proof_request, proof_approver, proof_destination_audience, "
                "extract(epoch from created_at)::float AS created, "
                "extract(epoch from resolved_at)::float AS resolved "
                "FROM curie.approvals WHERE id::text = :a",
                {"a": approval_id},
            )
        )
        verify(len(rows) == 1 and rows[0]["status"] == "approved", "the approval is not approved")
        row = dict(rows[0])
        request = row["proof_request"]
        verify(request["requester"] == REQUESTER, "wrong sealed requester")
        verify(
            request["connector"] == CONNECTOR and request["args_sha256"] == digest(ARGS),
            "wrong sealed connector or argument digest",
        )
        verify(
            row["proof_destination_audience"] == self.registration["audience"],
            "the sealed destination is not the connector registration's audience",
        )
        return row

    def resume_credentials(self, approval_id: str, since: float) -> dict[str, Any]:
        """The approved resume claim's caller token and grant, and the registered grant."""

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
                        "SELECT grant_jti::text AS jti, grant_exp, "
                        "redeemed_at IS NOT NULL AS spent "
                        "FROM curie.connector_approval_redemptions "
                        "WHERE approval_id::text = :a",
                        {"a": approval_id},
                    )
                )
                if rows and rows[0]["jti"] == claims["jti"]:
                    verify(not rows[0]["spent"], "the grant was spent before any dispatch")
                    verify(rows[0]["grant_exp"] == claims["exp"], "registered expiry differs")
                    return {"grant": grant, "caller": caller, "claims": claims}
            time.sleep(3)
        raise HarnessError("no approved resume registered its execution grant")

    def dispatch(self, credentials: dict[str, Any], bodies: list[str]) -> list[dict[str, Any]]:
        deployment, pod = self.connector_pod()
        del deployment
        result = self.target.exec_python(
            pod,
            CALLER_PROXY_CONTAINER,
            PROXY_CALL,
            {
                "caller": credentials["caller"],
                "grant": credentials["grant"],
                "bodies": bodies,
            },
            timeout=120,
        )
        verify(isinstance(result, list) and len(result) == len(bodies), "proxy call failed")
        return list(result)

    def approve(
        self, tool: str, resolve: Callable[[str], None], *, wait_s: float = 0
    ) -> dict[str, Any]:
        """Raise one approval for ``tool``, resolve it, and return its sealed row and grant."""

        approval_id, created = self.pending(tool)
        if wait_s:
            time.sleep(max(0.0, created + wait_s - time.time()))
            listed = self.api.ok("GET", f"/approvals/{approval_id}")
            verify(listed["status"] == "pending", "the approval left pending during the wait")
        decided = time.time()
        resolve(approval_id)
        row = self.decision(approval_id)
        credentials = self.resume_credentials(approval_id, decided - 2)
        verify(
            credentials["claims"]["tool"] == tool
            and credentials["claims"]["connector"] == CONNECTOR,
            "the resume grant names another tool",
        )
        return {"approval_id": approval_id, "row": row, **credentials}

    def applied(self, approved: dict[str, Any], tool: str) -> dict[str, Any]:
        before = len(self.effects())
        (answer,) = self.dispatch(approved, [mcp_call(tool, ARGS)])
        verify(
            answer["status"] == 200 and proof_code(answer["body"]) is None,
            f"the approved call was refused: {answer['status']} {answer['body'][:300]}",
        )
        effects = self.effects()
        verify(len(effects) == before + 1, f"{len(effects) - before} effects, not exactly one")
        effect = effects[-1]
        verify(
            effect["approval_id"] == approved["approval_id"]
            and effect["tool"] == tool
            and effect["role"] == "primary",
            "the effect names another approval",
        )
        verify(effect["requester"] == REQUESTER, "the signed requester is not the sealed one")
        return effect

    def refused(self, approved: dict[str, Any], tool: str, code: str) -> None:
        before = len(self.effects())
        (answer,) = self.dispatch(approved, [mcp_call(tool, ARGS)])
        verify(
            answer["status"] == 403 and proof_code(answer["body"]) == code,
            f"expected {code}, got {answer['status']} {answer['body'][:300]}",
        )
        verify(len(self.effects()) == before, "a refused call had an effect")

    # --- rows ----------------------------------------------------------------------------

    def setup(self, bundle: Path) -> None:
        self.registration = deploy_gate(self.harness, self.api, bundle)
        self.receiver = slack_receiver(self.harness, self.api)
        self.connector_pod()

    def operator_rows(self, rows: Rows) -> None:
        with rows.row("operator request pends over 60 s, then curie cluster approvals resolves it"):
            approved = self.approve(OPEN_TOOL, self._operator, wait_s=self.pending_s)
            row = approved["row"]
            verify(row["resolved"] - row["created"] > 60, "the approval pended 60 s or less")
            self.state["operator"] = approved
        with rows.row("exactly one effect follows the operator approval"):
            approved = self.state["operator"]
            self.state["operator_effect"] = self.applied(approved, OPEN_TOOL)
        with rows.row("the signed operator id equals the mint subject"):
            effect = self.state["operator_effect"]
            expected = {"kind": "operator", "issuer": OPERATOR_ISSUER, "subject": OPERATOR}
            verify(effect["approver"] == expected, f"signed approver {effect['approver']}")
            verify(
                self.state["operator"]["row"]["proof_approver"] == expected,
                "the sealed approver is not the minted operator",
            )
        with rows.row("an identical redemption retry returns identical bytes, no new effect"):
            approved = self.state["operator"]
            before = self.fixture_lines()
            (answer,) = self.dispatch(approved, [mcp_call(OPEN_TOOL, ARGS)])
            verify(
                answer["status"] == 403 and proof_code(answer["body"]) == "replay",
                f"the retry was not refused as a replay: {answer['body'][:300]}",
            )
            after = self.fixture_lines()
            outcomes = [line for line in after[len(before) :] if line["kind"] == "approval_outcome"]
            first = next(
                line
                for line in before
                if line["kind"] == "approval_outcome"
                and line.get("approval_id") == approved["approval_id"]
            )
            verify(
                len(outcomes) == 1 and outcomes[0]["assertion_sha256"] == first["assertion_sha256"],
                "the retry carried other assertion bytes",
            )
            verify(
                not [line for line in after[len(before) :] if line["kind"] == "effect"],
                "the retry had an effect",
            )
            (stored,) = self.target.sql(
                (
                    "SELECT assertion, nonce::text AS nonce, expires_at FROM "
                    "curie.connector_approval_redemptions WHERE approval_id::text = :a",
                    {"a": approved["approval_id"]},
                )
            )
            verify(
                len(stored) == 1
                and hashlib.sha256(stored[0]["assertion"].encode()).hexdigest()
                == first["assertion_sha256"],
                "the persisted bytes differ",
            )
            signed = token_claims(stored[0]["assertion"])
            verify(
                signed["jti"] == stored[0]["nonce"] and signed["exp"] == stored[0]["expires_at"],
                "the persisted nonce or expiry is not the assertion's",
            )

    def control_rows(self, rows: Rows) -> None:
        cases = [
            (
                "replay on a second replica is refused replay",
                "replay",
                {"X-Curie-Workload": "workload", "X-Curie-Approval": "approval"},
                None,
                REPLICA_PORT,
            ),
            (
                "a missing assertion is refused missing",
                "missing",
                {"X-Curie-Workload": "workload"},
                None,
                8000,
            ),
            (
                "different arguments with a fresh proof are refused digest_mismatch",
                "digest_mismatch",
                {"X-Curie-Workload": "workload", "X-Curie-Approval": "fresh"},
                mcp_call(OPEN_TOOL, OTHER_ARGS),
                8000,
            ),
            (
                "an expired assertion is refused expired",
                "expired",
                {"X-Curie-Workload": "workload", "X-Curie-Approval": "expired"},
                None,
                8000,
            ),
            (
                "a workload token in the approval slot is refused wrong_type",
                "wrong_type",
                {"X-Curie-Workload": "workload", "X-Curie-Approval": "workload"},
                None,
                8000,
            ),
            (
                "an approval token in the workload slot is refused wrong_type",
                "wrong_type",
                {"X-Curie-Workload": "fresh"},
                None,
                8000,
            ),
        ]
        results: dict[str, dict[str, Any]] = {}
        effects_before = effects_after = -1
        failure = ""
        try:
            approved = self.state["operator"]
            effects_before = len(self.effects())
            deployment, pod = self.connector_pod()
            peek = self.target.exec_python(
                pod,
                connector_server_container(deployment),
                DIRECT_CALLS,
                {"state": STATE_PATH, "tokens": {}, "cases": []},
            )
            workload = token_claims(peek["workload"])
            minted = self.target.pod_python(
                MINT,
                {
                    "tenant_id": workload["tenant_id"],
                    "aud": workload["aud"],
                    "sub": workload["sub"],
                    "approval_id": approved["approval_id"],
                    "approved_at": int(approved["row"]["resolved"]),
                    "tool": OPEN_TOOL,
                    "args_sha256": digest(ARGS),
                    "approver": {
                        "kind": "operator",
                        "issuer": OPERATOR_ISSUER,
                        "subject": OPERATOR,
                    },
                    "requester": REQUESTER,
                },
            )
            answer = self.target.exec_python(
                pod,
                connector_server_container(deployment),
                DIRECT_CALLS,
                {
                    "state": STATE_PATH,
                    "tokens": minted,
                    "cases": [
                        {"id": title, "headers": headers, "body": body, "port": port}
                        for title, _, headers, body, port in cases
                    ],
                },
            )
            results = {item["case"]: item for item in answer["results"]}
            effects_after = len(self.effects())
        except Exception as error:  # noqa: BLE001 - reported on every control row
            failure = str(error)
        for title, code, *_ in cases:
            with rows.row(title):
                verify(not failure, failure or "control setup failed")
                got = results.get(title, {})
                verify(
                    got.get("status") == 403 and got.get("code") == code,
                    f"got {got.get('status')} {got.get('code')}",
                )
                verify(effects_after == effects_before, "a refused control had an effect")

    def person_rows(self, rows: Rows) -> None:
        with rows.row("the signed OIDC console kind and subject equal the authenticated actor"):
            approved = self.approve(OPEN_TOOL, lambda a: self.console(a, DANA))
            effect = self.applied(approved, OPEN_TOOL)
            actor = {"kind": "oidc", "issuer": ISSUER, "subject": DANA}
            verify(approved["row"]["proof_approver"] == actor, "the sealed approver differs")
            verify(effect["approver"] == actor, f"signed approver {effect['approver']}")
        with rows.row("the signed Slack kind and subject equal the authenticated actor"):
            approved = self.approve(OPEN_TOOL, self.slack)
            effect = self.applied(approved, OPEN_TOOL)
            actor = {"kind": "slack", "issuer": ISSUER, "subject": BOB}
            verify(approved["row"]["proof_approver"] == actor, "the sealed approver differs")
            verify(effect["approver"] == actor, f"signed approver {effect['approver']}")
        with rows.row("a human-only policy refuses an operator approval, no effect"):
            approved = self.approve(STRICT_TOOL, self._operator)
            verify(approved["row"]["proof_approver"]["kind"] == "operator", "not an operator")
            self.refused(approved, STRICT_TOOL, "identity_policy")
        with rows.row("a distinct-person policy refuses linked accounts of one person, no effect"):
            approved = self.approve(STRICT_TOOL, lambda a: self.console(a, ALICE))
            approver = approved["row"]["proof_approver"]
            verify(
                approver == {"kind": "oidc", "issuer": ISSUER, "subject": ALICE},
                f"the approver is not the requester's linked console account: {approver}",
            )
            self.refused(approved, STRICT_TOOL, "identity_policy")
        with rows.row("the distinct-person policy admits a different human (control)"):
            approved = self.approve(STRICT_TOOL, self.slack)
            effect = self.applied(approved, STRICT_TOOL)
            verify(
                effect["approver"] == {"kind": "slack", "issuer": ISSUER, "subject": BOB},
                "the admitted approver is not the Slack approver",
            )

    def _operator(self, approval_id: str) -> None:
        verify(self.operator(approval_id) == 0, "the listed operator could not resolve")


def scenario(harness: ApprovalHarness, image: str, pending_s: float, rows: Rows) -> None:
    roster = copy.deepcopy(DEFAULT_ROSTER)
    roster["senders"][SLACK_APPROVER.lower()] = roster["senders"]["alice@example.test"]
    roster["senders"][SLACK_OTHER.lower()] = roster["senders"]["bob@example.test"]
    with tempfile.TemporaryDirectory(prefix=NAME) as directory:
        bundle = fixture_bundle(Path(directory), image)
        harness.up([NAME], bundle, roster)
        with harness.api() as api:
            run_ = Scenario(harness, api, pending_s)
            run_.setup(bundle)
            print("installed: gated hosted connector serving both approval tools", flush=True)
            run_.operator_rows(rows)
            run_.control_rows(rows)
            run_.person_rows(rows)


def sandbox_controller_present(context: str) -> bool:
    found = run(
        [
            "kubectl",
            "--context",
            context,
            "-n",
            "agent-sandbox-system",
            "get",
            "deployment",
            "agent-sandbox-controller",
            "--ignore-not-found",
            "-o",
            "name",
        ],
        check=False,
    )
    return found.returncode == 0 and bool(found.stdout.strip())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="a disposable Kubernetes context")
    parser.add_argument("--curie-bin", default="curie", help="a curie CLI built from the candidate")
    parser.add_argument("--image-tag", default=NAME, help="tag of the candidate API and worker")
    parser.add_argument("--registry", default="", help="candidate image registry prefix")
    parser.add_argument(
        "--pending-seconds",
        type=float,
        default=65,
        help="how long the operator row's request stays pending (over 60)",
    )
    args = parser.parse_args()
    if args.pending_seconds <= 60:
        parser.error("--pending-seconds must be over 60")
    target = Target(
        context=args.context,
        namespace=NAMESPACE,
        release=NAME,
        curie_bin=args.curie_bin,
        chart=REPO / "charts/curie",
    )
    kube = ["kubectl", "--context", args.context]
    policies = [
        f"{NAME}-{name}"
        for name in (
            "runner-resources",
            "runner-claim-cleanup",
            "worker-secrets",
        )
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
            harness = ApprovalHarness(target, State(Path(directory)))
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
            scenario(
                harness, f"{registry}curie-worker:{args.image_tag}", args.pending_seconds, rows
            )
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
