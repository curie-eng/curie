#!/usr/bin/env python3
"""ADR 0297 run 5 acceptance: a source-sensitive request needs its revision acknowledged.

Installs its own release in a fresh namespace of the disposable ``--context``
and deploys an agent whose hosted connector runs
``connector_source_ack_fixture.py`` on the candidate worker image. The
connector's preparation tool signs ``cat2`` tickets with a key registered as the
route's ``source_ticket_signer``; the route has only that signer, explicit
``approvers.users`` and the gated tool in ``proof_required_tools``. Every
request starts from a signed Slack requester turn through the gateway's HTTP
receiver (no live Slack): one turn calls the preparation tool, the next calls
the gated tool with the returned ticket. Approved resumes are dispatched
through the caller proxy with the resumed sandbox's own credentials, and the
receiver checks the acknowledged revision with ``curie_connector_auth``.

Prints one PASS or FAIL line per acceptance row, removes everything it created,
and exits nonzero when any row failed.

Images: ``<registry>curie-api:<tag>``, ``<registry>curie-worker:<tag>``,
``<registry>curie-dispatcher:<tag>`` (the channel gateway) and
``<registry>curie-runner:<tag>`` built from the candidate commit must be
pullable (or preloaded, with no ``--registry``).
"""

from __future__ import annotations

import argparse
import base64
import copy
import json
import secrets
import shutil
import signal
import tempfile
import time
import traceback
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

import approver_ticket_driver as tickets
from connector_approval import (
    CONSOLE,
    PROXY_CALL,
    Rows,
    grant_claims,
    mcp_call,
    proof_code,
    sandbox_controller_present,
    verify,
)
from connector_decision import SlackDirectory, signed_request
from curie_channel_gateway.slack.approval_actions import (
    APPROVE_ACTION_ID,
    SOURCE_ACK_ACTION_ID,
    SOURCE_ACK_BLOCK_ID,
    SOURCE_ACK_LABEL,
    resolve_approval_action,
    source_ack_value,
)
from curie_channel_gateway.slack.http_receiver import (
    HttpReceiverBindingV1,
    HttpReceiverScopeV1,
    SelectedApprovalAnswers,
    build_http_receiver_runtime,
)
from curie_internal.approver_ticket import parse_ticket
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
from nacl.signing import SigningKey
from slack_sdk.signature import SignatureVerifier

NAME = "connector-source-ack"
NAMESPACE = f"test-{NAME}"
CHANNEL = "C0EXAMPLESOURCEACK"
OPERATOR = "U0EXAMPLESOURCEOPR"
INSTALLATION = "urn:curie:installation:7b1d2e44-0c3a-4f8e-9a61-2d5c8e7f1b30"
OPERATOR_ISSUER = INSTALLATION + ":operator"
ROUTE = "source-ack"
CONNECTOR = "ledger"
PREPARE_TOOL = "prepare_entry"
TOOL = "post_entry"
GATE = tickets.live_tool(CONNECTOR, TOOL)
KEY_ID = "source-signer-1"
ARGS = {"entry": "acme-42", "units": 3}
REVISION = "doc-7f3a91c2"
WRONG_REVISION = "doc-0000000"
KINDS = ["slack", "oidc", "operator"]
STATE_PATH = "/fixture-state"
BUNDLE = REPO / "examples/weather"
FIXTURE = Path(__file__).with_name("connector_source_ack_fixture.py")
ALICE = DEFAULT_ROSTER["senders"]["alice@example.test"]["subject"]
BOB = DEFAULT_ROSTER["senders"]["bob@example.test"]["subject"]
DANA = DEFAULT_ROSTER["senders"]["dana@example.test"]["subject"]
REQUESTER = {"kind": "slack", "issuer": ISSUER, "subject": ALICE}
REFUSED_LOG = "HTTP invocation refused before further execution"


def b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def payload_of(ticket: str) -> dict[str, Any]:
    return dict(json.loads(b64url_decode(ticket.split(".")[1])))


def altered(ticket: str, **changes: Any) -> str:
    """``ticket`` with its payload rewritten and its original signature kept."""

    prefix, _, signature = ticket.split(".")
    claims = {**payload_of(ticket), **changes}
    body = json.dumps(claims, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return ".".join((prefix, b64url(body.encode("ascii")), signature))


class SourceHarness(Harness):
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


def fixture_bundle(directory: Path, image: str, seed_hex: str) -> Path:
    """The weather bundle with its connectors replaced by the source receiver."""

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
                "import os; exec(compile(os.environ['SOURCE_FIXTURE_SOURCE'], "
                "'connector_source_ack_fixture.py', 'exec'), {'__name__': '__main__'})"
            ),
        ],
        "port": 8000,
        "workload_proof_verification": True,
        "scratch": {"path": STATE_PATH, "size_limit": "16Mi"},
        "env": {
            "SOURCE_FIXTURE_SOURCE": source,
            "SOURCE_FIXTURE_PREPARE_TOOL": PREPARE_TOOL,
            "SOURCE_FIXTURE_CONNECTOR": CONNECTOR,
            "SOURCE_FIXTURE_ROUTE": ROUTE,
            "SOURCE_FIXTURE_KEY_ID": KEY_ID,
            # A per-run throwaway key; it signs nothing outside this namespace.
            "SOURCE_FIXTURE_SIGNER_SEED": seed_hex,
            "SOURCE_FIXTURE_KINDS": json.dumps(KINDS),
            "SOURCE_FIXTURE_STATE": STATE_PATH,
        },
    }
    (dest / "connectors.yaml").write_text(
        json.dumps({"connectors": {CONNECTOR: spec}}, indent=2), encoding="utf-8"
    )
    return dest


def route_binding(signer: dict[str, str] | None) -> dict[str, Any]:
    binding: dict[str, Any] = {
        "resolution": {"kind": "slack", "address": CHANNEL},
        "approvers": {"users": [OPERATOR, SLACK_OTHER, f"oidc:{ISSUER} {DANA}"]},
        "proof_required_tools": [GATE],
    }
    if signer is not None:
        binding["source_ticket_signer"] = signer
    return binding


def deploy_gate(harness: SourceHarness, api: Api, bundle: Path, signer: dict[str, str]) -> Any:
    """Require proof, gate the tool to the route, then register the source signer."""

    target = harness.target
    agent_id = harness.agent_entry(NAME)["agent_id"]
    registration = api.ok(
        "PUT", f"/agents/{agent_id}/connectors/{CONNECTOR}", {"proof_required": True}
    )
    verify(registration["proof_required"] is True, "the connector did not require proof")
    api.ok("PATCH", f"/agents/{agent_id}", {"approval_routes": {ROUTE: route_binding(None)}})
    manifest = json.loads((bundle / tickets.MANIFEST_PATH).read_text())
    data = tickets.bundle_archive(bundle, tickets.gated_manifest(manifest, [(GATE, ROUTE)]))
    version = api.ok(
        "POST",
        f"/agents/{agent_id}/versions",
        {"version_label": NAME, "created_by": "identity-e2e"},
    )
    body, content_type = tickets.multipart("file", "bundle.tar.gz", data, "application/gzip")
    status, _ = http(
        "PUT",
        f"{api.base}/agents/{agent_id}/versions/{version['id']}/bundle",
        raw=body,
        headers={"X-API-Key": target.platform_key(), "Content-Type": content_type},
    )
    verify(status == 201, f"uploading the gated bundle returned {status}")
    # The signer write checks every active deployment's bundle, so the gated
    # version replaces the serving one in each environment the agent serves in.
    serving: dict[str, dict[str, Any]] = {}
    for item in api.ok("GET", f"/deployments?agent_id={agent_id}"):
        if item["status"] == "active":
            serving[str(item["environment"])] = item
    for environment in sorted(serving) or ["prod"]:
        workspace = bool(serving.get(environment, {}).get("workspace_enabled"))
        api.ok(
            "POST",
            "/deployments",
            {
                "agent_id": agent_id,
                "version_id": version["id"],
                "environment": environment,
                "workspace_enabled": workspace,
            },
        )
    for item in api.ok("GET", f"/deployments?agent_id={agent_id}"):
        if item["status"] == "active" and item["version_id"] != version["id"]:
            api.ok("DELETE", f"/deployments/{item['id']}")
    live = {
        str(item["version_id"])
        for item in api.ok("GET", f"/deployments?agent_id={agent_id}")
        if item["status"] == "active"
    }
    verify(live == {str(version["id"])}, f"the agent still serves {sorted(live)}")
    agent = api.ok("GET", f"/agents/{agent_id}")
    if agent["connector_requester_identity"] is not True:
        api.ok(
            "PATCH",
            f"/agents/{agent_id}",
            {
                "connector_requester_identity": True,
                "connector_requester_identity_expected_version": agent[
                    "connector_requester_identity_version"
                ],
            },
        )
        agent = api.ok("GET", f"/agents/{agent_id}")
    api.ok(
        "PATCH",
        f"/agents/{agent_id}",
        {
            "approval_routes": {ROUTE: route_binding(signer)},
            "approval_routes_expected_version": agent["connector_requester_identity_version"],
        },
    )
    stored = api.ok("GET", f"/agents/{agent_id}")["approval_routes"][ROUTE]
    verify(stored.get("source_ticket_signer") == signer, "the signer did not read back")
    verify("approver_ticket" not in stored, "the route also names an approver_ticket")
    return registration


def slack_receiver(harness: SourceHarness, api: Api) -> Any:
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


class Scenario:
    def __init__(self, harness: SourceHarness, api: Api, signing_key: SigningKey) -> None:
        self.harness = harness
        self.target = harness.target
        self.api = api
        self.signing_key = signing_key
        self.signature = SignatureVerifier(secrets.token_hex(32))
        self.receiver: Any = None
        self.registration: dict[str, Any] = {}
        self.state: dict[str, Any] = {}

    # --- cluster reads -----------------------------------------------------------------

    def connector_pod(self) -> tuple[dict[str, Any], str]:
        deadline = time.monotonic() + 300
        wanted = json.dumps([TOOL], separators=(",", ":"))
        while time.monotonic() < deadline:
            try:
                deployment = self.harness.connector_deployment(NAME, CONNECTOR)
            except HarnessError:
                time.sleep(3)
                continue
            server = connector_server_container(deployment)
            env = {
                item["name"]: item.get("value")
                for container in deployment["spec"]["template"]["spec"]["containers"]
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
        raise HarnessError("the source connector never served the gated tool")

    def fixture_lines(self, kinds: tuple[str, ...]) -> list[dict[str, Any]]:
        deployment, pod = self.connector_pod()
        logs = self.target.kubectl("logs", pod, "-c", connector_server_container(deployment)).stdout
        lines = []
        for line in logs.splitlines():
            kind, _, payload = line.partition(" ")
            if kind in kinds:
                lines.append({"kind": kind, **json.loads(payload)})
        return lines

    def effects(self) -> list[dict[str, Any]]:
        return self.fixture_lines(("effect",))

    def slack_posts(self) -> list[dict[str, Any]]:
        return [r for r in self.harness.records() if r.get("type") == "slack_post"]

    # --- requests ------------------------------------------------------------------------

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

    def prepare(
        self,
        *,
        flagged: bool,
        approvers: list[dict[str, str]] | None = None,
    ) -> tuple[str, dict[str, Any]]:
        """One preparation turn; the ticket the connector returned and its verified claims."""

        seen = {line["ticket"] for line in self.fixture_lines(("prepared",))}
        request = {
            "tool": TOOL,
            "arguments": ARGS,
            "requester": {"issuer": ISSUER, "subject": ALICE},
            "ai_transcribed": flagged,
            "source_revision": REVISION if flagged else None,
            "approvers": approvers or [],
        }
        self.turn(
            f"[fake:connector-tool {CONNECTOR} {PREPARE_TOOL} "
            f"{json.dumps(request, separators=(',', ':'))}]"
        )
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            fresh = [
                line for line in self.fixture_lines(("prepared",)) if line["ticket"] not in seen
            ]
            if fresh:
                verify(len(fresh) == 1, "one preparation turn signed more than one ticket")
                ticket = str(fresh[0]["ticket"])
                claims = parse_ticket(ticket, public_key=self.signing_key.verify_key)
                return ticket, claims.model_dump(mode="json")
            time.sleep(3)
        raise HarnessError("the preparation turn returned no ticket")

    def gated(self, ticket: str | None) -> tuple[str, float]:
        arguments = dict(ARGS)
        if ticket is not None:
            arguments["approval_ticket"] = ticket
        started = time.time()
        conversation = self.turn(
            f"[fake:gated-connector-tool {CONNECTOR} {TOOL} "
            f"{json.dumps(arguments, separators=(',', ':'))}]"
        )
        return conversation, started

    def pending(self, conversation: str) -> str:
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
        raise HarnessError("the gated turn did not create an approval")

    def refused_creation(self, conversation: str, started: float) -> None:
        """The gated turn ends refused and no approval row exists for it."""

        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            if any(REFUSED_LOG in entry["message"] for entry in self.harness.worker_log(started)):
                break
            time.sleep(3)
        else:
            raise HarnessError("the worker never reported the refused approval request")
        (rows,) = self.target.sql(
            (
                "SELECT count(*)::int AS n FROM curie.approvals WHERE conversation_id = :thread",
                {"thread": conversation},
            )
        )
        verify(rows[0]["n"] == 0, f"{rows[0]['n']} approval rows exist for a refused request")

    def row(self, approval_id: str) -> dict[str, Any]:
        (rows,) = self.target.sql(
            (
                "SELECT status, resolved_by, source_provenance, proof_source_ack, proof_approver, "
                "granted_arguments FROM curie.approvals WHERE id::text = :a",
                {"a": approval_id},
            )
        )
        verify(len(rows) == 1, "the approval row is missing")
        return dict(rows[0])

    # --- resolve attempts ----------------------------------------------------------------

    def operator_token(self) -> str:
        if "operator_token" not in self.state:
            minted = self.target.curie(
                "cluster", "approvals", NAME, "--mint-operator-principal", OPERATOR, "--json"
            )
            verify(minted.returncode == 0, "the CLI could not mint the operator credential")
            self.state["operator_token"] = json.loads(minted.stdout)["operator_principal"]["token"]
        return str(self.state["operator_token"])

    def operator(self, approval_id: str, revision: str | None = None) -> tuple[int, str]:
        """The listed operator's CLI resolve: its exit code and its output, for diagnosis."""
        target = self.target
        extra = [] if revision is None else ["--source-revision", revision]
        done = run(
            [
                target.curie_bin,
                "cluster",
                "approvals",
                NAME,
                "--resolve",
                approval_id,
                *extra,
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
                "CURIE_APPROVAL_PRINCIPAL_TOKEN": self.operator_token(),
            },
            cwd=REPO,
        )
        return done.returncode, (done.stdout + done.stderr).strip()[-600:]

    def _ok_operator(self, approval_id: str, revision: str | None) -> None:
        code, output = self.operator(approval_id, revision)
        verify(code == 0, f"the operator resolve exited {code}: {output}")

    def console(self, approval_id: str, revision: str | None = None) -> tuple[int, Any]:
        if "console_cookie" not in self.state:
            self.state["console_cookie"] = self.target.pod_python(
                CONSOLE,
                {"tenant": self.harness.data["tenant_id"], "issuer": ISSUER, "subject": DANA},
            )
        body: dict[str, Any] = {"decision": "approved"}
        if revision is not None:
            body["source_revision"] = revision
        return http(
            "POST",
            f"{self.api.base}/approvals/{approval_id}/resolve",
            body=body,
            headers={
                "Origin": self.api.base,
                "Cookie": f"__Host-curie_console_session={self.state['console_cookie']}",
            },
        )

    def slack(self, approval_id: str, checked: str | None) -> int:
        """Click Approve on the card; ``checked`` is the checkbox value, None when unchecked."""

        action: dict[str, Any] = {
            "type": "block_actions",
            "user": {"id": SLACK_OTHER, "team_id": DM_ACCOUNT},
            "team": {"id": DM_ACCOUNT},
            "channel": {"id": CHANNEL},
            "actions": [{"action_id": APPROVE_ACTION_ID, "value": approval_id}],
            "message": {"ts": f"{time.time():.6f}"},
            "state": {
                "values": {
                    SOURCE_ACK_BLOCK_ID: {
                        SOURCE_ACK_ACTION_ID: {
                            "type": "checkboxes",
                            "selected_options": []
                            if checked is None
                            else [{"value": checked, "text": {"type": "mrkdwn", "text": "x"}}],
                        }
                    }
                }
            },
        }
        if "attester" not in self.state:
            self.state["attester"] = self.target.pod_python(
                POD_PRELUDE + "\nemit(get_settings().approval_chat_attester_secret)", {}
            )
        click = resolve_approval_action(
            body=signed_request(self.signature, action),
            decision="approved",
            resolver=SelectedApprovalAnswers(self.receiver, self.state["attester"]),
        )
        verify(click is not None, "the Slack click was not handled")
        return int(click.outcome.status_code)

    # --- approved execution --------------------------------------------------------------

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

    def applied(self, approval_id: str, ticket: str, since: float) -> dict[str, Any]:
        credentials = self.resume_credentials(approval_id, since)
        verify(credentials["claims"]["tool"] == TOOL, "the resume grant names another tool")
        before = len(self.effects())
        deployment, pod = self.connector_pod()
        del deployment
        (answer,) = self.target.exec_python(
            pod,
            CALLER_PROXY_CONTAINER,
            PROXY_CALL,
            {
                "caller": credentials["caller"],
                "grant": credentials["grant"],
                "bodies": [mcp_call(TOOL, {**ARGS, "approval_ticket": ticket})],
            },
            timeout=120,
        )
        verify(
            answer["status"] == 200 and proof_code(answer["body"]) is None,
            f"the approved call was refused: {answer['status']} {answer['body'][:300]}",
        )
        effects = self.effects()
        verify(len(effects) == before + 1, f"{len(effects) - before} effects, not exactly one")
        effect = effects[-1]
        verify(effect["approval_id"] == approval_id, "the effect names another approval")
        verify(effect["requester"] == REQUESTER, "the signed requester is not the sealed one")
        return effect

    def approve_flagged(
        self, resolve: Callable[[str], None], approver: dict[str, str]
    ) -> dict[str, Any]:
        ticket, claims = self.prepare(flagged=True)
        verify(claims["approvers"] == [], "the preparation signed approvers")
        conversation, _ = self.gated(ticket)
        approval_id = self.pending(conversation)
        decided = time.time()
        resolve(approval_id)
        row = self.row(approval_id)
        verify(row["status"] == "approved", f"the approval is {row['status']}")
        verify(row["proof_source_ack"] == {"source_revision": REVISION}, "wrong stored ack")
        verify(row["proof_approver"] == approver, f"sealed approver {row['proof_approver']}")
        effect = self.applied(approval_id, ticket, decided - 2)
        verify(effect["approver"] == approver, f"signed approver {effect['approver']}")
        verify(
            effect["source_ack"] == REVISION and effect["required_source_revision"] == REVISION,
            f"the connector saw source_ack {effect['source_ack']!r}",
        )
        return {"claims": claims, "approval_id": approval_id}

    # --- rows ----------------------------------------------------------------------------

    def setup(self, bundle: Path, signer: dict[str, str]) -> None:
        self.registration = deploy_gate(self.harness, self.api, bundle, signer)
        self.receiver = slack_receiver(self.harness, self.api)
        self.connector_pod()

    def flagged_rows(self, rows: Rows) -> None:
        with rows.row("the connector returns a signed flagged preparation"):
            ticket, claims = self.prepare(flagged=True)
            verify(ticket.startswith("cat2."), "the preparation is not a cat2 ticket")
            verify(
                claims["version"] == 2
                and claims["ai_transcribed"] is True
                and claims["source_revision"] == REVISION
                and claims["approvers"] == []
                and claims["tool"] == TOOL
                and claims["route"] == ROUTE,
                f"unexpected signed claims {claims}",
            )
            self.state["flagged_ticket"] = ticket
        with rows.row("the Slack card shows the signed revision and an unchecked source control"):
            posted = len(self.slack_posts())
            conversation, _ = self.gated(self.state["flagged_ticket"])
            approval_id = self.pending(conversation)
            self.state["flagged_id"] = approval_id
            row = self.row(approval_id)
            provenance = row["source_provenance"]
            verify(
                provenance["ai_transcribed"] is True
                and provenance["source_revision"] == REVISION
                and provenance["key_id"] == KEY_ID,
                f"the creation snapshot is {provenance}",
            )
            card = self._card(approval_id, posted)
            text = json.dumps(card)
            verify(REVISION in text, "the card does not show the signed revision")
            control = next(
                (
                    element
                    for block in card
                    if block.get("block_id") == SOURCE_ACK_BLOCK_ID
                    for element in block.get("elements") or []
                    if element.get("action_id") == SOURCE_ACK_ACTION_ID
                ),
                None,
            )
            verify(control is not None, "the card has no source acknowledgement control")
            verify(control["type"] == "checkboxes", "the control is not a checkbox")
            verify(not control.get("initial_options"), "the control starts checked")
            verify(SOURCE_ACK_LABEL in json.dumps(control), "the control label is wrong")
        with rows.row("bare and wrong-revision approval attempts leave the request pending"):
            approval_id = self.state["flagged_id"]
            cli = {
                "cli without --source-revision": self.operator(approval_id),
                "cli with a wrong revision": self.operator(approval_id, WRONG_REVISION),
            }
            for name, (code, output) in cli.items():
                verify(
                    code != 0 and "source_ack_required" in output,
                    f"{name} was not refused for its acknowledgement: {output}",
                )
            outcomes = {
                **{name: code for name, (code, _) in cli.items()},
                "Slack unchecked": self.slack(approval_id, None),
                "Slack checked for another revision": self.slack(
                    approval_id, source_ack_value(WRONG_REVISION)
                ),
                "console without a revision": self.console(approval_id)[0],
                "console with a wrong revision": self.console(approval_id, WRONG_REVISION)[0],
            }
            accepted = [name for name, code in outcomes.items() if code in (0, 200)]
            verify(not accepted, f"accepted: {accepted}")
            http_codes = {k: v for k, v in outcomes.items() if not k.startswith("cli")}
            verify(all(code == 403 for code in http_codes.values()), f"codes {http_codes}")
            row = self.row(approval_id)
            verify(
                row["status"] == "pending" and row["resolved_by"] is None,
                f"the request is {row['status']}",
            )
        with rows.row(
            "a checked Slack acknowledgement approves and the connector sees the revision"
        ):
            approval_id = self.state["flagged_id"]
            decided = time.time()
            status = self.slack(approval_id, source_ack_value(REVISION))
            verify(status == 200, f"the checked click returned {status}")
            row = self.row(approval_id)
            bob = {"kind": "slack", "issuer": ISSUER, "subject": BOB}
            verify(row["status"] == "approved", f"the approval is {row['status']}")
            verify(row["proof_source_ack"] == {"source_revision": REVISION}, "wrong stored ack")
            effect = self.applied(approval_id, self.state["flagged_ticket"], decided - 2)
            verify(effect["approver"] == bob, f"signed approver {effect['approver']}")
            verify(effect["source_ack"] == REVISION, f"the connector saw {effect['source_ack']!r}")
            self.state["empty_approvers"] = [payload_of(self.state["flagged_ticket"])["approvers"]]
        with rows.row("an OIDC console approval with the revision reaches the connector"):
            approved = self.approve_flagged(
                lambda a: self._ok_console(a), {"kind": "oidc", "issuer": ISSUER, "subject": DANA}
            )
            self.state["empty_approvers"].append(approved["claims"]["approvers"])
        with rows.row("the listed CLI operator with --source-revision reaches the connector"):
            approved = self.approve_flagged(
                lambda a: self._ok_operator(a, REVISION),
                {"kind": "operator", "issuer": OPERATOR_ISSUER, "subject": OPERATOR},
            )
            self.state["empty_approvers"].append(approved["claims"]["approvers"])
        with rows.row("a signed empty approvers array permits the explicit-users resolution"):
            verify(
                self.state.get("empty_approvers") == [[], [], []],
                f"approved with signed approvers {self.state.get('empty_approvers')}",
            )

    def refusal_rows(self, rows: Rows) -> None:
        with rows.row("a signed nonempty approvers array refuses creation"):
            ticket, claims = self.prepare(
                flagged=True, approvers=[{"issuer": ISSUER, "subject": DANA}]
            )
            verify(len(claims["approvers"]) == 1, "the preparation did not sign one approver")
            self.refused_creation(*self.gated(ticket))
        with rows.row("a signed unflagged preparation approves without acknowledgement"):
            ticket, claims = self.prepare(flagged=False)
            verify(
                claims["ai_transcribed"] is False and claims["source_revision"] is None,
                f"unexpected signed claims {claims}",
            )
            conversation, _ = self.gated(ticket)
            approval_id = self.pending(conversation)
            decided = time.time()
            self._ok_operator(approval_id, None)
            row = self.row(approval_id)
            verify(row["status"] == "approved", f"the approval is {row['status']}")
            verify(row["proof_source_ack"] is None, "an unflagged approval stored an ack")
            effect = self.applied(approval_id, ticket, decided - 2)
            verify(
                effect["source_ack"] is None and effect["required_source_revision"] is None,
                f"the connector saw {effect['source_ack']!r}",
            )
        with rows.row("a removed ticket cannot clear the flag"):
            self.refused_creation(*self.gated(None))
        with rows.row("an altered ticket cannot clear the flag"):
            ticket, _ = self.prepare(flagged=True)
            forged = altered(ticket, ai_transcribed=False, source_revision=None)
            self.refused_creation(*self.gated(forged))

    def _ok_console(self, approval_id: str) -> None:
        status, _ = self.console(approval_id, REVISION)
        verify(status == 200, f"the console resolve returned {status}")

    def _card(self, approval_id: str, after: int) -> list[dict[str, Any]]:
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            for post in self.slack_posts()[after:]:
                blocks = post.get("blocks") or []
                if post.get("channel") == CHANNEL and approval_id in json.dumps(blocks):
                    return list(blocks)
            time.sleep(3)
        raise HarnessError("no approval card was posted for the request")


def scenario(harness: SourceHarness, image: str, rows: Rows) -> None:
    roster = copy.deepcopy(DEFAULT_ROSTER)
    roster["senders"][SLACK_APPROVER.lower()] = roster["senders"]["alice@example.test"]
    roster["senders"][SLACK_OTHER.lower()] = roster["senders"]["bob@example.test"]
    signing_key = SigningKey.generate()
    signer = {
        "connector": CONNECTOR,
        "tool": TOOL,
        "key_id": KEY_ID,
        "public_key": b64url(bytes(signing_key.verify_key)),
    }
    with tempfile.TemporaryDirectory(prefix=NAME) as directory:
        bundle = fixture_bundle(Path(directory), image, bytes(signing_key).hex())
        harness.up([NAME], bundle, roster)
        with harness.api() as api:
            run_ = Scenario(harness, api, signing_key)
            run_.setup(bundle, signer)
            print("installed: source signer route and gated hosted connector", flush=True)
            run_.flagged_rows(rows)
            run_.refusal_rows(rows)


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
            harness = SourceHarness(target, State(Path(directory)))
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
                # The channel gateway renders the card's acknowledgement control.
                "dispatcher.image.repository": registry + "curie-dispatcher",
                "dispatcher.image.tag": args.image_tag,
                "dispatcher.image.pullPolicy": pull,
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
            scenario(harness, f"{registry}curie-worker:{args.image_tag}", rows)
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
