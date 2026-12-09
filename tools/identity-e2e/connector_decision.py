#!/usr/bin/env python3
"""Exercise protected approval decisions in an isolated candidate release."""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import secrets
import signal
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import approver_ticket_driver as tickets
from curie_api.connector_proofs import connector_audience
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
from identity_e2e import Harness, HarnessError, State
from identity_target import POD_PRELUDE, REPO, Api, Target, b64url_decode, http, run
from slack_bolt.middleware.request_verification import RequestVerification
from slack_bolt.request import BoltRequest
from slack_bolt.response import BoltResponse
from slack_sdk import WebClient
from slack_sdk.signature import SignatureVerifier

NAME = "connector-decision"
NAMESPACE = f"test-{NAME}"
CHANNEL = "C0EXAMPLEDECISION"
OPERATOR = "U0EXAMPLEOPR"
OUTSIDER = "U0EXAMPLEUNLISTED"
INSTALLATION = "urn:curie:installation:77e53a16-9c60-4abe-8e71-55d0aff41a57"
ROUTE = "connector-decision"
GATE = tickets.live_tool(tickets.CONNECTOR, tickets.TOOL)
ARGS = {"query": "acme"}
BUNDLE = REPO / "examples/weather"


def verify(condition: bool, stage: str) -> None:
    if not condition:
        raise HarnessError(stage)


class SlackDirectory(WebClient):
    """The fixture represents Slack's auth.test response for one app installation."""

    def auth_test(self, **_: Any) -> Any:
        return {
            "ok": True, "team_id": DM_ACCOUNT, "user_id": DM_BOT_USER,
            "bot_id": "B0EXAMPLEBOT", "is_enterprise_install": False,
        }


class DecisionHarness(Harness):
    def _dm_receivers(self, api: Api, tenant_id: str) -> list[dict[str, Any]]:
        installation = api.ok("POST", "/provider-installations", {
            "provider": "slack", "external_account_id": DM_ACCOUNT, "tenant_id": tenant_id,
        })
        declared = api.ok("GET", f"/channel-identities?provider=slack&tenant_id={tenant_id}")
        identity = next(item for item in declared if item["name"] == DM_IDENTITY)
        api.ok("PATCH", f"/channel-identities/{identity['id']}", {
            "provider_installation_id": installation["id"], "status": "active",
        })
        receivers = super()._dm_receivers(api, tenant_id)
        agent_id = self.agent_entry(NAME)["agent_id"]
        api.ok("POST", f"/agents/{agent_id}/channels", {
            "kind": "slack", "address": CHANNEL, "adapter": DM_IDENTITY,
        })
        (rows,) = self.target.sql((
            "SELECT id::text AS id FROM curie.agent_channels WHERE agent_id::text = :a "
            "AND kind = 'slack' AND address = :channel",
            {"a": agent_id, "channel": CHANNEL},
        ))
        verify(len(rows) == 1, "expected one Slack requester binding")
        self.data["decision_receiver"] = receivers[0]
        registration = receivers[0]["registration"]
        registration["binding_ids"] = [rows[0]["id"]]
        self.target.sql((
            "INSERT INTO curie.identity_namespaces "
            "(id, tenant_id, provider, authority, kind, key, status) "
            "VALUES (CAST(:id AS uuid), CAST(:tenant AS uuid), 'slack', '', "
            "'slack_workspace', :account, 'active')",
            {"id": registration["namespace"]["id"], "tenant": tenant_id, "account": DM_ACCOUNT},
        ))
        return receivers


def deploy_gate(harness: DecisionHarness, api: Api) -> None:
    target = harness.target
    agent_id = harness.agent_entry(NAME)["agent_id"]
    console = DEFAULT_ROSTER["senders"]["dana@example.test"]["subject"]
    api.ok("PATCH", f"/agents/{agent_id}", {"approval_routes": {ROUTE: {
        "resolution": {"kind": "slack", "address": CHANNEL},
        "approvers": {"users": [OPERATOR, SLACK_OTHER, f"oidc:{ISSUER} {console}"]},
        "proof_required_tools": [GATE],
    }}})
    manifest = json.loads((BUNDLE / tickets.MANIFEST_PATH).read_text())
    data = tickets.bundle_archive(BUNDLE, tickets.gated_manifest(manifest, [(GATE, ROUTE)]))
    version = api.ok("POST", f"/agents/{agent_id}/versions", {
        "version_label": "connector-decision", "created_by": "identity-e2e",
    })
    body, content_type = tickets.multipart("file", "bundle.tar.gz", data, "application/gzip")
    status, _ = http(
        "PUT", f"{api.base}/agents/{agent_id}/versions/{version['id']}/bundle", raw=body,
        headers={"X-API-Key": target.platform_key(), "Content-Type": content_type},
    )
    verify(status == 201, f"uploading the gated bundle returned {status}")
    api.ok("POST", "/deployments", {
        "agent_id": agent_id, "version_id": version["id"], "environment": "prod",
    })


def slack_receiver(harness: DecisionHarness, api: Api) -> Any:
    saved = harness.data["decision_receiver"]
    registration = saved["registration"]
    token = api.ok("POST", "/channels/token", {
        "kind": "slack", "address": CHANNEL, "adapter": DM_IDENTITY, "ttl_s": 3600,
    })["token"]
    (rows,) = harness.target.sql((
        "SELECT generation FROM curie.agent_channels WHERE id::text = :b",
        {"b": registration["binding_ids"][0]},
    ))
    scope = HttpReceiverScopeV1.model_validate({
        **{name: registration[name] for name in HttpReceiverScopeV1.model_fields
           if name != "receiver_generation"},
        "receiver_generation": registration["generation"],
    })
    binding = HttpReceiverBindingV1(
        schema_version=1, native_channel_id=CHANNEL, binding_id=registration["binding_ids"][0],
        binding_generation=rows[0]["generation"], channel_credential=token,
    )
    return build_http_receiver_runtime(
        scope, (binding,), receiver_key=b64url_decode(saved["key"]),
        web_client=SlackDirectory(), api_base_url=api.base,
    )


def signed_request(verifier: SignatureVerifier, payload: dict[str, Any]) -> dict[str, Any]:
    body = json.dumps(payload, separators=(",", ":"))
    encoding = "application/json"
    if payload["type"] == "block_actions":
        body = urlencode({"payload": body})
        encoding = "application/x-www-form-urlencoded"
    timestamp = str(int(time.time()))
    signature = verifier.generate_signature(timestamp=timestamp, body=body)
    assert signature is not None
    request = BoltRequest(body=body, headers={
        "content-type": encoding,
        "x-slack-request-timestamp": timestamp,
        "x-slack-signature": signature,
    })
    response = RequestVerification(verifier.signing_secret).process(
        req=request, resp=BoltResponse(status=200), next=lambda: BoltResponse(status=200),
    )
    verify(response.status == 200, "Slack signature validation failed")
    return request.body


def pending(harness: DecisionHarness, receiver: Any, verifier: SignatureVerifier) -> str:
    conversation = f"{time.time():.6f}"
    event = {
        "type": "app_mention", "channel": CHANNEL, "user": SLACK_APPROVER,
        "user_team": DM_ACCOUNT, "ts": conversation, "thread_ts": conversation,
        "text": f"<@{DM_BOT_USER}> [fake:gated-connector-tool "
                f"{tickets.CONNECTOR} {tickets.TOOL} {json.dumps(ARGS)}]",
    }
    payload = signed_request(verifier, {
        "type": "event_callback", "event_id": "Ev" + uuid.uuid4().hex,
        "team_id": DM_ACCOUNT, "is_ext_shared_channel": False,
        "authorizations": [{"team_id": DM_ACCOUNT, "user_id": DM_BOT_USER, "is_bot": True}],
        "event": event,
    })
    result = receiver.submit(
        body=payload, event=payload["event"], slack_identity=DM_IDENTITY, bot_user_id=DM_BOT_USER,
    )
    verify(result.status == "accepted" and not result.duplicate, "signed requester ingress refused")
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        (rows,) = harness.target.sql((
            "SELECT id::text AS id, status FROM curie.approvals WHERE conversation_id = :thread",
            {"thread": conversation},
        ))
        if rows:
            verify(len(rows) == 1 and rows[0]["status"] == "pending", "expected one pending row")
            return str(rows[0]["id"])
        time.sleep(2)
    raise HarnessError("the signed gated turn did not create an approval")


def operator(target: Target, approval_id: str, actor: str) -> int:
    minted = target.curie(
        "cluster", "approvals", NAME, "--mint-operator-principal", actor, "--json",
    )
    verify(minted.returncode == 0, "CLI could not mint the operator credential")
    token = json.loads(minted.stdout)["operator_principal"]["token"]
    resolved = run([
        target.curie_bin, "cluster", "approvals", NAME, "--resolve", approval_id, "--json",
        "--context", target.context, "--namespace", target.namespace, "--release", target.release,
    ], check=False, env={
        "CURIE_API_KEY": target.platform_key(), "CURIE_CONFIG_DIR": target.private_config,
        "CURIE_APPROVAL_PRINCIPAL_TOKEN": token,
    }, cwd=REPO)
    return resolved.returncode


CONSOLE = POD_PRELUDE + '''
from curie_api.crud.console import create_principal_console_session
from curie_api.models import Principal

async def mint(session):
    person = Principal(tenant_id=uuid.UUID(P["tenant"]), idp_issuer=P["issuer"],
                       idp_subject=P["subject"], status="active", type="human")
    session.add(person)
    await session.commit()
    token, _ = await create_principal_console_session(session, person)
    return token

emit(asyncio.run(_with_session(mint)))
'''


def verify_decision(harness: DecisionHarness, approval_id: str, actor: dict[str, str]) -> None:
    params = {"a": approval_id}
    rows, audits, registrations = harness.target.sql(
        ("SELECT status, resumed_at IS NOT NULL AS resumed, proof_request, proof_approver, "
         "proof_destination_audience, "
         "proof_source_ack, floor(extract(epoch from resolved_at))::bigint AS decision_time "
         "FROM curie.approvals WHERE id::text = :a", params),
        ("SELECT evidence->'connector_decision' AS decision FROM curie.approval_audit_entries "
         "WHERE approval_id::text = :a AND action = 'resolved'", params),
        ("SELECT tenant_id::text AS tenant_id, id::text AS id "
         "FROM curie.hosted_connector_registrations "
         "WHERE agent_id::text = :agent AND connector = :connector",
         {"agent": harness.agent_entry(NAME)["agent_id"], "connector": tickets.CONNECTOR}),
    )
    verify(len(rows) == len(audits) == 1, "expected one decision and one winning audit entry")
    verify(len(registrations) == 1, "expected one hosted registration for the gated connector")
    row = rows[0]
    request = row["proof_request"]
    requester = {"kind": "slack", "issuer": ISSUER,
                 "subject": DEFAULT_ROSTER["senders"]["alice@example.test"]["subject"]}
    verify(row["status"] == "approved" and row["proof_approver"] == actor, "wrong winning actor")
    verify(row["resumed"], "approval did not publish its resume")
    verify(request["requester"] == requester, "wrong original requester")
    verify(request["agent_id"] == harness.agent_entry(NAME)["agent_id"]
           and request["connector"] == tickets.CONNECTOR and request["tool"] == tickets.TOOL,
           "wrong caller, destination or operation")
    verify(request["args_sha256"] == hashlib.sha256(b'{"query":"acme"}').hexdigest(),
           "wrong argument digest")
    # ADR 0297: a decision with a proof request seals the audience of the agent's
    # hosted registration of the connector, so its assertion redeems only there.
    registration = registrations[0]
    verify(request["tenant_id"] == registration["tenant_id"],
           "the hosted registration belongs to another tenant")
    expected_audience = connector_audience(
        uuid.UUID(registration["tenant_id"]), uuid.UUID(registration["id"]),
    )
    verify(row["proof_destination_audience"] == expected_audience,
           "the sealed destination audience is not the hosted registration's audience")
    verify(row["proof_source_ack"] is None, "unexpected source acknowledgement")
    audit = audits[0]["decision"]
    verify(audit["requester"] == requester and audit["approver"] == actor
           and audit["approved_at"] == row["decision_time"],
           "audit disagrees with the committed decision")


def scenario(harness: DecisionHarness) -> None:
    target = harness.target
    roster = copy.deepcopy(DEFAULT_ROSTER)
    roster["senders"][SLACK_APPROVER.lower()] = roster["senders"]["alice@example.test"]
    roster["senders"][SLACK_OTHER.lower()] = roster["senders"]["bob@example.test"]
    harness.up([NAME], BUNDLE, roster)
    verifier = SignatureVerifier(secrets.token_hex(32))
    with harness.api() as api:
        deploy_gate(harness, api)
        receiver = slack_receiver(harness, api)
        approval = pending(harness, receiver, verifier)
        verify(operator(target, approval, OUTSIDER) != 0, "unlisted operator was accepted")
        row = api.ok("GET", f"/approvals/{approval}")
        verify(row["status"] == "pending", "unlisted operator changed the approval")
        verify(operator(target, approval, OPERATOR) == 0, "listed operator was refused")
        verify_decision(harness, approval, {
            "kind": "operator", "issuer": INSTALLATION + ":operator", "subject": OPERATOR,
        })
        print("listed operator and unlisted operator control passed", flush=True)

        approval = pending(harness, receiver, verifier)
        subject = roster["senders"]["dana@example.test"]["subject"]
        cookie = target.pod_python(CONSOLE, {
            "tenant": harness.data["tenant_id"], "issuer": ISSUER, "subject": subject,
        })
        status, _ = http("POST", f"{api.base}/approvals/{approval}/resolve",
                         body={"decision": "approved"}, headers={
                             "Origin": api.base, "Cookie": f"__Host-curie_console_session={cookie}",
                         })
        verify(status == 200, f"OIDC console resolve returned {status}")
        verify_decision(harness, approval, {"kind": "oidc", "issuer": ISSUER, "subject": subject})
        print("OIDC console decision passed", flush=True)

        approval = pending(harness, receiver, verifier)
        action = signed_request(verifier, {
            "type": "block_actions", "user": {"id": SLACK_OTHER, "team_id": DM_ACCOUNT},
            "team": {"id": DM_ACCOUNT}, "channel": {"id": CHANNEL},
            "actions": [{"action_id": APPROVE_ACTION_ID, "value": approval}],
            "message": {"ts": f"{time.time():.6f}"},
        })
        secret = target.pod_python(
            POD_PRELUDE + "\nemit(get_settings().approval_chat_attester_secret)",
            {},
        )
        click = resolve_approval_action(
            body=action, decision="approved", resolver=SelectedApprovalAnswers(receiver, secret),
        )
        verify(click is not None and click.outcome.status_code == 200, "Slack decision refused")
        verify_decision(harness, approval, {
            "kind": "slack", "issuer": ISSUER,
            "subject": roster["senders"]["bob@example.test"]["subject"],
        })
        print("signed Slack decision passed", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--curie-bin", default="curie")
    parser.add_argument(
        "--image-tag", default=NAME, help="tag of imported candidate API and worker",
    )
    parser.add_argument("--registry", default="", help="candidate image registry prefix")
    args = parser.parse_args()
    target = Target(context=args.context, namespace=NAMESPACE, release=NAME,
                    curie_bin=args.curie_bin, chart=REPO / "charts/curie")
    kube = ["kubectl", "--context", args.context]
    policies = [f"{NAME}-{name}" for name in (
        "runner-resources", "runner-claim-cleanup", "worker-secrets",
    )]
    resources = (
        ("namespace", [NAMESPACE]),
        ("priorityclass", [f"{NAMESPACE}-platform", f"{NAMESPACE}-sandbox"]),
        ("validatingadmissionpolicybinding", policies),
        ("validatingadmissionpolicy", policies),
    )
    for kind, names in resources:
        verify(not run([*kube, "get", kind, *names, "--ignore-not-found", "-o", "name"])
               .stdout.strip(), f"fixture {kind} already exists")
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    run([*kube, "create", "namespace", NAMESPACE])
    try:
        with tempfile.TemporaryDirectory(prefix=NAME) as directory:
            harness = DecisionHarness(target, State(Path(directory)))
            registry = args.registry.rstrip("/") + "/" if args.registry else ""
            pull = "IfNotPresent" if registry else "Never"
            slack_credentials = f"{NAME}-slack"
            target.kubectl("apply", "-f", "-", input_text=json.dumps(secret_manifest(
                slack_credentials, NAME, {
                    "slackAppToken": secrets.token_urlsafe(32).encode(),
                    "slackBotToken": secrets.token_urlsafe(32).encode(),
                },
            )))
            values = {
                "fullnameOverride": NAME, "worker.publication.enabled": "false",
                "api.image.repository": registry + "curie-api", "api.image.tag": args.image_tag,
                "api.image.pullPolicy": pull,
                "api.extraEnv[0].name": "CURIE_CONNECTOR_PROOF_ISSUER",
                "api.extraEnv[0].value": INSTALLATION,
                "worker.image.repository": registry + "curie-worker",
                "worker.image.tag": args.image_tag, "worker.image.pullPolicy": pull,
                "agentSandbox.controller.deploy": "false", "security.gvisor.mode": "off",
                "priorityClasses.platform.name": f"{NAMESPACE}-platform",
                "priorityClasses.sandbox.name": f"{NAMESPACE}-sandbox",
                "langfuse.deploy": "false", "langfuse.host": "langfuse.example.com",
                "clickhouse.deploy": "false", "ui.deploy": "false",
                "dispatcher.deploy": "false", "otelCollector.deploy": "false",
                "channelGateway.deploy": "true",
                "dispatcher.slack.appTokenExistingSecret": slack_credentials,
                "dispatcher.slack.botTokenExistingSecret": slack_credentials,
                "dispatcher.slack.identities[0].name": DM_IDENTITY,
                "dispatcher.slack.identities[0].appTokenExistingSecret": slack_credentials,
                "dispatcher.slack.identities[0].botTokenExistingSecret": slack_credentials,
                "worker.slackApiBaseUrl": harness.authority_url + "/api/",
                "worker.slackTrustedOrigins": harness.authority_url,
            }
            run([
                target.curie_bin, "cluster", "up", "--context", args.context,
                "--namespace", NAMESPACE, "--adopt",
                "--release", NAME, "--chart", str(target.chart), "--fake-model", "--no-expose",
                *(part for key, value in values.items() for part in ("--set", f"{key}={value}")),
            ], timeout=900, cwd=REPO, env={"CURIE_CONFIG_DIR": target.private_config})
            scenario(harness)
    finally:
        run([
            "helm", "--kube-context", args.context, "-n", NAMESPACE,
            "uninstall", NAME, "--no-hooks", "--ignore-not-found", "--wait", "--timeout", "120s",
        ], check=False)
        target.kubectl(
            "delete", "sandboxclaims,sandboxes,sandboxwarmpools,sandboxtemplates,pvc",
            "--all", "--ignore-not-found", "--wait=false", check=False,
        )
        failures = []
        for kind, names in resources:
            deleted = run([*kube, "delete", kind, *names, "--ignore-not-found", "--wait=true",
                           "--timeout=300s"], check=False)
            remaining = run([*kube, "get", kind, *names, "--ignore-not-found", "-o", "name"],
                            check=False)
            if deleted.returncode or remaining.returncode or remaining.stdout.strip():
                failures.append(kind)
        verify(not failures, f"teardown left resources: {', '.join(failures)}")
        print("namespace and cluster-scoped fixture resources deleted", flush=True)


if __name__ == "__main__":
    main()
