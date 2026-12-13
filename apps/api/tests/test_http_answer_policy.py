"""Receiver-proved decisions under ADR 0306."""

import json
import uuid
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
import redis
from _migration_support import IsolatedMigrationDb, alembic_config, sql_rows
from aci_protocol import QueuedTurn
from alembic import command
from curie_api.config import get_settings
from curie_api.models import Agent, AgentChannel, ApprovalAuditEntry
from curie_api.resumequeue import ApprovalResumeRefused
from curie_channel_gateway.mail.adapter import MailAdapter
from curie_channel_gateway.mail.config import MailAdapterConfig
from curie_channel_gateway.mail.provider import ACCEPTED, Accepted
from curie_channel_gateway.slack.blocks import resolved_approval_card
from curie_runner.approval import build_approval_gate
from curie_worker.approvals import ApprovalClient
from curie_worker.binding import BindingResolver
from curie_worker.config import WorkerConfig
from curie_worker.kernel.approval import _settled_outcome
from role_policy_support import run
from sqlalchemy import select
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.api.tests import test_http_email_receivers as mail
from apps.api.tests import test_http_invocation_membership as slack
from apps.api.tests.test_http_approval_answers import answer, approver_role, resolve
from apps.api.tests.test_http_approval_creation import (
    RECORD_FIELDS,
    canonical,
    digest,
    opened,
    post,
    rows,
)
from apps.api.tests.test_http_approval_creation import creation_case as creation_case
from apps.api.tests.test_http_approval_grants import (
    assert_grant,
    grant_request,
    post_grant,
    resume_check,
    write,
)
from apps.api.tests.test_http_approval_legacy_writers import created
from apps.api.tests.test_http_email_approvals import email_answer
from apps.api.tests.test_http_email_approvals import email_case as email_case
from apps.api.tests.test_http_invocation_membership import synthetic_provider as synthetic_provider
from apps.api.tests.test_http_turn_authority import assert_response, post_check

NOTE = "distinctive reviewer guidance"


@pytest.mark.parametrize("channel", ["slack", "email"])
@pytest.mark.parametrize("decision", ["approved", "rejected"])
@pytest.mark.parametrize("caller", [False, True])
def test_ac1_ac4_answer_and_queued_note(
    request: pytest.FixtureRequest, channel: str, decision: str, caller: bool,
    valkey: redis.Redis, runs_stream: str,
) -> None:
    case: SimpleNamespace = request.getfixturevalue(
        "email_case" if channel == "email" else "creation_case"
    )
    arguments = {"file_path": "docs/adr/0306-http-approvers-need-no-invocation-access.md"}
    case.request["approval"].update(granted_tool="Read", granted_arguments=arguments)
    case.row = created(case)
    approver_role(case, group="Reviewers")
    actor = "reviewer@example.com" if channel == "email" else "U0EXAMPLEREV"
    groups = ["Reviewers", slack.GROUP] if caller else ["Reviewers"]
    case.provider.directory[actor] = ("reviewer", groups)
    scope = case.context.scope

    async def restrict(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            binding = await session.get(AgentChannel, uuid.UUID(scope.binding_id))
            assert binding
            binding.allowed_callers = [scope.native_id] + ([actor] if caller else [])

    run(restrict)
    before = len(valkey.xrange(runs_stream))
    signed = (
        email_answer(case, actor=actor, decision=decision, note=NOTE)
        if channel == "email" else answer(
            case, actor=actor, body=json.dumps({"decision": decision, "note": NOTE}).encode(),
        )
    )
    if not caller:
        if channel == "email":
            body = mail._body(author=actor)
            denied = mail._post(
                case.client, case.email_channel_token, body, mail._proof(case.email, body),
            )
        else:
            denied = slack._post(
                case.client, case.channel_token, *slack._submission(case.scope, author=actor),
            )
        assert denied.status_code == 403, denied.text
        assert len(valkey.xrange(runs_stream)) == before
    response = resolve(case, *signed)
    assert response.status_code == 200, response.text
    added = valkey.xrange(runs_stream)[before:]
    assert len(added) == 1
    turn = QueuedTurn.model_validate_json(added[0][1]["payload"])
    valkey.xdel(runs_stream, added[0][0])
    assert f"was {decision} by {actor}" in turn.text
    assert (NOTE in turn.text) is caller
    assert rows(case.row["dedupe_key"])[0]["resolution_note"] == NOTE

    async def audit(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            result = await session.scalars(select(ApprovalAuditEntry.reason).where(
                ApprovalAuditEntry.approval_id == case.row["id"],
                ApprovalAuditEntry.action == "resolved",
            ))
            assert result.one() == NOTE

    run(audit)
    assert response.json()["resolution_note"] == NOTE
    assert case.row["answer_policy_version"] == 2

    case.approval_id = str(case.row["id"])
    verify_card(case, channel, decision, request.getfixturevalue("tmp_path"))
    fields = added[0][1]
    token, payload = fields["curie_identity_context_v1"], fields["payload"]
    snapshots = []

    async def read_grant(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            resolver = BindingResolver(session.bind, WorkerConfig())
            snapshots.append(await resolver.approval_grant_snapshot(
                turn.event_id, case.row["agent_id"],
            ))

    run(read_grant)
    snapshot, = snapshots
    if decision == "approved":
        grant = grant_request(case, token, payload)
        assert snapshot is not None and snapshot.model_dump(mode="json") == grant["grant"]
        assert_grant(post_grant(case.client, grant), grant,
                     decision="continue", reason="current_authority")
    else:
        assert snapshot is None
    gate = build_approval_gate(
        operator_tools=["Read"], policy_routes={},
        grant_tool=None if snapshot is None else snapshot.granted_tool,
        grant_arguments=None if snapshot is None else json.loads(snapshot.granted_arguments_json),
        resumed_kind=None if snapshot is None else snapshot.gate_kind,
    )
    assert gate is not None
    effects = [
        Path(arguments["file_path"]).read_text()
        for _ in range(2) if gate.consume_grant("Read", arguments)
    ]
    assert len(effects) == (1 if decision == "approved" else 0)
    if effects:
        assert effects[0]
    assert resolve(case, *signed).status_code == 409
    assert len(valkey.xrange(runs_stream)) == before
    sql_rows("DELETE FROM curie.http_answer_policy")
    try:
        with pytest.raises(ApprovalResumeRefused):
            case.client.portal.call(
                case.client.app.state.resume_queue.enqueue_approval, case.row["id"],
            )
        assert len(valkey.xrange(runs_stream)) == before
    finally:
        sql_rows("INSERT INTO curie.http_answer_policy VALUES (2)")
    if caller:
        case.provider.directory[actor] = ("reviewer", ["Reviewers"])
        assert case.client.portal is not None
        case.client.portal.call(case.client.app.state.resume_queue.enqueue_approval, case.row["id"])
        retry = valkey.xrange(runs_stream)[before:]
        assert len(retry) == 1
        text = QueuedTurn.model_validate_json(retry[0][1]["payload"]).text
        valkey.xdel(runs_stream, retry[0][0])
        assert NOTE not in text and f"was {decision}" in text

    def refused_at_worker() -> None:
        for stage in ("prepare", "claim_or_resume", "start", "steer"):
            check = resume_check(case, token, payload, stage=stage)
            assert_response(post_check(case.client, check), check,
                            decision="refuse", reason="caller_not_allowed")
        assert_grant(post_grant(case.client, grant), grant,
                     decision="refuse", reason="caller_not_allowed")

    if decision == "approved":
        set_list(case, "approvers", [scope.native_id])
        refused_at_worker()
        with pytest.raises(ApprovalResumeRefused):
            case.client.portal.call(
                case.client.app.state.resume_queue.enqueue_approval, case.row["id"],
            )
        set_list(case, "approvers", None)
    set_list(case, "callers", [actor])
    if decision == "approved":
        refused_at_worker()
    with pytest.raises(ApprovalResumeRefused):
        case.client.portal.call(case.client.app.state.resume_queue.enqueue_approval, case.row["id"])
    assert len(valkey.xrange(runs_stream)) == before


def verify_card(case: SimpleNamespace, channel: str, decision: str, tmp_path: Path) -> None:
    async def read_card() -> None:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=case.client.app), base_url="http://testserver",
        ) as client:
            reader = ApprovalClient(
                api_base_url="http://testserver", api_key=get_settings().api_key,
                client=client, read_timeout_s=5,
            )
            record = await reader.get(case.approval_id)
            assert record is not None
            outcome = _settled_outcome(record)
            assert outcome is not None
            settled, at = outcome
            assert settled.decision == decision and settled.note == NOTE
            if channel == "slack":
                _, blocks = resolved_approval_card(
                    summary=case.row["summary"], requested_by=case.row["author"],
                    decision=decision, resolver=record.resolved_by, note=settled.note,
                    resolved_at=at,
                )
                assert NOTE in json.dumps(blocks)
                return

            sent: list[str] = []

            class Inbox:
                name = "agentmail"
                inbox_address = mail.INBOX

                def send_reply(self, message_id: str, text: str, reply_all: bool) -> Accepted:
                    sent.append(text)
                    return ACCEPTED

            adapter = MailAdapter(MailAdapterConfig(
                agentmail_inbox=mail.INBOX, state_path=str(tmp_path / "mail.sqlite"),
                adapter_principal="synthetic",
            ), provider=Inbox())
            try:
                thread = case.row["conversation_id"]
                assert adapter.state.admit({"message_id": "msg", "thread_id": thread}) == "admitted"
                adapter.state.store_turn("msg", {"conversation_id": thread, "reply_ref": "msg"})
                adapter.state.accept_ingress("msg")
                status, ref = adapter.record_approval_card(
                    thread, case.approval_id, case.row["summary"],
                )
                assert status == 200 and ref
                assert adapter.settle_approval_card(ref, settled) == 200
                assert len(sent) == 1 and NOTE in sent[0] and decision in sent[0]
            finally:
                adapter.state.close()

    case.client.portal.call(read_card)


def set_list(case: SimpleNamespace, name: str, ids: list[str] | None) -> None:
    channel = case.context.scope.provider
    binding = case.email if channel == "email" else case.scope
    response = case.client.put(
        f"/agents/{case.scope['agent']}/channels/{name}",
        params={"kind": channel, "address": binding["address"], "adapter": binding["adapter"]},
        headers={"X-API-Key": get_settings().api_key}, json={"allowed_" + name: ids},
    )
    assert response.status_code == 200, response.text
    assert any(item["allowed_" + name] == ids for item in response.json()["channels"])


@pytest.mark.parametrize("decision", ["approved", "rejected"])
@pytest.mark.parametrize("channel", ["slack", "email"])
def test_ac2_refused_then_permitted(
    request: pytest.FixtureRequest, channel: str, decision: str, valkey: redis.Redis,
    runs_stream: str,
) -> None:
    case = request.getfixturevalue("email_case" if channel == "email" else "creation_case")
    case.row = created(case)
    actor = "reviewer@example.com" if channel == "email" else "U0EXAMPLEREV"
    signed = (
        email_answer(case, actor=actor, decision=decision)
        if channel == "email" else answer(
            case, actor=actor, body=json.dumps({"decision": decision}).encode(),
        )
    )
    before = len(valkey.xrange(runs_stream))
    approver_role(case, group="OtherGroup")
    assert resolve(case, *signed).status_code == 403
    assert rows(case.row["dedupe_key"]) == [case.row]
    approver_role(case)
    set_list(case, "callers", [actor])
    assert resolve(case, *signed).status_code == 403
    assert rows(case.row["dedupe_key"]) == [case.row]
    set_list(case, "callers", [case.context.scope.native_id])
    sql_rows(
        "UPDATE curie.agent_channels SET allowed_approvers='[]' WHERE id=:id",
        {"id": uuid.UUID(case.context.scope.binding_id)},
    )
    assert resolve(case, *signed).status_code == 403
    assert rows(case.row["dedupe_key"]) == [case.row]
    set_list(case, "approvers", [case.context.scope.native_id])
    assert resolve(case, *signed).status_code == 403
    assert rows(case.row["dedupe_key"]) == [case.row]
    set_list(case, "approvers", None)
    assert resolve(case, *signed).status_code == 200
    added = valkey.xrange(runs_stream)[before:]
    assert len(added) == 1
    valkey.xdel(runs_stream, added[0][0])


def test_ac3_upgrade_is_once_per_binding(isolated_migration_db: IsolatedMigrationDb) -> None:
    isolated_migration_db.at("0210")
    agent = uuid.uuid4()
    sql_rows("INSERT INTO curie.agents(id,name) VALUES (:id,'acme-agent')", {"id": agent})
    # ADR 0306 covers imported empty lists. Migration 0069 forbids even a direct
    # insert on a stock database, so only this disposable source models that drift.
    sql_rows("ALTER TABLE curie.agent_channels DROP CONSTRAINT agent_channels_allowed_callers_ck")
    lists = [None, [], ["U0EXAMPLEA"], ["U0EXAMPLEB"]]
    for index, ids in enumerate(lists):
        sql_rows(
            "INSERT INTO curie.agent_channels(id,agent_id,kind,address,adapter,allowed_callers) "
            "VALUES (:id,:agent,'slack',:address,'default',CAST(:ids AS jsonb))",
            {"id": uuid.uuid4(), "agent": agent, "address": f"C0EXAMPLE{index}",
             "ids": None if ids is None else json.dumps(ids)},
        )
    # Collide at the last table creation, after the copy but before activation.
    sql_rows("CREATE TABLE curie.http_answer_policy (sentinel integer)")
    with pytest.raises(ProgrammingError) as failed:
        command.upgrade(alembic_config(), "head")
    assert getattr(failed.value.orig, "sqlstate", None) == "42P07"
    assert sql_rows("SELECT to_regclass('curie.approver_policy_history')") == [(None,)]
    sql_rows("DROP TABLE curie.http_answer_policy")
    command.upgrade(alembic_config(), "head")
    query = "SELECT allowed_approvers FROM curie.agent_channels WHERE agent_id=:id ORDER BY address"
    assert [row[0] for row in sql_rows(query, {"id": agent})] == lists
    sql_rows("UPDATE curie.agent_channels SET allowed_callers = NULL WHERE agent_id=:id",
             {"id": agent})
    sql_rows("UPDATE curie.agent_channels SET allowed_approvers=NULL WHERE address='C0EXAMPLE2'")
    assert [row[0] for row in sql_rows(query, {"id": agent})] == [None, [], None, lists[3]]
    assert sql_rows("SELECT version FROM curie.http_answer_policy") == [(2,)]
    command.downgrade(alembic_config(), "0210")
    assert sql_rows("SELECT to_regclass('curie.http_answer_policy')") == [(None,)]


def test_ac3_old_seal_still_requires_live_callers(
    creation_case: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
) -> None:
    case = creation_case
    case.row = created(case)
    approver_role(case)
    module, ring, capsule = opened(case, case.row)
    old = {key: case.row[key] for key in RECORD_FIELDS
           if key not in ("answer_policy_version", "note_admitted")}
    capsule = capsule.model_copy(update={"approval_record_sha256": digest(canonical(old))})
    write(str(case.row["id"]), {
        "answer_policy_version": 1, "identity_context": module.seal_approval_context(capsule, ring),
    })
    actor = "U0EXAMPLEREV"
    set_list(case, "callers", [case.context.scope.native_id])
    sql_rows(
        "INSERT INTO curie.approver_policy_history (binding_id, action, restriction) "
        "SELECT id, 'migration', allowed_callers FROM curie.agent_channels WHERE id=:id",
        {"id": uuid.UUID(case.context.scope.binding_id)},
    )
    url = f"/agents/{case.scope['agent']}/channels/approvers"
    headers = {"X-API-Key": get_settings().api_key}
    invalid = case.client.put(
        url, params={"kind": "slack", "address": case.scope["address"],
                     "adapter": case.scope["adapter"]},
        headers=headers, json={"allowed_approvers": []},
    )
    assert invalid.status_code == 422
    set_list(case, "approvers", None)
    report = case.client.get(
        f"/agents/{case.scope['agent']}/channels/approvers",
        headers={"X-API-Key": get_settings().api_key},
    )
    assert report.status_code == 200, report.text
    assert report.json()["bindings"][0]["pending_version_1"] == 1
    assert report.json()["answer_policy_version"] == 2
    binding = report.json()["bindings"][0]
    assert binding["copied_restriction"] == [case.context.scope.native_id]
    assert binding["allowed_approvers"] is None
    change_adapter = "UPDATE curie.agent_channels SET adapter=:adapter WHERE id=:id"
    binding_id = uuid.UUID(case.context.scope.binding_id)
    sql_rows(change_adapter, {"adapter": "default", "id": binding_id})
    write(str(case.row["id"]), {
        "reply_adapter": "curie-cluster-message", "reply_identity": None,
    })
    relay = case.client.get(url, headers=headers)
    sql_rows(change_adapter, {"adapter": case.scope["adapter"], "id": binding_id})
    assert relay.json()["bindings"][0]["pending_version_1"] == 1
    write(str(case.row["id"]), {
        "reply_adapter": case.row["reply_adapter"], "reply_identity": case.row["reply_identity"],
    })
    assert invalid.json()["detail"][0]["loc"] == ["body", "allowed_approvers"]
    assert resolve(case, *answer(case, actor=actor)).status_code == 403
    set_list(case, "callers", None)
    before = len(valkey.xrange(runs_stream))
    assert resolve(case, *answer(case, actor=actor)).status_code == 200
    added = valkey.xrange(runs_stream)[before:]
    assert len(added) == 1
    valkey.xdel(runs_stream, added[0][0])
    set_list(case, "callers", [case.context.scope.native_id])
    with pytest.raises(ApprovalResumeRefused):
        case.client.portal.call(case.client.app.state.resume_queue.enqueue_approval, case.row["id"])
    assert len(valkey.xrange(runs_stream)) == before


def test_ac3_fixed_slack_warning_and_denial(email_case: SimpleNamespace) -> None:
    case = email_case
    channel = case.scope["address"]

    async def route(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            agent = await session.get(Agent, uuid.UUID(case.scope["agent"]))
            assert agent is not None
            agent.approval_routes = {"fixed": {
                "resolution": {"kind": "slack", "address": channel},
                "approvers": {"users": [slack.SENDER]},
            }}

    run(route)
    case.request["approval"].update(route="fixed", card_channel=channel)
    case.row = created(case)
    approver_role(case)
    set_list(case, "approvers", [mail.SENDER])
    report = case.client.get(
        f"/agents/{case.scope['agent']}/channels/approvers",
        headers={"X-API-Key": get_settings().api_key},
    )
    assert report.status_code == 200, report.text
    restricted, = [b for b in report.json()["bindings"] if b["id"] == case.email["binding"]]
    assert restricted["allowed_approvers"] == [mail.SENDER]
    assert "fixed Slack card" in restricted["warning"] and "widens" in restricted["warning"]
    assert resolve(case, *answer(case)).status_code == 403
    assert rows(case.row["dedupe_key"]) == [case.row]
    assert sql_rows(
        "SELECT actor_kind, restriction FROM curie.approver_policy_history "
        "WHERE binding_id=:id AND action='edit'", {"id": uuid.UUID(case.email["binding"])},
    ) == [("platform_key", [mail.SENDER])]


def test_ac3_incomplete_migration_and_unknown_version(creation_case: SimpleNamespace) -> None:
    case = creation_case
    sql_rows("DELETE FROM curie.http_answer_policy")
    try:
        assert post(case).status_code == 503
        assert case.client.get(
            f"/agents/{case.scope['agent']}/channels/approvers",
            headers={"X-API-Key": get_settings().api_key},
        ).status_code == 503
    finally:
        sql_rows("INSERT INTO curie.http_answer_policy VALUES (2)")
    case.row = created(case)
    approver_role(case)
    assert case.row["answer_policy_version"] == 2
    sql_rows("DELETE FROM curie.http_answer_policy")
    try:
        assert resolve(case, *answer(case)).status_code == 503
        assert rows(case.row["dedupe_key"]) == [case.row]
    finally:
        sql_rows("INSERT INTO curie.http_answer_policy VALUES (2)")
    from sqlalchemy.exc import IntegrityError

    for version in (None, 3):
        with pytest.raises(IntegrityError):
            write(str(case.row["id"]), {"answer_policy_version": version})
        assert rows(case.row["dedupe_key"]) == [case.row]
