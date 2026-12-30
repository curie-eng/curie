import time
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import pytest
import redis
from curie_api import approval_principal
from curie_api.approval_auth import CONSOLE_SESSION_COOKIE
from curie_api.config import get_settings
from curie_api.crud import approvals, console
from curie_api.identity.http_approval_answer import approved_resume_authority
from curie_api.models import (
    Agent,
    AgentAccessPolicy,
    Principal,
    PrincipalTeam,
    Team,
    TenantIdentityProvider,
)
from fastapi import HTTPException
from role_policy_support import run
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.api.tests.test_http_approval_answers import answer, resolve, slack_evidence
from apps.api.tests.test_http_approval_creation import creation_case as creation_case
from apps.api.tests.test_http_approval_creation import opened, post, request_for, rows
from apps.api.tests.test_http_approval_legacy_writers import operator_headers
from apps.api.tests.test_http_invocation_membership import ACCOUNT, GRID_ORG, SENDER
from apps.api.tests.test_http_requester_projection import admit_raw_sender
from apps.api.tests.test_http_requester_projection import synthetic_provider as synthetic_provider
from apps.api.tests.test_http_turn_authority import queued_invocation

ROUTE = "connector-decision"
TOOL = "mcp__acme__write"
OPERATOR = "U0OPERATOR1"
INSTALLATION_ISSUER = "urn:curie:installation:77e53a16-9c60-4abe-8e71-55d0aff41a57"
OIDC_SUBJECT = "example-console-subject"


def configure(
    case: SimpleNamespace, approvers: dict[str, Any] | None, *, separation: bool = False,
) -> None:
    channel = case.request["approval"]["card_channel"]

    async def write(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            agent = await session.get(Agent, UUID(case.scope["agent"]))
            assert agent is not None
            binding = {
                "resolution": {"kind": "slack", "address": channel},
                "proof_required_tools": [TOOL],
            }
            if approvers is not None:
                binding["approvers"] = approvers
            if separation:
                binding["separation"] = {"exclude_requester": True}
            agent.approval_routes = {ROUTE: binding}

    run(write)
    case.request["approval"].update(route=ROUTE, granted_tool=TOOL, granted_arguments={"n": 1})


def console_session(case: SimpleNamespace) -> dict[str, str]:
    issuer = case.context.canonical.issuer
    tokens: list[str] = []

    async def mint(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            user = Principal(
                tenant_id=UUID(case.scope["tenant"]), idp_issuer=issuer,
                idp_subject=OIDC_SUBJECT, type="human", status="active",
            )
            session.add(user)
            await session.commit()
            token, _ = await console.create_principal_console_session(session, user)
            tokens.append(token)

    run(mint)
    return {"Cookie": f"{CONSOLE_SESSION_COOKIE}={tokens[0]}", "Origin": "http://testserver"}


@pytest.mark.parametrize("path", ["operator", "oidc", "slack"])
def test_protected_connector_approval_records_the_winning_actor(
    creation_case: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
    monkeypatch: pytest.MonkeyPatch, path: str,
) -> None:
    case = creation_case
    issuer = case.context.canonical.issuer
    requester = case.context.canonical.subject
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    get_settings.cache_clear()
    if path == "operator":
        allowlist = [OPERATOR]
        expected_issuer, expected_subject = f"{INSTALLATION_ISSUER}:operator", OPERATOR
    elif path == "oidc":
        allowlist = [f"oidc:{issuer} {OIDC_SUBJECT}"]
        expected_issuer, expected_subject = issuer, OIDC_SUBJECT
    else:
        allowlist = [case.request["approval"]["author"]]
        expected_issuer, expected_subject = issuer, requester
    configure(case, {"users": allowlist})
    before = {entry_id for entry_id, _ in valkey.xrange(runs_stream)}
    created = post(case)
    assert created.status_code == 201, created.text
    approval_id = created.json()["id"]
    case.row = {**case.request["approval"], "id": approval_id}
    if path == "slack":
        body, headers = answer(case)
        response = resolve(case, body, headers)
    else:
        headers = operator_headers() if path == "operator" else console_session(case)
        response = case.client.post(
            f"/approvals/{approval_id}/resolve", json={"decision": "approved"}, headers=headers,
        )
    try:
        assert response.status_code == 200, response.text
        row = rows(case.request["approval"]["dedupe_key"])[0]
        assert row["status"] == "approved"
        assert row["resumed_at"] is not None
        actor = {"kind": path, "issuer": expected_issuer, "subject": expected_subject}
        assert row["proof_approver"] == actor
        assert row["proof_request"]["requester"] == {
            "kind": "slack", "issuer": issuer, "subject": requester,
        }
        assert row["proof_request"]["connector"] == "acme"
        assert row["proof_request"]["tool"] == "write"
        assert row["proof_destination_audience"] is None and row["proof_source_ack"] is None
        audit = case.client.get(f"/approvals/{approval_id}/audit", headers={
            "X-API-Key": get_settings().api_key,
        })
        assert audit.status_code == 200, audit.text
        committed = next(entry["evidence"]["connector_decision"] for entry in audit.json()
                         if entry["action"] == "resolved")
        assert committed["requester"] == row["proof_request"]["requester"]
        assert committed["approver"] == actor

        async def read(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session:
                decision = await approvals.get_connector_decision(
                    session, UUID(approval_id),
                    runtime=case.client.app.state.http_identity_runtime,
                )
                assert decision is not None
                assert decision.approver.model_dump() == actor
                assert decision.approved_at == committed["approved_at"]

        run(read)
    finally:
        for entry_id, _ in valkey.xrange(runs_stream):
            if entry_id not in before:
                valkey.xdel(runs_stream, entry_id)
        get_settings.cache_clear()


@pytest.mark.parametrize("case_name", ["unlisted-operator", "unlisted-oidc", "channel", "group"])
def test_protected_connector_refuses_unlisted_and_non_explicit_resolvers(
    creation_case: SimpleNamespace, case_name: str,
) -> None:
    case = creation_case
    approvers = None if case_name == "channel" else (
        {"group": "S0EXAMPLE1"} if case_name == "group" else {"users": ["U0OTHER123"]}
    )
    configure(case, approvers)
    created = post(case)
    assert created.status_code == 201, created.text
    headers = console_session(case) if case_name == "unlisted-oidc" else operator_headers()
    denied = case.client.post(
        f"/approvals/{created.json()['id']}/resolve",
        json={"decision": "approved"}, headers=headers,
    )
    assert (denied.status_code, denied.json()) == (403, {"detail": "identity_policy"})
    row = rows(case.request["approval"]["dedupe_key"])[0]
    assert row["status"] == "pending" and row["proof_approver"] is None


def test_proof_target_refuses_legacy_creation(creation_case: SimpleNamespace) -> None:
    case = creation_case
    configure(case, {"users": [OPERATOR]})
    denied = case.client.post(
        "/approvals", json=case.request["approval"], headers={"X-API-Key": get_settings().api_key},
    )
    assert (denied.status_code, denied.json()) == (403, {"detail": "identity_policy"})
    assert not rows(case.request["approval"]["dedupe_key"])


def test_listed_requester_does_not_bypass_separation(creation_case: SimpleNamespace) -> None:
    case = creation_case
    requester = case.request["approval"]["author"]
    configure(case, {"users": [requester]}, separation=True)
    created = post(case)
    assert created.status_code == 201, created.text
    principal = approval_principal.mint(
        get_settings().api_key, subject=requester, kind="operator",
        scope=approval_principal.APPROVE_SCOPE, exp=int(time.time()) + 60,
    )
    denied = case.client.post(
        f"/approvals/{created.json()['id']}/resolve", json={"decision": "approved"},
        headers={"X-Curie-Approval-Principal": principal},
    )
    assert denied.status_code == 403, denied.text
    row = rows(case.request["approval"]["dedupe_key"])[0]
    assert row["status"] == "pending" and row["proof_approver"] is None
    audit = case.client.get(f"/approvals/{created.json()['id']}/audit", headers={
        "X-API-Key": get_settings().api_key,
    })
    assert audit.status_code == 200, audit.text
    refusals = [entry for entry in audit.json() if entry["action"] == "denied"]
    assert len(refusals) == 1
    assert refusals[0]["principal_kind"] == "operator"
    assert refusals[0]["actor"] == requester
    assert refusals[0]["reason"] == denied.json()["detail"]



def test_listed_resume_publication_preserves_disabled_requester(
    creation_case: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = creation_case
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    get_settings.cache_clear()
    before = {entry_id for entry_id, _ in valkey.xrange(runs_stream)}
    try:
        configure(case, {"users": [OPERATOR]})
        created = post(case)
        assert created.status_code == 201, created.text
        approval_id = created.json()["id"]
        resolved = case.client.post(
            f"/approvals/{approval_id}/resolve", json={"decision": "approved"},
            headers=operator_headers(),
        )
        assert resolved.status_code == 200, resolved.text
        _, _, saved = opened(case, rows(case.request["approval"]["dedupe_key"])[0])
        principal_id = UUID(saved.principal.principal_id)

        async def disable(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session, session.begin():
                person = await session.get(Principal, principal_id)
                assert person is not None
                person.status = "disabled"

        run(disable)

        async def publish() -> tuple[int, str] | None:
            state = case.client.app.state
            try:
                async with approved_resume_authority(state)(saved):
                    return None
            except HTTPException as error:
                return error.status_code, str(error.detail)

        assert case.client.portal is not None
        assert case.client.portal.call(publish) == (503, "identity_authority_unavailable")

        async def check(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session:
                person = await session.get(Principal, principal_id)
                assert person is not None and person.status == "disabled"

        run(check)
    finally:
        for entry_id, _ in valkey.xrange(runs_stream):
            if entry_id not in before:
                valkey.xdel(runs_stream, entry_id)
        get_settings.cache_clear()


@pytest.mark.parametrize("outcome", ["inactive", "revoked"])
def test_unlinked_requester_cannot_seal_after_linking_to_an_inactive_identity(
    clean_db: None, synthetic_provider: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
    monkeypatch: pytest.MonkeyPatch, outcome: str,
) -> None:
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    get_settings.cache_clear()
    synthetic_provider.outcomes[SENDER] = "unresolved"
    try:
        with queued_invocation(
            synthetic_provider, valkey, runs_stream, prepare_scope=admit_raw_sender,
        ) as case:
            assert case.context.outcome == "unresolved"
            case.request = request_for(case)
            configure(case, {"users": [OPERATOR]})
            synthetic_provider.outcomes[SENDER] = outcome
            denied = post(case)
            assert (denied.status_code, denied.json()) == (403, {"detail": "caller_not_allowed"})
            assert not rows(case.request["approval"]["dedupe_key"])
            synthetic_provider.outcomes[SENDER] = "unresolved"
            created = post(case)
            assert created.status_code == 201, created.text
            row = rows(case.request["approval"]["dedupe_key"])[0]
            assert row["proof_request"]["requester"] == {
                "kind": "slack", "issuer": f"{INSTALLATION_ISSUER}:slack:{ACCOUNT}",
                "subject": SENDER,
            }
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize(("grid", "outcome", "status"), [
    (False, "inactive", 403),
    (False, "revoked", 403),
    (True, "unresolved", 403),
    (False, "unresolved", 200),
])
def test_connector_approval_requires_an_unresolved_workspace_approver_for_slack_fallback(
    clean_db: None, synthetic_provider: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
    monkeypatch: pytest.MonkeyPatch, grid: bool, outcome: str, status: int,
) -> None:
    actor = "U0RAWAPPROVER"
    synthetic_provider.outcomes[actor] = outcome
    synthetic_provider.subjects[actor] = "synthetic-approver-subject"

    def prepare_scope(scope: dict[str, Any]) -> None:
        scope["human_native_ids"] = (SENDER, actor)
        admit_raw_sender(scope, role="approver", native_id=actor)

    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    get_settings.cache_clear()
    before = {entry_id for entry_id, _ in valkey.xrange(runs_stream)}
    try:
        with queued_invocation(
            synthetic_provider, valkey, runs_stream, grid=grid, prepare_scope=prepare_scope,
        ) as case:
            case.request = request_for(case)
            configure(case, {"users": [actor]})
            created = post(case)
            assert created.status_code == 201, created.text
            case.row = {**case.request["approval"], "id": created.json()["id"]}
            evidence = slack_evidence(
                user_id=actor, interaction_user_team_id=case.scope["account"],
                enterprise_ids=[GRID_ORG] if grid else [],
            )
            response = resolve(case, *answer(
                case, actor=actor, apr_evidence=evidence,
                slack={**evidence, "enterprise_ids": tuple(evidence["enterprise_ids"])},
            ))
            assert response.status_code == status, response.text
            row = rows(case.row["dedupe_key"])[0]
            if status == 403:
                assert response.json() == {"detail": "identity_policy"}
                assert row["status"] == "pending" and row["proof_approver"] is None
            else:
                assert row["status"] == "approved"
                assert row["proof_approver"] == {
                    "kind": "slack", "issuer": f"{INSTALLATION_ISSUER}:slack:{ACCOUNT}",
                    "subject": actor,
                }
    finally:
        for entry_id, _ in valkey.xrange(runs_stream):
            if entry_id not in before:
                valkey.xdel(runs_stream, entry_id)
        get_settings.cache_clear()


def test_listed_oidc_approver_cannot_use_a_retained_team_snapshot(
    creation_case: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
) -> None:
    case = creation_case
    configure(case, {"users": [f"oidc:{case.context.canonical.issuer} {OIDC_SUBJECT}"]})
    created = post(case)
    assert created.status_code == 201, created.text
    headers = console_session(case)
    tenant_id = UUID(case.scope["tenant"])

    async def retain_stale_membership(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            idp = await session.get(TenantIdentityProvider, tenant_id)
            assert idp is not None
            member = await session.scalar(select(Principal).where(
                Principal.tenant_id == tenant_id, Principal.idp_subject == OIDC_SUBJECT,
            ))
            policy = await session.get(AgentAccessPolicy, UUID(case.scope["agent"]))
            assert member is not None and policy is not None
            team = Team(
                tenant_id=tenant_id, name="Synthetic retained approver team", source="idp_group",
                external_id="SyntheticRevokedGroup", managed_by=idp.managed_by,
                epoch=1, member_count=1, digest="synthetic-old-snapshot",
                last_synced_at=datetime.now(UTC),
            )
            session.add(team)
            await session.flush()
            session.add(PrincipalTeam(
                tenant_id=tenant_id, principal_id=member.id, team_id=team.id, source="idp_group",
            ))
            policy.approver_team_id = team.id

    run(retain_stale_membership)
    before = {entry_id for entry_id, _ in valkey.xrange(runs_stream)}
    try:
        denied = case.client.post(
            f"/approvals/{created.json()['id']}/resolve",
            json={"decision": "approved"}, headers=headers,
        )
        assert (denied.status_code, denied.json()) == (403, {"detail": "identity_policy"})
        row = rows(case.request["approval"]["dedupe_key"])[0]
        assert row["status"] == "pending" and row["proof_approver"] is None
    finally:
        for entry_id, _ in valkey.xrange(runs_stream):
            if entry_id not in before:
                valkey.xdel(runs_stream, entry_id)
