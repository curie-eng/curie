"""Co-worker team intake admission gate and channel binding hook on real Postgres (ADR 0307).

Drives real FastAPI routes, real Postgres, and the real team store and policy
engine (zero fakes for Postgres or store). Only external forge APIs (GitHub,
Jira) are stand-ins. Placeholder identifiers only.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import httpx
import pytest
from coworker_team_support import seed_agent, seed_default_team, seed_work_type
from curie_api import (
    coworker_team_store,
    factory_tracker_intake,
    workitem_dispatch,
)
from curie_api.config import get_settings
from curie_api.coworker_policy import AdmissionSignal
from curie_api.crud import channels as crud_channels
from curie_api.factory_autonomy import AutonomyLevel
from curie_api.forges.config import ForgesConfig
from curie_api.forges.types import GITHUB, Actor, RepositoryRef, TrackerIssueRef
from curie_api.identity.service import find_or_create_namespace
from curie_api.main import create_app
from curie_api.models import (
    DEFAULT_TENANT_ID,
    ChannelIdentity,
    CoworkerTeam,
    CoworkerTeamMember,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    ExecutionRequest,
    FactoryIntakeNotice,
    FactorySlackThread,
    IdentityLink,
    PersonalClaudeEnrollment,
    Principal,
    ProviderInstallation,
    WorkItem,
)
from curie_api.signal_occurrences import (
    tracker_issue_logical_work_key,
    tracker_selection_envelope,
)
from curie_api.workitem_dispatch import Admission, DispatchConflict, admit, admit_revision, readmit
from curie_api.workitems.lifecycle import WorkItemOutcome
from curie_channel_gateway.slack.identities import delivery_key, minted_adapter
from curie_channel_gateway.slack.identity import slack_evidence
from curie_internal.slack_mention_receipt import SlackMentionReceipt
from fastapi.testclient import TestClient
from forge_fakes import jira as jira_fake
from forge_fakes.github import (
    INSTALLATION_ID,
    LABEL,
    MENTION,
    REPO,
    REPO_ID,
    GitHubAPI,
    GitHubRepositoryFake,
    PlantedIssue,
    _comment_event,
    _Credentials,
    _issue_event,
    _post,
    factory_env,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
    github_repository_binding,
    issue_event,
)
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

OTHER_REPO = "acme-corp/acme-other"
SLACK_CHANNEL = "C0EXAMPLE1"
SLACK_TEAM = "T0EXAMPLE1"
SLACK_USER = "U0EXAMPLE1"
SLACK_BOT_USER = "U0EXAMPLEB"
SLACK_IDENTITY = "default"
WIRE_CONVERSATION = "1700000000.000100"
WORKER_TOKEN = "coworker-intake-worker-token"
WORKER_HEADERS = {"X-Curie-Worker-Token": WORKER_TOKEN}
ADMIN_ACTOR = Actor(id="principal:00000000-0000-0000-0000-00000000a0da", login="Ada")
MANUAL_SIGNAL = AdmissionSignal("manual_api")

_ISSUES = itertools.count(9500)
_TS = itertools.count(1)

Body = Callable[[async_sessionmaker[AsyncSession]], Awaitable[Any]]


def _run(body: Body) -> Any:
    async def go() -> Any:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine, expire_on_commit=False)
            return await body(sessions)
        finally:
            await engine.dispose()

    return asyncio.run(go())


@pytest.fixture(autouse=True)
def _clean_team_tables(clean_db: None) -> None:
    async def truncate(sessions: async_sessionmaker[AsyncSession]) -> None:
        async with sessions.begin() as session:
            await session.execute(
                text(
                    "TRUNCATE curie.coworker_teams, curie.principals, "
                    "curie.channel_identities, curie.provider_installations CASCADE"
                )
            )

    _run(truncate)


def _api_headers() -> dict[str, str]:
    return {"X-API-Key": get_settings().api_key}


def _manual_payload(
    agent_id: uuid.UUID,
    *,
    issue_number: int,
    request_id: uuid.UUID | None = None,
    address: str = SLACK_CHANNEL,
    kind: str = "slack",
) -> dict[str, Any]:
    return {
        "agent_id": str(agent_id),
        "kind": kind,
        "address": address,
        "reply_conversation_id": WIRE_CONVERSATION,
        "tracker": {
            "kind": GITHUB,
            "host": "github.com",
            "scope_id": str(REPO_ID),
            "issue_id": str(issue_number),
        },
        "repository": {
            "code_host_kind": GITHUB,
            "host": "github.com",
            "project_id": str(REPO_ID),
            "path": REPO,
        },
        "code_host_installation_id": INSTALLATION_ID,
        "objective": "Implement the admitted work item",
        "requester": SLACK_USER,
        "request_id": str(request_id or uuid.uuid4()),
    }


def _admission_facts(
    agent_id: uuid.UUID,
    *,
    issue_number: int,
    signal: AdmissionSignal | None = MANUAL_SIGNAL,
    request_id: uuid.UUID | None = None,
    kind: str = "slack",
    address: str = SLACK_CHANNEL,
    trigger_label: str | None = None,
) -> Admission:
    return Admission(
        agent_id=agent_id,
        kind=kind,
        address=address,
        reply_conversation_id=WIRE_CONVERSATION,
        issue=TrackerIssueRef(GITHUB, "github.com", str(REPO_ID), str(issue_number)),
        repository=RepositoryRef(GITHUB, "github.com", str(REPO_ID), REPO),
        code_host_installation_id=INSTALLATION_ID,
        objective="Implement the admitted work item",
        requester=SLACK_USER,
        request_id=request_id or uuid.uuid4(),
        trigger_label=trigger_label,
        admission_signal=signal,
    )


async def _set_selected_policy(
    sessions: async_sessionmaker[AsyncSession],
    agent_id: uuid.UUID,
    *,
    autonomy_override: AutonomyLevel | None = None,
    admission_mode: str | None = None,
    disable_trigger: str | None = None,
) -> tuple[uuid.UUID, uuid.UUID]:
    async with sessions.begin() as session:
        team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
        assert team is not None
        selected = next(
            wt for wt in team.work_types if wt.slug == coworker_team_store.SELECTED_ISSUE_SLUG
        )
        if autonomy_override is not None:
            await coworker_team_store.set_work_type_autonomy_in(
                session,
                team.id,
                selected.id,
                autonomy_override,
                team.policy_version,
                ADMIN_ACTOR,
            )
        if admission_mode is not None:
            await session.execute(
                update(CoworkerWorkType)
                .where(CoworkerWorkType.id == selected.id)
                .values(admission_mode=admission_mode)
            )
        if disable_trigger is not None:
            await session.execute(
                update(CoworkerWorkTypeTrigger)
                .where(
                    CoworkerWorkTypeTrigger.work_type_id == selected.id,
                    CoworkerWorkTypeTrigger.trigger_kind == disable_trigger,
                )
                .values(enabled=False)
            )
        return team.id, selected.id


async def _work_item_rows(sessions: async_sessionmaker[AsyncSession]) -> list[WorkItem]:
    async with sessions() as session:
        return list((await session.scalars(select(WorkItem))).all())


async def _counts(sessions: async_sessionmaker[AsyncSession]) -> tuple[int, int, int]:
    async with sessions() as session:
        items = int(await session.scalar(select(func.count()).select_from(WorkItem)) or 0)
        requests = int(
            await session.scalar(select(func.count()).select_from(ExecutionRequest)) or 0
        )
        notices = int(
            await session.scalar(select(func.count()).select_from(FactoryIntakeNotice)) or 0
        )
        return items, requests, notices


# --- 1. Channel binding hook (crud/channels.py) ------------------------------------


def test_adding_tracker_binding_provisions_default_team_and_appends_scopes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github_api = GitHubAPI()

    try:
        with TestClient(create_app()) as client:
            external = httpx.AsyncClient(transport=httpx.MockTransport(github_api.handle))
            client.app.state.http_client = external
            try:
                created = client.post(
                    "/agents",
                    headers=_api_headers(),
                    json={
                        "name": f"acme-chat-{uuid.uuid4().hex[:8]}",
                        "repo_full_name": REPO,
                        "channel": {"kind": "slack", "address": SLACK_CHANNEL},
                    },
                )
                assert created.status_code == 201, created.text
                agent_id = uuid.UUID(created.json()["id"])

                # Chat-only agent has no team; adding another Slack channel keeps it teamless.
                extra_slack = client.post(
                    f"/agents/{agent_id}/channels",
                    headers=_api_headers(),
                    json={"kind": "slack", "address": "C0EXAMPLE2"},
                )
                assert extra_slack.status_code == 201, extra_slack.text

                async def check_no_team(sessions: async_sessionmaker[AsyncSession]) -> None:
                    async with sessions() as session:
                        assert (
                            await coworker_team_store.team_id_for_agent_in(session, agent_id)
                            is None
                        )

                _run(check_no_team)

                # Adding a github channel provisions the default team and seeds its scope.
                bound_first = client.post(
                    f"/agents/{agent_id}/channels",
                    headers=_api_headers(),
                    json={"kind": "github", "address": REPO},
                )
                assert bound_first.status_code == 201, bound_first.text

                async def read_after_first(
                    sessions: async_sessionmaker[AsyncSession],
                ) -> tuple[uuid.UUID, uuid.UUID]:
                    async with sessions() as session:
                        team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
                        assert team is not None
                        assert team.version == 1
                        assert team.policy_version == 1
                        assert team.default_autonomy_level == AutonomyLevel.GUIDED
                        assert {
                            (s.resource_kind, s.provider_kind, s.host, s.external_id)
                            for s in team.scopes
                        } == {("repository", "github", "", REPO)}
                        selected = next(
                            wt
                            for wt in team.work_types
                            if wt.slug == coworker_team_store.SELECTED_ISSUE_SLUG
                        )
                        return team.id, selected.id

                team_id, selected_wt_id = _run(read_after_first)

                # A second github channel appends a scope to the same team (version only).
                bound_second = client.post(
                    f"/agents/{agent_id}/channels",
                    headers=_api_headers(),
                    json={"kind": "github", "address": OTHER_REPO},
                )
                assert bound_second.status_code == 201, bound_second.text

                async def check_after_second(sessions: async_sessionmaker[AsyncSession]) -> None:
                    async with sessions() as session:
                        team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
                        assert team is not None
                        assert team.id == team_id
                        assert team.version == 2
                        assert team.policy_version == 1
                        assert {
                            (s.resource_kind, s.provider_kind, s.host, s.external_id)
                            for s in team.scopes
                        } == {
                            ("repository", "github", "", REPO),
                            ("repository", "github", "", OTHER_REPO),
                        }
                        team_count = await session.scalar(
                            select(func.count()).select_from(CoworkerTeam)
                        )
                        assert team_count == 1

                _run(check_after_second)

                # The newly bound agent immediately admits labelled work at Guided.
                issue_number = next(_ISSUES)
                github_api.issue_number = issue_number
                resp = _post(
                    client,
                    "issues",
                    _issue_event("labeled", issue_number, label={"name": LABEL}),
                )
                assert resp.status_code == 200, resp.text
                assert resp.json()["status"] == "factory_admitted"

                items = _run(_work_item_rows)
                assert len(items) == 1
                assert items[0].team_id == team_id
                assert items[0].work_type_id == selected_wt_id
                assert items[0].work_type_source == "admitted"
                assert items[0].autonomy_level_at_intake == int(AutonomyLevel.GUIDED)
            finally:
                client.portal.call(external.aclose)
    finally:
        get_settings.cache_clear()


def test_create_agent_and_move_channel_provision_team_before_intake(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()

    try:
        with TestClient(create_app()) as client:
            # Creating an agent with a github binding provisions its team before any intake.
            created = client.post(
                "/agents",
                headers=_api_headers(),
                json={
                    "name": f"acme-init-gh-{uuid.uuid4().hex[:8]}",
                    "repo_full_name": REPO,
                    "channel": {"kind": "github", "address": REPO},
                },
            )
            assert created.status_code == 201, created.text
            gh_agent_id = created.json()["id"]

            listed = client.get(
                "/coworker-teams",
                headers=_api_headers(),
                params={"agent_id": gh_agent_id},
            )
            assert listed.status_code == 200, listed.text
            teams = listed.json()["items"]
            assert len(teams) == 1
            team = teams[0]
            assert team["version"] == 1
            assert team["policy_version"] == 1
            assert team["default_autonomy_level"] == int(AutonomyLevel.GUIDED)
            assert {wt["slug"] for wt in team["work_types"]} == {
                coworker_team_store.SELECTED_ISSUE_SLUG,
                coworker_team_store.SCHEDULED_CI_REPAIR_SLUG,
            }
            assert {
                (s["resource_kind"], s["provider_kind"], s["host"], s["external_id"])
                for s in team["scopes"]
            } == {("repository", "github", "", REPO)}

            # Moving the github binding appends the new repository scope and bumps version only.
            moved_repo = client.patch(
                f"/agents/{gh_agent_id}/channels",
                headers=_api_headers(),
                params={"kind": "github", "address": REPO},
                json={"kind": "github", "address": OTHER_REPO},
            )
            assert moved_repo.status_code == 200, moved_repo.text

            after_move = client.get(
                "/coworker-teams",
                headers=_api_headers(),
                params={"agent_id": gh_agent_id},
            )
            assert after_move.status_code == 200, after_move.text
            moved_teams = after_move.json()["items"]
            assert len(moved_teams) == 1
            assert moved_teams[0]["id"] == team["id"]
            assert moved_teams[0]["version"] == 2
            assert moved_teams[0]["policy_version"] == 1
            assert {
                (s["resource_kind"], s["provider_kind"], s["host"], s["external_id"])
                for s in moved_teams[0]["scopes"]
            } == {
                ("repository", "github", "", REPO),
                ("repository", "github", "", OTHER_REPO),
            }

            # Chat-only agent starts without a team; moving to github provisions one immediately.
            chat = client.post(
                "/agents",
                headers=_api_headers(),
                json={
                    "name": f"acme-move-gh-{uuid.uuid4().hex[:8]}",
                    "repo_full_name": "acme-corp/acme-moved",
                    "channel": {"kind": "slack", "address": SLACK_CHANNEL},
                },
            )
            assert chat.status_code == 201, chat.text
            chat_agent_id = chat.json()["id"]

            before_move = client.get(
                "/coworker-teams",
                headers=_api_headers(),
                params={"agent_id": chat_agent_id},
            )
            assert before_move.status_code == 200, before_move.text
            assert before_move.json()["items"] == []

            moved_to_gh = client.patch(
                f"/agents/{chat_agent_id}/channels",
                headers=_api_headers(),
                params={"kind": "slack", "address": SLACK_CHANNEL},
                json={"kind": "github", "address": "acme-corp/acme-moved"},
            )
            assert moved_to_gh.status_code == 200, moved_to_gh.text

            provisioned = client.get(
                "/coworker-teams",
                headers=_api_headers(),
                params={"agent_id": chat_agent_id},
            )
            assert provisioned.status_code == 200, provisioned.text
            prov_teams = provisioned.json()["items"]
            assert len(prov_teams) == 1
            assert prov_teams[0]["version"] == 1
            assert prov_teams[0]["policy_version"] == 1
            assert prov_teams[0]["default_autonomy_level"] == int(AutonomyLevel.GUIDED)
            assert {
                (s["resource_kind"], s["provider_kind"], s["host"], s["external_id"])
                for s in prov_teams[0]["scopes"]
            } == {("repository", "github", "", "acme-corp/acme-moved")}
    finally:
        get_settings.cache_clear()


def test_delete_agent_cascades_team_membership_and_clears_stamped_work_items(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github_api = GitHubAPI()

    try:
        with TestClient(create_app()) as client:
            external = httpx.AsyncClient(transport=httpx.MockTransport(github_api.handle))
            client.app.state.http_client = external
            try:
                created = client.post(
                    "/agents",
                    headers=_api_headers(),
                    json={
                        "name": f"acme-del-{uuid.uuid4().hex[:8]}",
                        "repo_full_name": REPO,
                        "channel": {"kind": "github", "address": REPO},
                    },
                )
                assert created.status_code == 201, created.text
                agent_id = created.json()["id"]

                listed = client.get(
                    "/coworker-teams",
                    headers=_api_headers(),
                    params={"agent_id": agent_id},
                )
                assert listed.status_code == 200, listed.text
                team_id = listed.json()["items"][0]["id"]

                issue_number = next(_ISSUES)
                github_api.issue_number = issue_number
                admitted = _post(
                    client,
                    "issues",
                    _issue_event("labeled", issue_number, label={"name": LABEL}),
                )
                assert admitted.status_code == 200, admitted.text
                assert admitted.json()["status"] == "factory_admitted"

                deleted = client.delete(f"/agents/{agent_id}", headers=_api_headers())
                assert deleted.status_code == 204, deleted.text

                after = client.get(f"/coworker-teams/{team_id}", headers=_api_headers())
                assert after.status_code == 200, after.text
                assert after.json()["members"] == []

                team_deleted = client.delete(
                    f"/coworker-teams/{team_id}",
                    headers=_api_headers(),
                    params={"expected_version": after.json()["version"]},
                )
                assert team_deleted.status_code == 204, team_deleted.text
            finally:
                client.portal.call(external.aclose)
    finally:
        get_settings.cache_clear()


def test_lock_agent_bindings_holds_agent_for_key_share() -> None:
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, channels=[("slack", SLACK_CHANNEL)])
        async with sessions.begin() as holder:
            await crud_channels.lock_agent_bindings(holder, agent_id)
            async with sessions.begin() as contender:
                with pytest.raises(DBAPIError):
                    await contender.execute(
                        text("SELECT id FROM curie.agents WHERE id = :id FOR UPDATE NOWAIT"),
                        {"id": agent_id},
                    )

    _run(body)


# --- 2. Manual API + lazy team provisioning + levels + refusals --------------------


def test_lazy_default_team_on_first_manual_api_admission_and_refusals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("CURIE_INTERNAL_WORKER_TOKEN", WORKER_TOKEN)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()

    try:

        async def setup(sessions: async_sessionmaker[AsyncSession]) -> uuid.UUID:
            return await seed_agent(sessions, channels=[("slack", SLACK_CHANNEL)])

        agent_id = _run(setup)

        with TestClient(create_app()) as client:
            # First admission lazily creates a default team and admits at Guided.
            first_req_id = uuid.uuid4()
            first = client.post(
                "/v1/internal/work-items/admissions",
                headers=WORKER_HEADERS,
                json=_manual_payload(agent_id, issue_number=next(_ISSUES), request_id=first_req_id),
            )
            assert first.status_code == 200, first.text

            async def verify_first(
                sessions: async_sessionmaker[AsyncSession],
            ) -> tuple[uuid.UUID, uuid.UUID]:
                async with sessions() as session:
                    team = await coworker_team_store.read_team_for_agent_in(session, agent_id)
                    assert team is not None
                    selected = next(
                        wt
                        for wt in team.work_types
                        if wt.slug == coworker_team_store.SELECTED_ISSUE_SLUG
                    )
                    items = list((await session.scalars(select(WorkItem))).all())
                    assert len(items) == 1
                    assert items[0].team_id == team.id
                    assert items[0].work_type_id == selected.id
                    assert items[0].work_type_source == "admitted"
                    assert items[0].autonomy_level_at_intake == int(AutonomyLevel.GUIDED)
                    return team.id, selected.id

            team_id, selected_wt_id = _run(verify_first)

            # Policy Off -> 409 policy_off, zero new WorkItems.
            _run(lambda s: _set_selected_policy(s, agent_id, autonomy_override=AutonomyLevel.OFF))
            refused_off = client.post(
                "/v1/internal/work-items/admissions",
                headers=WORKER_HEADERS,
                json=_manual_payload(agent_id, issue_number=next(_ISSUES)),
            )
            assert refused_off.status_code == 409, refused_off.text
            assert refused_off.json()["detail"] == {"code": "policy_off"}

            # Replay of the already-admitted request_id still succeeds even while Off.
            replayed = client.post(
                "/v1/internal/work-items/admissions",
                headers=WORKER_HEADERS,
                json=_manual_payload(
                    agent_id,
                    issue_number=int(_run(_work_item_rows)[0].tracker_issue_id),
                    request_id=first_req_id,
                ),
            )
            assert replayed.status_code == 200, replayed.text
            assert replayed.json()["replayed"] is True

            # admission_mode = deny -> 409 admission_denied, zero new WorkItems.
            _run(
                lambda s: _set_selected_policy(
                    s,
                    agent_id,
                    autonomy_override=AutonomyLevel.GUIDED,
                    admission_mode="deny",
                )
            )
            refused_deny = client.post(
                "/v1/internal/work-items/admissions",
                headers=WORKER_HEADERS,
                json=_manual_payload(agent_id, issue_number=next(_ISSUES)),
            )
            assert refused_deny.status_code == 409, refused_deny.text
            assert refused_deny.json()["detail"] == {"code": "admission_denied"}

            # Disabled manual_api trigger -> 409 trigger_unmatched, zero new WorkItems.
            _run(
                lambda s: _set_selected_policy(
                    s,
                    agent_id,
                    admission_mode="allow",
                    disable_trigger="manual_api",
                )
            )
            refused_unmatched = client.post(
                "/v1/internal/work-items/admissions",
                headers=WORKER_HEADERS,
                json=_manual_payload(agent_id, issue_number=next(_ISSUES)),
            )
            assert refused_unmatched.status_code == 409, refused_unmatched.text
            assert refused_unmatched.json()["detail"] == {"code": "trigger_unmatched"}

            items = _run(_work_item_rows)
            assert len(items) == 1
            assert items[0].team_id == team_id
            assert items[0].work_type_id == selected_wt_id
            assert items[0].autonomy_level_at_intake == int(AutonomyLevel.GUIDED)
    finally:
        get_settings.cache_clear()


async def _work_item_stamps(
    sessions: async_sessionmaker[AsyncSession], work_item_id: uuid.UUID
) -> tuple[uuid.UUID | None, uuid.UUID | None, str | None, int | None]:
    async with sessions() as session:
        item = await session.get(WorkItem, work_item_id)
        assert item is not None
        return (
            item.team_id,
            item.work_type_id,
            item.work_type_source,
            item.autonomy_level_at_intake,
        )


@pytest.mark.parametrize(
    "level",
    [
        AutonomyLevel.SUPERVISED,
        AutonomyLevel.GUIDED,
        AutonomyLevel.TRUSTED,
        AutonomyLevel.AUTONOMOUS,
    ],
    ids=["supervised", "guided", "trusted", "autonomous"],
)
def test_dispatch_admits_all_nonzero_levels_and_stamps_effective_level(
    monkeypatch: pytest.MonkeyPatch, level: AutonomyLevel
) -> None:
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, channels=[("slack", SLACK_CHANNEL)])
        seeded = await seed_default_team(sessions, agent_id, default_level=int(level))
        async with sessions() as session:
            result = await admit(session, _admission_facts(agent_id, issue_number=next(_ISSUES)))
        assert isinstance(result, WorkItemOutcome), result
        assert await _work_item_stamps(sessions, result.work_item.id) == (
            seeded.id,
            seeded.selected_work_type_id,
            "admitted",
            int(level),
        )

    try:
        _run(body)
    finally:
        get_settings.cache_clear()


def test_none_admission_signal_refuses_and_leaves_no_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, channels=[("slack", SLACK_CHANNEL)])
        async with sessions() as session:
            result = await admit(
                session, _admission_facts(agent_id, issue_number=next(_ISSUES), signal=None)
            )
        assert isinstance(result, DispatchConflict), result
        assert result.code == "trigger_unmatched"
        async with sessions() as session:
            assert await session.scalar(select(func.count()).select_from(WorkItem)) == 0
            assert await session.scalar(select(func.count()).select_from(ExecutionRequest)) == 0
            assert await session.scalar(select(func.count()).select_from(CoworkerTeam)) == 0
            assert await session.scalar(select(func.count()).select_from(CoworkerTeamMember)) == 0

    try:
        _run(body)
    finally:
        get_settings.cache_clear()


# --- 3. Replay, revision, and readmit immutability ---------------------------------


def test_replay_revision_and_readmit_preserve_stamps_across_policy_changes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id = await seed_agent(sessions, channels=[("slack", SLACK_CHANNEL)])
        seeded = await seed_default_team(
            sessions, agent_id, default_level=int(AutonomyLevel.GUIDED)
        )
        issue_number = next(_ISSUES)
        first_facts = _admission_facts(
            agent_id,
            issue_number=issue_number,
            signal=AdmissionSignal("label"),
            trigger_label=LABEL,
        )
        async with sessions() as session:
            admitted = await admit(session, first_facts)
        assert isinstance(admitted, WorkItemOutcome), admitted
        work_item_id = admitted.work_item.id
        expected_stamps = (
            seeded.id,
            seeded.selected_work_type_id,
            "admitted",
            int(AutonomyLevel.GUIDED),
        )
        assert await _work_item_stamps(sessions, work_item_id) == expected_stamps

        # Switch autonomy to Off: replay and revision still succeed and keep original stamps.
        await _set_selected_policy(sessions, agent_id, autonomy_override=AutonomyLevel.OFF)

        async with sessions() as session:
            replayed = await admit(session, first_facts)
        assert isinstance(replayed, WorkItemOutcome), replayed
        assert replayed.replayed is True
        assert await _work_item_stamps(sessions, work_item_id) == expected_stamps

        revision_facts = replace(
            first_facts,
            request_id=uuid.uuid4(),
            objective="Apply reviewer feedback",
            admission_signal=None,
        )
        async with sessions() as session:
            revised = await admit_revision(session, revision_facts)
        assert isinstance(revised, WorkItemOutcome), revised
        assert await _work_item_stamps(sessions, work_item_id) == expected_stamps

        # Cancel, switch autonomy to Autonomous (4), and readmit: original intake stamps stay 2.
        await _set_selected_policy(sessions, agent_id, autonomy_override=AutonomyLevel.AUTONOMOUS)
        async with sessions() as session:
            cancelled = await workitem_dispatch.cancel(
                session, work_item_id=work_item_id, expected_version=revised.work_item.version
            )
            assert isinstance(cancelled, WorkItemOutcome), cancelled
            await session.commit()

        readmit_facts = replace(
            first_facts,
            request_id=uuid.uuid4(),
            admission_signal=AdmissionSignal("label"),
        )
        async with sessions() as session:
            readmitted = await readmit(session, readmit_facts)
        assert isinstance(readmitted, WorkItemOutcome), readmitted
        assert await _work_item_stamps(sessions, work_item_id) == expected_stamps

        # Also verify readmit succeeds when autonomy is Off (existing item is not re-gated).
        await _set_selected_policy(sessions, agent_id, autonomy_override=AutonomyLevel.OFF)
        async with sessions() as session:
            cancelled_again = await workitem_dispatch.cancel(
                session, work_item_id=work_item_id, expected_version=readmitted.work_item.version
            )
            assert isinstance(cancelled_again, WorkItemOutcome), cancelled_again
            await session.commit()
        async with sessions() as session:
            readmitted_off = await readmit(session, replace(readmit_facts, request_id=uuid.uuid4()))
        assert isinstance(readmitted_off, WorkItemOutcome), readmitted_off
        assert await _work_item_stamps(sessions, work_item_id) == expected_stamps

    try:
        _run(body)
    finally:
        get_settings.cache_clear()


# --- 4. GitHub label intake (github_factory.py) ------------------------------------


@pytest.mark.parametrize(
    ("policy_kwargs", "expected_reason"),
    [
        ({"autonomy_override": AutonomyLevel.OFF}, "policy_off"),
        ({"admission_mode": "deny"}, "admission_denied"),
        ({"disable_trigger": "label"}, "trigger_unmatched"),
    ],
    ids=["policy_off", "admission_denied", "trigger_unmatched"],
)
def test_github_label_admission_refusal_creates_no_work_item_or_notice(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    policy_kwargs: dict[str, Any],
    expected_reason: str,
) -> None:
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github_api = GitHubAPI()

    try:
        with TestClient(create_app()) as client:
            external = httpx.AsyncClient(transport=httpx.MockTransport(github_api.handle))
            client.app.state.http_client = external
            try:
                created = client.post(
                    "/agents",
                    headers=_api_headers(),
                    json={
                        "name": f"acme-gh-{uuid.uuid4().hex[:8]}",
                        "repo_full_name": REPO,
                        "channel": {"kind": "github", "address": REPO},
                    },
                )
                assert created.status_code == 201, created.text
                agent_id = uuid.UUID(created.json()["id"])

                async def configure(sessions: async_sessionmaker[AsyncSession]) -> None:
                    await _set_selected_policy(sessions, agent_id, **policy_kwargs)

                _run(configure)

                with caplog.at_level(logging.INFO, logger="curie_api.github_factory"):
                    response = _post(
                        client,
                        "issues",
                        _issue_event("labeled", next(_ISSUES), label={"name": LABEL}),
                    )
                assert response.status_code == 200, response.text
                body = response.json()
                assert body["status"] == "factory_ignored"
                assert body["errors"] == [{"code": expected_reason}]
                assert _run(_counts) == (0, 0, 0)
                assert any(
                    f"reason={expected_reason}" in record.getMessage() for record in caplog.records
                )
            finally:
                client.portal.call(external.aclose)
    finally:
        get_settings.cache_clear()


def test_github_mention_revision_still_admits_when_work_type_is_off(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github_api = GitHubAPI()

    try:
        with TestClient(create_app()) as client:
            external = httpx.AsyncClient(transport=httpx.MockTransport(github_api.handle))
            client.app.state.http_client = external
            try:
                created = client.post(
                    "/agents",
                    headers=_api_headers(),
                    json={
                        "name": f"acme-mention-{uuid.uuid4().hex[:8]}",
                        "repo_full_name": REPO,
                        "channel": {"kind": "github", "address": REPO},
                    },
                )
                assert created.status_code == 201, created.text
                agent_id = uuid.UUID(created.json()["id"])
                issue_number = next(_ISSUES)
                github_api.issue_number = issue_number

                first = _post(
                    client,
                    "issues",
                    _issue_event("labeled", issue_number, label={"name": LABEL}),
                )
                assert first.status_code == 200, first.text
                assert first.json()["status"] == "factory_admitted"

                items = _run(_work_item_rows)
                assert len(items) == 1
                original_stamps = (
                    items[0].team_id,
                    items[0].work_type_id,
                    items[0].work_type_source,
                    items[0].autonomy_level_at_intake,
                )

                _run(
                    lambda s: _set_selected_policy(s, agent_id, autonomy_override=AutonomyLevel.OFF)
                )
                comment_body = f"@{MENTION} please update the test"
                github_api.comment_body = comment_body
                mention = _post(
                    client,
                    "issue_comment",
                    _comment_event(issue_number, comment_body, 7001),
                )
                assert mention.status_code == 200, mention.text
                assert mention.json()["status"] in ("factory_admitted", "factory_queued")

                after = _run(_work_item_rows)
                assert len(after) == 1
                assert (
                    after[0].team_id,
                    after[0].work_type_id,
                    after[0].work_type_source,
                    after[0].autonomy_level_at_intake,
                ) == original_stamps
            finally:
                client.portal.call(external.aclose)
    finally:
        get_settings.cache_clear()


# --- 5. Non-GitHub tracker intake (factory_tracker_intake.py) ----------------------


class _GitHubByIdFake(GitHubRepositoryFake):
    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repositories/{REPO_ID}":
            request = httpx.Request(
                request.method,
                request.url.copy_with(path=f"/repos/{REPO}"),
                headers=request.headers,
            )
        return super().handle(request)


class _JiraGitHubTransport(httpx.AsyncBaseTransport):
    def __init__(self, jira: jira_fake.JiraFake, github: GitHubRepositoryFake) -> None:
        self._jira = httpx.ASGITransport(app=jira.app)
        self._github = httpx.MockTransport(github.handle)

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if request.url.host == jira_fake.SITE_HOST:
            return await self._jira.handle_async_request(request)
        return await self._github.handle_async_request(request)


def test_tracker_label_intake_admits_guided_and_refuses_off_and_deny(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    starter_id = "5b10a0000000000000000a11"
    document = forges_document()
    document["trackers"].append(jira_fake.jira_tracker_entry(label=jira_fake.LABEL))
    document["bindings"] = [
        {
            "name": jira_fake.BINDING_NAME,
            "tracker": jira_fake.TRACKER_NAME,
            "tracker_scope_id": jira_fake.CLOUD_ID,
            "repos": [
                {
                    "alias": "bot",
                    "code_host": "github",
                    "project_id": str(REPO_ID),
                    "path": REPO,
                    "bases": [],
                }
            ],
            "default_repo": "bot",
            "start_authority": {"type": "allowlist", "accounts": [starter_id]},
        }
    ]
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, tmp_path / "forges"))
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch)

    jira = jira_fake.JiraFake()
    starter = jira.add_user(starter_id, "Acme Starter")
    github = _GitHubByIdFake()
    due: dict[str, float] = {}
    clock = 10_000.0

    def poll() -> None:
        nonlocal clock
        clock += 60.0

        async def go(sessions: async_sessionmaker[AsyncSession]) -> None:
            async with httpx.AsyncClient(
                transport=_JiraGitHubTransport(jira, github)
            ) as http_client:
                await factory_tracker_intake.poll_trackers(
                    sessions, get_settings(), http_client, due=due, clock=clock
                )

        _run(go)

    try:
        with TestClient(create_app()) as client:
            created = client.post(
                "/agents",
                headers=_api_headers(),
                json={
                    "name": f"acme-jira-{uuid.uuid4().hex[:8]}",
                    "repo_full_name": REPO,
                    "channel": {"kind": "jira", "address": jira_fake.BINDING_NAME},
                },
            )
            assert created.status_code == 201, created.text
            agent_id = uuid.UUID(created.json()["id"])

            # Guided: admits and stamps team + work_type.
            first_issue = jira.seed_issue(summary="Admit at Guided")
            jira.add_label(first_issue.id, jira_fake.LABEL, by=starter)
            poll()
            items = _run(_work_item_rows)
            assert len(items) == 1
            assert items[0].work_type_source == "admitted"
            assert items[0].autonomy_level_at_intake == int(AutonomyLevel.GUIDED)
            assert items[0].team_id is not None
            assert items[0].work_type_id is not None

            # Policy Off: refused and logged, no new WorkItem, no intake notice.
            _run(lambda s: _set_selected_policy(s, agent_id, autonomy_override=AutonomyLevel.OFF))
            off_issue = jira.seed_issue(summary="Refuse at Off")
            jira.add_label(off_issue.id, jira_fake.LABEL, by=starter)
            with caplog.at_level(logging.INFO, logger="curie_api.factory_tracker_intake"):
                poll()
            assert _run(_counts) == (1, 1, 0)
            assert any("policy_off" in record.getMessage() for record in caplog.records)

            # admission_mode = deny: refused and logged, no new WorkItem.
            _run(
                lambda s: _set_selected_policy(
                    s,
                    agent_id,
                    autonomy_override=AutonomyLevel.GUIDED,
                    admission_mode="deny",
                )
            )
            caplog.clear()
            deny_issue = jira.seed_issue(summary="Refuse on deny")
            jira.add_label(deny_issue.id, jira_fake.LABEL, by=starter)
            with caplog.at_level(logging.INFO, logger="curie_api.factory_tracker_intake"):
                poll()
            assert _run(_counts) == (1, 1, 0)
            assert any("admission_denied" in record.getMessage() for record in caplog.records)

            # Disabling only label (keeping slack_kickoff and manual_api enabled) refuses.
            _run(
                lambda s: _set_selected_policy(
                    s, agent_id, admission_mode="allow", disable_trigger="label"
                )
            )
            caplog.clear()
            unmatched_issue = jira.seed_issue(summary="Refuse when label trigger disabled")
            jira.add_label(unmatched_issue.id, jira_fake.LABEL, by=starter)
            with caplog.at_level(logging.INFO, logger="curie_api.factory_tracker_intake"):
                poll()
            assert _run(_counts) == (1, 1, 0)
            assert any("trigger_unmatched" in record.getMessage() for record in caplog.records)
    finally:
        get_settings.cache_clear()


# --- 6. Slack kickoff intake (factory_slack_kickoff.py) ----------------------------


def _kickoff_payload(issue_number: int) -> dict[str, Any]:
    message_ts = f"1800000900.{next(_TS):06d}"
    event_id = f"Ev0{uuid.uuid4().hex[:10].upper()}"
    event = {
        "type": "app_mention",
        "channel": SLACK_CHANNEL,
        "text": f"<@{SLACK_BOT_USER}> Please start <https://github.com/{REPO}/issues/{issue_number}>",
        "ts": message_ts,
        "team": SLACK_TEAM,
        "user": SLACK_USER,
        "user_team": SLACK_TEAM,
    }
    envelope = {
        "type": "event_callback",
        "event_id": event_id,
        "team_id": SLACK_TEAM,
        "event": event,
    }
    evidence = slack_evidence(envelope)
    assert evidence is not None
    delivery_id = delivery_key(event_id, SLACK_IDENTITY)
    identity = minted_adapter(SLACK_IDENTITY)
    receipt = SlackMentionReceipt(
        version=1,
        delivery_id=delivery_id,
        channel_identity=identity,
        channel=SLACK_CHANNEL,
        root_ts=message_ts,
        message_ts=message_ts,
        user_id=SLACK_USER,
        body=event["text"],
        evidence=evidence,
        driver_bot_id=None,
    )
    return {
        "delivery_id": delivery_id,
        "channel_identity": identity,
        "channel": SLACK_CHANNEL,
        "root_ts": message_ts,
        "author": SLACK_USER,
        "receipt": receipt.model_dump(mode="json"),
    }


def test_slack_kickoff_admits_guided_and_refuses_off_and_deny(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    for key, value in factory_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("CURIE_INTERNAL_WORKER_TOKEN", WORKER_TOKEN)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github_api = GitHubAPI()

    try:
        with TestClient(create_app()) as client:
            external = httpx.AsyncClient(transport=httpx.MockTransport(github_api.handle))
            client.app.state.http_client = external
            try:
                created = client.post(
                    "/agents",
                    headers=_api_headers(),
                    json={
                        "name": f"acme-slack-{uuid.uuid4().hex[:8]}",
                        "repo_full_name": REPO,
                        "channel": {"kind": "slack", "address": SLACK_CHANNEL},
                    },
                )
                assert created.status_code == 201, created.text
                agent_id = uuid.UUID(created.json()["id"])

                bound = client.post(
                    f"/agents/{agent_id}/channels",
                    headers=_api_headers(),
                    json={"kind": "github", "address": REPO},
                )
                assert bound.status_code == 201, bound.text

                async def seed_enrolled_slack_user(
                    sessions: async_sessionmaker[AsyncSession],
                ) -> None:
                    async with sessions.begin() as session:
                        installation = ProviderInstallation(
                            tenant_id=DEFAULT_TENANT_ID,
                            provider="slack",
                            external_account_id=SLACK_TEAM,
                        )
                        session.add(installation)
                        await session.flush()
                        session.add(
                            ChannelIdentity(
                                tenant_id=DEFAULT_TENANT_ID,
                                provider="slack",
                                name=SLACK_IDENTITY,
                                provider_installation_id=installation.id,
                            )
                        )
                        principal = Principal(
                            tenant_id=DEFAULT_TENANT_ID,
                            idp_subject=f"acme-slack-{uuid.uuid4().hex}",
                            type="human",
                        )
                        session.add(principal)
                        await session.flush()
                        namespace = await find_or_create_namespace(
                            session,
                            tenant_id=DEFAULT_TENANT_ID,
                            provider="slack",
                            authority=installation.authority,
                            kind="slack_workspace",
                            key=SLACK_TEAM,
                        )
                        session.add(
                            IdentityLink(
                                tenant_id=DEFAULT_TENANT_ID,
                                identity_namespace_id=namespace.id,
                                provider_native_id=SLACK_USER,
                                principal_id=principal.id,
                                created_by_principal_id=principal.id,
                                verification_source="admin_mapped",
                            )
                        )
                        session.add(
                            PersonalClaudeEnrollment(
                                tenant_id=DEFAULT_TENANT_ID,
                                principal_id=principal.id,
                                generation=2,
                                active=True,
                                version=1,
                            )
                        )

                _run(seed_enrolled_slack_user)

                # Guided: kickoff admits and stamps team + work_type.
                admitted = client.post(
                    "/v1/internal/factory-slack/kickoff",
                    headers=WORKER_HEADERS,
                    json=_kickoff_payload(next(_ISSUES)),
                )
                assert admitted.status_code == 200, admitted.text
                assert admitted.json()["outcome"] == "admitted"
                items = _run(_work_item_rows)
                assert len(items) == 1
                assert items[0].work_type_source == "admitted"
                assert items[0].autonomy_level_at_intake == int(AutonomyLevel.GUIDED)

                # Policy Off: refused, logged, no new WorkItem or Slack thread.
                _run(
                    lambda s: _set_selected_policy(s, agent_id, autonomy_override=AutonomyLevel.OFF)
                )
                with caplog.at_level(logging.INFO, logger="curie_api.factory_slack_kickoff"):
                    refused_off = client.post(
                        "/v1/internal/factory-slack/kickoff",
                        headers=WORKER_HEADERS,
                        json=_kickoff_payload(next(_ISSUES)),
                    )
                assert refused_off.status_code == 200, refused_off.text
                assert refused_off.json()["outcome"] == "admission_refused"
                assert refused_off.json()["reason"] == "policy_off"
                assert _run(_counts) == (1, 1, 0)
                assert any("reason=policy_off" in record.getMessage() for record in caplog.records)

                # admission_mode = deny: refused, logged, no new WorkItem.
                _run(
                    lambda s: _set_selected_policy(
                        s,
                        agent_id,
                        autonomy_override=AutonomyLevel.GUIDED,
                        admission_mode="deny",
                    )
                )
                caplog.clear()
                with caplog.at_level(logging.INFO, logger="curie_api.factory_slack_kickoff"):
                    refused_deny = client.post(
                        "/v1/internal/factory-slack/kickoff",
                        headers=WORKER_HEADERS,
                        json=_kickoff_payload(next(_ISSUES)),
                    )
                assert refused_deny.status_code == 200, refused_deny.text
                assert refused_deny.json()["outcome"] == "admission_refused"
                assert refused_deny.json()["reason"] == "admission_denied"
                assert _run(_counts) == (1, 1, 0)
                assert any(
                    "reason=admission_denied" in record.getMessage() for record in caplog.records
                )

                # Disabling only slack_kickoff (keeping label and manual_api enabled) refuses.
                _run(
                    lambda s: _set_selected_policy(
                        s,
                        agent_id,
                        admission_mode="allow",
                        disable_trigger="slack_kickoff",
                    )
                )
                caplog.clear()
                with caplog.at_level(logging.INFO, logger="curie_api.factory_slack_kickoff"):
                    refused_unmatched = client.post(
                        "/v1/internal/factory-slack/kickoff",
                        headers=WORKER_HEADERS,
                        json=_kickoff_payload(next(_ISSUES)),
                    )
                assert refused_unmatched.status_code == 200, refused_unmatched.text
                assert refused_unmatched.json()["outcome"] == "admission_refused"
                assert refused_unmatched.json()["reason"] == "trigger_unmatched"
                assert _run(_counts) == (1, 1, 0)
                assert any(
                    "reason=trigger_unmatched" in record.getMessage() for record in caplog.records
                )

                async def slack_thread_count(sessions: async_sessionmaker[AsyncSession]) -> int:
                    async with sessions() as session:
                        return int(
                            await session.scalar(
                                select(func.count()).select_from(FactorySlackThread)
                            )
                            or 0
                        )

                assert _run(slack_thread_count) == 1
            finally:
                client.portal.call(external.aclose)
    finally:
        get_settings.cache_clear()


# --- 7. Persisted signal rules over the same tracker-qualified identity --------


def _rule_forges() -> ForgesConfig:
    return ForgesConfig.model_validate(
        forges_document(bindings=[github_repository_binding()])
    )


def _tracker_envelope(issue_number: int, label: str) -> dict[str, Any]:
    from curie_api.forges.types import TrackerIssueRef

    issue = TrackerIssueRef(GITHUB, "github.com", str(REPO_ID), str(issue_number))
    return tracker_selection_envelope(
        source_system_kind=GITHUB,
        source_host="github.com",
        resource_native_id=str(REPO_ID),
        subject_native_id=str(issue_number),
        provider_event_id=str(90000 + issue_number),
        occurred_at=None,
        label=label,
        logical_key=tracker_issue_logical_work_key(issue),
    ) | {"connection_provenance": {"repository_id": str(REPO_ID)}}


async def _seed_rule_team(
    sessions: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
    agent_id = await seed_agent(sessions, channels=[("slack", SLACK_CHANNEL)])
    seeded = await seed_default_team(sessions, agent_id, default_level=int(AutonomyLevel.GUIDED))
    assert seeded.selected_work_type_id is not None
    second_wt = await seed_work_type(
        sessions,
        seeded,
        slug="triage",
        autonomy_override=None,
    )
    async with sessions.begin() as session:
        session.add(
            CoworkerTeamScope(
                id=uuid.uuid4(),
                tenant_id=DEFAULT_TENANT_ID,
                team_id=seeded.id,
                resource_kind="tracker",
                provider_kind="github",
                host="github.com",
                external_id=str(REPO_ID),
                display_name=REPO,
            )
        )
    return agent_id, seeded.selected_work_type_id, second_wt, seeded.id


def _rule_spec(
    work_type_id: uuid.UUID,
    agent_id: uuid.UUID,
    *,
    labels: tuple[str, ...],
    conditions: tuple[Any, ...] = (),
    enabled: bool = True,
) -> Any:
    from curie_api import coworker_intake

    return coworker_intake.IntakeRuleSpec(
        work_type_id=work_type_id,
        agent_id=agent_id,
        signal_key=coworker_intake.TRACKER_SIGNAL_KEY,
        provider_kind="github",
        source_host="github.com",
        connection_name="github",
        resource_kind="tracker",
        resource_native_id=str(REPO_ID),
        resource_display_name=REPO,
        pickup_labels=labels,
        conditions=conditions,
        enabled=enabled,
    )


def test_rule_evaluator_any_of_labels_classification_and_equivalent_overlap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_api import coworker_intake

    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    forges = _rule_forges()

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id, selected_wt, _second_wt, team_id = await _seed_rule_team(sessions, monkeypatch)
        async with sessions.begin() as session:
            created = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                None,
                _rule_spec(selected_wt, agent_id, labels=("curie-factory", "bug")),
                1,
                ADMIN_ACTOR,
                forges,
            )
        assert isinstance(created, coworker_team_store.TeamWritten)
        async with sessions.begin() as session:
            overlapping = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                None,
                _rule_spec(selected_wt, agent_id, labels=("curie-factory",)),
                2,
                ADMIN_ACTOR,
                forges,
            )
        assert isinstance(overlapping, coworker_team_store.TeamWritten)
        async with sessions.begin() as session:
            classified = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                None,
                _rule_spec(
                    selected_wt,
                    agent_id,
                    labels=("curie-factory", "bug"),
                    conditions=(
                        coworker_intake.IntakeCondition(
                            field="label", operator="eq", value="needs-review"
                        ),
                    ),
                ),
                3,
                ADMIN_ACTOR,
                forges,
            )
        assert isinstance(classified, coworker_team_store.TeamWritten)

        async with sessions() as session:
            issue_number = next(_ISSUES)
            # Neither label: no rule matches.
            neither = await coworker_intake.evaluate_rules_in(
                session,
                _tracker_envelope(issue_number, ""),
                labels=(),
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert neither.outcome == "no_match"
            # Either label alone qualifies; both coalesce equivalent rules into one route.
            only_a = await coworker_intake.evaluate_rules_in(
                session,
                _tracker_envelope(issue_number, "curie-factory"),
                labels=("curie-factory",),
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert only_a.outcome == "match"
            assert len(only_a.routes) == 1
            only_b = await coworker_intake.evaluate_rules_in(
                session,
                _tracker_envelope(issue_number, "bug"),
                labels=("bug",),
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert only_b.outcome == "match"
            assert len(only_b.routes) == 1
            both = await coworker_intake.evaluate_rules_in(
                session,
                _tracker_envelope(issue_number, "curie-factory"),
                labels=("curie-factory", "bug"),
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert both.outcome == "match"
            assert len(both.routes) == 1
            # The separate classification rule only matches when its condition is
            # also true; selecting two pickup labels never implicitly requires both.
            with_classification = await coworker_intake.evaluate_rules_in(
                session,
                _tracker_envelope(issue_number, "curie-factory"),
                labels=("curie-factory", "needs-review"),
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert with_classification.outcome == "match"
            without_classification = await coworker_intake.evaluate_rules_in(
                session,
                _tracker_envelope(issue_number, "curie-factory"),
                labels=("curie-factory",),
                tenant_id=DEFAULT_TENANT_ID,
            )
            assert all(
                match.rule.conditions == ()
                for match in without_classification.matches
            )

    try:
        _run(body)
    finally:
        get_settings.cache_clear()


def test_rule_dispatch_conflict_and_equivalent_repeat_keep_one_work_item(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    forges = _rule_forges()

    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id, selected_wt, second_wt, team_id = await _seed_rule_team(sessions, monkeypatch)
        async with sessions.begin() as session:
            first = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                None,
                _rule_spec(selected_wt, agent_id, labels=("curie-factory", "bug")),
                1,
                ADMIN_ACTOR,
                forges,
            )
            assert isinstance(first, coworker_team_store.TeamWritten)
        async with sessions.begin() as session:
            second = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                None,
                _rule_spec(second_wt, agent_id, labels=("bug",)),
                2,
                ADMIN_ACTOR,
                forges,
            )
            assert isinstance(second, coworker_team_store.TeamWritten)

        issue_number = next(_ISSUES)
        envelope = _tracker_envelope(issue_number, "bug")
        conflict_facts = _admission_facts(
            agent_id,
            issue_number=issue_number,
            signal=AdmissionSignal(
                "label",
                occurrence=envelope,
                labels=("curie-factory", "bug"),
            ),
            trigger_label="bug",
        )
        async with sessions() as session:
            conflict = await admit(session, conflict_facts)
            assert isinstance(conflict, DispatchConflict)
            assert conflict.code == "intake_conflict"
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(WorkItem)
                    .where(WorkItem.tracker_issue_id == str(issue_number))
                )
            ) == 0

        # One route only: both pickup labels on the same issue coalesce to one
        # WorkItem, and a repeat delivery keeps that same tracker-qualified item.
        async with sessions.begin() as session:
            team = await coworker_team_store.read_team_in(session, team_id)
            second_rule = next(
                rule for rule in team.intake_rules
                if rule.work_type_id == second_wt and rule.legacy_trigger_id is None
            )
            removed = await coworker_team_store.delete_intake_rule_in(
                session, team_id, second_rule.id, team.version, ADMIN_ACTOR
            )
            assert isinstance(removed, coworker_team_store.TeamWritten)
        single_facts = _admission_facts(
            agent_id,
            issue_number=issue_number,
            signal=AdmissionSignal(
                "label",
                occurrence=envelope,
                labels=("curie-factory", "bug"),
            ),
            trigger_label="bug",
        )
        async with sessions() as session:
            admitted = await admit(session, single_facts)
        assert isinstance(admitted, WorkItemOutcome), admitted
        item_id = admitted.work_item.id
        async with sessions() as session:
            repeat = await workitem_dispatch.readmit(
                session,
                replace(single_facts, request_id=uuid.uuid4()),
            )
        assert isinstance(repeat, WorkItemOutcome), repeat
        async with sessions() as session:
            rows = await session.scalars(
                select(WorkItem).where(WorkItem.tracker_issue_id == str(issue_number))
            )
            items = list(rows.all())
            assert [item.id for item in items] == [item_id]
            assert items[0].team_id == team_id
            assert items[0].work_type_id == selected_wt

    try:
        _run(body)
    finally:
        get_settings.cache_clear()


def test_catalog_and_rule_validation_rejects_unsupported_provider_or_field(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_api import coworker_intake

    forges = _rule_forges()
    spec = _rule_spec(
        uuid.uuid4(),
        uuid.uuid4(),
        labels=("curie-factory",),
        conditions=(
            coworker_intake.IntakeCondition(field="not_published", operator="eq", value="x"),
        ),
    )
    with pytest.raises(coworker_intake.IntakeRuleError) as exc:
        coworker_intake.validate_rule_spec(spec, forges=forges)
    assert exc.value.code == "unsupported_field"
    wrong_provider = coworker_intake.IntakeRuleSpec(
        **{**spec.__dict__, "signal_key": "tracker.issue_selected", "provider_kind": "linear",
           "conditions": ()}
    )
    with pytest.raises(coworker_intake.IntakeRuleError) as exc:
        coworker_intake.validate_rule_spec(wrong_provider, forges=forges)
    assert exc.value.code == "unsupported_provider_pair"


def test_rule_api_previews_provider_labels_and_never_mutates_issue_labels(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for key, value in factory_env(
        tmp_path, bindings=[github_repository_binding()]
    ).items():
        monkeypatch.setenv(key, value)
    get_settings.cache_clear()
    fake_installation_tokens(monkeypatch, _Credentials())
    github_api = GitHubAPI()
    github_api.available_labels = ["curie-factory", "bug", "needs-review"]
    github_api.workflows = [
        {
            "id": 4242,
            "name": "Scheduled repair",
            "path": ".github/workflows/repair.yml",
            "state": "active",
        }
    ]

    try:
        with TestClient(create_app()) as client:
            external = httpx.AsyncClient(transport=httpx.MockTransport(github_api.handle))
            client.app.state.http_client = external
            try:
                created = client.post(
                    "/agents",
                    headers=_api_headers(),
                    json={
                        "name": f"acme-rules-{uuid.uuid4().hex[:8]}",
                        "repo_full_name": REPO,
                        "channel": {"kind": "github", "address": REPO},
                    },
                )
                assert created.status_code == 201, created.text
                agent_id = uuid.UUID(created.json()["id"])
                teams = client.get("/coworker-teams", headers=_api_headers())
                assert teams.status_code == 200, teams.text
                team = teams.json()["items"][0]
                team_id = uuid.UUID(team["id"])
                work_type = next(
                    wt for wt in team["work_types"] if wt["slug"] == "selected-issue"
                )

                options = client.get(
                    f"/coworker-teams/{team_id}/provider-options?signal_key=tracker.issue_selected",
                    headers=_api_headers(),
                )
                assert options.status_code == 200, options.text
                resource = next(
                    row for row in options.json()["resources"]
                    if row["provider_kind"] == "github"
                )
                assert resource["team_scope"] is True
                labels = client.get(
                    f"/coworker-teams/{team_id}/provider-options/labels"
                    f"?connection_name={resource['connection_name']}"
                    f"&resource_native_id={resource['resource_native_id']}",
                    headers=_api_headers(),
                )
                assert labels.status_code == 200, labels.text
                assert {row["name"] for row in labels.json()["labels"]} == {
                    "curie-factory",
                    "bug",
                    "needs-review",
                }

                draft = {
                    "work_type_id": work_type["id"],
                    "agent_id": str(agent_id),
                    "signal_key": "tracker.issue_selected",
                    "provider_kind": "github",
                    "source_host": resource["source_host"],
                    "connection_name": resource["connection_name"],
                    "binding_name": resource["binding_name"],
                    "resource_kind": "tracker",
                    "resource_native_id": resource["resource_native_id"],
                    "resource_display_name": REPO,
                    "pickup_labels": ["curie-factory", "bug"],
                    "conditions": [],
                    "notes": "Release team only",
                    "enabled": True,
                }
                created_rule = client.post(
                    f"/coworker-teams/{team_id}/intake-rules",
                    headers=_api_headers(),
                    json={**draft, "expected_version": team["version"]},
                )
                assert created_rule.status_code == 201, created_rule.text
                saved = created_rule.json()
                assert saved["version"] == team["version"] + 1
                rule = saved["intake_rules"][0]
                assert rule["pickup_labels"] == ["curie-factory", "bug"]
                assert "any of curie-factory, bug" in rule["match_summary"]
                assert "Release team only" not in rule["match_summary"]

                stale = client.post(
                    f"/coworker-teams/{team_id}/intake-rules",
                    headers=_api_headers(),
                    json={**draft, "expected_version": team["version"]},
                )
                assert stale.status_code == 409
                assert stale.json()["detail"]["code"] == "team_version_conflict"

                preview_match = client.post(
                    f"/coworker-teams/{team_id}/intake-rules/preview",
                    headers=_api_headers(),
                    json={
                        "signal_key": "tracker.issue_selected",
                        "labels": ["curie-factory"],
                        "sample": {
                            "signal_key": "tracker.issue_selected",
                            "source_system_kind": "github",
                            "source_host": "github.com",
                            "resource_native_id": resource["resource_native_id"],
                            "label": "curie-factory",
                        },
                    },
                )
                assert preview_match.status_code == 200, preview_match.text
                assert preview_match.json()["outcome"] == "match"
                preview_none = client.post(
                    f"/coworker-teams/{team_id}/intake-rules/preview",
                    headers=_api_headers(),
                    json={
                        "signal_key": "tracker.issue_selected",
                        "labels": [],
                        "sample": {
                            "signal_key": "tracker.issue_selected",
                            "source_system_kind": "github",
                            "source_host": "github.com",
                            "resource_native_id": resource["resource_native_id"],
                            "label": "",
                        },
                    },
                )
                assert preview_none.status_code == 200, preview_none.text
                assert preview_none.json()["outcome"] == "no_match"
                workflows = client.get(
                    f"/coworker-teams/{team_id}/provider-options/workflows"
                    f"?connection_name={resource['connection_name']}"
                    f"&resource_native_id={resource['resource_native_id']}",
                    headers=_api_headers(),
                )
                assert workflows.status_code == 200, workflows.text
                listed = workflows.json()["workflows"]
                assert [row["id"] for row in listed] == [4242]
                assert listed[0]["observable"] is False
                assert "No scheduled CI source is configured" in listed[0]["limitation"]
                unavailable_ci = client.post(
                    f"/coworker-teams/{team_id}/intake-rules",
                    headers=_api_headers(),
                    json={
                        **draft,
                        "expected_version": saved["version"],
                        "signal_key": "ci.scheduled_test_failure",
                        "resource_kind": "repository",
                        "pickup_labels": [],
                        "conditions": [
                            {
                                "field": "wrapper_workflow_id",
                                "operator": "eq",
                                "value": 4242,
                            }
                        ],
                    },
                )
                assert unavailable_ci.status_code == 422
                assert unavailable_ci.json()["detail"]["code"] == "intake_rule_invalid"
                message = unavailable_ci.json()["detail"]["message"]
                assert "not a configured observable scheduled CI source" in message
                invalid = client.post(
                    f"/coworker-teams/{team_id}/intake-rules",
                    headers=_api_headers(),
                    json={
                        **draft,
                        "expected_version": saved["version"],
                        "conditions": [{"field": "no_such_field", "operator": "eq", "value": "x"}],
                    },
                )
                assert invalid.status_code == 422
                assert invalid.json()["detail"]["code"] == "intake_rule_invalid"
                # A rule-only pickup label reaches the webhook parser and admits
                # through the persisted rule route without provider label mutation.
                issue_number = next(_ISSUES)
                github_api.planted_issues[issue_number] = PlantedIssue(
                    labels=("bug",),
                    events=[issue_event("labeled", event_id=77001, label="bug")],
                )
                webhook = _post(
                    client,
                    "issues",
                    _issue_event("labeled", issue_number, label={"name": "bug"}),
                )
                assert webhook.status_code == 200, webhook.text
                assert webhook.json()["status"] == "factory_admitted"
                items = _run(_work_item_rows)
                assert any(
                    item.tracker_issue_id == str(issue_number)
                    for item in items
                )
                # Rule reads and preview never add labels to provider issues.
                assert github_api.label_requests == []
            finally:
                client.portal.call(external.aclose)
    finally:
        get_settings.cache_clear()


def test_rule_eligibility_is_revalidated_when_scope_is_removed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    async def body(sessions: async_sessionmaker[AsyncSession]) -> None:
        agent_id, selected_wt, _second_wt, team_id = await _seed_rule_team(sessions, monkeypatch)
        async with sessions.begin() as session:
            created = await coworker_team_store.upsert_intake_rule_in(
                session,
                team_id,
                None,
                _rule_spec(selected_wt, agent_id, labels=("curie-factory",)),
                1,
                ADMIN_ACTOR,
                _rule_forges(),
            )
            assert isinstance(created, coworker_team_store.TeamWritten)
        async with sessions.begin() as session:
            await session.execute(
                text("DELETE FROM curie.coworker_team_scopes WHERE team_id = :team"),
                {"team": team_id},
            )
        issue_number = next(_ISSUES)
        facts = _admission_facts(
            agent_id,
            issue_number=issue_number,
            signal=AdmissionSignal(
                "label",
                occurrence=_tracker_envelope(issue_number, "curie-factory"),
                labels=("curie-factory",),
            ),
            trigger_label="curie-factory",
        )
        async with sessions() as session:
            refused = await admit(session, facts)
            assert isinstance(refused, DispatchConflict)
            assert refused.code == "trigger_unmatched"
            assert (
                await session.scalar(
                    select(func.count())
                    .select_from(WorkItem)
                    .where(WorkItem.tracker_issue_id == str(issue_number))
                )
            ) == 0

    try:
        _run(body)
    finally:
        get_settings.cache_clear()
