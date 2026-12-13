"""Co-worker team routes black-box tests (ADR 0307).

The real ``create_app()`` over ASGI against real Postgres and the real team
store, with principal console sessions from the repo's in-process OIDC
provider and one bound GitHub repository in the forges config. Nothing
inside the API is faked. The shared ``clean_db`` truncation does not know
the coworker tables, so the stack fixture truncates them explicitly at
setup and teardown.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
from coworker_team_support import (
    SeededTeam,
    seed_agent,
    seed_default_team,
    seed_principal,
    seed_team,
    seed_work_type,
)
from curie_api.auth import CONSOLE_SESSION_COOKIE
from curie_api.config import get_settings
from curie_api.factory_autonomy import BoundWorkflow
from curie_api.forges.types import RepositoryRef
from curie_api.models import DEFAULT_TENANT_ID, WorkItem
from curie_internal.sandbox_token import mint
from forge_fakes.github import (
    REPO,
    REPO_ID,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from personal_enrollment_support import ORIGIN, FakeCustodyStore, Owner
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

REPOSITORY = {"kind": "github", "host": "github.com", "project_id": str(REPO_ID), "path": REPO}
CI_WORKFLOW = BoundWorkflow(
    repository=RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO),
    workflow_id=7,
)
PLATFORM_ACTOR = {"id": "platform-key", "login": "platform key"}


@dataclass
class Stack:
    client: Any
    tenant_id: uuid.UUID
    owner: Owner
    platform: dict[str, str]


def _truncate_coworker_tables() -> None:
    pe.rows(
        "TRUNCATE curie.coworker_team_owners, curie.coworker_team_members, "
        "curie.coworker_team_scopes, curie.coworker_work_type_triggers, "
        "curie.coworker_work_types, curie.coworker_teams CASCADE"
    )


@pytest.fixture
def stack(clean_db: None, tmp_path: Path) -> Iterator[Stack]:
    pe.cleanup_owned()
    document = forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
    forges = forges_env_json(document, tmp_path)
    with (
        enrollment.identity_provider() as idp,
        enrollment.environment({"CURIE_FORGES": forges}),
        enrollment.enrollment_app(FakeCustodyStore()) as client,
    ):
        tenant_id = enrollment.seed_tenant()
        _truncate_coworker_tables()
        yield Stack(
            client=client,
            tenant_id=tenant_id,
            owner=enrollment.seed_owner(tenant_id, issuer=idp.issuer),
            platform={"X-API-Key": get_settings().api_key},
        )
        _truncate_coworker_tables()
    assert pe.cleanup_owned() == 0


def _seed[T](make: Callable[[async_sessionmaker[AsyncSession]], Awaitable[T]]) -> T:
    async def go(session: AsyncSession) -> T:
        maker = async_sessionmaker(session.bind, expire_on_commit=False)
        return await make(maker)

    return pe.with_session(go)


def _seeded_default_team(stack: Stack) -> tuple[uuid.UUID, SeededTeam]:
    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    team = _seed(lambda sessions: seed_default_team(sessions, agent_id, ci_workflow=CI_WORKFLOW))
    return agent_id, team


def _login_code_session(stack: Stack) -> dict[str, str]:
    minted = stack.client.post(
        "/console/login-codes", json={"subject": "U0EXAMPLE1"}, headers=stack.platform
    )
    assert minted.status_code == 201, minted.text
    exchanged = stack.client.post("/console/session", json={"code": minted.json()["code"]})
    assert exchanged.status_code == 200, exchanged.text
    token = stack.client.cookies.get(CONSOLE_SESSION_COOKIE)
    assert isinstance(token, str) and token
    stack.client.cookies.clear()
    return {"Cookie": f"{CONSOLE_SESSION_COOKIE}={token}", "Origin": ORIGIN}


def _version(stack: Stack, team_id: uuid.UUID, headers: dict[str, str]) -> int:
    response = stack.client.get(f"/coworker-teams/{team_id}", headers=headers)
    assert response.status_code == 200, response.text
    return response.json()["version"]


def _stamp_work_item(
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID | None,
) -> None:
    async def add(sessions: async_sessionmaker[AsyncSession]) -> None:
        async with sessions.begin() as session:
            session.add(
                WorkItem(
                    tenant_id=tenant_id,
                    tracker_kind="github",
                    tracker_host="github.com",
                    tracker_scope_id=str(REPO_ID),
                    tracker_issue_id=str(uuid.uuid4().int % 100000),
                    code_host_kind="github",
                    code_host_host="github.com",
                    repository_project_id=str(REPO_ID),
                    code_host_installation_id=202,
                    agent_id=agent_id,
                    repository_path=REPO,
                    conversation_id=f"conv-{uuid.uuid4().hex[:12]}",
                    team_id=team_id,
                    work_type_id=work_type_id,
                    work_type_source="admitted" if work_type_id is not None else None,
                    autonomy_level_at_intake=2 if work_type_id is not None else None,
                )
            )

    _seed(add)


def _work_type_body(**overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "expected_version": 1,
        "slug": "bug-fix",
        "name": "Bug fix",
        "objective": "Fix the bug",
        "acceptable_result": "Bug fixed",
        "admission_rule": "Labelled issues only",
        "triggers": [{"trigger_kind": "label"}],
    }
    body.update(overrides)
    return body


# --- reads ------------------------------------------------------------------------------


def test_platform_reads_seeded_team_with_work_types_and_triggers(stack: Stack) -> None:
    agent_id, seeded = _seeded_default_team(stack)
    response = stack.client.get(f"/coworker-teams/{seeded.id}", headers=stack.platform)
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert body["tenant_id"] == str(stack.tenant_id)
    assert body["version"] == 1
    assert body["policy_version"] == 1
    assert [member["agent_id"] for member in body["members"]] == [str(agent_id)]
    assert [wt["slug"] for wt in body["work_types"]] == [
        "scheduled-ci-repair",
        "selected-issue",
    ]
    by_slug = {wt["slug"]: wt for wt in body["work_types"]}
    ci_triggers = by_slug["scheduled-ci-repair"]["triggers"]
    assert ci_triggers[0]["trigger_kind"] == "ci_workflow"
    assert ci_triggers[0]["repository"] == REPOSITORY
    assert ci_triggers[0]["workflow_id"] == 7
    assert {t["trigger_kind"] for t in by_slug["selected-issue"]["triggers"]} == {
        "label",
        "slack_kickoff",
        "manual_api",
    }
    assert by_slug["selected-issue"]["autonomy_override"] == "inherit"
    assert [level["level"] for level in body["levels"]] == [0, 1, 2, 3, 4]
    assert body["always_ask"]
    assert body["answer_surfaces"] == ["github", "slack", "console"]


def test_list_by_agent_and_unknown_agent(stack: Stack) -> None:
    agent_id, seeded = _seeded_default_team(stack)
    listed = stack.client.get(f"/coworker-teams?agent_id={agent_id}", headers=stack.platform)
    assert listed.status_code == 200, listed.text
    assert [item["id"] for item in listed.json()["items"]] == [str(seeded.id)]

    unknown = stack.client.get(f"/coworker-teams?agent_id={uuid.uuid4()}", headers=stack.platform)
    assert unknown.status_code == 404
    assert unknown.json()["detail"]["code"] == "coworker_team_not_found"


def test_unknown_team_is_coded_404(stack: Stack) -> None:
    response = stack.client.get(f"/coworker-teams/{uuid.uuid4()}", headers=stack.platform)
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "coworker_team_not_found"
    assert response.headers["cache-control"] == "no-store"


def test_principal_reads_own_tenant_only(stack: Stack) -> None:
    _own_agent, own_team = _seeded_default_team(stack)
    foreign_tenant = enrollment.seed_tenant()
    foreign_agent = _seed(lambda sessions: seed_agent(sessions, tenant_id=foreign_tenant))
    foreign_team = _seed(
        lambda sessions: seed_team(sessions, tenant_id=foreign_tenant, agent_ids=[foreign_agent])
    )
    headers = stack.owner.headers()

    own = stack.client.get(f"/coworker-teams/{own_team.id}", headers=headers)
    assert own.status_code == 200, own.text

    foreign = stack.client.get(f"/coworker-teams/{foreign_team.id}", headers=headers)
    assert foreign.status_code == 404
    assert foreign.json()["detail"]["code"] == "coworker_team_not_found"

    listed = stack.client.get("/coworker-teams", headers=headers)
    assert listed.status_code == 200, listed.text
    assert [item["id"] for item in listed.json()["items"]] == [str(own_team.id)]

    by_foreign_agent = stack.client.get(
        f"/coworker-teams?agent_id={foreign_agent}", headers=headers
    )
    assert by_foreign_agent.status_code == 404
    assert by_foreign_agent.json()["detail"]["code"] == "coworker_team_not_found"


def test_login_code_session_sees_all_tenants(stack: Stack) -> None:
    _agent_id, own_team = _seeded_default_team(stack)
    foreign_tenant = enrollment.seed_tenant()
    foreign_team = _seed(lambda sessions: seed_team(sessions, tenant_id=foreign_tenant))
    headers = _login_code_session(stack)
    for team_id in (own_team.id, foreign_team.id):
        response = stack.client.get(f"/coworker-teams/{team_id}", headers=headers)
        assert response.status_code == 200, response.text


def test_unauthenticated_and_scoped_credentials_are_refused(stack: Stack) -> None:
    agent_id, seeded = _seeded_default_team(stack)
    scoped = mint(get_settings().api_key, agent=str(agent_id), scope="state", exp=4102444800)
    for headers in ({}, {"X-API-Key": scoped}, {"X-API-Key": "wrong-key"}):
        response = stack.client.get(f"/coworker-teams/{seeded.id}", headers=headers)
        assert response.status_code == 401, response.text
        assert response.headers["cache-control"] == "no-store"


# --- create -----------------------------------------------------------------------------


def test_platform_create_with_owners_scopes_and_members(stack: Stack) -> None:
    tenant_b = enrollment.seed_tenant()
    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=tenant_b, name="acme-b1"))
    owner_id = _seed(lambda sessions: seed_principal(sessions, tenant_id=tenant_b))
    response = stack.client.post(
        "/coworker-teams",
        headers=stack.platform,
        json={
            "slug": "delivery-team",
            "name": "Delivery Team",
            "description": "Owns core delivery",
            "owner_principal_ids": [str(owner_id)],
            "scopes": [
                {
                    "resource_kind": "repository",
                    "provider_kind": "github",
                    "host": "github.com",
                    "external_id": "acme-corp/acme-bot",
                    "display_name": "acme-corp/acme-bot",
                }
            ],
            "member_agent_ids": [str(agent_id)],
            "default_autonomy_level": 3,
        },
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["tenant_id"] == str(tenant_b)
    assert body["version"] == 1
    assert body["policy_version"] == 1
    assert body["memory_scope_key"] == f"team:{body['id']}"
    assert body["default_autonomy_level"] == 3
    assert [o["principal_id"] for o in body["owners"]] == [str(owner_id)]
    assert [m["agent_id"] for m in body["members"]] == [str(agent_id)]
    assert body["scopes"][0]["external_id"] == "acme-corp/acme-bot"
    assert body["updated_by"] == PLATFORM_ACTOR
    assert response.headers["cache-control"] == "no-store"


def test_platform_create_without_members_uses_default_tenant(stack: Stack) -> None:
    response = stack.client.post(
        "/coworker-teams",
        headers=stack.platform,
        json={"slug": "empty-team", "name": "Empty Team"},
    )
    assert response.status_code == 201, response.text
    assert response.json()["tenant_id"] == str(DEFAULT_TENANT_ID)


def test_principal_create_stays_in_own_tenant(stack: Stack) -> None:
    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    foreign_tenant = enrollment.seed_tenant()
    foreign_agent = _seed(lambda sessions: seed_agent(sessions, tenant_id=foreign_tenant))
    foreign_owner = _seed(lambda sessions: seed_principal(sessions, tenant_id=foreign_tenant))
    headers = stack.owner.headers()

    created = stack.client.post(
        "/coworker-teams",
        headers=headers,
        json={
            "slug": "own-team",
            "name": "Own Team",
            "member_agent_ids": [str(agent_id)],
        },
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["tenant_id"] == str(stack.tenant_id)
    assert body["updated_by"] == {
        "id": f"principal:{stack.owner.principal_id}",
        "login": "Acme Owner",
    }

    foreign_member = stack.client.post(
        "/coworker-teams",
        headers=headers,
        json={"slug": "sneaky-team", "name": "Sneaky", "member_agent_ids": [str(foreign_agent)]},
    )
    assert foreign_member.status_code == 404
    assert foreign_member.json()["detail"]["code"] == "agent_not_found"

    foreign_owner_response = stack.client.post(
        "/coworker-teams",
        headers=headers,
        json={"slug": "sneaky-team", "name": "Sneaky", "owner_principal_ids": [str(foreign_owner)]},
    )
    assert foreign_owner_response.status_code == 404
    assert foreign_owner_response.json()["detail"]["code"] == "principal_not_found"


def test_create_slug_conflict_and_already_assigned(stack: Stack) -> None:
    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    first = stack.client.post(
        "/coworker-teams",
        headers=stack.platform,
        json={
            "slug": "delivery-team",
            "name": "Delivery Team",
            "member_agent_ids": [str(agent_id)],
        },
    )
    assert first.status_code == 201, first.text

    other_agent = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    duplicate_slug = stack.client.post(
        "/coworker-teams",
        headers=stack.platform,
        json={
            "slug": "delivery-team",
            "name": "Duplicate",
            "member_agent_ids": [str(other_agent)],
        },
    )
    assert duplicate_slug.status_code == 409
    assert duplicate_slug.json()["detail"]["code"] == "team_slug_exists"

    second = stack.client.post(
        "/coworker-teams",
        headers=stack.platform,
        json={
            "slug": "second-team",
            "name": "Second",
            "member_agent_ids": [str(agent_id)],
        },
    )
    assert second.status_code == 409
    assert second.json()["detail"]["code"] == "agent_already_assigned"


def test_create_with_non_uuid_member_string_is_422(stack: Stack) -> None:
    response = stack.client.post(
        "/coworker-teams",
        headers=stack.platform,
        json={"slug": "team-one", "name": "Team one", "member_agent_ids": ["not-a-uuid"]},
    )
    assert response.status_code == 422
    assert response.headers["cache-control"] == "no-store"


# --- patch and delete team --------------------------------------------------------------


def test_patch_team_updates_noop_conflict_and_agent_refusal(stack: Stack) -> None:
    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    team = _seed(lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="patch-team"))

    patched = stack.client.patch(
        f"/coworker-teams/{team.id}",
        headers=stack.platform,
        json={
            "expected_version": 1,
            "name": "Renamed Team",
            "member_agent_ids": [str(agent_id)],
        },
    )
    assert patched.status_code == 200, patched.text
    body = patched.json()
    assert body["name"] == "Renamed Team"
    assert body["version"] == 2
    assert [m["agent_id"] for m in body["members"]] == [str(agent_id)]

    noop = stack.client.patch(
        f"/coworker-teams/{team.id}",
        headers=stack.platform,
        json={"expected_version": 2, "name": "Renamed Team"},
    )
    assert noop.status_code == 200, noop.text
    assert noop.json()["version"] == 2

    stale = stack.client.patch(
        f"/coworker-teams/{team.id}",
        headers=stack.platform,
        json={"expected_version": 1, "name": "Stale Write"},
    )
    assert stale.status_code == 409
    detail = stale.json()["detail"]
    assert detail["code"] == "team_version_conflict"
    assert detail["current_version"] == 2
    assert detail["current"]["id"] == str(team.id)
    assert detail["current"]["name"] == "Renamed Team"

    unknown_agent = stack.client.patch(
        f"/coworker-teams/{team.id}",
        headers=stack.platform,
        json={"expected_version": 2, "member_agent_ids": [str(uuid.uuid4())]},
    )
    assert unknown_agent.status_code == 404
    assert unknown_agent.json()["detail"]["code"] == "agent_not_found"


def test_delete_team_paths(stack: Stack) -> None:
    empty = _seed(
        lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="empty-team")
    )
    deleted = stack.client.delete(
        f"/coworker-teams/{empty.id}?expected_version=1", headers=stack.platform
    )
    assert deleted.status_code == 204, deleted.text
    assert deleted.headers["cache-control"] == "no-store"
    gone = stack.client.get(f"/coworker-teams/{empty.id}", headers=stack.platform)
    assert gone.status_code == 404

    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    with_member = _seed(
        lambda sessions: seed_team(
            sessions, tenant_id=stack.tenant_id, slug="member-team", agent_ids=[agent_id]
        )
    )
    refused = stack.client.delete(
        f"/coworker-teams/{with_member.id}?expected_version=1", headers=stack.platform
    )
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "team_has_members"

    stale = stack.client.delete(
        f"/coworker-teams/{with_member.id}?expected_version=99", headers=stack.platform
    )
    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "team_version_conflict"

    referenced_agent = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    referenced = _seed(
        lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="referenced-team")
    )
    _stamp_work_item(
        tenant_id=stack.tenant_id,
        agent_id=referenced_agent,
        team_id=referenced.id,
        work_type_id=None,
    )
    in_use = stack.client.delete(
        f"/coworker-teams/{referenced.id}?expected_version=1", headers=stack.platform
    )
    assert in_use.status_code == 409
    assert in_use.json()["detail"]["code"] == "team_in_use"


def test_principal_writes_to_foreign_team_are_404(stack: Stack) -> None:
    foreign_tenant = enrollment.seed_tenant()
    foreign_team = _seed(lambda sessions: seed_team(sessions, tenant_id=foreign_tenant))
    headers = stack.owner.headers()
    unknown_team = uuid.uuid4()

    def calls(team_id: uuid.UUID) -> list[tuple[int, Any]]:
        responses = (
            stack.client.get(f"/coworker-teams/{team_id}", headers=headers),
            stack.client.patch(
                f"/coworker-teams/{team_id}",
                headers=headers,
                json={"expected_version": 1, "name": "Nope"},
            ),
            stack.client.delete(f"/coworker-teams/{team_id}?expected_version=1", headers=headers),
            stack.client.post(
                f"/coworker-teams/{team_id}/work-types",
                headers=headers,
                json=_work_type_body(),
            ),
            stack.client.put(
                f"/coworker-teams/{team_id}/work-types/{uuid.uuid4()}",
                headers=headers,
                json=_work_type_body(),
            ),
            stack.client.delete(
                f"/coworker-teams/{team_id}/work-types/{uuid.uuid4()}?expected_version=1",
                headers=headers,
            ),
        )
        return [(response.status_code, response.json()) for response in responses]

    foreign_answers = calls(foreign_team.id)
    unknown_answers = calls(unknown_team)
    for status_code, body in foreign_answers:
        assert status_code == 404
        assert body["detail"]["code"] == "coworker_team_not_found"
    assert foreign_answers == unknown_answers


def test_put_on_locked_foreign_team_returns_404_promptly(stack: Stack) -> None:
    """A foreign team's row lock must not block (or oracle) a tenant-A PUT."""
    import asyncio
    import threading
    from concurrent.futures import ThreadPoolExecutor

    from sqlalchemy import text

    foreign_tenant = enrollment.seed_tenant()
    foreign_team = _seed(lambda sessions: seed_team(sessions, tenant_id=foreign_tenant))
    locked = threading.Event()
    holder: dict[str, Any] = {}

    def hold_lock() -> None:
        async def go() -> None:
            from sqlalchemy.ext.asyncio import create_async_engine

            engine = create_async_engine(get_settings().database_url)
            try:
                async with engine.connect() as conn:
                    async with conn.begin():
                        await conn.execute(
                            text("SELECT id FROM curie.coworker_teams WHERE id = :id FOR UPDATE"),
                            {"id": foreign_team.id},
                        )
                        loop = asyncio.get_running_loop()
                        released = asyncio.Event()
                        holder["loop"] = loop
                        holder["released"] = released
                        locked.set()
                        await released.wait()
            finally:
                await engine.dispose()

        asyncio.run(go())

    thread = threading.Thread(target=hold_lock, daemon=True)
    thread.start()
    assert locked.wait(timeout=30)
    pool = ThreadPoolExecutor(max_workers=1)
    try:
        future = pool.submit(
            stack.client.put,
            f"/coworker-teams/{foreign_team.id}/work-types/{uuid.uuid4()}",
            headers=stack.owner.headers(),
            json=_work_type_body(),
        )
        response = future.result(timeout=20)
        assert response.status_code == 404, response.text
        assert response.json()["detail"]["code"] == "coworker_team_not_found"
    finally:
        holder["loop"].call_soon_threadsafe(holder["released"].set)
        thread.join(timeout=30)
        pool.shutdown(wait=True)


def test_work_type_from_another_team_and_foreign_patch_entries(stack: Stack) -> None:
    own_team = _seed(lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="team-a"))
    other_team = _seed(
        lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="team-b")
    )
    foreign_work_type = _seed(lambda sessions: seed_work_type(sessions, other_team, slug="bug-fix"))
    headers = stack.owner.headers()

    put = stack.client.put(
        f"/coworker-teams/{own_team.id}/work-types/{foreign_work_type}",
        headers=headers,
        json=_work_type_body(expected_version=_version(stack, own_team.id, headers)),
    )
    assert put.status_code == 404
    assert put.json()["detail"]["code"] == "work_type_not_found"

    delete = stack.client.delete(
        f"/coworker-teams/{own_team.id}/work-types/{foreign_work_type}",
        headers=headers,
        params={"expected_version": _version(stack, own_team.id, headers)},
    )
    assert delete.status_code == 404
    assert delete.json()["detail"]["code"] == "work_type_not_found"

    foreign_tenant = enrollment.seed_tenant()
    foreign_agent = _seed(lambda sessions: seed_agent(sessions, tenant_id=foreign_tenant))
    foreign_patch = stack.client.patch(
        f"/coworker-teams/{own_team.id}",
        headers=headers,
        json={
            "expected_version": _version(stack, own_team.id, headers),
            "member_agent_ids": [str(foreign_agent)],
        },
    )
    assert foreign_patch.status_code == 404
    assert foreign_patch.json()["detail"]["code"] == "agent_not_found"

    unknown_patch = stack.client.patch(
        f"/coworker-teams/{own_team.id}",
        headers=headers,
        json={
            "expected_version": _version(stack, own_team.id, headers),
            "member_agent_ids": [str(uuid.uuid4())],
        },
    )
    assert (foreign_patch.status_code, foreign_patch.json()) == (
        unknown_patch.status_code,
        unknown_patch.json(),
    )

    foreign_owner = _seed(lambda sessions: seed_principal(sessions, tenant_id=foreign_tenant))
    owner_patch = stack.client.patch(
        f"/coworker-teams/{own_team.id}",
        headers=headers,
        json={
            "expected_version": _version(stack, own_team.id, headers),
            "owner_principal_ids": [str(foreign_owner)],
        },
    )
    assert owner_patch.status_code == 404
    assert owner_patch.json()["detail"]["code"] == "principal_not_found"


# --- work types -------------------------------------------------------------------------


def test_create_update_and_delete_work_type(stack: Stack) -> None:
    team = _seed(lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="wt-team"))

    created = stack.client.post(
        f"/coworker-teams/{team.id}/work-types", headers=stack.platform, json=_work_type_body()
    )
    assert created.status_code == 201, created.text
    body = created.json()
    assert body["version"] == 2
    (bug_fix,) = [wt for wt in body["work_types"] if wt["slug"] == "bug-fix"]
    assert bug_fix["autonomy_override"] == "inherit"
    assert bug_fix["effective_autonomy"] == {"level": 2, "source": "default"}
    assert bug_fix["triggers"][0]["trigger_kind"] == "label"
    work_type_id = bug_fix["id"]

    duplicate_slug = stack.client.post(
        f"/coworker-teams/{team.id}/work-types",
        headers=stack.platform,
        json=_work_type_body(expected_version=_version(stack, team.id, stack.platform)),
    )
    assert duplicate_slug.status_code == 409
    assert duplicate_slug.json()["detail"]["code"] == "work_type_slug_exists"

    second_label = stack.client.post(
        f"/coworker-teams/{team.id}/work-types",
        headers=stack.platform,
        json=_work_type_body(
            slug="feature-build",
            expected_version=_version(stack, team.id, stack.platform),
        ),
    )
    assert second_label.status_code == 409
    assert second_label.json()["detail"]["code"] == "trigger_conflict"

    updated = stack.client.put(
        f"/coworker-teams/{team.id}/work-types/{work_type_id}",
        headers=stack.platform,
        json=_work_type_body(
            expected_version=_version(stack, team.id, stack.platform),
            objective="Fix the bug thoroughly",
            autonomy_override=0,
            triggers=[
                {
                    "trigger_kind": "ci_workflow",
                    "repository": REPOSITORY,
                    "workflow_id": 7,
                }
            ],
        ),
    )
    assert updated.status_code == 200, updated.text
    (bug_fix,) = [wt for wt in updated.json()["work_types"] if wt["slug"] == "bug-fix"]
    assert bug_fix["objective"] == "Fix the bug thoroughly"
    assert bug_fix["autonomy_override"] == 0
    assert bug_fix["effective_autonomy"] == {"level": 0, "source": "override"}
    assert bug_fix["triggers"][0]["repository"] == REPOSITORY
    assert bug_fix["updated_by"] == PLATFORM_ACTOR

    renamed = stack.client.put(
        f"/coworker-teams/{team.id}/work-types/{work_type_id}",
        headers=stack.platform,
        json=_work_type_body(
            slug="renamed",
            expected_version=_version(stack, team.id, stack.platform),
        ),
    )
    assert renamed.status_code == 422
    detail = renamed.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"] == ["body"]
    assert detail[0]["msg"] == "work type slug is immutable"

    unknown = stack.client.put(
        f"/coworker-teams/{team.id}/work-types/{uuid.uuid4()}",
        headers=stack.platform,
        json=_work_type_body(expected_version=_version(stack, team.id, stack.platform)),
    )
    assert unknown.status_code == 404
    assert unknown.json()["detail"]["code"] == "work_type_not_found"

    removed = stack.client.delete(
        f"/coworker-teams/{team.id}/work-types/{work_type_id}",
        headers=stack.platform,
        params={"expected_version": _version(stack, team.id, stack.platform)},
    )
    assert removed.status_code == 200, removed.text
    assert removed.json()["work_types"] == []


def test_work_type_validation_and_binding_refusals(stack: Stack) -> None:
    team = _seed(lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="wt-team"))

    two_ci = stack.client.post(
        f"/coworker-teams/{team.id}/work-types",
        headers=stack.platform,
        json=_work_type_body(
            triggers=[
                {"trigger_kind": "ci_workflow", "repository": REPOSITORY, "workflow_id": 7},
                {"trigger_kind": "ci_workflow", "repository": REPOSITORY, "workflow_id": 8},
            ]
        ),
    )
    assert two_ci.status_code == 422
    detail = two_ci.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"] == ["body", "triggers"]

    unbound = stack.client.post(
        f"/coworker-teams/{team.id}/work-types",
        headers=stack.platform,
        json=_work_type_body(
            triggers=[
                {
                    "trigger_kind": "ci_workflow",
                    "repository": {**REPOSITORY, "project_id": "9999"},
                    "workflow_id": 7,
                }
            ]
        ),
    )
    assert unbound.status_code == 422
    assert unbound.json()["detail"]["code"] == "repository_not_bound"

    stale = stack.client.post(
        f"/coworker-teams/{team.id}/work-types",
        headers=stack.platform,
        json=_work_type_body(expected_version=99),
    )
    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "team_version_conflict"
    assert stale.json()["detail"]["current_version"] == 1


def test_delete_referenced_work_type_is_409(stack: Stack) -> None:
    agent_id = _seed(lambda sessions: seed_agent(sessions, tenant_id=stack.tenant_id))
    team = _seed(lambda sessions: seed_team(sessions, tenant_id=stack.tenant_id, slug="wt-team"))
    seeded = _seed(lambda sessions: seed_work_type(sessions, team, slug="bug-fix"))
    _stamp_work_item(
        tenant_id=stack.tenant_id, agent_id=agent_id, team_id=team.id, work_type_id=seeded
    )
    refused = stack.client.delete(
        f"/coworker-teams/{team.id}/work-types/{seeded}",
        headers=stack.platform,
        params={"expected_version": 1},
    )
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "work_type_in_use"
