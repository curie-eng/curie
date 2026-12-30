"""The factory autonomy settings routes (ADR 0299).

The real ``create_app()`` with its lifespan, real Postgres, the repo's
in-process OIDC provider for principal console sessions, login-code console
sessions minted through the console routes, and a ``CURIE_FORGES`` document
binding one GitHub repository. Nothing inside the API is faked.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
from curie_api.auth import CONSOLE_SESSION_COOKIE
from curie_api.config import get_settings
from curie_api.export_openapi import render_openapi
from curie_api.factory_autonomy import AutonomyLevel, FactoryDefault, PolicyUpdated
from curie_api.factory_autonomy_store import PostgresPolicySettings
from curie_api.forges.types import Actor
from curie_api.schemas.factory_autonomy import FactoryAutonomyRefusal
from curie_internal.sandbox_token import mint
from fastapi.testclient import TestClient
from forge_fakes.github import (
    REPO,
    REPO_ID,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from personal_enrollment_support import ORIGIN, FakeCustodyStore, Owner

LOGIN_SUBJECT = "U0EXAMPLE1"
REPOSITORY = {"kind": "github", "host": "github.com", "project_id": str(REPO_ID)}
WORKFLOW_ID = 7
# The largest integer a JavaScript number carries exactly, so the console can.
MAX_WORKFLOW_ID = 2**53 - 1
LEVELS = [
    {"level": 0, "name": "Off", "description": "Leave this workflow's signals alone."},
    {
        "level": 1,
        "name": "Supervised",
        "description": "Investigate and show a plan; ask before making any engineering choice.",
    },
    {
        "level": 2,
        "name": "Guided",
        "description": "Make implementation-detail decisions, including ordinary local test "
        "fixes; ask about service structure, shared boundaries and architecture.",
    },
    {
        "level": 3,
        "name": "Trusted",
        "description": "Also decide structure within one service; ask about shared boundaries "
        "and architecture.",
    },
    {
        "level": 4,
        "name": "Autonomous",
        "description": "Also decide known shared service contracts; ask about architecture, "
        "including adding a service or a new public API.",
    },
]
ALWAYS_ASK = (
    "Architectural and unknown scope always ask, even at Autonomous. "
    "There is no standing permission for unknown scope."
)
PLATFORM_ACTOR = {"id": "platform-key", "login": "platform key"}


@dataclass
class Stack:
    client: TestClient
    tenant_id: uuid.UUID
    owner: Owner
    agent_id: uuid.UUID
    platform: dict[str, str]

    def route(self, suffix: str = "", agent_id: uuid.UUID | None = None) -> str:
        return f"/agents/{agent_id or self.agent_id}/factory-autonomy{suffix}"


def _cleanup() -> int:
    pe.rows("TRUNCATE curie.coworker_teams CASCADE")
    return pe.cleanup_owned()


@pytest.fixture
def stack(clean_db: None, tmp_path: Path) -> Iterator[Stack]:
    _cleanup()
    document = forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)])
    forges = forges_env_json(document, tmp_path)
    with (
        enrollment.identity_provider() as idp,
        enrollment.environment({"CURIE_FORGES": forges}),
        enrollment.enrollment_app(FakeCustodyStore()) as client,
    ):
        tenant_id = enrollment.seed_tenant()
        yield Stack(
            client=client,
            tenant_id=tenant_id,
            owner=enrollment.seed_owner(tenant_id, issuer=idp.issuer),
            agent_id=pe.insert_agent(tenant_id),
            platform={"X-API-Key": get_settings().api_key},
        )
    assert _cleanup() == 0


def _login_code_session(stack: Stack) -> dict[str, str]:
    """A console session minted from a login code, as the CLI mints one."""

    minted = stack.client.post(
        "/console/login-codes", json={"subject": LOGIN_SUBJECT}, headers=stack.platform
    )
    assert minted.status_code == 201, minted.text
    exchanged = stack.client.post("/console/session", json={"code": minted.json()["code"]})
    assert exchanged.status_code == 200, exchanged.text
    token = stack.client.cookies.get(CONSOLE_SESSION_COOKIE)
    assert isinstance(token, str) and token
    stack.client.cookies.clear()
    return {"Cookie": f"{CONSOLE_SESSION_COOKIE}={token}", "Origin": ORIGIN}


def _session_id(stack: Stack) -> str:
    rows = pe.rows(
        "SELECT id FROM curie.console_sessions WHERE subject = :subject",
        {"subject": LOGIN_SUBJECT},
    )
    assert len(rows) == 1, rows
    return str(rows[0]["id"])


def _stored(agent_id: uuid.UUID) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    assert (
        pe.rows(
            "SELECT * FROM curie.factory_autonomy_policies WHERE agent_id = :id", {"id": agent_id}
        )
        == []
    )
    assert (
        pe.rows(
            "SELECT * FROM curie.factory_autonomy_workflows WHERE agent_id = :id",
            {"id": agent_id},
        )
        == []
    )
    return (
        pe.rows(
            "SELECT t.* FROM curie.coworker_teams t "
            "JOIN curie.coworker_team_members m ON m.team_id = t.id "
            "WHERE m.agent_id = :id ORDER BY t.id",
            {"id": agent_id},
        ),
        pe.rows(
            "SELECT wt.id, wt.slug, wt.autonomy_override, wt.updated_by_id, "
            "wt.updated_by_login, wt.updated_at, tr.trigger_kind, tr.repo_kind, "
            "tr.repo_host, tr.repo_project_id, tr.repo_path, tr.workflow_id, tr.enabled "
            "FROM curie.coworker_work_types wt "
            "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
            "LEFT JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
            "WHERE m.agent_id = :id "
            "ORDER BY wt.slug, tr.trigger_kind, tr.workflow_id",
            {"id": agent_id},
        ),
    )


def _read(stack: Stack, agent_id: uuid.UUID | None = None) -> dict[str, Any]:
    response = stack.client.get(stack.route(agent_id=agent_id), headers=stack.platform)
    assert response.status_code == 200, response.text
    body: dict[str, Any] = response.json()
    return body


def _enroll(
    stack: Stack,
    headers: dict[str, str] | None = None,
    *,
    repository: dict[str, str] | None = None,
    workflow_id: int = WORKFLOW_ID,
) -> Any:
    return stack.client.post(
        stack.route("/workflows"),
        headers=headers or stack.platform,
        json={
            "repository": {**(repository or REPOSITORY), "path": REPO},
            "workflow_id": workflow_id,
        },
    )


def _set_default(
    stack: Stack, level: Any, version: int, headers: dict[str, str] | None = None
) -> Any:
    return stack.client.put(
        stack.route("/default"),
        headers=headers or stack.platform,
        json={"level": level, "expected_version": version},
    )


def _set_workflow(
    stack: Stack,
    override: Any,
    version: int,
    headers: dict[str, str] | None = None,
    *,
    workflow_id: int = WORKFLOW_ID,
) -> Any:
    return stack.client.put(
        stack.route("/workflow"),
        headers=headers or stack.platform,
        json={
            "repository": REPOSITORY,
            "workflow_id": workflow_id,
            "override": override,
            "expected_version": version,
        },
    )


def _workflow(body: dict[str, Any]) -> dict[str, Any]:
    (workflow,) = body["workflows"]
    assert isinstance(workflow, dict)
    return workflow


# --- authorization ---------------------------------------------------------------------


def test_no_credential_and_a_scoped_state_token_are_refused_and_write_nothing(
    stack: Stack,
) -> None:
    state_token = mint(
        get_settings().api_key, agent=str(stack.agent_id), scope="state", exp=4102444800
    )
    for headers in ({}, {"X-API-Key": state_token}, {"X-API-Key": "wrong-key"}):
        calls = (
            stack.client.get(stack.route(), headers=headers),
            stack.client.put(
                stack.route("/default"),
                headers=headers,
                json={"level": 4, "expected_version": 0},
            ),
            stack.client.put(
                stack.route("/workflow"),
                headers=headers,
                json={
                    "repository": REPOSITORY,
                    "workflow_id": WORKFLOW_ID,
                    "override": 4,
                    "expected_version": 0,
                },
            ),
            stack.client.post(
                stack.route("/workflows"),
                headers=headers,
                json={"repository": {**REPOSITORY, "path": REPO}, "workflow_id": WORKFLOW_ID},
            ),
        )
        for response in calls:
            assert response.status_code == 401, response.text
            assert response.json() == {"detail": "missing or invalid API key"}
    assert _stored(stack.agent_id) == ([], [])


def test_a_login_code_session_writes_and_the_readback_names_it(stack: Stack) -> None:
    session = _login_code_session(stack)
    actor = {"id": f"session:{_session_id(stack)}", "login": LOGIN_SUBJECT}
    read = stack.client.get(stack.route(), headers={"Cookie": session["Cookie"]})
    assert read.status_code == 200, read.text

    refused = _set_default(stack, 4, 0, {**session, "Origin": "https://evil.example"})
    assert refused.status_code == 403, refused.text
    assert _stored(stack.agent_id) == ([], [])

    saved = _set_default(stack, 4, 0, session)
    assert saved.status_code == 200, saved.text
    body = saved.json()
    assert body["version"] == 1
    assert body["default"]["level"] == 4
    assert body["default"]["updated_by"] == actor
    assert body["default"]["updated_at"] is not None
    assert _read(stack) == body

    enrolled = _enroll(stack, session)
    assert enrolled.status_code == 201, enrolled.text
    assert _workflow(enrolled.json())["updated_by"] == actor


def test_a_principal_session_acts_in_its_own_tenant_only(stack: Stack) -> None:
    headers = stack.owner.headers()
    saved = _set_default(stack, 1, 0, headers)
    assert saved.status_code == 200, saved.text
    actor = {"id": f"principal:{stack.owner.principal_id}", "login": "Acme Owner"}
    assert saved.json()["default"]["updated_by"] == actor

    foreign_tenant = enrollment.seed_tenant()
    foreign = pe.insert_agent(foreign_tenant, address="C0EXAMPLE2")
    platform_view = _read(stack, foreign)
    not_found = {
        "detail": {
            "code": "factory_not_found",
            "message": "No such agent is visible to this credential.",
        }
    }
    unknown = stack.client.get(stack.route(agent_id=uuid.uuid4()), headers=headers)
    assert (unknown.status_code, unknown.json()) == (404, not_found)
    calls = (
        stack.client.get(stack.route(agent_id=foreign), headers=headers),
        stack.client.put(
            stack.route("/default", foreign),
            headers=headers,
            json={"level": 4, "expected_version": 0},
        ),
        stack.client.put(
            stack.route("/workflow", foreign),
            headers=headers,
            json={
                "repository": REPOSITORY,
                "workflow_id": WORKFLOW_ID,
                "override": 4,
                "expected_version": 0,
            },
        ),
        stack.client.post(
            stack.route("/workflows", foreign),
            headers=headers,
            json={"repository": {**REPOSITORY, "path": REPO}, "workflow_id": WORKFLOW_ID},
        ),
    )
    for response in calls:
        assert (response.status_code, response.json()) == (404, not_found), response.text
    assert _stored(foreign) == ([], [])
    assert _read(stack, foreign) == platform_view


# --- readback and changes ---------------------------------------------------------------


def test_an_unwritten_factory_reads_guided_with_every_level_described(stack: Stack) -> None:
    assert _read(stack) == {
        "version": 0,
        "default": {"level": 2, "updated_by": None, "updated_at": None},
        "workflows": [],
        "levels": LEVELS,
        "always_ask": ALWAYS_ASK,
    }


def test_enrollment_seeds_trusted_once_and_refuses_unbound_or_second_workflows(
    stack: Stack,
) -> None:
    unbound = _enroll(stack, repository={**REPOSITORY, "project_id": "9999"})
    assert unbound.status_code == 422, unbound.text
    assert unbound.json()["detail"]["code"] == "repository_not_bound"
    FactoryAutonomyRefusal.model_validate(unbound.json())
    assert _stored(stack.agent_id) == ([], [])

    enrolled = _enroll(stack)
    assert enrolled.status_code == 201, enrolled.text
    body = enrolled.json()
    assert body["version"] == 1
    assert body["default"]["level"] == 2
    assert body["default"]["updated_by"] == PLATFORM_ACTOR
    assert body["default"]["updated_at"] is not None
    workflow = _workflow(body)
    assert workflow["repository"] == {**REPOSITORY, "path": REPO}
    assert workflow["workflow_id"] == WORKFLOW_ID
    assert workflow["override"] == 3
    assert workflow["effective"] == {"level": 3, "source": "override"}
    assert workflow["updated_by"] == PLATFORM_ACTOR
    assert workflow["enrolled_at"] and workflow["updated_at"]

    changed = _set_workflow(stack, 4, 1)
    assert changed.status_code == 200, changed.text
    again = _enroll(stack)
    assert again.status_code == 200, again.text
    assert again.json() == changed.json()
    assert _workflow(again.json())["override"] == 4

    before = _stored(stack.agent_id)
    second = _enroll(stack, workflow_id=WORKFLOW_ID + 1)
    assert second.status_code == 409, second.text
    assert second.json()["detail"]["code"] == "pilot_workflow_already_enrolled"
    assert _stored(stack.agent_id) == before


def test_inherit_follows_the_default_through_the_routes(stack: Stack) -> None:
    assert _enroll(stack).status_code == 201
    inherited = _set_workflow(stack, "inherit", 1)
    assert inherited.status_code == 200, inherited.text
    workflow = _workflow(inherited.json())
    assert (workflow["override"], workflow["effective"]) == (
        "inherit",
        {"level": 2, "source": "default"},
    )
    moved = _set_default(stack, 0, 2)
    assert moved.status_code == 200, moved.text
    assert moved.json()["version"] == 3
    assert _workflow(moved.json())["effective"] == {"level": 0, "source": "default"}
    assert moved.json()["default"]["updated_by"] == PLATFORM_ACTOR


@pytest.mark.parametrize("level", range(5))
def test_each_level_round_trips_as_default_and_override(stack: Stack, level: int) -> None:
    assert _enroll(stack).status_code == 201
    version = _set_workflow(stack, "inherit", 1).json()["version"]
    as_default = _set_default(stack, level, version)
    assert as_default.status_code == 200, as_default.text
    body = _read(stack)
    assert body["default"]["level"] == level
    assert _workflow(body)["effective"] == {"level": level, "source": "default"}

    other = (level + 1) % 5
    version = _set_default(stack, other, body["version"]).json()["version"]
    as_override = _set_workflow(stack, level, version)
    assert as_override.status_code == 200, as_override.text
    workflow = _workflow(_read(stack))
    assert (workflow["override"], workflow["effective"]) == (
        level,
        {"level": level, "source": "override"},
    )


def test_a_stale_version_is_409_with_the_current_readback_and_writes_nothing(
    stack: Stack,
) -> None:
    assert _enroll(stack).status_code == 201
    assert _set_default(stack, 4, 1).status_code == 200
    current = _read(stack)
    before = _stored(stack.agent_id)
    for response in (
        _set_default(stack, 0, 1),
        _set_default(stack, 0, 0),
        _set_workflow(stack, "inherit", 1),
    ):
        assert response.status_code == 409, response.text
        assert response.json() == {
            "detail": {
                "code": "policy_version_conflict",
                "current_version": 2,
                "current": current,
            }
        }
    assert _stored(stack.agent_id) == before
    assert _read(stack) == current


@pytest.mark.parametrize(
    "body",
    [
        {"level": 5, "expected_version": 0},
        {"level": -1, "expected_version": 0},
        {"level": "inherit", "expected_version": 0},
        {"level": "2", "expected_version": 0},
        {"level": True, "expected_version": 0},
        {"level": 2},
        {"level": 2, "expected_version": -1},
        {"level": 2, "expected_version": 0, "actor": "someone"},
    ],
)
def test_an_invalid_default_is_422_and_writes_nothing(stack: Stack, body: dict[str, Any]) -> None:
    response = stack.client.put(stack.route("/default"), headers=stack.platform, json=body)
    assert response.status_code == 422, response.text
    assert _stored(stack.agent_id) == ([], [])


@pytest.mark.parametrize("override", [5, -1, "Inherit", "4", None, 2.0])
def test_an_invalid_override_is_422_and_writes_nothing(stack: Stack, override: Any) -> None:
    assert _enroll(stack).status_code == 201
    before = _stored(stack.agent_id)
    response = _set_workflow(stack, override, 1)
    assert response.status_code == 422, response.text
    assert _stored(stack.agent_id) == before


@pytest.mark.parametrize(
    "repository",
    [
        {**REPOSITORY, "kind": ""},
        {**REPOSITORY, "host": "   "},
        {**REPOSITORY, "project_id": "1\x002"},
        {"kind": "github", "host": "github.com"},
    ],
)
def test_a_blank_repository_identity_is_422(stack: Stack, repository: dict[str, str]) -> None:
    response = stack.client.post(
        stack.route("/workflows"),
        headers=stack.platform,
        json={"repository": {**repository, "path": REPO}, "workflow_id": WORKFLOW_ID},
    )
    assert response.status_code == 422, response.text
    assert _stored(stack.agent_id) == ([], [])


def test_a_workflow_that_was_never_enrolled_is_404(stack: Stack) -> None:
    response = _set_workflow(stack, 4, 0)
    assert response.status_code == 404, response.text
    assert response.json()["detail"]["code"] == "workflow_not_enrolled"
    assert _stored(stack.agent_id) == ([], [])


def test_an_unknown_agent_is_404_on_every_route(stack: Stack) -> None:
    unknown = uuid.uuid4()
    for response in (
        stack.client.get(stack.route(agent_id=unknown), headers=stack.platform),
        stack.client.put(
            stack.route("/default", unknown),
            headers=stack.platform,
            json={"level": 1, "expected_version": 0},
        ),
        stack.client.put(
            stack.route("/workflow", unknown),
            headers=stack.platform,
            json={
                "repository": REPOSITORY,
                "workflow_id": WORKFLOW_ID,
                "override": 1,
                "expected_version": 0,
            },
        ),
        stack.client.post(
            stack.route("/workflows", unknown),
            headers=stack.platform,
            json={"repository": {**REPOSITORY, "path": REPO}, "workflow_id": WORKFLOW_ID},
        ),
    ):
        assert response.status_code == 404, response.text
        assert response.json()["detail"]["code"] == "factory_not_found"
    assert pe.rows("SELECT count(*) AS n FROM curie.coworker_teams") == [{"n": 0}]
    assert pe.rows("SELECT count(*) AS n FROM curie.factory_autonomy_policies") == [{"n": 0}]


# --- workflow id bound -----------------------------------------------------------------


def test_the_largest_workflow_id_the_console_can_carry_enrolls_and_changes(stack: Stack) -> None:
    enrolled = _enroll(stack, workflow_id=MAX_WORKFLOW_ID)
    assert enrolled.status_code == 201, enrolled.text
    assert _workflow(enrolled.json())["workflow_id"] == MAX_WORKFLOW_ID
    changed = _set_workflow(stack, 4, 1, workflow_id=MAX_WORKFLOW_ID)
    assert changed.status_code == 200, changed.text
    workflow = _workflow(changed.json())
    assert (workflow["workflow_id"], workflow["override"]) == (MAX_WORKFLOW_ID, 4)


@pytest.mark.parametrize(
    "workflow_id",
    [0, -1, MAX_WORKFLOW_ID + 1, 2**63 - 1],
    ids=["zero", "negative", "above-js-safe", "bigint-max"],
)
def test_a_workflow_id_the_console_cannot_carry_is_422_and_writes_nothing(
    stack: Stack, workflow_id: int
) -> None:
    refused = _enroll(stack, workflow_id=workflow_id)
    assert refused.status_code == 422, refused.text
    assert isinstance(refused.json()["detail"], list), refused.text
    assert _stored(stack.agent_id) == ([], [])

    assert _enroll(stack).status_code == 201
    before = _stored(stack.agent_id)
    refused = _set_workflow(stack, 4, 1, workflow_id=workflow_id)
    assert refused.status_code == 422, refused.text
    assert isinstance(refused.json()["detail"], list), refused.text
    assert _stored(stack.agent_id) == before


# --- OpenAPI ---------------------------------------------------------------------------


def test_enrollment_documents_its_coded_422_beside_the_validation_list() -> None:
    document = json.loads(render_openapi())
    route = document["paths"]["/agents/{agent_id}/factory-autonomy/workflows"]["post"]
    schema = route["responses"]["422"]["content"]["application/json"]["schema"]
    assert schema == {
        "anyOf": [
            {"$ref": "#/components/schemas/HTTPValidationError"},
            {"$ref": "#/components/schemas/FactoryAutonomyRefusal"},
        ]
    }
    refusal = document["components"]["schemas"]["FactoryAutonomyRefusalDetail"]
    assert "repository_not_bound" in refusal["properties"]["code"]["enum"]


# --- a write answers its own version ---------------------------------------------------


class _WriteAfterFirstCommit:
    """The app's sessionmaker, running one more write right after the first
    transaction it begins has committed, before the request answers.

    That is the moment a response built from a second, later read would pick
    up someone else's change.
    """

    def __init__(
        self,
        sessions: Any,
        write: Callable[[Any], Awaitable[None]],
    ) -> None:
        self._sessions = sessions
        self._write = write
        self.fired = False

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return self._sessions(*args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._sessions, name)

    @asynccontextmanager
    async def begin(self) -> AsyncIterator[Any]:
        async with self._sessions.begin() as session:
            yield session
        if not self.fired:
            self.fired = True
            await self._write(self._sessions)


@pytest.mark.parametrize(
    ("write", "expected"),
    [
        ("default", (200, 2, 3)),
        ("workflow", (200, 2, 2)),
        ("unchanged", (200, 1, 2)),
        ("conflict", (409, 1, 2)),
        ("enroll", (201, 1, 2)),
    ],
)
def test_a_write_answers_its_own_version_when_another_commits_right_after(
    stack: Stack, write: str, expected: tuple[int, int, int]
) -> None:
    if write != "enroll":
        assert _enroll(stack).status_code == 201
    outcomes: list[Any] = []

    async def set_off(sessions: Any) -> None:
        store = PostgresPolicySettings(sessions)
        version = (await store.read_policy(stack.agent_id)).version
        change = FactoryDefault(level=AutonomyLevel.OFF)
        actor = Actor(id="other-writer", login="other writer")
        outcomes.append(await store.compare_and_set(stack.agent_id, change, version, actor))

    app: Any = stack.client.app
    original = app.state.sessionmaker
    hook = _WriteAfterFirstCommit(original, set_off)
    app.state.sessionmaker = hook
    try:
        response = {
            "default": lambda: _set_default(stack, 3, 1),
            "workflow": lambda: _set_workflow(stack, 4, 1),
            "unchanged": lambda: _set_default(stack, 2, 1),
            "conflict": lambda: _set_default(stack, 3, 0),
            "enroll": lambda: _enroll(stack),
        }[write]()
    finally:
        app.state.sessionmaker = original

    status_code, version, default_level = expected
    assert response.status_code == status_code, response.text
    body = response.json()
    if status_code == 409:
        assert body["detail"]["current_version"] == version
        body = body["detail"]["current"]
    assert (body["version"], body["default"]["level"]) == (version, default_level)
    if write == "workflow":
        assert _workflow(body)["override"] == 4
    # The other write really landed right after this one, before the answer.
    assert hook.fired
    assert outcomes == [PolicyUpdated(version=version + 1)]
    after = _read(stack)
    assert (after["version"], after["default"]["level"]) == (version + 1, 0)
