"""Co-worker team routes (ADR 0307), T3 package.

Interim proof: the router mounted on a bare app with the store functions
faked per test and a fake sessionmaker, asserting tenant passing, actor
attribution, request mapping, refusal mapping and the no-store header. The
store lands in a sibling package; when it merges, this file is rewritten as
a black-box suite over the real app and real Postgres with zero fakes.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
from coworker_team_support import (
    SeededTeam,
    make_team_readback,
    seed_agent,
    seed_default_team,
    seed_team,
)
from curie_api import coworker_team_store
from curie_api.auth import CONSOLE_SESSION_COOKIE, AdministrativeActor, require_administrator
from curie_api.config import get_settings
from curie_api.factory_autonomy import AutonomyLevel, BoundWorkflow, EffectivePolicy
from curie_api.forges.types import RepositoryRef
from curie_api.models import DEFAULT_TENANT_ID
from curie_api.routers.coworker_teams import router
from fastapi import FastAPI
from fastapi.testclient import TestClient

TENANT_ID = uuid.UUID("00000000-0000-0000-0000-0000000000aa")
OTHER_TENANT_ID = uuid.UUID("00000000-0000-0000-0000-0000000000bb")
TEAM_ID = uuid.UUID("00000000-0000-0000-0000-0000000000cc")
AGENT_ID = uuid.UUID("00000000-0000-0000-0000-0000000000dd")
PRINCIPAL_ID = uuid.UUID("00000000-0000-0000-0000-0000000000ee")
WORK_TYPE_ID = uuid.UUID("00000000-0000-0000-0000-0000000000f1")


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


pytestmark = pytest.mark.anyio


class FakeSession:
    def __init__(self, *, tenant_id: Any = None, principal: Any = None) -> None:
        self._tenant_id = tenant_id
        self._principal = principal

    async def __aenter__(self) -> FakeSession:
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    def begin(self) -> FakeSession:
        return self

    async def scalar(self, statement: Any) -> Any:
        return self._tenant_id

    async def get(self, model: Any, ident: Any) -> Any:
        return self._principal


class FakeSessions:
    def __init__(self, session: FakeSession) -> None:
        self.session = session

    def __call__(self) -> FakeSession:
        return self.session

    def begin(self) -> FakeSession:
        return self.session


def _app(actor: AdministrativeActor, session: FakeSession | None = None) -> TestClient:
    app = FastAPI()
    app.include_router(router)
    app.state.sessionmaker = FakeSessions(session or FakeSession())
    app.state.forges = SimpleNamespace(config=SimpleNamespace())
    app.dependency_overrides[require_administrator] = lambda: actor
    return TestClient(app, raise_server_exceptions=False)


def _platform() -> TestClient:
    return _app(AdministrativeActor(kind="platform_key", subject=None, tenant_id=None))


def _principal_session(*, tenant_id: uuid.UUID = TENANT_ID) -> TestClient:
    principal = SimpleNamespace(display_name="Ada Example", email=None, tenant_id=tenant_id)
    return _app(
        AdministrativeActor(
            kind="console_session", subject=f"principal:{PRINCIPAL_ID}", tenant_id=tenant_id
        ),
        FakeSession(principal=principal),
    )


def _rich_readback() -> Any:
    now = datetime.now(UTC)
    workflow = BoundWorkflow(
        repository=RepositoryRef(
            kind="github", host="github.com", project_id="123", path="acme-corp/acme-bot"
        ),
        workflow_id=7,
    )
    return make_team_readback(
        id=TEAM_ID,
        tenant_id=TENANT_ID,
        version=3,
        policy_version=2,
        work_types=(
            coworker_team_store.WorkTypeReadback(
                id=WORK_TYPE_ID,
                slug="scheduled-ci-repair",
                name="Scheduled CI repair",
                objective="Repair nightly CI",
                acceptable_result="CI green",
                triggers=(
                    coworker_team_store.TriggerReadback(
                        id=uuid.uuid4(),
                        trigger_kind="ci_workflow",
                        workflow=workflow,
                        enabled=True,
                        created_at=now,
                    ),
                    coworker_team_store.TriggerReadback(
                        id=uuid.uuid4(),
                        trigger_kind="label",
                        workflow=None,
                        enabled=True,
                        created_at=now,
                    ),
                ),
                admission_mode="allow",
                admission_rule="Enrolled workflow only",
                autonomy_override=AutonomyLevel.TRUSTED,
                effective=EffectivePolicy(
                    level=AutonomyLevel.TRUSTED, version=2, source="override"
                ),
                question_policy=None,
                effective_question_policy="",
                updated_by=None,
                updated_at=None,
            ),
        ),
    )


def test_unauthenticated_is_refused() -> None:
    app = FastAPI()
    app.include_router(router)
    app.state.sessionmaker = FakeSessions(FakeSession())
    app.state.forges = SimpleNamespace(config=SimpleNamespace())
    response = TestClient(app, raise_server_exceptions=False).get("/coworker-teams")
    assert response.status_code == 401


def test_get_team_maps_readback_and_sets_no_store(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_read(session: Any, team_id: Any, *, tenant_id: Any = None) -> Any:
        calls["tenant_id"] = tenant_id
        return _rich_readback()

    monkeypatch.setattr(coworker_team_store, "read_team_in", fake_read)
    response = _principal_session().get(f"/coworker-teams/{TEAM_ID}")
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert calls["tenant_id"] == TENANT_ID
    body = response.json()
    assert body["id"] == str(TEAM_ID)
    assert body["default_autonomy_level"] == 2
    assert body["answer_surfaces"] == ["github", "slack", "console"]
    assert body["always_ask"]
    assert [level["level"] for level in body["levels"]] == [0, 1, 2, 3, 4]
    work_type = body["work_types"][0]
    assert work_type["autonomy_override"] == 3
    assert work_type["effective_autonomy"] == {"level": 3, "source": "override"}
    ci_trigger, label_trigger = work_type["triggers"]
    assert ci_trigger["repository"] == {
        "kind": "github",
        "host": "github.com",
        "project_id": "123",
        "path": "acme-corp/acme-bot",
    }
    assert ci_trigger["workflow_id"] == 7
    assert label_trigger["repository"] is None
    assert label_trigger["workflow_id"] is None


def test_get_unknown_team_is_coded_404(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_read(session: Any, team_id: Any, *, tenant_id: Any = None) -> Any:
        raise coworker_team_store.TeamNotFound

    monkeypatch.setattr(coworker_team_store, "read_team_in", fake_read)
    response = _platform().get(f"/coworker-teams/{TEAM_ID}")
    assert response.status_code == 404
    assert response.headers["cache-control"] == "no-store"
    assert response.json()["detail"]["code"] == "coworker_team_not_found"


def test_list_by_unknown_agent_is_team_not_found(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_list(session: Any, *, tenant_id: Any = None, agent_id: Any = None) -> Any:
        raise coworker_team_store.AgentNotFound

    monkeypatch.setattr(coworker_team_store, "list_teams_in", fake_list)
    response = _platform().get(f"/coworker-teams?agent_id={AGENT_ID}")
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "coworker_team_not_found"


def test_create_platform_tenant_from_first_member(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_create(session: Any, data: Any, actor: Any) -> Any:
        calls["data"] = data
        calls["actor"] = actor
        return make_team_readback(id=TEAM_ID, tenant_id=data.tenant_id)

    monkeypatch.setattr(coworker_team_store, "create_team_in", fake_create)
    client = _app(
        AdministrativeActor(kind="platform_key", subject=None, tenant_id=None),
        FakeSession(tenant_id=OTHER_TENANT_ID),
    )
    response = client.post(
        "/coworker-teams",
        json={"slug": "team-one", "name": "Team one", "member_agent_ids": [str(AGENT_ID)]},
    )
    assert response.status_code == 201, response.text
    assert calls["data"].tenant_id == OTHER_TENANT_ID
    assert calls["data"].member_agent_ids == (AGENT_ID,)
    assert calls["actor"].id == "platform-key"
    assert response.headers["cache-control"] == "no-store"


def test_create_with_non_uuid_member_string_is_422(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_create(session: Any, data: Any, actor: Any) -> Any:
        raise AssertionError("store must not be called")

    monkeypatch.setattr(coworker_team_store, "create_team_in", fake_create)
    response = _platform().post(
        "/coworker-teams",
        json={"slug": "team-one", "name": "Team one", "member_agent_ids": ["not-a-uuid"]},
    )
    assert response.status_code == 422
    assert response.headers["cache-control"] == "no-store"


def test_create_platform_tenant_defaults_without_members(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: dict[str, Any] = {}

    async def fake_create(session: Any, data: Any, actor: Any) -> Any:
        calls["data"] = data
        return make_team_readback(id=TEAM_ID, tenant_id=data.tenant_id)

    monkeypatch.setattr(coworker_team_store, "create_team_in", fake_create)
    response = _platform().post("/coworker-teams", json={"slug": "team-one", "name": "Team one"})
    assert response.status_code == 201, response.text
    assert calls["data"].tenant_id == DEFAULT_TENANT_ID


def test_create_principal_actor_and_tenant(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_create(session: Any, data: Any, actor: Any) -> Any:
        calls["data"] = data
        calls["actor"] = actor
        return make_team_readback(id=TEAM_ID, tenant_id=data.tenant_id)

    monkeypatch.setattr(coworker_team_store, "create_team_in", fake_create)
    response = _principal_session().post(
        "/coworker-teams", json={"slug": "team-one", "name": "Team one"}
    )
    assert response.status_code == 201, response.text
    assert calls["data"].tenant_id == TENANT_ID
    assert calls["actor"].id == f"principal:{PRINCIPAL_ID}"
    assert calls["actor"].login == "Ada Example"


def test_create_slug_conflict_is_409(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_create(session: Any, data: Any, actor: Any) -> Any:
        raise coworker_team_store.TeamSlugExists

    monkeypatch.setattr(coworker_team_store, "create_team_in", fake_create)
    response = _platform().post("/coworker-teams", json={"slug": "team-one", "name": "Team one"})
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "team_slug_exists"
    assert response.headers["cache-control"] == "no-store"


def test_patch_unset_fields_and_conflict(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_patch(
        session: Any, team_id: Any, patch: Any, expected: Any, actor: Any, *, tenant_id: Any = None
    ) -> Any:
        calls["patch"] = patch
        calls["expected"] = expected
        calls["tenant_id"] = tenant_id
        return coworker_team_store.TeamConflict(current=_rich_readback())

    monkeypatch.setattr(coworker_team_store, "patch_team_in", fake_patch)
    response = _platform().patch(
        f"/coworker-teams/{TEAM_ID}", json={"expected_version": 1, "name": "New name"}
    )
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "team_version_conflict"
    assert detail["current_version"] == 3
    assert detail["current"]["id"] == str(TEAM_ID)
    assert calls["expected"] == 1
    assert calls["patch"].name == "New name"
    assert calls["patch"].description is coworker_team_store.UNSET
    assert calls["patch"].member_agent_ids is coworker_team_store.UNSET
    assert response.headers["cache-control"] == "no-store"


def test_patch_agent_not_found_is_coded_404(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_patch(
        session: Any, team_id: Any, patch: Any, expected: Any, actor: Any, *, tenant_id: Any = None
    ) -> Any:
        raise coworker_team_store.AgentNotFound

    monkeypatch.setattr(coworker_team_store, "patch_team_in", fake_patch)
    response = _platform().patch(f"/coworker-teams/{TEAM_ID}", json={"expected_version": 1})
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "agent_not_found"


def test_delete_team_success_and_member_refusal(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_delete(
        session: Any, team_id: Any, expected: Any, *, tenant_id: Any = None
    ) -> Any:
        return None

    monkeypatch.setattr(coworker_team_store, "delete_team_in", fake_delete)
    response = _platform().delete(f"/coworker-teams/{TEAM_ID}?expected_version=1")
    assert response.status_code == 204, response.text
    assert response.headers["cache-control"] == "no-store"

    async def fake_refuse(
        session: Any, team_id: Any, expected: Any, *, tenant_id: Any = None
    ) -> Any:
        raise coworker_team_store.TeamHasMembers

    monkeypatch.setattr(coworker_team_store, "delete_team_in", fake_refuse)
    refused = _platform().delete(f"/coworker-teams/{TEAM_ID}?expected_version=1")
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "team_has_members"


def test_upsert_work_type_maps_spec(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_upsert(
        session: Any,
        team_id: Any,
        work_type_id: Any,
        spec: Any,
        expected: Any,
        actor: Any,
        forges: Any,
        *,
        tenant_id: Any = None,
    ) -> Any:
        calls["spec"] = spec
        calls["work_type_id"] = work_type_id
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_upsert)
    body = {
        "expected_version": 3,
        "slug": "scheduled-ci-repair",
        "name": "Scheduled CI repair",
        "objective": "Repair nightly CI",
        "acceptable_result": "CI green",
        "admission_rule": "Enrolled workflow only",
        "triggers": [
            {
                "trigger_kind": "ci_workflow",
                "repository": {
                    "kind": "github",
                    "host": "github.com",
                    "project_id": "123",
                    "path": "acme-corp/acme-bot",
                },
                "workflow_id": 7,
            }
        ],
    }
    response = _platform().put(f"/coworker-teams/{TEAM_ID}/work-types/{WORK_TYPE_ID}", json=body)
    assert response.status_code == 200, response.text
    spec = calls["spec"]
    assert calls["work_type_id"] == WORK_TYPE_ID
    assert spec.autonomy_override is None
    assert spec.triggers[0].workflow is not None
    assert spec.triggers[0].workflow.workflow_id == 7
    assert spec.triggers[0].workflow.repository.path == "acme-corp/acme-bot"

    created = _platform().post(f"/coworker-teams/{TEAM_ID}/work-types", json=body)
    assert created.status_code == 201, created.text
    assert calls["work_type_id"] is None


def test_upsert_refusals(monkeypatch: pytest.MonkeyPatch) -> None:
    body = {
        "expected_version": 1,
        "slug": "bug-fix",
        "name": "Bug fix",
        "objective": "Fix the bug",
        "acceptable_result": "Bug fixed",
        "admission_rule": "Labelled issues only",
        "triggers": [{"trigger_kind": "label"}],
    }

    async def fake_unbound(*args: Any, **kwargs: Any) -> Any:
        raise coworker_team_store.RepositoryNotBound

    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_unbound)
    response = _platform().post(f"/coworker-teams/{TEAM_ID}/work-types", json=body)
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "repository_not_bound"

    async def fake_plain(*args: Any, **kwargs: Any) -> Any:
        raise ValueError("two enabled ci_workflow triggers in one spec")

    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_plain)
    plain = _platform().post(f"/coworker-teams/{TEAM_ID}/work-types", json=body)
    assert plain.status_code == 422
    detail = plain.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["msg"] == "The request could not be applied."
    assert plain.headers["cache-control"] == "no-store"


def test_label_trigger_with_repository_is_422_without_store_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called = False

    async def fake_upsert(*args: Any, **kwargs: Any) -> Any:
        nonlocal called
        called = True
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_upsert)
    body = {
        "expected_version": 1,
        "slug": "bug-fix",
        "name": "Bug fix",
        "objective": "Fix the bug",
        "acceptable_result": "Bug fixed",
        "admission_rule": "Labelled issues only",
        "triggers": [
            {
                "trigger_kind": "label",
                "repository": {
                    "kind": "github",
                    "host": "github.com",
                    "project_id": "123",
                    "path": "acme-corp/acme-bot",
                },
            }
        ],
    }
    response = _platform().post(f"/coworker-teams/{TEAM_ID}/work-types", json=body)
    assert response.status_code == 422
    assert isinstance(response.json()["detail"], list)
    assert called is False


def test_delete_work_type_in_use_is_409(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_delete(
        session: Any,
        team_id: Any,
        work_type_id: Any,
        expected: Any,
        actor: Any,
        *,
        tenant_id: Any = None,
    ) -> Any:
        raise coworker_team_store.WorkTypeInUse

    monkeypatch.setattr(coworker_team_store, "delete_work_type_in", fake_delete)
    response = _platform().delete(
        f"/coworker-teams/{TEAM_ID}/work-types/{WORK_TYPE_ID}?expected_version=1"
    )
    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "work_type_in_use"
    assert response.headers["cache-control"] == "no-store"


def test_list_success_passes_tenant_and_agent(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_list(session: Any, *, tenant_id: Any = None, agent_id: Any = None) -> Any:
        calls["tenant_id"] = tenant_id
        calls["agent_id"] = agent_id
        return (_rich_readback(),)

    monkeypatch.setattr(coworker_team_store, "list_teams_in", fake_list)
    response = _principal_session().get(f"/coworker-teams?agent_id={AGENT_ID}")
    assert response.status_code == 200, response.text
    assert calls["tenant_id"] == TENANT_ID
    assert calls["agent_id"] == AGENT_ID
    assert response.json()["items"][0]["id"] == str(TEAM_ID)
    assert response.headers["cache-control"] == "no-store"


def test_patch_success_maps_lists_and_level(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_patch(
        session: Any, team_id: Any, patch: Any, expected: Any, actor: Any, *, tenant_id: Any = None
    ) -> Any:
        calls["patch"] = patch
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "patch_team_in", fake_patch)
    response = _platform().patch(
        f"/coworker-teams/{TEAM_ID}",
        json={
            "expected_version": 3,
            "default_autonomy_level": 4,
            "member_agent_ids": [],
            "scopes": [
                {
                    "resource_kind": "repository",
                    "provider_kind": "github",
                    "host": "github.com",
                    "external_id": "acme-corp/acme-bot",
                    "display_name": "acme-corp/acme-bot",
                }
            ],
        },
    )
    assert response.status_code == 200, response.text
    patch = calls["patch"]
    assert patch.default_autonomy_level is AutonomyLevel.AUTONOMOUS
    assert patch.member_agent_ids == ()
    assert patch.scopes[0].external_id == "acme-corp/acme-bot"
    assert patch.name is coworker_team_store.UNSET


def test_delete_team_conflict_carries_current(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_delete(
        session: Any, team_id: Any, expected: Any, *, tenant_id: Any = None
    ) -> Any:
        return coworker_team_store.TeamConflict(current=_rich_readback())

    monkeypatch.setattr(coworker_team_store, "delete_team_in", fake_delete)
    response = _platform().delete(f"/coworker-teams/{TEAM_ID}?expected_version=1")
    assert response.status_code == 409
    detail = response.json()["detail"]
    assert detail["code"] == "team_version_conflict"
    assert detail["current_version"] == 3
    assert response.headers["cache-control"] == "no-store"


def test_upsert_numeric_override_maps_to_level(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_upsert(*args: Any, **kwargs: Any) -> Any:
        calls["spec"] = args[3]
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_upsert)
    body = {
        "expected_version": 3,
        "slug": "bug-fix",
        "name": "Bug fix",
        "objective": "Fix the bug",
        "acceptable_result": "Bug fixed",
        "admission_rule": "Labelled issues only",
        "autonomy_override": 0,
        "triggers": [{"trigger_kind": "label"}],
    }
    response = _platform().post(f"/coworker-teams/{TEAM_ID}/work-types", json=body)
    assert response.status_code == 201, response.text
    assert calls["spec"].autonomy_override is AutonomyLevel.OFF


def test_session_actor_named_from_console_session(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_patch(
        session: Any, team_id: Any, patch: Any, expected: Any, actor: Any, *, tenant_id: Any = None
    ) -> Any:
        calls["actor"] = actor
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "patch_team_in", fake_patch)
    session_uuid = uuid.uuid4()
    client = _app(
        AdministrativeActor(
            kind="console_session", subject=f"session:{session_uuid}", tenant_id=None
        ),
        FakeSession(tenant_id="U0EXAMPLE1"),
    )
    response = client.patch(f"/coworker-teams/{TEAM_ID}", json={"expected_version": 3})
    assert response.status_code == 200, response.text
    assert calls["actor"].id == f"session:{session_uuid}"
    assert calls["actor"].login == "U0EXAMPLE1"


def test_tenant_backstop_refuses_foreign_readback(monkeypatch: pytest.MonkeyPatch) -> None:
    async def fake_read(session: Any, team_id: Any, *, tenant_id: Any = None) -> Any:
        return make_team_readback(id=TEAM_ID, tenant_id=OTHER_TENANT_ID)

    monkeypatch.setattr(coworker_team_store, "read_team_in", fake_read)
    response = _principal_session().get(f"/coworker-teams/{TEAM_ID}")
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "coworker_team_not_found"


def test_framework_answers_carry_no_store(monkeypatch: pytest.MonkeyPatch) -> None:
    response = _platform().post("/coworker-teams", json={"slug": "Bad Slug!", "name": "Team"})
    assert response.status_code == 422
    assert response.headers["cache-control"] == "no-store"

    app = FastAPI()
    app.include_router(router)
    app.state.sessionmaker = FakeSessions(FakeSession())
    app.state.forges = SimpleNamespace(config=SimpleNamespace())
    unauthenticated = TestClient(app, raise_server_exceptions=False).get("/coworker-teams")
    assert unauthenticated.status_code == 401
    assert unauthenticated.headers["cache-control"] == "no-store"


# --- black-box reads against the real store (after the store sync) --------------------


# --- black-box reads against the real store ---------------------------------------------
# The fake-store tests above stay until the store's write half lands; the tests
# below seed real rows and read them back through the real app and store.

from collections.abc import Awaitable, Callable, Iterator  # noqa: E402
from dataclasses import dataclass  # noqa: E402
from pathlib import Path  # noqa: E402

from curie_internal.sandbox_token import mint  # noqa: E402
from forge_fakes.github import (  # noqa: E402
    REPO,
    REPO_ID,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from personal_enrollment_support import ORIGIN, FakeCustodyStore, Owner  # noqa: E402
from sqlalchemy.ext.asyncio import async_sessionmaker  # noqa: E402

CI_WORKFLOW = BoundWorkflow(
    repository=RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO),
    workflow_id=7,
)


@dataclass
class Stack:
    client: TestClient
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


def _seed[T](make: Callable[[async_sessionmaker], Awaitable[T]]) -> T:
    async def go(session: Any) -> T:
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
    assert body["members"][0]["agent_name"]
    assert body["members"][0]["assigned_at"]
    assert [wt["slug"] for wt in body["work_types"]] == [
        "scheduled-ci-repair",
        "selected-issue",
    ]
    by_slug = {wt["slug"]: wt for wt in body["work_types"]}
    ci_triggers = by_slug["scheduled-ci-repair"]["triggers"]
    assert ci_triggers[0]["trigger_kind"] == "ci_workflow"
    assert ci_triggers[0]["repository"] == {
        "kind": "github",
        "host": "github.com",
        "project_id": str(REPO_ID),
        "path": REPO,
    }
    assert ci_triggers[0]["workflow_id"] == 7
    assert {t["trigger_kind"] for t in by_slug["selected-issue"]["triggers"]} == {
        "label",
        "slack_kickoff",
        "manual_api",
    }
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
    own_agent, own_team = _seeded_default_team(stack)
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
    _agent_id, seeded = _seeded_default_team(stack)
    scoped = mint(get_settings().api_key, agent=str(_agent_id), scope="state", exp=4102444800)
    for headers in ({}, {"X-API-Key": scoped}, {"X-API-Key": "wrong-key"}):
        response = stack.client.get(f"/coworker-teams/{seeded.id}", headers=headers)
        assert response.status_code == 401, response.text
        assert response.headers["cache-control"] == "no-store"


def test_two_enabled_ci_triggers_rejected_before_store(monkeypatch: pytest.MonkeyPatch) -> None:
    called = False

    async def fake_upsert(*args: Any, **kwargs: Any) -> Any:
        nonlocal called
        called = True
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_upsert)
    repository = {
        "kind": "github",
        "host": "github.com",
        "project_id": "123",
        "path": "acme-corp/acme-bot",
    }
    body = {
        "expected_version": 3,
        "slug": "scheduled-ci-repair",
        "name": "Scheduled CI repair",
        "objective": "Repair nightly CI",
        "acceptable_result": "CI green",
        "admission_rule": "Enrolled workflow only",
        "triggers": [
            {"trigger_kind": "ci_workflow", "repository": repository, "workflow_id": 7},
            {"trigger_kind": "ci_workflow", "repository": repository, "workflow_id": 8},
        ],
    }
    response = _platform().post(f"/coworker-teams/{TEAM_ID}/work-types", json=body)
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"] == ["body", "triggers"]
    assert called is False


def test_slug_change_rejected_before_store(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, Any] = {}

    async def fake_lock(session: Any, team_id: Any, *, share: bool = False) -> bool:
        calls["locked"] = team_id
        return True

    async def fake_read(session: Any, team_id: Any, *, tenant_id: Any = None) -> Any:
        return _rich_readback()

    async def fake_upsert(*args: Any, **kwargs: Any) -> Any:
        calls["upserted"] = True
        return coworker_team_store.TeamWritten(team=_rich_readback(), changed=True)

    monkeypatch.setattr(coworker_team_store, "lock_team_in", fake_lock)
    monkeypatch.setattr(coworker_team_store, "read_team_in", fake_read)
    monkeypatch.setattr(coworker_team_store, "upsert_work_type_in", fake_upsert)
    body = {
        "expected_version": 3,
        "slug": "renamed-work-type",
        "name": "Scheduled CI repair",
        "objective": "Repair nightly CI",
        "acceptable_result": "CI green",
        "admission_rule": "Enrolled workflow only",
        "triggers": [{"trigger_kind": "label"}],
    }
    response = _platform().put(f"/coworker-teams/{TEAM_ID}/work-types/{WORK_TYPE_ID}", json=body)
    assert response.status_code == 422, response.text
    detail = response.json()["detail"]
    assert isinstance(detail, list)
    assert detail[0]["loc"] == ["body", "slug"]
    assert calls.get("locked") == TEAM_ID
    assert "upserted" not in calls

    allowed = dict(body, slug="scheduled-ci-repair")
    ok = _platform().put(f"/coworker-teams/{TEAM_ID}/work-types/{WORK_TYPE_ID}", json=allowed)
    assert ok.status_code == 200, ok.text
    assert calls.get("upserted") is True
