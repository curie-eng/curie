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

import pytest
from coworker_team_support import make_team_readback
from curie_api import coworker_team_store
from curie_api.auth import AdministrativeActor, require_administrator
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


async def test_create_platform_tenant_from_first_member(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Direct handler call: the strict input schema rejects JSON string UUIDs
    # in body lists (flagged for the contract owner), so HTTP-level coverage
    # of this path waits on that fix. The tenant logic itself is proved here.
    calls: dict[str, Any] = {}

    async def fake_create(session: Any, data: Any, actor: Any) -> Any:
        calls["data"] = data
        calls["actor"] = actor
        return make_team_readback(id=TEAM_ID, tenant_id=data.tenant_id)

    monkeypatch.setattr(coworker_team_store, "create_team_in", fake_create)
    from curie_api.routers.coworker_teams import create_coworker_team
    from curie_api.schemas.coworker_teams import CoworkerTeamCreateIn
    from fastapi import FastAPI
    from starlette.requests import Request
    from starlette.responses import Response

    app = FastAPI()
    app.state.sessionmaker = FakeSessions(FakeSession(tenant_id=OTHER_TENANT_ID))
    app.state.forges = SimpleNamespace(config=SimpleNamespace())
    request = Request(scope={"type": "http", "app": app, "headers": []})
    body = CoworkerTeamCreateIn(slug="team-one", name="Team one", member_agent_ids=[AGENT_ID])
    result = await create_coworker_team(
        body,
        request,
        Response(),
        AdministrativeActor(kind="platform_key", subject=None, tenant_id=None),
        None,
    )
    assert calls["data"].tenant_id == OTHER_TENANT_ID
    assert calls["actor"].id == "platform-key"
    assert result.tenant_id == OTHER_TENANT_ID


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
    assert plain.json()["detail"]["code"] == "trigger_conflict"
    assert plain.json()["detail"]["message"] == "The request could not be applied."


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
