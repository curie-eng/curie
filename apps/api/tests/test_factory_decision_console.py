"""Answering a factory work-item decision from the console (ADR 0299).

The real ``create_app()`` with its lifespan, real Postgres, real OIDC principal
sessions, the real identity admin route for code host links and the real
GitHub code host and tracker adapters the forge registry builds from
``CURIE_FORGES``. Two things are stand-ins: the governed item port (the
in-memory fake `factory_decisions.InMemoryGovernedWorkItems`, through the
route's dependency, since production has no admitted source yet) and GitHub
REST (``forge_fakes.github.GitHubRepositoryFake``), answering in GitHub's
documented shapes:

1. ``GET /user/{account_id}``:
   https://docs.github.com/en/rest/users/users#get-a-user-using-their-id
2. ``GET /repos/{owner}/{repo}/collaborators/{login}/permission``:
   https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user

App installation tokens are answered by ``fake_installation_tokens``. Each
decision is recorded by `factory_decisions.propose_scope`, as the scope route
records it. Placeholder identifiers only.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import anyio
import httpx
import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
from curie_api import factory_decisions as fd
from curie_api.config import get_settings
from curie_api.crud import console as crud_console
from curie_api.factory_autonomy import (
    AutonomyLevel,
    BoundWorkflow,
    FactoryDefault,
    PolicyUpdated,
    ScopeClassification,
)
from curie_api.factory_autonomy_levels import LEVELS
from curie_api.factory_autonomy_store import (
    PostgresPolicySettings,
    compare_and_set_in,
    enroll_workflow_in,
)
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import Actor, RepositoryRef, TrackerIssueRef
from curie_api.github_app import _RESOLVERS
from curie_api.routers.factory_decisions import governed_items
from curie_api.workitems import lifecycle
from fastapi.testclient import TestClient
from forge_fakes.github import (
    INSTALLATION_ID,
    REPO,
    REPO_ID,
    SENDER,
    SENDER_ID,
    GitHubRepositoryFake,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from personal_enrollment_support import FakeCustodyStore, Owner
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

HOST = "github.com"
ISSUE = 41
INSTALLATION = INSTALLATION_ID
WORKFLOW_ID = 7
BASE = "c0ffee" + "0" * 34
SECOND_ID = 6602
ADMIN = Actor(id="platform-key", login="platform key")
UNAUTHENTICATED = "missing, invalid, or expired principal session"
ORIGIN_REJECTED = "console session origin rejected"
SHARED = ScopeClassification(
    category="shared_contract",
    evidence=("services/api/contract.py: shared service contract",),
    required_level=AutonomyLevel.AUTONOMOUS,
)
UNKNOWN = ScopeClassification(
    category="unknown", evidence=("unknown: outside every service",), required_level="unknown"
)
PATCH = (
    b"diff --git a/services/api/contract.py b/services/api/contract.py\n"
    b"index 1111111..2222222 100644\n"
    b"--- a/services/api/contract.py\n"
    b"+++ b/services/api/contract.py\n"
    b"@@ -1 +1 @@\n"
    b"-old\n"
    b"+new\n"
)

Override = Callable[[httpx.Request], Awaitable[httpx.Response | None]]


# --- the stack -----------------------------------------------------------------------


@dataclass
class Stack:
    client: TestClient
    github: GitHubRepositoryFake
    issuer: str
    tenant_id: uuid.UUID
    owner: Owner
    agent_id: uuid.UUID
    platform: dict[str, str]
    governed: fd.InMemoryGovernedWorkItems
    # Every request the code host and tracker adapters sent, in order.
    seen: list[httpx.Request] = field(default_factory=list)
    # Answers consulted before the repository fake, for one case's own shape.
    overrides: list[Override] = field(default_factory=list)

    async def outbound(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request)
        for override in self.overrides:
            answer = await override(request)
            if answer is not None:
                return answer
        return self.github.handle(request)


def _cleanup() -> int:
    owned = "SELECT id FROM curie.tenants WHERE deployment_id LIKE :mark"
    mark = {"mark": f"{pe.MARK}%"}
    for table in (
        "coworker_teams",
        "identity_links",
        "identity_audit_events",
        "identity_namespaces",
    ):
        pe.rows(f"DELETE FROM curie.{table} WHERE tenant_id IN ({owned})", mark)
    return pe.cleanup_owned()


@pytest.fixture
def owned(clean_db: None) -> Iterator[None]:
    _cleanup()
    yield
    assert _cleanup() == 0


@pytest.fixture
def stack(owned: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[Stack]:
    github = GitHubRepositoryFake()
    github.accounts[str(SENDER_ID)] = {"id": SENDER_ID, "login": SENDER, "type": "User"}
    github.permissions[SENDER] = (SENDER_ID, "write")
    fake_installation_tokens(monkeypatch)
    forges = forges_env_json(
        forges_document(bindings=[github_repository_binding(repo=REPO, repo_id=REPO_ID)]),
        tmp_path,
    )
    _RESOLVERS.clear()
    governed = fd.InMemoryGovernedWorkItems()
    with (
        enrollment.identity_provider() as idp,
        enrollment.environment(
            {"CURIE_FORGES": forges, "CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS": "30"}
        ),
        enrollment.enrollment_app(FakeCustodyStore()) as client,
    ):
        tenant_id = enrollment.seed_tenant()
        found = Stack(
            client=client,
            github=github,
            issuer=idp.issuer,
            tenant_id=tenant_id,
            owner=enrollment.seed_owner(tenant_id, issuer=idp.issuer),
            agent_id=pe.insert_agent(tenant_id),
            platform={"X-API-Key": get_settings().api_key},
            governed=governed,
        )
        app: Any = client.app
        original = app.state.http_client
        outbound = httpx.AsyncClient(transport=httpx.MockTransport(found.outbound))
        app.state.http_client = outbound
        app.dependency_overrides[governed_items] = lambda: governed
        try:
            yield found
        finally:
            app.dependency_overrides.pop(governed_items, None)
            app.state.http_client = original
            asyncio.run(outbound.aclose())
    _RESOLVERS.clear()


def _run(work: Callable[[async_sessionmaker[AsyncSession]], Awaitable[Any]]) -> Any:
    """Run ``work`` on a loop and engine of its own."""

    async def go() -> Any:
        engine = create_async_engine(get_settings().database_url)
        try:
            return await work(async_sessionmaker(engine, expire_on_commit=False))
        finally:
            await engine.dispose()

    return asyncio.run(go())


# --- seeding -------------------------------------------------------------------------


@dataclass(frozen=True)
class Case:
    work_item_id: uuid.UUID
    request_id: uuid.UUID
    item: fd.GovernedItem
    decision: fd.DecisionView


def _repository() -> RepositoryRef:
    return RepositoryRef(kind="github", host=HOST, project_id=str(REPO_ID), path=REPO)


def _enroll(agent_id: uuid.UUID) -> None:
    workflow = BoundWorkflow(repository=_repository(), workflow_id=WORKFLOW_ID)

    async def go(sessions: async_sessionmaker[AsyncSession]) -> None:
        async with sessions.begin() as session:
            forges = forges_registry(get_settings()).config
            await enroll_workflow_in(session, agent_id, workflow, ADMIN, forges)

    _run(go)


def _case(stack: Stack, classification: ScopeClassification = SHARED) -> Case:
    """A governed GitHub work item of the factory, its running request, the pilot
    workflow enrolled and one outstanding decision the scope stop recorded."""

    work_item_id, request_id = uuid.uuid4(), uuid.uuid4()
    now = datetime.now(UTC)
    pe.rows(
        "INSERT INTO curie.work_items "
        "(id, tenant_id, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_kind, code_host_host, repository_project_id, repository_path, "
        "code_host_installation_id, agent_id, conversation_id, next_sequence) "
        "VALUES (:id, :tenant, 'github', 'github.com', :scope, :issue, 'github', 'github.com', "
        ":scope, :repo, :installation, :agent, :conversation, 2)",
        {
            "id": work_item_id,
            "tenant": stack.tenant_id,
            "scope": str(REPO_ID),
            "issue": str(ISSUE),
            "repo": REPO,
            "installation": INSTALLATION,
            "agent": stack.agent_id,
            "conversation": f"console-decisions-{work_item_id.hex}",
        },
    )
    pe.rows(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, tenant_id, sequence, status, wait_deadline, started_at, "
        "execution_deadline, execution_attempts, runtime_owner, runtime_epoch, "
        "runtime_heartbeat_expires_at) "
        "VALUES (:id, :item, :tenant, 1, 'running', :wait, :started, :deadline, 1, "
        "'fixture-runner', 7, :lease)",
        {
            "id": request_id,
            "item": work_item_id,
            "tenant": stack.tenant_id,
            "wait": now + timedelta(minutes=5),
            "started": now - timedelta(minutes=1),
            "deadline": now + timedelta(hours=2),
            "lease": now + timedelta(minutes=5),
        },
    )
    _enroll(stack.agent_id)
    repository = _repository()
    item = fd.GovernedItem(
        work_item_id=work_item_id,
        factory=stack.agent_id,
        workflow=BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID),
        base_sha=BASE,
        issue=TrackerIssueRef(kind="github", host=HOST, scope_id=str(REPO_ID), issue_id=str(ISSUE)),
        repository=repository,
        installation_id=INSTALLATION,
    )
    stack.governed.add(item)

    async def propose(sessions: async_sessionmaker[AsyncSession]) -> fd.DecisionView:
        effective = await PostgresPolicySettings(sessions).resolve(stack.agent_id, item.workflow)
        async with sessions.begin() as session:
            proposed = await fd.propose_scope(
                session,
                request_id=request_id,
                item=item,
                classification=classification,
                effective=effective,
                patch=PATCH,
                base_sha=BASE,
            )
        assert isinstance(proposed, fd.DecisionPending), proposed
        return proposed.view

    return Case(work_item_id, request_id, item, _run(propose))


def _link(stack: Stack, owner: Owner, *, account_id: int = SENDER_ID) -> uuid.UUID:
    """Link ``owner`` to a GitHub account through the operator route."""

    response = stack.client.post(
        f"/identity/admin/{owner.tenant_id}/code-host-links",
        headers=stack.platform,
        json={
            "principal_id": str(owner.principal_id),
            "code_host_kind": "github",
            "host": HOST,
            "account_id": str(account_id),
            "created_by_principal_id": str(owner.principal_id),
        },
    )
    assert response.status_code == 201, response.text
    return uuid.UUID(response.json()["link_id"])


def _revoke(stack: Stack, link_id: uuid.UUID) -> None:
    """Revoke a link through the operator route."""

    response = stack.client.post(
        f"/identity/admin/{stack.tenant_id}/links/{link_id}/revoke", headers=stack.platform
    )
    assert response.status_code == 200, response.text


def _set_default(stack: Stack, level: AutonomyLevel) -> None:
    async def go(sessions: async_sessionmaker[AsyncSession]) -> None:
        version = await PostgresPolicySettings(sessions).resolve(
            stack.agent_id, BoundWorkflow(repository=_repository(), workflow_id=WORKFLOW_ID)
        )
        async with sessions.begin() as session:
            changed = await compare_and_set_in(
                session, stack.agent_id, FactoryDefault(level=level), version.version, ADMIN
            )
            assert isinstance(changed, PolicyUpdated), changed

    _run(go)


# --- reading back --------------------------------------------------------------------


def _decision_row(case: Case) -> dict[str, Any]:
    (row,) = pe.rows(
        "SELECT * FROM curie.factory_work_item_decisions WHERE id = :id", {"id": case.decision.id}
    )
    return row


def _snapshot(stack: Stack, case: Case) -> tuple[Any, ...]:
    """Every row an answer could write: the decision, its receipts, the work
    item's requests and the factory's policy."""

    return (
        _decision_row(case),
        pe.rows(
            "SELECT * FROM curie.factory_work_item_decision_receipts WHERE decision_id = :id "
            "ORDER BY source_id",
            {"id": case.decision.id},
        ),
        pe.rows(
            "SELECT id, status FROM curie.execution_requests WHERE work_item_id = :id "
            "ORDER BY sequence",
            {"id": case.work_item_id},
        ),
        pe.rows(
            "SELECT t.* FROM curie.coworker_teams t "
            "JOIN curie.coworker_team_members m ON m.team_id = t.id "
            "WHERE m.agent_id = :id ORDER BY t.id",
            {"id": stack.agent_id},
        ),
        pe.rows(
            "SELECT wt.id, wt.slug, wt.autonomy_override, wt.updated_by_id, wt.updated_by_login, "
            "tr.trigger_kind, tr.workflow_id, tr.enabled "
            "FROM curie.coworker_work_types wt "
            "JOIN curie.coworker_team_members m ON m.team_id = wt.team_id "
            "LEFT JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
            "WHERE m.agent_id = :id ORDER BY wt.slug, tr.trigger_kind, tr.workflow_id",
            {"id": stack.agent_id},
        ),
    )


def _permission_reads(stack: Stack) -> list[httpx.Request]:
    return [r for r in stack.seen if "/collaborators/" in r.url.path]


# --- requests ------------------------------------------------------------------------


def _body(case: Case, choice: str = "once", **changes: Any) -> dict[str, Any]:
    required = case.decision.required_level
    return {
        "decision_id": str(case.decision.id),
        "question_version": case.decision.question_version,
        "choice": choice,
        "displayed_level": required if required == "unknown" else int(required),
        "request_key": str(uuid.uuid4()),
    } | changes


def _decide(
    stack: Stack,
    case: Case,
    choice: str = "once",
    *,
    owner: Owner | None = None,
    headers: dict[str, str] | None = None,
    body: dict[str, Any] | None = None,
    agent_id: uuid.UUID | None = None,
    work_item_id: uuid.UUID | None = None,
) -> httpx.Response:
    return stack.client.post(
        f"/agents/{agent_id or stack.agent_id}/work-items/"
        f"{work_item_id or case.work_item_id}/decision",
        json=_body(case, choice) if body is None else body,
        headers=(owner or stack.owner).headers() if headers is None else headers,
    )


def _refused(
    stack: Stack, case: Case, response: httpx.Response, status: int, code: str, before: Any
) -> Any:
    assert response.status_code == status, response.text
    assert response.headers["Cache-Control"] == "no-store"
    detail = response.json()["detail"]
    if isinstance(detail, dict):
        assert detail["code"] == code, detail
        assert detail["message"]
    else:
        assert detail == code
    assert _snapshot(stack, case) == before
    return detail


def _applies(
    stack: Stack, case: Case, choice: str = "once", owner: Owner | None = None
) -> dict[str, Any]:
    """Liveness: the same person's valid answer through the same route applies."""

    response = _decide(stack, case, choice, owner=owner)
    assert response.status_code == 200, response.text
    assert response.headers["Cache-Control"] == "no-store"
    found: dict[str, Any] = response.json()
    assert found["result"] == ("always_allowed" if choice == "always" else "allowed_once")
    assert _decision_row(case)["state"] == found["result"]
    return found


def _work_item(stack: Stack, case: Case) -> dict[str, Any]:
    response = stack.client.get(f"/work-items/{case.work_item_id}", headers=stack.platform)
    assert response.status_code == 200, response.text
    found: dict[str, Any] = response.json()
    return found


def _autonomy(stack: Stack, agent_id: uuid.UUID) -> dict[str, Any]:
    response = stack.client.get(f"/agents/{agent_id}/factory-autonomy", headers=stack.platform)
    assert response.status_code == 200, response.text
    found: dict[str, Any] = response.json()
    return found


# --- the read on the work item -------------------------------------------------------


def test_work_item_detail_carries_the_outstanding_decision_without_evidence(
    stack: Stack,
) -> None:
    case = _case(stack)
    decision = _work_item(stack, case)["decision"]
    assert decision == {
        "id": str(case.decision.id),
        "reference": f"D-{case.decision.id.hex[:8]}v1",
        "question_version": 1,
        "state": "outstanding",
        "url": None,
        "category": "shared_contract",
        "required_level": 4,
        "offered": ["once", "always"],
        "effective": {
            "level": 3,
            "name": "Trusted",
            "source": "override",
            "policy_version": case.decision.effective.version,
        },
        "proposed": {"level": 4, "name": "Autonomous", "permits": LEVELS[4].description},
        "workflow": {
            "repository": {
                "kind": "github",
                "host": HOST,
                "project_id": str(REPO_ID),
                "path": REPO,
            },
            "workflow_id": WORKFLOW_ID,
        },
        "outcome": None,
    }
    listed = stack.client.get("/work-items", headers=stack.platform)
    assert listed.status_code == 200, listed.text
    assert [item["decision"] for item in listed.json()["items"]] == [None]


def test_work_item_detail_hides_the_work_item_from_a_principal_of_another_tenant(
    stack: Stack,
) -> None:
    """A principal whose tenant does not own the work item gets the same 404
    as an unknown id, revealing neither the work item nor its decision."""

    case = _case(stack)
    stranger = enrollment.seed_owner(enrollment.seed_tenant(), issuer=stack.issuer)
    path = f"/work-items/{case.work_item_id}"

    foreign = stack.client.get(path, headers=stranger.headers())
    unknown = stack.client.get(f"/work-items/{uuid.uuid4()}", headers=stranger.headers())
    assert foreign.status_code == 404, foreign.text
    assert foreign.json() == unknown.json()
    assert foreign.headers.get("cache-control") == "no-store"

    # Liveness: a principal of the agent's own tenant still reads it, as the
    # platform key does.
    own = stack.client.get(path, headers=stack.owner.headers())
    assert own.status_code == 200, own.text
    assert own.json()["decision"]["id"] == str(case.decision.id)
    assert own.json()["decision"] == _work_item(stack, case)["decision"]


def test_work_item_detail_without_a_decision_is_null_and_unknown_offers_once(
    stack: Stack,
) -> None:
    case = _case(stack, UNKNOWN)
    decision = _work_item(stack, case)["decision"]
    assert decision["required_level"] == "unknown"
    assert decision["offered"] == ["once"]
    assert decision["proposed"] is None
    pe.rows(
        "DELETE FROM curie.factory_work_item_decisions WHERE id = :id", {"id": case.decision.id}
    )
    assert _work_item(stack, case)["decision"] is None


# --- applied answers -----------------------------------------------------------------


def test_allow_once_resolves_once_and_creates_one_continuation(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    policy_before = _snapshot(stack, case)[3:]
    found = _applies(stack, case)
    assert found["decision"]["state"] == "allowed_once"
    outcome = found["decision"]["outcome"]
    assert outcome["choice"] == "once" and outcome["surface"] == "console"
    assert outcome["actor"] == {"id": str(SENDER_ID), "login": SENDER}
    assert outcome["policy_version"] is None
    continuation = fd.continuation_request_id(case.decision.id)
    requests = pe.rows(
        "SELECT id FROM curie.execution_requests WHERE work_item_id = :id ORDER BY sequence",
        {"id": case.work_item_id},
    )
    assert [r["id"] for r in requests] == [case.request_id, continuation]
    assert _snapshot(stack, case)[3:] == policy_before
    assert _work_item(stack, case)["decision"] == found["decision"]
    assert len(_permission_reads(stack)) == 1


def test_always_allow_sets_only_that_workflows_level_and_reads_back(stack: Stack) -> None:
    """AC6: the readback shows the workflow's override at the required level,
    explicit, changed by the deciding GitHub account; the factory default and
    another factory's workflow are unchanged."""

    _link(stack, stack.owner)
    case = _case(stack)
    other = pe.insert_agent(stack.tenant_id, address="C0EXAMPLE2")
    _enroll(other)
    before = _autonomy(stack, stack.agent_id)
    other_before = _autonomy(stack, other)
    found = _applies(stack, case, "always")
    assert found["decision"]["outcome"]["policy_version"] == before["version"] + 1
    after = _autonomy(stack, stack.agent_id)
    (workflow,) = after["workflows"]
    assert workflow["workflow_id"] == WORKFLOW_ID
    assert workflow["override"] == 4
    assert workflow["effective"] == {"level": 4, "source": "override"}
    assert workflow["updated_by"] == {"id": str(SENDER_ID), "login": SENDER}
    assert after["default"]["level"] == before["default"]["level"]
    assert after["version"] == before["version"] + 1
    assert _autonomy(stack, other) == other_before


def test_a_repeated_request_key_returns_the_recorded_result(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    body = _body(case)
    first = _decide(stack, case, body=body)
    assert first.status_code == 200, first.text
    written = _snapshot(stack, case)
    again = _decide(stack, case, body=body)
    assert again.status_code == 200, again.text
    assert again.json() == first.json()
    assert _snapshot(stack, case) == written
    # Another submission after the decision is made: already decided, with who.
    later = _decide(stack, case)
    assert later.status_code == 409, later.text
    detail = later.json()["detail"]
    assert detail["code"] == "already_decided"
    assert detail["decision"]["outcome"]["actor"] == {"id": str(SENDER_ID), "login": SENDER}
    # Only the superseded answer's receipt is new; the decision and requests stand.
    after = _snapshot(stack, case)
    assert (after[0], after[2:]) == (written[0], written[2:])
    assert len(after[1]) == len(written[1]) + 1


# --- refusals ------------------------------------------------------------------------


def test_refusal_platform_key_and_operator_credentials_are_401(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    before = _snapshot(stack, case)
    for headers in (
        stack.platform,
        {**stack.owner.headers(), **stack.platform},
        {**stack.owner.headers(), "X-Curie-Approval-Principal": "example-operator-token"},
        {**stack.owner.headers(), "Authorization": "Bearer example-token"},
    ):
        response = _decide(stack, case, headers=headers)
        _refused(stack, case, response, 401, UNAUTHENTICATED, before)
    assert stack.seen == []
    _applies(stack, case)


def test_refusal_login_code_session_is_401(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)

    async def mint(sessions: async_sessionmaker[AsyncSession]) -> str:
        async with sessions() as session:
            code, _ = await crud_console.create_console_login_code(session, subject="U0EXAMPLE1")
            exchanged = await crud_console.exchange_console_login_code(session, code)
            assert exchanged is not None
            return exchanged[0]

    token = _run(mint)
    headers = {"Cookie": f"__Host-curie_console_session={token}", "Origin": enrollment.ORIGIN}
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case, headers=headers), 401, UNAUTHENTICATED, before)
    assert stack.seen == []
    _applies(stack, case)


def test_refusal_cross_origin_is_403(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    before = _snapshot(stack, case)
    for origin in ("https://elsewhere.example", None):
        response = _decide(stack, case, headers=stack.owner.headers(origin=origin))
        _refused(stack, case, response, 403, ORIGIN_REJECTED, before)
    assert stack.seen == []
    _applies(stack, case)


def test_refusal_without_a_link_is_link_required(stack: Stack) -> None:
    case = _case(stack)
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case), 403, "link_required", before)
    assert stack.seen == []
    _link(stack, stack.owner)
    _applies(stack, case)


def test_refusal_two_links_on_the_host_is_link_ambiguous(stack: Stack) -> None:
    _link(stack, stack.owner)
    second = _link(stack, stack.owner, account_id=SECOND_ID)
    case = _case(stack)
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case), 403, "link_ambiguous", before)
    assert stack.seen == []
    _revoke(stack, second)
    _applies(stack, case)


@pytest.mark.parametrize("permission", ["read", "triage", "none"])
def test_refusal_collaborator_without_write_is_not_eligible(stack: Stack, permission: str) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    stack.github.permissions[SENDER] = (SENDER_ID, permission)
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case, "always"), 403, "not_eligible", before)
    assert len(_permission_reads(stack)) == 1
    stack.github.permissions[SENDER] = (SENDER_ID, "write")
    _applies(stack, case, "always")


def test_refusal_unknown_account_is_not_eligible(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    del stack.github.accounts[str(SENDER_ID)]
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case), 403, "not_eligible", before)
    assert _permission_reads(stack) == []
    stack.github.accounts[str(SENDER_ID)] = {"id": SENDER_ID, "login": SENDER, "type": "User"}
    _applies(stack, case)


def test_refusal_principal_of_another_tenant_is_404(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    stranger = enrollment.seed_owner(enrollment.seed_tenant(), issuer=stack.issuer)
    _link(stack, stranger)
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case, owner=stranger), 404, "not_found", before)
    unknown_agent = _decide(stack, case, agent_id=uuid.uuid4())
    _refused(stack, case, unknown_agent, 404, "not_found", before)
    assert stack.seen == []
    _applies(stack, case)


def test_refusal_wrong_decision_or_work_item_is_404(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    before = _snapshot(stack, case)
    wrong = _decide(stack, case, body=_body(case, decision_id=str(uuid.uuid4())))
    _refused(stack, case, wrong, 404, "not_found", before)
    elsewhere = _decide(stack, case, work_item_id=uuid.uuid4())
    _refused(stack, case, elsewhere, 404, "not_found", before)
    assert stack.seen == []
    _applies(stack, case)


def _cancel(case: Case) -> None:
    (row,) = pe.rows(
        "SELECT version FROM curie.work_items WHERE id = :id", {"id": case.work_item_id}
    )

    async def go(sessions: async_sessionmaker[AsyncSession]) -> Any:
        async with sessions() as session:
            result = await lifecycle.request_cancellation(
                session,
                work_item_id=case.work_item_id,
                expected_work_item_version=row["version"],
            )
            await session.commit()
            return result

    assert isinstance(_run(go), lifecycle.WorkItemOutcome)


def test_refusal_cancelled_work_item_has_no_decision_to_answer(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    assert _work_item(stack, case)["decision"]["state"] == "outstanding"
    _cancel(case)
    assert _work_item(stack, case)["decision"] is None
    response = _decide(stack, case)
    assert response.status_code == 404, response.text
    assert response.json()["detail"]["code"] == "not_found"
    left = pe.rows(
        "SELECT id FROM curie.factory_work_item_decisions WHERE work_item_id = :id",
        {"id": case.work_item_id},
    )
    assert left == []
    assert stack.seen == []


def test_a_cancelled_work_item_keeps_its_answered_decision(stack: Stack) -> None:
    """Liveness: only the open question ends; an answer already given is history."""

    _link(stack, stack.owner)
    case = _case(stack)
    _applies(stack, case)
    _cancel(case)
    decision = _work_item(stack, case)["decision"]
    assert (decision["id"], decision["state"]) == (str(case.decision.id), "allowed_once")


@pytest.mark.parametrize(
    "body",
    [
        {"choice": "twice"},
        {"displayed_level": 5},
        {"displayed_level": True},
        {"question_version": 0},
        {"request_key": "not-a-uuid"},
        {"extra": 1},
    ],
)
def test_refusal_malformed_answer_is_invalid_request(stack: Stack, body: dict[str, Any]) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    before = _snapshot(stack, case)
    response = _decide(stack, case, body=_body(case) | body)
    _refused(stack, case, response, 422, "invalid_request", before)
    _applies(stack, case)


def test_refusal_stale_version_or_level_answers_the_current_offer(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    for changes in ({"question_version": 2}, {"displayed_level": 3}):
        response = _decide(stack, case, body=_body(case, **changes))
        assert response.status_code == 409, response.text
        detail = response.json()["detail"]
        assert detail["code"] == "stale"
        assert detail["decision"]["question_version"] == 1
        assert detail["decision"]["state"] == "outstanding"
    assert _decision_row(case)["state"] == "outstanding"
    _applies(stack, case)


def test_refusal_always_after_a_policy_change_refreshes_the_offer(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    workflows_before = _snapshot(stack, case)[4]
    _set_default(stack, AutonomyLevel.SUPERVISED)
    response = _decide(stack, case, "always")
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert detail["code"] == "stale"
    refreshed = detail["decision"]
    assert refreshed["question_version"] == 2
    assert refreshed["reference"].endswith("v2")
    assert refreshed["state"] == "outstanding"
    assert _snapshot(stack, case)[4] == workflows_before
    # Liveness: answering the refreshed offer applies.
    again = _decide(stack, case, body=_body(case, "always", question_version=2))
    assert again.status_code == 200, again.text
    assert again.json()["result"] == "always_allowed"


def test_refusal_always_on_unknown_scope_is_not_offered(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack, UNKNOWN)
    response = _decide(stack, case, "always")
    assert response.status_code == 422, response.text
    assert response.json()["detail"]["code"] == "choice_not_offered"
    assert _decision_row(case)["state"] == "outstanding"
    _applies(stack, case)


def test_refusal_no_longer_governed_is_closed(stack: Stack) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    stack.governed.governed = False
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case), 409, "closed", before)
    stack.governed.governed = True
    _applies(stack, case)


@pytest.mark.parametrize("target", ["/collaborators/", "/user/"])
def test_refusal_provider_error_is_503_and_the_decision_stays_pending(
    stack: Stack, target: str
) -> None:
    _link(stack, stack.owner)
    case = _case(stack)

    async def failing(request: httpx.Request) -> httpx.Response | None:
        if target in request.url.path:
            return httpx.Response(502, json={"message": "Server Error"})
        return None

    stack.overrides.append(failing)
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case), 503, "authority_unavailable", before)
    assert _decision_row(case)["state"] == "outstanding"
    stack.overrides.clear()
    _applies(stack, case)


def _during_permission_read(step: Callable[[], Any], done: list[bool]) -> Override:
    """Pause the permission read once while ``step`` runs on another thread
    (it may call the app), then let the fake answer it as before."""

    async def override(request: httpx.Request) -> httpx.Response | None:
        if done or "/collaborators/" not in request.url.path:
            return None
        await anyio.to_thread.run_sync(step)
        done.append(True)
        return None

    return override


def test_refusal_link_revoked_during_the_provider_read(stack: Stack) -> None:
    """The permission read answers ``write``; only the re-read of the exact link
    under the identity fence can refuse."""

    link_id = _link(stack, stack.owner)
    case = _case(stack)
    done: list[bool] = []

    stack.overrides.append(_during_permission_read(lambda: _revoke(stack, link_id), done))
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case, "always"), 403, "link_required", before)
    assert done == [True]
    _link(stack, stack.owner)
    _applies(stack, case, "always")


@pytest.mark.parametrize("subject", ["principal", "tenant"])
def test_refusal_principal_deactivated_during_the_provider_read(stack: Stack, subject: str) -> None:
    _link(stack, stack.owner)
    case = _case(stack)
    done: list[bool] = []
    table, column, inactive = (
        ("principals", stack.owner.principal_id, "disabled")
        if subject == "principal"
        else ("tenants", stack.tenant_id, "suspended")
    )

    def deactivate() -> None:
        pe.rows(
            f"UPDATE curie.{table} SET status = :s WHERE id = :id", {"s": inactive, "id": column}
        )

    stack.overrides.append(_during_permission_read(deactivate, done))
    before = _snapshot(stack, case)
    _refused(stack, case, _decide(stack, case), 401, UNAUTHENTICATED, before)
    assert done == [True]
    pe.rows(f"UPDATE curie.{table} SET status = 'active' WHERE id = :id", {"id": column})
    _applies(stack, case)


def test_refusal_logout_during_the_provider_read_leaves_the_decision_outstanding(
    stack: Stack,
) -> None:
    """The permission read is paused, the same browser logs out through the real
    logout route, then the read answers ``write``: the session row the fence
    locks is revoked, so nothing is written."""

    _link(stack, stack.owner)
    case = _case(stack)
    done: list[bool] = []
    logged_out: list[int] = []

    def logout() -> None:
        response = stack.client.post("/console/logout", headers=stack.owner.headers())
        logged_out.append(response.status_code)

    stack.overrides.append(_during_permission_read(logout, done))
    before = _snapshot(stack, case)
    response = _decide(stack, case, "always")
    assert done == [True] and logged_out == [204]
    _refused(stack, case, response, 401, UNAUTHENTICATED, before)
    (session_row,) = pe.rows(
        "SELECT revoked_at FROM curie.console_sessions WHERE session_token_hash = :h",
        {"h": crud_console.hash_console_credential(stack.owner.session)},
    )
    assert session_row["revoked_at"] is not None
    # Liveness: the same person signed in again decides.
    again = enrollment.sign_in(stack.tenant_id, stack.owner.principal_id, issuer=stack.issuer)
    _applies(stack, case, "always", owner=again)
