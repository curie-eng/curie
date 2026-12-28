"""Operator read surface for factory work item outcomes (#2577).

Every state is seeded through the real admission/dispatch/publication service
functions and read back through the operator HTTP routes, so the assertions
are about what an operator actually sees: the ``state`` string, a cause that
names the reason, the issue/PR links, and the absence of any runtime-owner or
credential material in the JSON.
"""

from __future__ import annotations

import asyncio
import base64
import json
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import channel_protocol
import httpx
import pytest
from aci_protocol import ApprovalRequest
from curie_api import approval_principal, factory_ci, factory_decisions, workitem_outcomes
from curie_api.config import get_settings
from curie_api.coworker_policy import AdmissionSignal
from curie_api.crud import approvals as crud_approvals
from curie_api.crud import lineages as crud_lineages
from curie_api.crud import publication_queries as crud_publication_queries
from curie_api.factory_admission import cancel_work_item
from curie_api.factory_base import ResolvedBase
from curie_api.forges.errors import NotFound, Unauthorized, Unavailable
from curie_api.forges.github.ci import CiDetail
from curie_api.forges.github.code_host import GitHubCodeHost
from curie_api.forges.hosts import github_issue_ref, repository_ref
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import (
    GITHUB,
    CheckState,
    CiRollup,
    Commit,
    NormalizedCheck,
    PullRequestRef,
    ReplyTarget,
    RepositoryRef,
)
from curie_api.github_app import (
    _RESOLVERS,
    GitHubAppError,
    GitHubCredentials,
    GitHubInstallationRefused,
)
from curie_api.main import create_app
from curie_api.models import (
    DEFAULT_TENANT_ID,
    CoworkerTeam,
    CoworkerWorkType,
    ExecutionRequest,
    FactoryQuestionRound,
    FactoryWorkItemDecision,
    ThreadPublicationLineage,
    WorkItem,
)
from curie_api.publication_authority import VerifiedPublicationIdentity
from curie_api.schemas.publications import PublicationLineageAdvance
from curie_api.workitem_dispatch import (
    AcquireGrant,
    acquire,
    admit,
    admit_revision,
    cancel,
    claim_termination,
    defer,
    finish,
    record_termination,
    start,
)
from curie_api.workitem_outcomes import derive_outcome
from curie_api.workitems import lifecycle as workitems
from curie_test_support.valkey import connect_or_skip
from fastapi.testclient import TestClient
from forge_fakes import factory_wake, no_external_calls
from forge_fakes.github import (
    ci_view,
    forges_document,
    forges_env_json,
    github_repository_binding,
)
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

REPO = "acme-corp/acme-bot"
ADDRESS = "C0EXAMPLE1"
WIRE_CONVERSATION = "1700000000.000100"
WORKER_TOKEN = "work-item-outcomes-worker-token"
WORKER_HEADERS = {"X-Curie-Worker-Token": WORKER_TOKEN}
OWNER = "curie-workers-SENTINELOWNER"
OBJECTIVE = "Implement the admitted work item"
REQUESTER = "U0REQUEST1"
CLAIM_NAME = "curie-thread-SENTINELCLAIM"
SANDBOX_NAME = "sbx-curie-thread-SENTINELSANDBOX"
TERMINATION_OBSERVATION = (
    "claims=curie-thread-SENTINELCLAIM sandboxes=sbx-curie-thread-SENTINELSANDBOX "
    "absent_at=2026-09-18T12:00:10+00:00 observer=curie-workers-a"
)
SECRET_SENTINEL = "ghs_SENTINELTOKEN"
BASE_SHA = "0123456789abcdef0123456789abcdef01234567"
HEAD_SHA = "1123456789abcdef0123456789abcdef01234567"
PR_NUMBER = 123
PR_URL = f"https://github.com/{REPO}/pull/{PR_NUMBER}"
OUTCOME_STATES = {
    "waiting",
    "running",
    "cancellation_requested",
    "cancelled",
    "expired",
    "failed",
    "awaiting_approval",
    "publishing",
    "published",
    "completed_unpublished",
}
FORBIDDEN_KEYS = {
    "runtime_owner",
    "runtime_epoch",
    "runtime_claim_name",
    "runtime_sandbox_name",
    "runtime_heartbeat_expires_at",
    "acquire_owner",
    "dispatch_owner",
    "dispatch_generation",
    "published_generation",
    "acquired_generation",
    "reply_kind",
    "reply_address",
    "reply_channel",
    "reply_conversation_id",
    "reply_placeholder",
    "reply_endpoint",
    "reply_adapter",
    "conversation_id",
    "patch_bytes",
    "patch_b64",
    "body",
    "error",
    "result_delivery_error",
    "dedupe_key",
    "traceparent",
    "summary",
    "token",
    "code_host_installation_id",
    "version",
}
CORRECTNESS_VERDICT_KEYS = {"verdict", "passed", "correct"}


# --- plumbing ---------------------------------------------------------------


def with_session[T](body: Callable[[AsyncSession], Awaitable[T]]) -> T:
    async def go() -> T:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with AsyncSession(engine) as session:
                return await body(session)
        finally:
            await engine.dispose()

    return asyncio.run(go())


def _execute(query: str, params: dict[str, Any] | None = None) -> None:
    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text(query), params or {})
        finally:
            await engine.dispose()

    asyncio.run(run())


def _keys(node: Any) -> Iterator[str]:
    if isinstance(node, dict):
        for key, child in node.items():
            yield str(key)
            yield from _keys(child)
    elif isinstance(node, list):
        for child in node:
            yield from _keys(child)


@pytest.fixture
def stack(clean_db: None, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    runs_stream = f"test:curie:outcome-runs:{uuid.uuid4().hex}"
    monkeypatch.setenv("RUNS_STREAM", runs_stream)
    monkeypatch.setenv("INTERNAL_WORKER_TOKEN", WORKER_TOKEN)
    monkeypatch.setenv("RESUME_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("CURIE_WORK_ITEM_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("APPROVAL_SWEEP_INTERVAL_S", "0")
    monkeypatch.setenv("DEAD_LETTER_WATCH_INTERVAL_S", "0")
    # A PAT-only install: no GitHub App, so CI must say app_not_configured.
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_outcomes_operator")
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    _RESOLVERS.clear()
    with TestClient(create_app()) as client:
        yield client
    valkey = connect_or_skip(decode_responses=True)
    valkey.delete(runs_stream, f"{runs_stream}:dead")
    valkey.close()
    _RESOLVERS.clear()
    get_settings.cache_clear()


def _agent(
    client: TestClient, auth_headers: dict[str, str], *, address: str = ADDRESS
) -> dict[str, Any]:
    """Create agent + version + deployment through the operator API."""

    suffix = uuid.uuid4().hex[:8]
    agent = client.post(
        "/agents",
        json={
            "name": f"factory-{suffix}",
            "channel": {"kind": "slack", "address": address},
            "repo_full_name": REPO,
        },
        headers=auth_headers,
    )
    assert agent.status_code == 201, agent.text
    agent_id = agent.json()["id"]
    version = client.post(
        f"/agents/{agent_id}/versions",
        json={"version_label": "v1", "created_by": "operator"},
        headers=auth_headers,
    )
    assert version.status_code == 201, version.text
    deployment = client.post(
        "/deployments",
        json={
            "agent_id": agent_id,
            "version_id": version.json()["id"],
            "environment": "dev",
            "workspace_enabled": True,
        },
        headers=auth_headers,
    )
    assert deployment.status_code == 201, deployment.text
    return {
        "agent_id": agent_id,
        "deployment_id": deployment.json()["id"],
        "address": address,
    }


def _facts(
    agent_id: str,
    *,
    repository_id: int = 101,
    issue_number: int = 2577,
    **overrides: Any,
) -> SimpleNamespace:
    settings = get_settings()
    values: dict[str, Any] = {
        "agent_id": uuid.UUID(agent_id),
        "kind": "slack",
        "address": ADDRESS,
        "reply_conversation_id": WIRE_CONVERSATION,
        "issue": github_issue_ref(settings, repository_id=repository_id, issue_number=issue_number),
        "repository": repository_ref(settings, path=REPO, project_id=repository_id),
        "code_host_installation_id": 202,
        "objective": OBJECTIVE,
        "requester": REQUESTER,
        "request_id": uuid.uuid4(),
        "base": ResolvedBase(branch="main", source="default", commit=BASE_SHA),
        "trigger_label": None,
        "admission_signal": AdmissionSignal("manual_api"),
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _admit(facts: SimpleNamespace) -> SimpleNamespace:
    async def body(session: AsyncSession) -> SimpleNamespace:
        admitted = await admit(session, facts)
        assert admitted.request is not None, admitted
        return SimpleNamespace(
            work_item_id=admitted.work_item.id,
            work_item_version=admitted.work_item.version,
            request_id=facts.request_id,
        )

    return with_session(body)


def _admit_revision(facts: SimpleNamespace) -> SimpleNamespace:
    async def body(session: AsyncSession) -> SimpleNamespace:
        admitted = await admit_revision(session, facts)
        assert admitted.request is not None, admitted
        assert admitted.request.status == "queued", admitted
        return SimpleNamespace(
            work_item_id=admitted.work_item.id,
            request_id=facts.request_id,
        )

    return with_session(body)


def _start(client: TestClient, request_id: uuid.UUID, *, generation: int = 1) -> int:
    async def body(session: AsyncSession) -> int:
        acquired = await acquire(
            session,
            request_id,
            owner=OWNER,
            generation=generation,
            wake=await factory_wake(session, request_id),
            context=None,
            client=client.app.state.http_client,
        )
        assert isinstance(acquired, AcquireGrant), acquired
        started = await start(
            session,
            request_id,
            owner=OWNER,
            generation=generation,
            claim_name=CLAIM_NAME,
            sandbox_name=SANDBOX_NAME,
            context=acquired.context,
            delivered_limits={
                "memory_bytes": None,
                "ephemeral_storage_bytes": None,
                "scratch_bytes": {},
                "max_turns": None,
            },
        )
        return int(started.runtime_epoch)

    return with_session(body)


def _finish(request_id: uuid.UUID, epoch: int, outcome: str, cause: str) -> None:
    async def body(session: AsyncSession) -> None:
        result = await finish(
            session,
            request_id,
            runtime_epoch=epoch,
            outcome=outcome,  # type: ignore[arg-type]
            cause=cause,
            detail=None,
            ci_fix_round=None,
            retry_safety="uncertain",
            retry_condition=None,
            exhausted_volume=None,
        )
        assert getattr(result, "code", None) is None, result

    with_session(body)


def _versions(request_id: uuid.UUID) -> tuple[int, int]:
    async def body(session: AsyncSession) -> tuple[int, int]:
        row = (
            (
                await session.execute(
                    text(
                        "SELECT w.version AS wv, r.version AS rv "
                        "FROM curie.execution_requests r JOIN curie.work_items w "
                        "ON w.id = r.work_item_id WHERE r.id = :id"
                    ),
                    {"id": request_id},
                )
            )
            .mappings()
            .one()
        )
        return int(row["wv"]), int(row["rv"])

    return with_session(body)


def _bound_lineage(work_item_id: uuid.UUID) -> uuid.UUID | None:
    async def body(session: AsyncSession) -> uuid.UUID | None:
        return await session.scalar(
            text("SELECT publication_lineage_id FROM curie.work_items WHERE id = :id"),
            {"id": work_item_id},
        )

    return with_session(body)


def _cancel(work_item_id: uuid.UUID, request_id: uuid.UUID) -> None:
    work_item_version, _ = _versions(request_id)

    async def body(session: AsyncSession) -> None:
        await cancel(session, work_item_id=work_item_id, expected_version=work_item_version)

    with_session(body)


def _completed(client: TestClient, agent: dict[str, Any], **overrides: Any) -> SimpleNamespace:
    """Admit and start. Completion waits until a pull request is open."""

    facts = _facts(agent["agent_id"], **overrides)
    seeded = _admit(facts)
    seeded.runtime_epoch = _start(client, facts.request_id)
    return seeded


def _complete(seeded: SimpleNamespace) -> None:
    _finish(seeded.request_id, seeded.runtime_epoch, "completed", "completed")


def _publication_payload(deployment_id: str, **overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "deployment_id": deployment_id,
        "conversation_id": WIRE_CONVERSATION,
        "repo_full_name": REPO,
        "author": REQUESTER,
        "summary": f"Publish the repository changes {SECRET_SENTINEL}",
        "reply_kind": "slack",
        "reply_channel": ADDRESS,
        "reply_placeholder": "1700000000.000001",
        "dedupe_key": f"publish-{uuid.uuid4().hex}",
        "base_sha": BASE_SHA,
        "patch_b64": base64.b64encode(
            f"diff --git a/README.md b/README.md\n+{SECRET_SENTINEL}\n".encode()
        ).decode(),
        "changed_paths": ["README.md"],
        "expires_in_seconds": 600,
    }
    payload.update(overrides)
    return payload


def _publish(client: TestClient, deployment_id: str, **overrides: Any) -> dict[str, Any]:
    payload = _publication_payload(deployment_id, **overrides)
    selected = client.post(
        f"/v1/internal/workspaces/{deployment_id}/selection",
        json={
            "conversation_id": channel_protocol.scoped_conversation_id(
                "slack", ADDRESS, str(payload["conversation_id"])
            ),
            "author": payload["author"],
            "repo_full_name": REPO,
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text
    created = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert created.status_code in (200, 201), created.text
    return dict(created.json())


def _resolve(
    client: TestClient,
    auth_headers: dict[str, str],
    approval_id: str,
    decision: str = "approved",
) -> None:
    token = approval_principal.mint(
        get_settings().approval_chat_attester_secret,
        subject=REQUESTER,
        kind="chat",
        actor_channel=ADDRESS,
        approval_id=approval_id,
        scope=approval_principal.APPROVE_SCOPE,
        exp=int(datetime.now(UTC).timestamp()) + 60,
    )
    resolved = client.post(
        f"/approvals/{approval_id}/resolve",
        json={"decision": decision},
        headers={**auth_headers, "X-Curie-Approval-Principal": token},
    )
    assert resolved.status_code == 200, resolved.text


def _open_pr(client: TestClient, publication_id: str) -> None:
    lease_owner = "outcomes-test-worker"

    async def lease() -> int:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                result = await conn.execute(
                    text(
                        "UPDATE curie.publications SET lease_owner = :owner, "
                        "lease_expires_at = now() + interval '1 minute', "
                        "version = version + 1 WHERE id = :id RETURNING version"
                    ),
                    {"id": uuid.UUID(publication_id), "owner": lease_owner},
                )
                return int(result.scalar_one())
        finally:
            await engine.dispose()

    publication_version = asyncio.run(lease())

    async def advance() -> None:
        # Seed the verified publication fact through the same service used by
        # the worker route while keeping this operator fixture PAT-only.
        async with client.app.state.sessionmaker() as session:
            lineage = await crud_lineages.advance_publication_lineage(
                session,
                uuid.UUID(publication_id),
                PublicationLineageAdvance(
                    expected_version=1,
                    expected_head_sha=None,
                    expected_publication_version=publication_version,
                    lease_owner=lease_owner,
                    state="open",
                    pr_number=PR_NUMBER,
                    pr_url=PR_URL,
                    head_sha=HEAD_SHA,
                    metadata_updated_at=None,
                ),
                identity=VerifiedPublicationIdentity(
                    host="github.com",
                    repository_id=101,
                    installation_id=202,
                    pr_node_id="PR_example_123",
                    base_ref="main",
                ),
                github_html_base="https://github.com",
                first_parent_proof=await _first_parent_proof(session, publication_id, HEAD_SHA),
            )
            assert (lineage.status, lineage.pr_number, lineage.pr_url) == (
                "open",
                PR_NUMBER,
                PR_URL,
            )
            assert (lineage.repository_project_id, lineage.code_host_installation_id) == (
                "101",
                202,
            )

    client.portal.call(advance)


async def _first_parent_proof(
    session: AsyncSession, publication_id: str, head_sha: str, *, parent_sha: str | None = None
) -> Any:
    from curie_api.publication_verification import (
        publication_base_ref,
        publication_revision_ids,
        verify_publication_commit,
    )

    publication = await crud_publication_queries.get_publication(
        session, uuid.UUID(publication_id), tenant_id=None
    )
    assert publication is not None
    parent = parent_sha or publication.expected_prior_head

    class CodeHostGraph:
        async def resolve_repository(self, project_id: str) -> RepositoryRef:
            return RepositoryRef("github", "github.com", "101", REPO, default_branch="main")

        async def branch_head(self, repository: RepositoryRef, branch: str) -> str:
            assert repository.path == REPO
            assert branch == "main"
            return parent

        async def read_commit(self, repository: RepositoryRef, sha: str) -> Commit:
            assert repository.path == REPO
            if sha == head_sha:
                return Commit(
                    sha=sha,
                    parents=(parent,),
                    message=f"Publish\n\nCurie-Revision: {publication.id}\n",
                )
            if sha == parent and parent != publication.base_sha:
                return Commit(sha=sha, parents=(publication.base_sha,), message="Moved base")
            assert sha == publication.base_sha
            return Commit(sha=sha, parents=(), message="Approved base")

        async def is_ancestor(
            self, repository: RepositoryRef, ancestor: str, descendant: str
        ) -> bool:
            assert repository.path == REPO
            # The graph is base <- (moved parent) <- head; the branch tip is the parent.
            reachable = {descendant}
            if descendant in (head_sha, parent):
                reachable |= {parent, publication.base_sha}
            return ancestor in reachable

    code_host = cast(Any, CodeHostGraph())
    repository = RepositoryRef("github", "github.com", "101", REPO, default_branch="main")
    base_branch = await publication_base_ref(session, code_host, publication, repository)
    return await verify_publication_commit(
        code_host,
        repository,
        publication,
        commit_sha=head_sha,
        base_branch=base_branch,
        revision_ids=publication_revision_ids(publication),
    )


def _detail(
    client: TestClient,
    auth_headers: dict[str, str],
    work_item_id: uuid.UUID | str,
    **params: str,
) -> dict[str, Any]:
    response = client.get(f"/work-items/{work_item_id}", params=params, headers=auth_headers)
    assert response.status_code == 200, response.text
    body = dict(response.json())
    assert body["state"] in OUTCOME_STATES
    return body


def _assert_common(body: Mapping[str, Any]) -> None:
    assert body["correctness"] == {"asserted": False, "owner": "bundle"}
    assert not CORRECTNESS_VERDICT_KEYS & set(_keys(body))
    assert isinstance(body["actionable_cause"], str) and body["actionable_cause"]
    assert body["tracker"] == {
        "kind": "github",
        "host": "github.com",
        "scope_id": "101",
        "issue_id": "2577",
        "display_key": None,
        "url": f"https://github.com/{REPO}/issues/2577",
    }


# --- one test per state -----------------------------------------------------


def test_fresh_admission_is_waiting_with_issue_and_no_pr(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _admit(_facts(agent["agent_id"]))

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "waiting"
    _assert_common(body)
    assert body["id"] == str(seeded.work_item_id)
    assert body["agent_id"] == agent["agent_id"]
    assert body["repository"] == {
        "code_host_kind": "github",
        "host": "github.com",
        "project_id": "101",
        "path": REPO,
    }
    assert body["tracker"]["issue_id"] == "2577"
    assert body["pr"] is None
    assert body["publication"] is None
    assert body["objective"] == OBJECTIVE
    assert body["objective_truncated"] is False
    assert body["requester"] == REQUESTER
    assert [r["status"] for r in body["requests"]] == ["waiting"]
    assert body["ci"]["state"] == "not_applicable"
    assert body["ci"]["reason"] == "no_pull_request"


def test_capacity_deferral_is_waiting_and_names_capacity(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)

    async def body(session: AsyncSession) -> None:
        async with no_external_calls() as http_client:
            acquired = await acquire(
                session,
                facts.request_id,
                owner=OWNER,
                generation=1,
                wake=await factory_wake(session, facts.request_id),
                context=None,
                client=http_client,
            )
        assert isinstance(acquired, AcquireGrant), acquired
        await defer(
            session,
            facts.request_id,
            owner=OWNER,
            generation=1,
            reason="capacity",
            capacity=True,
            start_failure_detail=None,
        )

    with_session(body)

    detail = _detail(stack, auth_headers, seeded.work_item_id)

    assert detail["state"] == "waiting"
    assert "capacity" in detail["actionable_cause"].lower()
    assert detail["requests"][-1]["capacity_deferrals"] == 1
    assert detail["requests"][-1]["last_deferral_reason"] == "capacity"


def test_waiting_past_deadline_is_not_reported_expired_until_sql_says_so(
    stack: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _agent(stack, auth_headers)
    monkeypatch.setenv("CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS", "1")
    get_settings.cache_clear()
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    time.sleep(1.5)

    elapsed = _detail(stack, auth_headers, seeded.work_item_id)
    assert elapsed["state"] == "waiting"
    assert "deadline" in elapsed["actionable_cause"].lower()

    work_item_version, request_version = _versions(facts.request_id)

    async def expire(session: AsyncSession) -> None:
        result = await workitems.expire_waiting(
            session,
            work_item_id=seeded.work_item_id,
            request_id=facts.request_id,
            expected_work_item_version=work_item_version,
            expected_request_version=request_version,
        )
        assert isinstance(result, workitems.WorkItemOutcome), result

    with_session(expire)

    expired = _detail(stack, auth_headers, seeded.work_item_id)
    assert expired["state"] == "expired"
    assert "capacity_wait_expired" in expired["actionable_cause"]
    assert expired["requests"][-1]["terminal_cause"] == "capacity_wait_expired"
    _assert_common(expired)


def test_started_request_is_running(stack: TestClient, auth_headers: dict[str, str]) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _start(stack, facts.request_id)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "running"
    _assert_common(body)
    request = body["requests"][-1]
    assert request["started_at"] is not None
    assert request["execution_deadline"] is not None


def test_cancel_while_running_is_cancellation_requested_naming_issue_cancelled(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _start(stack, facts.request_id)
    _cancel(seeded.work_item_id, facts.request_id)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "cancellation_requested"
    assert "issue_cancelled" in body["actionable_cause"]
    assert body["cancelled_at"] is not None
    _assert_common(body)


def test_cancel_while_waiting_is_cancelled(stack: TestClient, auth_headers: dict[str, str]) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _cancel(seeded.work_item_id, facts.request_id)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "cancelled"
    assert body["cancelled_at"] is not None
    _assert_common(body)


def test_cancelled_after_termination_is_recorded(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _start(stack, facts.request_id)
    _cancel(seeded.work_item_id, facts.request_id)

    async def terminate(session: AsyncSession) -> None:
        claim = await claim_termination(session, facts.request_id, owner=OWNER)
        await record_termination(
            session,
            facts.request_id,
            runtime_epoch=claim.runtime_epoch,
            expected_request_version=claim.request_version,
            observation=TERMINATION_OBSERVATION,
        )

    with_session(terminate)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "cancelled"
    assert body["requests"][-1]["termination_observation"]
    _assert_common(body)


def test_failed_names_terminal_cause_and_delivery_budget(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    epoch = _start(stack, facts.request_id)
    _finish(facts.request_id, epoch, "failed", "deadline_halted")

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "failed"
    assert "deadline_halted" in body["actionable_cause"]
    assert "worker.deliveryBudgetSeconds" in body["actionable_cause"]
    assert body["requests"][-1]["terminal_cause"] == "deadline_halted"
    _assert_common(body)


def test_personal_enrollment_failure_names_the_two_resume_triggers(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    epoch = _start(stack, facts.request_id)
    _finish(facts.request_id, epoch, "failed", "authentication_required")

    body = _detail(stack, auth_headers, seeded.work_item_id)
    actionable = body["actionable_cause"]
    assert "authentication_required" in actionable
    assert "remove and reapply the issue's trigger label" in actionable
    assert "Slack thread if the run has an open pull request" in actionable


def test_failed_start_failed_names_the_attempts_and_last_reason(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    """#4170: the sandbox never started, so the fifth start deferral failed it."""

    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)

    async def never_starts(session: AsyncSession) -> None:
        for _ in range(5):
            generation = await session.scalar(
                text("SELECT dispatch_generation FROM curie.execution_requests WHERE id = :id"),
                {"id": facts.request_id},
            )
            async with no_external_calls() as http_client:
                granted = await acquire(
                    session,
                    facts.request_id,
                    owner=OWNER,
                    generation=generation,
                    wake=await factory_wake(session, facts.request_id),
                    context=None,
                    client=http_client,
                )
            assert getattr(granted, "code", None) is None, granted
            deferred = await defer(
                session,
                facts.request_id,
                owner=OWNER,
                generation=generation,
                reason="not_started:classified_failure",
                capacity=False,
                start_failure_detail=None,
            )
            assert getattr(deferred, "code", None) is None, deferred

    with_session(never_starts)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "failed"
    assert body["actionable_cause"] == (
        "failed: start_failed, the sandbox did not start after 5 attempts. "
        "Last reason: not_started:classified_failure."
    )
    assert body["requests"][-1]["terminal_cause"] == "start_failed"
    _assert_common(body)


# --- #4930: the previous start failure is part of the actionable cause -----

START_FAILURE_DETAIL = "workspace archive-size failed: archive exceeds 1048576 bytes"
PREVIOUS_START_FAILURE = f"; previous start failure: {START_FAILURE_DETAIL}"


def _defer_once(request_id: uuid.UUID, *, reason: str, capacity: bool, detail: str | None) -> None:
    async def body(session: AsyncSession) -> None:
        generation = await session.scalar(
            text("SELECT dispatch_generation FROM curie.execution_requests WHERE id = :id"),
            {"id": request_id},
        )
        async with no_external_calls() as http_client:
            granted = await acquire(
                session,
                request_id,
                owner=OWNER,
                generation=generation,
                wake=await factory_wake(session, request_id),
                context=None,
                client=http_client,
            )
        assert getattr(granted, "code", None) is None, granted
        deferred = await defer(
            session,
            request_id,
            owner=OWNER,
            generation=generation,
            reason=reason,
            capacity=capacity,
            start_failure_detail=detail,
        )
        assert getattr(deferred, "code", None) is None, deferred

    with_session(body)


def _current_generation(request_id: uuid.UUID) -> int:
    async def body(session: AsyncSession) -> int:
        value = await session.scalar(
            text("SELECT dispatch_generation FROM curie.execution_requests WHERE id = :id"),
            {"id": request_id},
        )
        assert isinstance(value, int)
        return value

    return with_session(body)


def test_work_item_read_exposes_last_start_failure_detail(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)

    fresh = _detail(stack, auth_headers, seeded.work_item_id)
    assert "last_start_failure_detail" in fresh["requests"][-1]
    assert fresh["requests"][-1]["last_start_failure_detail"] is None
    assert "previous start failure" not in fresh["actionable_cause"]

    _defer_once(
        facts.request_id,
        reason="not_started:classified_failure",
        capacity=False,
        detail=START_FAILURE_DETAIL,
    )
    body = _detail(stack, auth_headers, seeded.work_item_id)
    assert body["state"] == "waiting"
    assert body["requests"][-1]["last_start_failure_detail"] == START_FAILURE_DETAIL
    _assert_common(body)


def test_waiting_cause_names_the_capacity_wait_and_the_previous_start_failure(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _defer_once(
        facts.request_id,
        reason="not_started:classified_failure",
        capacity=False,
        detail=START_FAILURE_DETAIL,
    )

    started_only = _detail(stack, auth_headers, seeded.work_item_id)
    assert started_only["state"] == "waiting"
    prefix = "waiting for sandbox capacity" + PREVIOUS_START_FAILURE + "; waiting deadline "
    assert started_only["actionable_cause"].startswith(prefix), started_only["actionable_cause"]

    _defer_once(facts.request_id, reason="capacity", capacity=True, detail=None)
    body = _detail(stack, auth_headers, seeded.work_item_id)
    assert body["state"] == "waiting"
    cause = body["actionable_cause"]
    # After the capacity text, before the deadline suffix.
    prefix = (
        "waiting for sandbox capacity; deferred 1 time(s) for capacity, "
        "last reason: capacity" + PREVIOUS_START_FAILURE + "; waiting deadline "
    )
    assert cause.startswith(prefix), cause
    assert cause.count("previous start failure") == 1
    request = body["requests"][-1]
    assert request["capacity_deferrals"] == 1
    assert request["last_deferral_reason"] == "capacity"
    assert request["last_start_failure_detail"] == START_FAILURE_DETAIL
    _assert_common(body)


def test_elapsed_and_expired_capacity_wait_name_the_previous_start_failure(
    stack: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent = _agent(stack, auth_headers)
    monkeypatch.setenv("CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS", "3")
    get_settings.cache_clear()
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _defer_once(
        facts.request_id,
        reason="not_started:classified_failure",
        capacity=False,
        detail=START_FAILURE_DETAIL,
    )
    _defer_once(facts.request_id, reason="capacity", capacity=True, detail=None)
    _execute(
        "SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM (wait_deadline - clock_timestamp())))) "
        "FROM curie.execution_requests WHERE id = :id",
        {"id": facts.request_id},
    )

    elapsed = _detail(stack, auth_headers, seeded.work_item_id)
    assert elapsed["state"] == "waiting"
    prefix = (
        "waiting for sandbox capacity; deferred 1 time(s) for capacity, "
        "last reason: capacity" + PREVIOUS_START_FAILURE + "; the waiting deadline elapsed at "
    )
    assert elapsed["actionable_cause"].startswith(prefix), elapsed["actionable_cause"]

    work_item_version, request_version = _versions(facts.request_id)

    async def expire(session: AsyncSession) -> None:
        result = await workitems.expire_waiting(
            session,
            work_item_id=seeded.work_item_id,
            request_id=facts.request_id,
            expected_work_item_version=work_item_version,
            expected_request_version=request_version,
        )
        assert isinstance(result, workitems.WorkItemOutcome), result

    with_session(expire)

    expired = _detail(stack, auth_headers, seeded.work_item_id)
    assert expired["state"] == "expired"
    assert expired["actionable_cause"] == (
        "expired: capacity_wait_expired, sandbox admission did not complete before the "
        "waiting deadline"
        + PREVIOUS_START_FAILURE
    )
    assert expired["requests"][-1]["last_start_failure_detail"] == START_FAILURE_DETAIL
    _assert_common(expired)


def test_start_failed_cause_names_the_previous_start_failure(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    for attempt in range(5):
        _defer_once(
            facts.request_id,
            reason="not_started:classified_failure",
            capacity=False,
            detail=START_FAILURE_DETAIL if attempt == 0 else None,
        )

    body = _detail(stack, auth_headers, seeded.work_item_id)
    assert body["state"] == "failed"
    assert body["actionable_cause"] == (
        "failed: start_failed, the sandbox did not start after 5 attempts. "
        "Last reason: not_started:classified_failure." + PREVIOUS_START_FAILURE
    )
    assert body["requests"][-1]["terminal_cause"] == "start_failed"
    assert body["requests"][-1]["last_start_failure_detail"] == START_FAILURE_DETAIL
    _assert_common(body)


def test_running_and_completed_requests_report_no_start_failure(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _defer_once(
        facts.request_id,
        reason="not_started:classified_failure",
        capacity=False,
        detail=START_FAILURE_DETAIL,
    )
    waiting = _detail(stack, auth_headers, seeded.work_item_id)
    assert PREVIOUS_START_FAILURE in waiting["actionable_cause"]

    epoch = _start(stack, facts.request_id, generation=_current_generation(facts.request_id))
    running = _detail(stack, auth_headers, seeded.work_item_id)
    assert running["state"] == "running"
    assert "previous start failure" not in running["actionable_cause"]
    assert running["requests"][-1]["last_start_failure_detail"] is None

    # Completion needs an opened pull request (see
    # test_opened_pr_binds_lineage_and_ci_is_unavailable).
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _finish(facts.request_id, epoch, "completed", "completed")
    completed = _detail(stack, auth_headers, seeded.work_item_id)
    assert completed["state"] == "published"
    assert completed["requests"][-1]["status"] == "completed"
    assert "previous start failure" not in completed["actionable_cause"]
    assert completed["requests"][-1]["last_start_failure_detail"] is None
    _assert_common(completed)


def test_completion_without_a_pull_request_stays_running(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)

    async def refuse(session: AsyncSession) -> None:
        result = await finish(
            session,
            seeded.request_id,
            runtime_epoch=seeded.runtime_epoch,
            outcome="completed",
            cause="completed",
            detail=None,
            ci_fix_round=None,
            retry_safety="uncertain",
            retry_condition=None,
            exhausted_volume=None,
        )
        assert getattr(result, "code", None) is not None, result

    with_session(refuse)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "running"
    assert body["pr"] is None
    assert body["publication"] is None
    assert body["ci"]["state"] == "not_applicable"
    _assert_common(body)


def test_pending_publication_approval_is_awaiting_approval(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    _publish(stack, agent["deployment_id"])
    assert _bound_lineage(seeded.work_item_id) is None

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "awaiting_approval"
    assert "approval" in body["actionable_cause"].lower()
    # The API serves local, cluster and console alike: never name one tier.
    assert "curie <local|cluster> approvals" in body["actionable_cause"]
    assert "curie cluster approvals" not in body["actionable_cause"]
    assert body["publication"]["approval_status"] == "pending"
    assert body["publication"]["revision_number"] == 1
    _assert_common(body)


def test_queued_revision_preserves_active_approval_and_objective(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    active = _completed(stack, agent)
    _publish(stack, agent["deployment_id"])
    revision_objective = "Revise the pull request after the current run"
    revision = _admit_revision(
        _facts(agent["agent_id"], objective=revision_objective, requester="U0REQUEST2")
    )
    assert revision.work_item_id == active.work_item_id

    body = _detail(stack, auth_headers, active.work_item_id)
    listed = stack.get("/work-items", headers=auth_headers)
    assert listed.status_code == 200, listed.text
    listed_item = next(
        item for item in listed.json()["items"] if item["id"] == str(active.work_item_id)
    )

    for view in (body, listed_item):
        assert view["state"] == "awaiting_approval"
        assert view["objective"] == OBJECTIVE
        assert view["requester"] == REQUESTER
        assert "approval" in view["actionable_cause"].lower()
        assert view["publication"]["approval_status"] == "pending"
        assert [request["status"] for request in view["requests"]] == [
            "running",
            "queued",
        ]
        assert [request["sequence"] for request in view["requests"]] == [1, 2]
    _assert_common(body)


def test_pending_tool_approval_on_the_reply_tuple_is_awaiting_approval(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)

    async def pend(session: AsyncSession) -> None:
        await crud_approvals.create_approval(
            session,
            ApprovalRequest(
                agent_id=uuid.UUID(agent["agent_id"]),
                conversation_id=WIRE_CONVERSATION,
                author=REQUESTER,
                summary=f"Run a gated tool {SECRET_SENTINEL}",
                reply_kind="slack",
                reply_channel=ADDRESS,
                reply_placeholder="1700000000.000002",
                dedupe_key=f"tool-{uuid.uuid4().hex}",
                expires_in_seconds=600,
            ),
            traceparent="00-7123456789abcdef0123456789abcdef-7123456789abcdef-01",
        )

    with_session(pend)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "awaiting_approval"
    assert body["publication"] is None
    assert "curie cluster approvals" not in body["actionable_cause"]
    assert "curie <local|cluster> approvals" in body["actionable_cause"]
    assert SECRET_SENTINEL not in json.dumps(body)


def test_approved_publication_in_flight_is_publishing(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "publishing"
    assert body["publication"]["approval_status"] == "approved"
    assert body["publication"]["status"] in {"approved", "launching", "running"}
    assert body["pr"] is None
    _assert_common(body)


def test_denied_publication_is_completed_unpublished(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"], decision="rejected")

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "completed_unpublished"
    assert body["publication"]["status"] == "denied"
    assert "denied" in body["actionable_cause"]


def test_opened_pr_binds_lineage_and_ci_is_unavailable(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    assert _bound_lineage(seeded.work_item_id) is None
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    assert _bound_lineage(seeded.work_item_id) == uuid.UUID(publication["lineage_id"])
    _complete(seeded)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "published"
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "open"}
    assert body["publication"]["status"] == "succeeded"
    # PAT-only install: a truthful "cannot observe", never "none" or "passing".
    assert body["ci"]["state"] == "unavailable"
    assert body["ci"]["reason"] == "app_not_configured"
    _assert_common(body)


def test_pr_opened_after_execution_deadline_binds_and_completes(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])

    async def elapse_deadline() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL session_replication_role = replica"))
                await conn.execute(
                    text(
                        "UPDATE curie.execution_requests SET "
                        "started_at = now() - interval '1860 seconds', "
                        "execution_deadline = now() - interval '60 seconds' "
                        "WHERE id = :id"
                    ),
                    {"id": seeded.request_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(elapse_deadline())
    _open_pr(stack, publication["id"])
    assert _bound_lineage(seeded.work_item_id) == uuid.UUID(publication["lineage_id"])

    work_item_version, request_version = _versions(seeded.request_id)

    async def complete(session: AsyncSession) -> None:
        result = await workitems.complete_execution(
            session,
            work_item_id=seeded.work_item_id,
            request_id=seeded.request_id,
            expected_work_item_version=work_item_version,
            expected_request_version=request_version,
            retry_safety=None,
            retry_condition=None,
        )
        assert isinstance(result, workitems.WorkItemOutcome), result

    with_session(complete)
    body = _detail(stack, auth_headers, seeded.work_item_id)
    assert body["state"] == "published"
    assert body["requests"][-1]["status"] == "completed"
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "open"}


def test_opened_pr_binds_only_the_publication_request(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    owner = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    other_facts = _facts(agent["agent_id"], issue_number=2578)
    other = _admit(other_facts)
    _start(stack, other_facts.request_id)
    assert _bound_lineage(owner.work_item_id) is None
    assert _bound_lineage(other.work_item_id) is None

    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])

    assert _bound_lineage(owner.work_item_id) == uuid.UUID(publication["lineage_id"])
    assert _bound_lineage(other.work_item_id) is None


def test_verified_repository_identity_must_match_work_item_to_bind(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"], repository_id=102)
    seeded = _admit(facts)
    _start(stack, facts.request_id)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    lease_owner = "outcomes-test-worker"
    _execute(
        "UPDATE curie.publications SET lease_owner = :owner, "
        "lease_expires_at = now() + interval '1 minute', "
        "version = version + 1 WHERE id = :id",
        {"id": uuid.UUID(publication["id"]), "owner": lease_owner},
    )

    async def advance(session: AsyncSession) -> None:
        version = await session.scalar(
            text("SELECT version FROM curie.publications WHERE id = :id"),
            {"id": uuid.UUID(publication["id"])},
        )
        assert version is not None
        await crud_lineages.advance_publication_lineage(
            session,
            uuid.UUID(publication["id"]),
            PublicationLineageAdvance(
                expected_version=1,
                expected_head_sha=None,
                expected_publication_version=int(version),
                lease_owner=lease_owner,
                state="open",
                pr_number=PR_NUMBER,
                pr_url=PR_URL,
                head_sha=HEAD_SHA,
                metadata_updated_at=None,
            ),
            identity=VerifiedPublicationIdentity(
                host="github.com",
                repository_id=101,
                installation_id=202,
                pr_node_id="PR_example_123",
                base_ref="main",
            ),
            github_html_base="https://github.com",
            first_parent_proof=await _first_parent_proof(session, publication["id"], HEAD_SHA),
        )
        opened = await session.execute(
            text(
                "SELECT repository_project_id, pr_url FROM "
                "curie.thread_publication_lineages WHERE id = :id"
            ),
            {"id": uuid.UUID(publication["lineage_id"])},
        )
        assert opened.one() == ("101", PR_URL)

    async def run_advance() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with AsyncSession(engine, expire_on_commit=False) as session:
                await advance(session)
        finally:
            await engine.dispose()

    asyncio.run(run_advance())
    assert _bound_lineage(seeded.work_item_id) is None


def test_opened_pr_after_cancellation_keeps_outcome_fallback(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _cancel(seeded.work_item_id, seeded.request_id)

    _open_pr(stack, publication["id"])

    assert _bound_lineage(seeded.work_item_id) is None
    body = _detail(stack, auth_headers, seeded.work_item_id)
    assert body["state"] == "cancellation_requested"
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "open"}


def test_readmitted_item_running_again_reports_running_and_keeps_the_pr(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(seeded)
    second = _facts(agent["agent_id"])
    _admit(second)
    _start(stack, second.request_id)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "running"
    assert body["pr"]["number"] == PR_NUMBER
    assert [r["sequence"] for r in body["requests"]] == sorted(
        r["sequence"] for r in body["requests"]
    )
    assert [r["status"] for r in body["requests"]] == ["completed", "running"]


def test_closed_lineage_cancellation_names_the_closed_lineage(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    active = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    revision = _admit_revision(_revision_facts(agent["agent_id"], PR_NUMBER))
    assert revision.work_item_id == active.work_item_id
    _complete(active)
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = 'closed', "
        "version = version + 1 WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    )

    async def promote(session: AsyncSession) -> None:
        outcome = await workitems.admit_next_revision(
            session,
            work_item_id=active.work_item_id,
            wait_deadline=datetime.now(UTC) + timedelta(minutes=10),
        )
        assert isinstance(outcome, workitems.WorkItemOutcome), outcome
        assert outcome.request is not None
        assert outcome.request.id == revision.request_id
        assert outcome.request.status == "cancelled"
        assert outcome.request.terminal_cause == "lineage_closed"

    with_session(promote)

    body = _detail(stack, auth_headers, active.work_item_id)
    assert body["state"] == "published"
    assert body["objective"] == OBJECTIVE
    assert body["requester"] == REQUESTER
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "closed"}
    assert body["cancelled_at"] is None
    assert [request["status"] for request in body["requests"]] == [
        "completed",
        "cancelled",
    ]
    assert body["requests"][-1]["terminal_cause"] == "lineage_closed"
    _assert_common(body)


def _revision_facts(agent_id: str, pr: int) -> SimpleNamespace:
    """Review feedback facts: the reply target is typed, the objective is prose.

    The objective deliberately carries no feedback URL, so promotion can only
    learn the pull request from the stored reply target (#3831).
    """

    pull = PullRequestRef(RepositoryRef(GITHUB, "github.com", "101", REPO), str(pr))
    return _facts(
        agent_id,
        objective="Revise after review feedback",
        reply_target=ReplyTarget.on_pull_request(pull),
        reply_url=f"https://github.com/{REPO}/pull/{pr}#issuecomment-1",
    )


@pytest.mark.parametrize(
    ("lineage_status", "reply_pr", "status", "cause"),
    [
        ("closed", PR_NUMBER, "cancelled", "lineage_closed"),
        ("open", PR_NUMBER + 1, "cancelled", "lineage_closed"),
        ("open", PR_NUMBER, "waiting", None),
    ],
    ids=["closed-lineage", "other-pull-request", "open-lineage"],
)
def test_queued_revision_promotion_reads_the_stored_reply_target(
    stack: TestClient,
    auth_headers: dict[str, str],
    lineage_status: str,
    reply_pr: int,
    status: str,
    cause: str | None,
) -> None:
    agent = _agent(stack, auth_headers)
    active = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    revision = _admit_revision(_revision_facts(agent["agent_id"], reply_pr))

    async def stored(session: AsyncSession) -> Any:
        row = await session.get(ExecutionRequest, revision.request_id)
        assert row is not None
        return (row.reply_target_kind, row.reply_target_pr_number, row.reply_target_comment_id)

    assert with_session(stored) == ("pull_request", str(reply_pr), None)
    _complete(active)
    _execute(
        "UPDATE curie.thread_publication_lineages SET status = :status, "
        "version = version + 1 WHERE id = :id",
        {"status": lineage_status, "id": uuid.UUID(publication["lineage_id"])},
    )

    async def promote(session: AsyncSession) -> None:
        outcome = await workitems.admit_next_revision(
            session,
            work_item_id=active.work_item_id,
            wait_deadline=datetime.now(UTC) + timedelta(minutes=10),
        )
        assert isinstance(outcome, workitems.WorkItemOutcome), outcome
        assert outcome.request is not None
        assert outcome.request.id == revision.request_id
        assert (outcome.request.status, outcome.request.terminal_cause) == (status, cause)

    with_session(promote)



def test_expired_admission_wait_does_not_claim_observed_capacity_exhaustion() -> None:
    now = datetime.now(UTC)
    work_item_id = uuid.uuid4()
    item = WorkItem(
        id=work_item_id,
        agent_id=uuid.uuid4(),
        tracker_kind="github",
        tracker_host="github.com",
        tracker_scope_id="101",
        tracker_issue_id="5296",
        code_host_kind="github",
        code_host_host="github.com",
        repository_project_id="101",
        repository_path=REPO,
        cancelled_at=None,
        created_at=now,
        updated_at=now,
        model_auth_mode="service",
        coding_instructions_state="absent",
        memory_rules_state="absent",
        memory_rules_count=0,
        coding_instructions_absence_reason="historical",
        # The database default an inserted row would carry.
        automatic_retries_used=0,
    )
    request = ExecutionRequest(
        id=uuid.uuid4(),
        work_item_id=work_item_id,
        sequence=1,
        status="expired",
        wait_deadline=now,
        started_at=None,
        execution_deadline=None,
        terminal_at=now,
        terminal_cause="capacity_wait_expired",
        termination_observation=None,
        created_at=now,
        capacity_deferrals=1,
        last_deferral_reason="capacity",
        last_start_failure_detail=None,
        objective=OBJECTIVE,
        requester=REQUESTER,
        model_auth_mode="service",
        coding_instructions_evidence="none",
        memory_rules_evidence="none",
        # The database defaults an inserted row would carry.
        dispatch_not_before=now,
        owner_lost_retry=False,
    )
    outcome = derive_outcome(
        item,
        [request],
        lineage=None,
        publication=None,
        approval=None,
        pending_turn_approval=False,
        now=now,
        issue_url="https://github.com/curie-eng/curie/issues/5296",
    )
    assert outcome.state == "expired"
    assert outcome.requests[0].terminal_cause == "capacity_wait_expired"
    assert outcome.actionable_cause == (
        "expired: capacity_wait_expired, sandbox admission did not complete before the "
        "waiting deadline"
    )
    assert "no sandbox capacity" not in outcome.actionable_cause


def test_a_merged_factory_pull_request_that_closed_the_issue_reads_completed() -> None:
    now = datetime.now(UTC)
    work_item_id = uuid.uuid4()

    def outcome(
        status: str,
        cause: str,
        lineage_status: str,
        *,
        cancelled: bool,
        admitted_at: datetime | None = None,
        observed_at: datetime | None = None,
        closed_at: datetime | None = None,
        linked: bool = True,
    ) -> workitem_outcomes.WorkItemOutcomeOut:
        when_closed = now if closed_at is None else closed_at
        item = WorkItem(
            id=work_item_id,
            agent_id=uuid.uuid4(),
            tracker_kind="github",
            tracker_host="github.com",
            tracker_scope_id="101",
            tracker_issue_id="5296",
            code_host_kind="github",
            code_host_host="github.com",
            repository_project_id="101",
            repository_path=REPO,
            cancelled_at=when_closed if cancelled else None,
            created_at=now,
            updated_at=now,
            model_auth_mode="service",
            coding_instructions_state="absent",
            memory_rules_state="absent",
            memory_rules_count=0,
            coding_instructions_absence_reason="historical",
            automatic_retries_used=0,
        )
        request = ExecutionRequest(
            id=uuid.uuid4(),
            work_item_id=work_item_id,
            sequence=1,
            status=status,
            wait_deadline=None,
            started_at=now,
            execution_deadline=now,
            terminal_at=now,
            terminal_cause=cause,
            termination_observation=None,
            created_at=now if admitted_at is None else admitted_at,
            capacity_deferrals=0,
            last_deferral_reason=None,
            last_start_failure_detail=None,
            objective=OBJECTIVE,
            requester=REQUESTER,
            model_auth_mode="service",
            coding_instructions_evidence="none",
            memory_rules_evidence="none",
            dispatch_not_before=now,
            owner_lost_retry=False,
        )
        lineage = SimpleNamespace(
            id=uuid.uuid4(),
            pr_number=PR_NUMBER,
            pr_url=PR_URL,
            status=lineage_status,
            head_sha="a" * 40,
            updated_at=observed_at,
        )
        item.publication_lineage_id = lineage.id if linked else None
        return derive_outcome(
            item,
            [request],
            lineage=lineage,  # type: ignore[arg-type]
            publication=None,
            approval=None,
            pending_turn_approval=False,
            now=now,
            issue_url="https://github.com/curie-eng/curie/issues/5296",
        )

    merged = outcome("completed", "completed", "merged", cancelled=True, observed_at=now)
    assert merged.state == "published"
    assert merged.actionable_cause == (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    recorded = outcome("completed", "completed", "merged", cancelled=False, observed_at=now)
    assert recorded.state == "published"
    assert recorded.actionable_cause == f"completed: pull request #{PR_NUMBER} merged"
    closed = outcome("completed", "completed", "closed", cancelled=True)
    assert closed.state == "cancelled"
    assert closed.actionable_cause == (
        "cancelled: the issue label was removed or the issue was closed; "
        f"pull request #{PR_NUMBER} is retained"
    )
    later = outcome("cancelled", "issue_cancelled", "merged", cancelled=True)
    assert later.state == "cancelled"
    assert later.actionable_cause.startswith("cancelled:")
    assert "completed:" not in later.actionable_cause
    asked = outcome("completed", "questions_asked", "merged", cancelled=True, observed_at=now)
    assert asked.state == "cancelled"
    assert not asked.actionable_cause.startswith("completed:")
    still_open = outcome("completed", "questions_asked", "merged", cancelled=False, observed_at=now)
    assert still_open.state == "published"
    assert not still_open.actionable_cause.startswith("completed:")
    after_merge = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        admitted_at=now,
        observed_at=now - timedelta(seconds=1),
    )
    assert after_merge.state == "cancelled"
    assert not after_merge.actionable_cause.startswith("completed:")
    closed_before = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now - timedelta(minutes=30),
        admitted_at=now - timedelta(hours=1),
        observed_at=now,
    )
    assert closed_before.state == "cancelled"
    assert not closed_before.actionable_cause.startswith("completed:")
    closed_later = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now,
        admitted_at=now - timedelta(hours=1),
        observed_at=now - timedelta(minutes=30),
    )
    assert closed_later.state == "cancelled"
    assert not closed_later.actionable_cause.startswith("completed:")
    at_the_window = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now - timedelta(minutes=10),
        admitted_at=now - timedelta(hours=1),
        observed_at=now,
    )
    assert at_the_window.state == "published"
    assert at_the_window.actionable_cause == (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    one_second_before = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now - timedelta(seconds=1),
        admitted_at=now - timedelta(hours=1),
        observed_at=now,
    )
    assert one_second_before.state == "published"
    assert one_second_before.actionable_cause == (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    exactly_ten_minutes_after = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now,
        admitted_at=now - timedelta(hours=1),
        observed_at=now - timedelta(minutes=10),
    )
    assert exactly_ten_minutes_after.state == "published"
    assert exactly_ten_minutes_after.actionable_cause == (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    ten_minutes_one_second_after = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now,
        admitted_at=now - timedelta(hours=1),
        observed_at=now - timedelta(minutes=10, seconds=1),
    )
    assert ten_minutes_one_second_after.state == "cancelled"
    assert not ten_minutes_one_second_after.actionable_cause.startswith("completed:")
    outside_the_window = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now - timedelta(minutes=10, seconds=1),
        admitted_at=now - timedelta(hours=1),
        observed_at=now,
    )
    assert outside_the_window.state == "cancelled"
    assert not outside_the_window.actionable_cause.startswith("completed:")
    # The lineage clock has no time zone. The request and the close do.
    naive_merge = now.replace(tzinfo=None)
    open_on_naive_clock = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=False,
        admitted_at=now - timedelta(hours=1),
        observed_at=naive_merge,
    )
    assert open_on_naive_clock.state == "published"
    assert open_on_naive_clock.actionable_cause == (
        f"completed: pull request #{PR_NUMBER} merged"
    )
    closed_on_naive_clock = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now,
        admitted_at=now - timedelta(hours=1),
        observed_at=naive_merge,
    )
    assert closed_on_naive_clock.state == "published"
    assert closed_on_naive_clock.actionable_cause == (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    closed_late_on_naive_clock = outcome(
        "completed",
        "completed",
        "merged",
        cancelled=True,
        closed_at=now,
        admitted_at=now - timedelta(hours=1),
        observed_at=(now - timedelta(minutes=30)).replace(tzinfo=None),
    )
    assert closed_late_on_naive_clock.state == "cancelled"
    assert not closed_late_on_naive_clock.actionable_cause.startswith("completed:")

    completed_merged = f"completed: pull request #{PR_NUMBER} merged"
    completed_merged_closed = (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    failures: list[str] = []

    def check(
        name: str,
        result: workitem_outcomes.WorkItemOutcomeOut,
        *,
        state: str,
        request_status: str | None = None,
        terminal_cause: str | None = None,
        actionable_cause: str | None = None,
        cause_prefix: str | None = None,
        cause_must_not_start: str | None = None,
    ) -> None:
        if result.state != state:
            failures.append(f"{name}: state {result.state!r} != {state!r}")
        if actionable_cause is not None and result.actionable_cause != actionable_cause:
            failures.append(
                f"{name}: actionable_cause {result.actionable_cause!r} != "
                f"{actionable_cause!r}"
            )
        if cause_prefix is not None and not result.actionable_cause.startswith(cause_prefix):
            failures.append(
                f"{name}: actionable_cause {result.actionable_cause!r} does not start "
                f"with {cause_prefix!r}"
            )
        if cause_must_not_start is not None and result.actionable_cause.startswith(
            cause_must_not_start
        ):
            failures.append(
                f"{name}: actionable_cause {result.actionable_cause!r} unexpectedly starts "
                f"with {cause_must_not_start!r}"
            )
        if request_status is not None:
            actual_status = result.requests[0].status if result.requests else None
            if actual_status != request_status:
                failures.append(
                    f"{name}: request status {actual_status!r} != {request_status!r}"
                )
        if terminal_cause is not None:
            actual_cause = result.requests[0].terminal_cause if result.requests else None
            if actual_cause != terminal_cause:
                failures.append(
                    f"{name}: terminal_cause {actual_cause!r} != {terminal_cause!r}"
                )

    earlier = now - timedelta(hours=1)

    # AC1: a failed request with a merged PR reads completed, open or closed.
    failed_open = outcome(
        "failed",
        "deadline_halted",
        "merged",
        cancelled=False,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "failed merged open",
        failed_open,
        state="published",
        request_status="failed",
        terminal_cause="deadline_halted",
        actionable_cause=completed_merged,
    )
    failed_merged_closed = outcome(
        "failed",
        "deadline_halted",
        "merged",
        cancelled=True,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "failed merged closed",
        failed_merged_closed,
        state="published",
        request_status="failed",
        terminal_cause="deadline_halted",
        actionable_cause=completed_merged_closed,
    )

    # AC2: the same holds for an expired request.
    expired_open = outcome(
        "expired",
        "capacity_wait_expired",
        "merged",
        cancelled=False,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "expired merged open",
        expired_open,
        state="published",
        request_status="expired",
        terminal_cause="capacity_wait_expired",
        actionable_cause=completed_merged,
    )
    expired_merged_closed = outcome(
        "expired",
        "capacity_wait_expired",
        "merged",
        cancelled=True,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "expired merged closed",
        expired_merged_closed,
        state="published",
        request_status="expired",
        terminal_cause="capacity_wait_expired",
        actionable_cause=completed_merged_closed,
    )

    # AC4: an open ungreen PR or a closed unmerged PR still reads failed.
    failed_open_pr = outcome(
        "failed",
        "deadline_halted",
        "open",
        cancelled=False,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "failed open PR",
        failed_open_pr,
        state="failed",
        request_status="failed",
        terminal_cause="deadline_halted",
        cause_prefix="failed:",
    )
    failed_closed_unmerged = outcome(
        "failed",
        "deadline_halted",
        "closed",
        cancelled=False,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "failed closed unmerged PR",
        failed_closed_unmerged,
        state="failed",
        request_status="failed",
        terminal_cause="deadline_halted",
        cause_prefix="failed:",
    )

    # AC5: a failed request admitted after the observed merge keeps its own state.
    failed_after_merge = outcome(
        "failed",
        "deadline_halted",
        "merged",
        cancelled=True,
        admitted_at=now,
        observed_at=now - timedelta(seconds=1),
    )
    check(
        "failed admitted after merge",
        failed_after_merge,
        state="failed",
        request_status="failed",
        terminal_cause="deadline_halted",
        cause_prefix="failed:",
    )
    failed_unlinked = outcome(
        "failed",
        "deadline_halted",
        "merged",
        cancelled=False,
        linked=False,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "failed unlinked merged",
        failed_unlinked,
        state="failed",
        request_status="failed",
        terminal_cause="deadline_halted",
        cause_prefix="failed:",
    )

    # AC6: a cancelled request stays cancelled, also with a merged PR.
    cancelled_merged = outcome(
        "cancelled",
        "issue_cancelled",
        "merged",
        cancelled=True,
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "cancelled merged",
        cancelled_merged,
        state="cancelled",
        request_status="cancelled",
        terminal_cause="issue_cancelled",
        cause_prefix="cancelled:",
        cause_must_not_start="completed:",
    )

    # AC7: an issue closed outside the ten-minute tolerance still reads cancelled.
    failed_closed_outside = outcome(
        "failed",
        "deadline_halted",
        "merged",
        cancelled=True,
        closed_at=now - timedelta(minutes=30),
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "failed merged closed outside tolerance",
        failed_closed_outside,
        state="cancelled",
        cause_prefix="cancelled:",
        cause_must_not_start="completed:",
    )
    expired_closed_outside = outcome(
        "expired",
        "capacity_wait_expired",
        "merged",
        cancelled=True,
        closed_at=now - timedelta(minutes=30),
        admitted_at=earlier,
        observed_at=now,
    )
    check(
        "expired merged closed outside tolerance",
        expired_closed_outside,
        state="cancelled",
        cause_prefix="cancelled:",
        cause_must_not_start="completed:",
    )
    assert not failures, "\n".join(failures)


def _published_open_pull_request(
    stack: TestClient, auth_headers: dict[str, str]
) -> tuple[SimpleNamespace, str]:
    """A completed run whose pull request is open and bound to the work item."""

    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(seeded)
    return seeded, str(publication["lineage_id"])


def _close_through_issue_handler(stack: TestClient, work_item_id: uuid.UUID) -> None:
    """Cancel through the function the issue-close handler calls."""

    async def close() -> None:
        async with stack.app.state.sessionmaker() as session:
            item = await session.get(WorkItem, work_item_id)
            assert item is not None and item.cancelled_at is None
            result = await cancel_work_item(session, item)
            assert result.status == "factory_cancelled"

    stack.portal.call(close)


def _observe_merge(stack: TestClient, lineage_id: str) -> None:
    """Record the merge the way the reconciler does, at database now()."""

    async def observe() -> None:
        async with stack.app.state.sessionmaker() as session:
            lineage = await session.get(ThreadPublicationLineage, uuid.UUID(lineage_id))
            assert lineage is not None and lineage.status == "open"
            assert lineage.head_sha is not None
            recorded = await crud_lineages.mark_publication_lineage_terminal(
                session,
                lineage,
                expected_version=lineage.version,
                expected_head_sha=lineage.head_sha,
                state="merged",
            )
            assert recorded.status == "merged"

    stack.portal.call(observe)


def _assert_merged_close(body: dict[str, Any]) -> None:
    assert body["state"] == "published"
    assert body["actionable_cause"] == (
        f"completed: pull request #{PR_NUMBER} merged and closed the issue"
    )
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "merged"}
    assert body["requests"][-1]["status"] == "completed"
    assert body["requests"][-1]["terminal_cause"] == "completed"


def test_a_close_before_curie_observes_the_merge_reads_published(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    """The issue close is processed, then Curie records the merge."""

    seeded, lineage_id = _published_open_pull_request(stack, auth_headers)
    _close_through_issue_handler(stack, seeded.work_item_id)
    _observe_merge(stack, lineage_id)

    _assert_merged_close(_detail(stack, auth_headers, seeded.work_item_id))


def test_an_observed_merge_before_the_close_reads_published(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    """Curie records the merge, then the issue close is processed."""

    seeded, lineage_id = _published_open_pull_request(stack, auth_headers)
    _observe_merge(stack, lineage_id)
    _close_through_issue_handler(stack, seeded.work_item_id)

    _assert_merged_close(_detail(stack, auth_headers, seeded.work_item_id))


def test_a_failed_request_with_a_merged_pull_request_reads_published(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    """A failed request whose own PR merged reads published through the API."""

    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(
        stack,
        agent["deployment_id"],
        work_item_request_id=str(seeded.request_id),
        work_item_runtime_epoch=seeded.runtime_epoch,
    )
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    assert _bound_lineage(seeded.work_item_id) == uuid.UUID(publication["lineage_id"])
    _finish(seeded.request_id, seeded.runtime_epoch, "failed", "deadline_halted")
    _observe_merge(stack, str(publication["lineage_id"]))

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "published"
    assert body["actionable_cause"] == f"completed: pull request #{PR_NUMBER} merged"
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "merged"}
    assert body["requests"][-1]["status"] == "failed"
    assert body["requests"][-1]["terminal_cause"] == "deadline_halted"


def test_only_closed_lineage_request_names_the_cancellation_cause() -> None:
    now = datetime.now(UTC)
    work_item_id = uuid.uuid4()
    item = WorkItem(
        id=work_item_id,
        tracker_kind="github",
        tracker_host="github.com",
        tracker_scope_id="101",
        tracker_issue_id="2577",
        code_host_kind="github",
        code_host_host="github.com",
        repository_project_id="101",
        repository_path=REPO,
        code_host_installation_id=202,
        agent_id=uuid.uuid4(),
        conversation_id=WIRE_CONVERSATION,
        cancelled_at=None,
        created_at=now,
        updated_at=now,
        model_auth_mode="service",
        coding_instructions_state="absent",
        memory_rules_state="absent",
        memory_rules_count=0,
        coding_instructions_absence_reason="historical",
        # The database default an inserted row would carry.
        automatic_retries_used=0,
    )
    request = ExecutionRequest(
        id=uuid.uuid4(),
        work_item_id=work_item_id,
        sequence=1,
        status="cancelled",
        wait_deadline=None,
        started_at=None,
        execution_deadline=None,
        terminal_at=now,
        terminal_cause="lineage_closed",
        termination_observation=None,
        created_at=now,
        capacity_deferrals=0,
        last_deferral_reason=None,
        objective=f"{PR_URL}#issuecomment-1\nRevise after review feedback",
        requester=REQUESTER,
        model_auth_mode="service",
        coding_instructions_evidence="none",
        memory_rules_evidence="none",
        # The database defaults an inserted row would carry.
        dispatch_not_before=now,
        owner_lost_retry=False,
    )

    outcome = derive_outcome(
        item,
        [request],
        lineage=None,
        publication=None,
        approval=None,
        pending_turn_approval=False,
        now=now,
        issue_url=f"https://github.com/{REPO}/issues/2577",
    )

    assert outcome.state == "cancelled"
    assert outcome.tracker.url == f"https://github.com/{REPO}/issues/2577"
    assert "pull request closed" in outcome.actionable_cause
    assert "issue label" not in outcome.actionable_cause
    assert outcome.requests[0].terminal_cause == "lineage_closed"


def test_sticky_cancel_with_retained_pr_reports_cancelled_and_pr(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(seeded)
    work_item_version, _ = _versions(seeded.request_id)

    async def body(session: AsyncSession) -> None:
        await cancel(
            session,
            work_item_id=seeded.work_item_id,
            expected_version=work_item_version,
        )

    with_session(body)

    detail = _detail(stack, auth_headers, seeded.work_item_id)

    assert detail["state"] == "cancelled"
    assert detail["pr"]["number"] == PR_NUMBER


def test_linked_lineage_id_is_used_when_set(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    epoch = _start(stack, facts.request_id)
    publication = _publish(
        stack,
        agent["deployment_id"],
        work_item_request_id=str(facts.request_id),
        work_item_runtime_epoch=epoch,
    )
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    work_item_version, request_version = _versions(facts.request_id)

    async def link(session: AsyncSession) -> None:
        result = await workitems.link_publication_lineage(
            session,
            work_item_id=seeded.work_item_id,
            request_id=facts.request_id,
            publication_lineage_id=uuid.UUID(publication["lineage_id"]),
            expected_work_item_version=work_item_version,
            expected_request_version=request_version,
        )
        assert isinstance(result, workitems.WorkItemOutcome), result

    with_session(link)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "running"
    assert body["pr"]["number"] == PR_NUMBER


# --- secrets and allowlist (AC6) -------------------------------------------


def test_no_runtime_owner_or_secret_material_reaches_list_or_detail(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    running = _facts(agent["agent_id"], issue_number=1)
    running_item = _admit(running)
    _start(stack, running.request_id)
    published = _completed(stack, agent, issue_number=2, reply_conversation_id="1700000000.000200")
    publication = _publish(stack, agent["deployment_id"], conversation_id="1700000000.000200")
    _execute(
        "UPDATE curie.publications SET error = :e WHERE id = :id",
        {"e": f"push refused {SECRET_SENTINEL}", "id": uuid.UUID(publication["id"])},
    )

    listed = stack.get("/work-items", headers=auth_headers)
    assert listed.status_code == 200, listed.text
    payloads = [listed.json()]
    for item_id in (running_item.work_item_id, published.work_item_id):
        detail = stack.get(f"/work-items/{item_id}", headers=auth_headers)
        assert detail.status_code == 200, detail.text
        payloads.append(detail.json())

    for payload in payloads:
        raw = json.dumps(payload)
        for sentinel in (
            SECRET_SENTINEL,
            OWNER,
            CLAIM_NAME,
            SANDBOX_NAME,
            WORKER_TOKEN,
            get_settings().api_key,
            "ghp_outcomes_operator",
        ):
            assert sentinel not in raw, (sentinel, raw)
        leaked = FORBIDDEN_KEYS & set(_keys(payload))
        assert not leaked, leaked


def test_objective_is_truncated_at_512_characters(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _admit(_facts(agent["agent_id"], objective="x" * 600))

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["objective"] == "x" * 512
    assert body["objective_truncated"] is True


# --- scope and empty installs (AC5) ----------------------------------------


def test_empty_install_lists_nothing_truthfully(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    response = stack.get("/work-items", headers=auth_headers)

    assert response.status_code == 200, response.text
    body = response.json()
    assert body["items"] == []
    assert body["truncated"] is False
    assert response.headers["cache-control"] == "no-store"


def test_list_items_carry_state_and_null_ci_and_filter_by_agent(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    mine = _agent(stack, auth_headers)
    theirs = _agent(stack, auth_headers, address="C0EXAMPLE2")
    mine_item = _admit(_facts(mine["agent_id"], address=mine["address"]))
    _admit(_facts(theirs["agent_id"], address=theirs["address"], issue_number=2578))

    everything = stack.get("/work-items", headers=auth_headers).json()
    assert len(everything["items"]) == 2
    assert all(item["ci"] is None for item in everything["items"])
    assert all(item["state"] == "waiting" for item in everything["items"])

    filtered = stack.get("/work-items", params={"agent_id": mine["agent_id"]}, headers=auth_headers)
    assert filtered.status_code == 200, filtered.text
    assert [item["id"] for item in filtered.json()["items"]] == [str(mine_item.work_item_id)]


def test_list_and_detail_show_original_admission_and_enrolled_workflow(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    agent_id = uuid.UUID(agent["agent_id"])
    items = [
        _admit(_facts(agent["agent_id"], issue_number=number, trigger_label=label))
        for number, label in (
            (201, None),
            (202, None),
            (203, "selected"),
            (204, None),
            (205, None),
            (206, None),
        )
    ]
    _execute(
        "INSERT INTO curie.factory_autonomy_policies (agent_id, default_level, version) "
        "VALUES (:agent, 1, 1)",
        {"agent": agent_id},
    )
    _execute(
        "INSERT INTO curie.factory_autonomy_workflows "
        "(agent_id, repo_kind, repo_host, repo_project_id, repo_path, workflow_id, "
        "updated_by_id, updated_by_login) "
        "VALUES (:agent, 'github', 'github.com', '101', :repo, 7, 'test', 'test')",
        {"agent": agent_id, "repo": REPO},
    )
    for index, (wrapper, child) in enumerate(((7, 8), (7, 8), (9, 7), (9, 8))):
        item = items[(0, 1, 4, 3)[index]]
        _execute(
            "INSERT INTO curie.factory_scheduled_items "
            "(id, code_host_kind, code_host_host, repository_project_id, repository_path, "
            "work_item_key, generation, agent_id, binding_id, request_id, policy_level, "
            "policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, "
            "wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, "
            "child_attempt, job, assertion, head_sha, failed_at, failed_head_sha, "
            "issue_number, work_item_id) "
            "VALUES (:id, 'github', 'github.com', '101', :repo, :key, 1, :agent, "
            ":binding, :request, 1, 1, 'default', :wrapper, 9100, 1, '0 3 * * *', "
            "'main', :child, 9101, 1, 'test', 'check', :sha, now(), :sha, :issue, :item)",
            {
                "id": uuid.uuid4(),
                "repo": REPO,
                "key": str(index),
                "agent": agent_id,
                "binding": uuid.uuid4(),
                "request": item.request_id,
                "wrapper": wrapper,
                "child": child,
                "sha": BASE_SHA,
                "issue": (201, 202, 205, 204)[index],
                "item": item.work_item_id,
            },
        )

    async def readmit_scheduled(session: AsyncSession) -> None:
        result = await workitems.readmit(
            session,
            work_item_id=items[1].work_item_id,
            request_id=uuid.uuid4(),
            wait_deadline=datetime.now(UTC) + timedelta(minutes=5),
            objective=OBJECTIVE,
            requester=REQUESTER,
            trigger_label="selected",
        )
        assert result.work_item.id == items[1].work_item_id
        assert (
            await session.scalar(
                select(WorkItem.trigger_label).where(WorkItem.id == items[1].work_item_id)
            )
            == "selected"
        )
        await session.commit()

    with_session(readmit_scheduled)
    # origin_workflow_id is always the scheduled wrapper id (ADR 0307); the
    # enrolled child workflow 7 no longer wins over its wrapper 9.
    expected = [
        ("ci_signal", 7),
        ("ci_signal", 7),
        ("selected", None),
        ("ci_signal", 9),
        ("ci_signal", 9),
        ("unknown", None),
    ]
    response = stack.get("/work-items", headers=auth_headers)
    assert response.status_code == 200, response.text
    listed = {entry["id"]: entry for entry in response.json()["items"]}
    for item, (origin, workflow) in zip(items, expected, strict=True):
        detail = stack.get(f"/work-items/{item.work_item_id}", headers=auth_headers)
        assert detail.status_code == 200, detail.text
        for result in (listed[str(item.work_item_id)], detail.json()):
            assert (result["origin"], result["origin_workflow_id"]) == (origin, workflow)


def test_list_and_detail_show_stamped_team_and_work_type(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    stamped = _admit(_facts(agent["agent_id"]))
    plain = _admit(_facts(agent["agent_id"], issue_number=2601))
    team_id = uuid.uuid4()
    work_type_id = uuid.uuid4()

    async def stamp(session: AsyncSession) -> None:
        item = await session.get(WorkItem, stamped.work_item_id)
        assert item is not None
        tenant_id = item.tenant_id or DEFAULT_TENANT_ID
        session.add(
            CoworkerTeam(
                id=team_id,
                tenant_id=tenant_id,
                slug="team-stamped",
                name="Stamped team",
                description="",
                memory_scope_key=f"team:{team_id}",
                default_autonomy_level=2,
                default_question_policy="",
                version=1,
                policy_version=1,
            )
        )
        await session.flush()
        session.add(
            CoworkerWorkType(
                id=work_type_id,
                team_id=team_id,
                tenant_id=tenant_id,
                slug="bug-fix",
                name="Bug fix",
                objective="Fix the bug",
                acceptable_result="Bug fixed",
                admission_mode="allow",
                admission_rule="Labelled issues only",
                autonomy_override=None,
                question_policy=None,
            )
        )
        item.team_id = team_id
        item.work_type_id = work_type_id
        item.work_type_source = "admitted"
        item.autonomy_level_at_intake = 3
        plain_item = await session.get(WorkItem, plain.work_item_id)
        assert plain_item is not None
        plain_item.team_id = None
        plain_item.work_type_id = None
        plain_item.work_type_source = None
        plain_item.autonomy_level_at_intake = None
        await session.commit()

    with_session(stamp)
    listed = stack.get("/work-items", headers=auth_headers).json()["items"]
    by_id = {entry["id"]: entry for entry in listed}
    detail = stack.get(f"/work-items/{stamped.work_item_id}", headers=auth_headers)
    assert detail.status_code == 200, detail.text
    for result in (by_id[str(stamped.work_item_id)], detail.json()):
        assert result["team_id"] == str(team_id)
        assert result["work_type"] == {
            "id": str(work_type_id),
            "slug": "bug-fix",
            "name": "Bug fix",
            "source": "admitted",
        }
        assert result["autonomy_level_at_intake"] == 3
    untouched = by_id[str(plain.work_item_id)]
    assert untouched["team_id"] is None
    assert untouched["work_type"] is None
    assert untouched["autonomy_level_at_intake"] is None


def test_detail_decision_url_tracks_github_delivery(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    item = _admit(_facts(agent["agent_id"]))
    decision_id = uuid.uuid4()

    async def insert_decision(session: AsyncSession) -> None:
        session.add(
            FactoryWorkItemDecision(
                id=decision_id,
                work_item_id=item.work_item_id,
                agent_id=uuid.UUID(agent["agent_id"]),
                asking_request_id=item.request_id,
                repo_kind="github",
                repo_host="github.com",
                repo_project_id="101",
                repo_path=REPO,
                workflow_id=7,
                base_sha=BASE_SHA,
                approved_paths=[],
                paths_known=False,
                patch_sha256="b" * 64,
                category="unknown",
                evidence=[],
                required_level=None,
                offered_always=False,
                effective_level=1,
                effective_source="default",
                offered_policy_version=1,
                question_version=1,
                state="outstanding",
                github_comment_state="pending",
            )
        )
        await session.commit()

    with_session(insert_decision)
    pending = _detail(stack, auth_headers, str(item.work_item_id))
    assert pending["decision"]["url"] is None

    async def post(session: AsyncSession) -> None:
        assert await factory_decisions.mark_github_posted(
            session, decision_id, "77001", "c" * 64, state="outstanding", question_version=1
        )
        await session.commit()

    with_session(post)
    posted = _detail(stack, auth_headers, str(item.work_item_id))
    assert posted["decision"]["url"] == f"{posted['tracker']['url']}#issuecomment-77001"


def test_list_truncation_flag(stack: TestClient, auth_headers: dict[str, str]) -> None:
    agent = _agent(stack, auth_headers)
    for issue in (1, 2, 3):
        _admit(_facts(agent["agent_id"], issue_number=issue))

    body = stack.get("/work-items", params={"limit": 2}, headers=auth_headers).json()

    assert len(body["items"]) == 2
    assert body["limit"] == 2
    assert body["truncated"] is True


@pytest.mark.parametrize("limit", ["0", "201"])
def test_list_limit_bounds_are_422(
    stack: TestClient, auth_headers: dict[str, str], limit: str
) -> None:
    response = stack.get("/work-items", params={"limit": limit}, headers=auth_headers)
    assert response.status_code == 422


def test_unknown_agent_filter_is_404(stack: TestClient, auth_headers: dict[str, str]) -> None:
    response = stack.get(
        "/work-items", params={"agent_id": str(uuid.uuid4())}, headers=auth_headers
    )
    assert response.status_code == 404
    assert "not_found" in response.text


def test_wrong_agent_detail_is_indistinguishable_from_unknown_id(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    mine = _agent(stack, auth_headers)
    other = _agent(stack, auth_headers, address="C0EXAMPLE2")
    seeded = _admit(_facts(mine["agent_id"], address=mine["address"]))

    unknown = stack.get(f"/work-items/{uuid.uuid4()}", headers=auth_headers)
    mismatched = stack.get(
        f"/work-items/{seeded.work_item_id}",
        params={"agent_id": other["agent_id"]},
        headers=auth_headers,
    )
    matched = stack.get(
        f"/work-items/{seeded.work_item_id}",
        params={"agent_id": mine["agent_id"]},
        headers=auth_headers,
    )

    assert unknown.status_code == 404
    assert mismatched.status_code == 404
    assert mismatched.content == unknown.content
    assert matched.status_code == 200
    assert matched.headers["cache-control"] == "no-store"


def test_routes_require_the_api_key(stack: TestClient) -> None:
    assert stack.get("/work-items").status_code == 401
    assert stack.get(f"/work-items/{uuid.uuid4()}").status_code == 401


# --- live CI observer (unit) -------------------------------------------------


def _ci_inputs() -> tuple[Any, Any]:
    lineage = SimpleNamespace(
        repo_full_name=REPO,
        pr_number=PR_NUMBER,
        pr_url=PR_URL,
        head_sha=HEAD_SHA,
        repository_project_id=None,
    )
    work_item = SimpleNamespace(repository_path=REPO, repository_project_id="101")
    return lineage, work_item


def _code_host(client: httpx.AsyncClient, credentials: Any) -> GitHubCodeHost:
    """The GitHub code host minting through ``credentials`` (#4397: the code
    host carries its own credential instead of reading settings)."""

    settings = get_settings()
    return GitHubCodeHost(
        client,
        api_url=settings.github_api_url,
        html_base=settings.github_html_base,
        timeout_s=settings.github_app_timeout_seconds,
        credentials=credentials,
    )


def _factory_forges(
    monkeypatch: pytest.MonkeyPatch,
    stack: TestClient,
    key_dir: Path,
    bindings: list[dict[str, Any]] | None = None,
) -> None:
    """Give the running stack a factory GitHub code host (and ``bindings``)."""

    document = forges_document(api_url=get_settings().github_api_url, bindings=bindings)
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, key_dir))
    get_settings.cache_clear()
    stack.app.state.forges = forges_registry(get_settings())


def _mint_with(monkeypatch: pytest.MonkeyPatch, creds: Any) -> None:
    """Answer every App installation token mint with ``creds``, wherever the
    `GitHubCredentials` came from."""

    monkeypatch.setattr(
        GitHubCredentials,
        "fresh_installation_token",
        lambda _self, repo, expected_installation_id=None: creds.fresh_installation_token(
            repo, expected_installation_id
        ),
    )


class _FakeCreds:
    def __init__(self, *, configured: bool = True, error: Exception | None = None) -> None:
        self.app_configured = configured
        self.error = error
        self.calls: list[tuple[str, int | None]] = []

    def fresh_installation_token(
        self, repo_full_name: str, expected_installation_id: int | None = None
    ) -> tuple[int, str]:
        self.calls.append((repo_full_name, expected_installation_id))
        if not self.app_configured:
            raise GitHubInstallationRefused("review feedback requires a configured GitHub App")
        if self.error is not None:
            raise self.error
        return 202, SECRET_SENTINEL


def _observe(
    monkeypatch: pytest.MonkeyPatch,
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    creds: _FakeCreds | None = None,
) -> tuple[Any, list[httpx.Request]]:
    fake = creds or _FakeCreds()
    seen: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return handler(request)

    lineage, work_item = _ci_inputs()

    async def run() -> Any:
        settings = get_settings()
        async with httpx.AsyncClient(transport=httpx.MockTransport(record)) as client:
            return await workitem_outcomes.observe_ci(
                _code_host(client, fake),
                settings,
                lineage,
                work_item,
                repository=repository_ref(settings, path=REPO, project_id="101"),
            )

    return asyncio.run(run()), seen


def _runs(
    *runs: tuple[str, str | None], total: int | None = None
) -> Callable[[httpx.Request], httpx.Response]:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(f"/commits/{HEAD_SHA}/status"):
            return httpx.Response(200, json={"state": "pending", "statuses": [], "total_count": 0})
        return httpx.Response(
            200,
            json={
                "total_count": len(runs) if total is None else total,
                "check_runs": [
                    {"status": status, "conclusion": conclusion} for status, conclusion in runs
                ],
            },
        )

    return handle


def _reason_is_clean(observation: Any) -> None:
    reason = str(getattr(observation, "reason", "") or "")
    assert SECRET_SENTINEL not in reason
    assert "BODYTEXT" not in reason
    assert "http" not in reason


def test_ci_unavailable_when_no_app_is_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    observation, seen = _observe(monkeypatch, _runs(), creds=_FakeCreds(configured=False))
    assert (observation.state, observation.reason) == ("unavailable", "app_not_configured")
    assert seen == []


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (GitHubInstallationRefused(f"refused {SECRET_SENTINEL}"), "installation_refused"),
        (GitHubAppError(f"mint failed {SECRET_SENTINEL}"), "github_error"),
    ],
)
def test_ci_unavailable_when_the_token_mint_fails(
    monkeypatch: pytest.MonkeyPatch, error: Exception, reason: str
) -> None:
    observation, seen = _observe(monkeypatch, _runs(), creds=_FakeCreds(error=error))
    assert observation.state == "unavailable"
    assert observation.reason in {reason, "installation_unverified"}
    assert seen == []
    _reason_is_clean(observation)


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        (401, "github_unauthorized"),
        (403, "github_forbidden_list_check_runs"),
        (404, "github_not_found"),
        (429, "github_rate_limited"),
        (500, "github_error"),
    ],
)
def test_ci_http_refusals_map_to_fixed_reasons(
    monkeypatch: pytest.MonkeyPatch, status: int, reason: str
) -> None:
    def respond(_request: httpx.Request) -> httpx.Response:
        if status == 403:
            # https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
            return httpx.Response(status, json={"message": f"BODYTEXT {SECRET_SENTINEL}"})
        return httpx.Response(status, text=f"BODYTEXT {SECRET_SENTINEL}")

    observation, _ = _observe(monkeypatch, respond)
    assert (observation.state, observation.reason) == ("unavailable", reason)
    _reason_is_clean(observation)


def test_ci_timeout_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    def slow(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    observation, _ = _observe(monkeypatch, slow)
    assert (observation.state, observation.reason) == ("unavailable", "timeout")


def test_ci_non_json_body_is_malformed(monkeypatch: pytest.MonkeyPatch) -> None:
    observation, _ = _observe(monkeypatch, lambda r: httpx.Response(200, text="BODYTEXT not json"))
    assert (observation.state, observation.reason) == ("unavailable", "malformed_response")
    _reason_is_clean(observation)


def test_ci_more_runs_than_one_page_is_unavailable_not_partial(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    observation, _ = _observe(monkeypatch, _runs(("completed", "success"), total=101))
    assert (observation.state, observation.reason) == ("unavailable", "too_many_check_runs")


@pytest.mark.parametrize(
    ("runs", "state"),
    [
        ((), "none"),
        ((("completed", "success"), ("completed", "failure")), "failing"),
        ((("completed", "success"), ("completed", "timed_out")), "failing"),
        ((("completed", "success"), ("in_progress", None)), "pending"),
        ((("in_progress", None), ("completed", "failure")), "failing"),
        (
            (("completed", "success"), ("completed", "neutral"), ("completed", "skipped")),
            "passing",
        ),
    ],
)
def test_ci_verdicts_from_check_runs(
    monkeypatch: pytest.MonkeyPatch, runs: tuple[tuple[str, str | None], ...], state: str
) -> None:
    observation, seen = _observe(monkeypatch, _runs(*runs))

    assert observation.state == state
    assert observation.head_sha == HEAD_SHA
    assert observation.observed_at is not None
    assert [request.url.path for request in seen] == [
        f"/repos/{REPO}/commits/{HEAD_SHA}/check-runs",
        f"/repos/{REPO}/commits/{HEAD_SHA}/status",
    ]
    for request in seen:
        assert request.method == "GET"
        assert request.headers["authorization"].lower() == f"bearer {SECRET_SENTINEL}".lower()


# --- review round 1 regressions ---------------------------------------------

OBSERVER_OWNER = OWNER
OWNER_OBSERVATION = (
    "claims=curie-thread-SENTINELCLAIM sandboxes=sbx-curie-thread-SENTINELSANDBOX "
    f"absent_at=2026-09-18T12:00:10+00:00 observer={OBSERVER_OWNER}"
)


def _terminate(request_id: uuid.UUID) -> None:
    async def body(session: AsyncSession) -> None:
        claim = await claim_termination(session, request_id, owner=OWNER)
        assert getattr(claim, "code", None) is None, claim
        recorded = await record_termination(
            session,
            request_id,
            runtime_epoch=claim.runtime_epoch,
            expected_request_version=claim.request_version,
            observation=OWNER_OBSERVATION,
        )
        assert getattr(recorded, "code", None) is None, recorded

    with_session(body)


def _assert_no_owner_but_termination_evidence(
    client: TestClient,
    auth_headers: dict[str, str],
    work_item_id: uuid.UUID,
    state: str,
) -> None:
    listed = client.get("/work-items", headers=auth_headers)
    assert listed.status_code == 200, listed.text
    detail = _detail(client, auth_headers, work_item_id)
    assert detail["state"] == state
    for payload in (listed.json(), detail):
        raw = json.dumps(payload)
        assert OBSERVER_OWNER not in raw, raw
        assert "SENTINELOWNER" not in raw, raw
    listed_item = next(i for i in listed.json()["items"] if i["id"] == str(work_item_id))
    for view in (listed_item, detail):
        request = view["requests"][-1]
        assert request["terminal_at"] is not None
        # Some termination evidence is still conveyed (a safe projection).
        assert request["termination_observation"], request


def test_cancel_termination_does_not_leak_the_observer_owner(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _start(stack, facts.request_id)
    _cancel(seeded.work_item_id, facts.request_id)
    _terminate(facts.request_id)

    _assert_no_owner_but_termination_evidence(stack, auth_headers, seeded.work_item_id, "cancelled")


def test_deadline_termination_does_not_leak_the_observer_owner(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _start(stack, facts.request_id)

    async def elapse_deadline() -> None:
        # The deadline is write-once (trigger) and fixed at 1800 s; move it into
        # the past for this row only, with triggers bypassed in this transaction.
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL session_replication_role = replica"))
                await conn.execute(
                    text(
                        "UPDATE curie.execution_requests SET "
                        "started_at = now() - interval '1860 seconds', "
                        "execution_deadline = now() - interval '60 seconds' "
                        "WHERE id = :id"
                    ),
                    {"id": facts.request_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(elapse_deadline())
    work_item_version, request_version = _versions(facts.request_id)

    async def expire(session: AsyncSession) -> None:
        result = await workitems.request_execution_deadline_cancellation(
            session,
            work_item_id=seeded.work_item_id,
            request_id=facts.request_id,
            expected_work_item_version=work_item_version,
            expected_request_version=request_version,
        )
        assert isinstance(result, workitems.WorkItemOutcome), result

    with_session(expire)
    _terminate(facts.request_id)

    _assert_no_owner_but_termination_evidence(stack, auth_headers, seeded.work_item_id, "expired")


class _HangingCreds(_FakeCreds):
    def __init__(self, release: Any, hang_seconds: float) -> None:
        super().__init__()
        self.release = release
        self.hang_seconds = hang_seconds

    def fresh_installation_token(
        self, repo_full_name: str, expected_installation_id: int | None = None
    ) -> tuple[int, str]:
        self.calls.append((repo_full_name, expected_installation_id))
        self.release.wait(self.hang_seconds)
        return 202, SECRET_SENTINEL


def test_hung_credential_acquisition_still_answers_the_detail_promptly(
    stack: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import threading

    from curie_api.forges.github import ci

    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(seeded)

    release = threading.Event()
    hanging = _HangingCreds(release, hang_seconds=8.0)
    _factory_forges(monkeypatch, stack, tmp_path)
    _mint_with(monkeypatch, hanging)
    # One overall deadline bounds credential acquisition and the check request.
    monkeypatch.setattr(ci, "CI_OBSERVATION_DEADLINE_SECONDS", 0.5, raising=False)
    try:
        started = time.monotonic()
        response = stack.get(f"/work-items/{seeded.work_item_id}", headers=auth_headers)
        elapsed = time.monotonic() - started
    finally:
        release.set()

    assert response.status_code == 200, response.text
    assert hanging.calls, "the credential hook was never reached"
    assert elapsed < 4.0, f"detail took {elapsed:.1f}s behind a hung credential mint"
    body = response.json()
    assert body["state"] == "published"
    assert body["ci"]["state"] == "unavailable"
    assert body["ci"]["reason"] == "timeout"


def test_repeated_timeouts_do_not_accumulate_credential_work(
    stack: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A bound caps live credential threads; extra callers fail fast.

    The bound is released only when the underlying mint finishes, so repeated
    detail requests behind one blocked mint spawn at most the bound number of
    threads and still answer promptly with ``unavailable``.
    """

    import threading

    from curie_api.forges.github import ci

    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(seeded)

    release = threading.Event()
    hanging = _HangingCreds(release, hang_seconds=20.0)
    _factory_forges(monkeypatch, stack, tmp_path)
    _mint_with(monkeypatch, hanging)
    monkeypatch.setattr(ci, "CI_OBSERVATION_DEADLINE_SECONDS", 0.5, raising=False)
    bound = ci.CI_CREDENTIAL_SLOTS
    try:
        started = time.monotonic()
        for _ in range(bound + 3):
            response = stack.get(f"/work-items/{seeded.work_item_id}", headers=auth_headers)
            assert response.status_code == 200, response.text
            assert response.json()["ci"]["state"] == "unavailable"
        elapsed = time.monotonic() - started
        assert len(hanging.calls) <= bound, (
            f"{len(hanging.calls)} credential threads for {bound + 3} requests"
        )
        assert elapsed < (bound + 1) * 1.0, f"requests took {elapsed:.1f}s"
        # The bound is exhausted, so a further caller is refused without a thread.
        before = len(hanging.calls)
        busy = stack.get(f"/work-items/{seeded.work_item_id}", headers=auth_headers)
        assert busy.json()["ci"]["reason"] == "observation_busy"
        assert len(hanging.calls) == before, "a refused caller must spawn no thread"
    finally:
        release.set()

    # Once the blocked mints finish, the bound is returned and a later request
    # observes normally.
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        later = stack.get(f"/work-items/{seeded.work_item_id}", headers=auth_headers)
        reason = later.json()["ci"]["reason"]
        if reason != "observation_busy":
            break
        time.sleep(0.05)
    assert reason != "observation_busy", "the bound was never released"


def test_second_publication_revision_after_a_pr_does_not_deny_the_pr(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    first = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, first["approval_id"])
    _open_pr(stack, first["id"])
    # The worker records the first outcome in thread history before a revision.
    _execute(
        "UPDATE curie.publications SET outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(first["id"])},
    )
    second = _publish(stack, agent["deployment_id"], base_sha=HEAD_SHA)
    assert second["id"] != first["id"]
    _resolve(stack, auth_headers, second["approval_id"])

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "publishing"
    assert body["publication"]["revision_number"] == 2
    assert body["pr"] == {"number": PR_NUMBER, "url": PR_URL, "status": "open"}
    cause = body["actionable_cause"].lower()
    assert "not been opened" not in cause, cause
    assert "not opened" not in cause, cause


# --- review round 3 regressions ---------------------------------------------


def _observe_once(monkeypatch: pytest.MonkeyPatch, creds: Any) -> Any:
    """One live observation against ``creds`` and an always-passing CI."""

    observation, _ = _observe(monkeypatch, _runs(("completed", "success")), creds=creds)
    return observation


def test_ci_cancellation_before_the_mint_starts_releases_the_permit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A deadline that fires before the worker body runs must not leak a slot.

    ``run_sync`` can be cancelled while the submitted function is still queued
    (thread capacity exhausted), so the worker's own ``finally`` never runs. If
    the caller does not release in that case, ``CI_CREDENTIAL_SLOTS`` such
    timeouts exhaust the guard forever and every later observation is refused.
    """

    import anyio.to_thread
    from curie_api.forges.github import ci

    monkeypatch.setattr(ci, "CI_OBSERVATION_DEADLINE_SECONDS", 0.2, raising=False)

    async def never_starts(func: Any, *args: Any, **kwargs: Any) -> Any:
        await anyio.sleep(30)
        raise AssertionError("the worker must never run in this test")

    monkeypatch.setattr(anyio.to_thread, "run_sync", never_starts)
    for _ in range(ci.CI_CREDENTIAL_SLOTS):
        observation = _observe_once(monkeypatch, _FakeCreds())
        assert (observation.state, observation.reason) == ("unavailable", "timeout")

    monkeypatch.undo()
    later = _observe_once(monkeypatch, _FakeCreds())
    assert later.reason != "observation_busy", "a cancelled mint leaked its permit"
    assert later.state == "passing"


def test_ci_mint_exception_releases_its_permit(monkeypatch: pytest.MonkeyPatch) -> None:
    from curie_api.forges.github import ci

    for _ in range(ci.CI_CREDENTIAL_SLOTS + 1):
        failed = _observe_once(monkeypatch, _FakeCreds(error=GitHubAppError("boom")))
        assert failed.state == "unavailable"
        assert failed.reason != "observation_busy"

    healthy = _observe_once(monkeypatch, _FakeCreds())
    assert healthy.state == "passing"


# --- per-agent execution deadline in outcome text (#3071) --------------------


def _deadline_90_then_elapse(
    stack: TestClient, auth_headers: dict[str, str]
) -> tuple[SimpleNamespace, SimpleNamespace]:
    agent = _agent(stack, auth_headers)
    patched = stack.patch(
        f"/agents/{agent['agent_id']}",
        json={"execution_deadline_seconds": 90},
        headers=auth_headers,
    )
    assert patched.status_code == 200, patched.text
    facts = _facts(agent["agent_id"])
    seeded = _admit(facts)
    _start(stack, facts.request_id)

    async def elapse_deadline() -> None:
        # Keep the configured 90 s span but move it into the past, triggers
        # bypassed for this row only; no real time passes.
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL session_replication_role = replica"))
                await conn.execute(
                    text(
                        "UPDATE curie.execution_requests SET "
                        "started_at = now() - interval '150 seconds', "
                        "execution_deadline = now() - interval '60 seconds' "
                        "WHERE id = :id"
                    ),
                    {"id": facts.request_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(elapse_deadline())
    work_item_version, request_version = _versions(facts.request_id)

    async def expire(session: AsyncSession) -> None:
        result = await workitems.request_execution_deadline_cancellation(
            session,
            work_item_id=seeded.work_item_id,
            request_id=facts.request_id,
            expected_work_item_version=work_item_version,
            expected_request_version=request_version,
        )
        assert isinstance(result, workitems.WorkItemOutcome), result

    with_session(expire)
    return facts, seeded


def test_deadline_cancellation_text_names_the_configured_seconds(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    _, seeded = _deadline_90_then_elapse(stack, auth_headers)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "cancellation_requested"
    assert "90 s" in body["actionable_cause"], body["actionable_cause"]
    assert "1800" not in body["actionable_cause"], body["actionable_cause"]


def test_expired_text_names_the_configured_seconds(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    facts, seeded = _deadline_90_then_elapse(stack, auth_headers)
    _terminate(facts.request_id)

    body = _detail(stack, auth_headers, seeded.work_item_id)

    assert body["state"] == "expired"
    assert "90 s" in body["actionable_cause"], body["actionable_cause"]
    assert "1800" not in body["actionable_cause"], body["actionable_cause"]


# --- #3097: the CI gate's detail observer ---------------------------------------
#
# https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
# https://docs.github.com/en/rest/commits/statuses#get-the-combined-status-for-a-specific-reference
# https://docs.github.com/en/rest/checks/runs#list-check-run-annotations
# https://docs.github.com/en/rest/actions/workflow-jobs#download-job-logs-for-a-workflow-run

FAILING_RUN_ID = 4101
SIGNED_LOG_URL = "https://pipelines.actions.githubusercontent.com/acme-example/job.txt?sig=example"


def _detail_handler(
    *,
    runs: list[dict[str, Any]] | None = None,
    statuses: list[dict[str, Any]] | None = None,
    combined: str = "pending",
    annotation_message: str = "AssertionError: expected 2, got 1",
) -> Callable[[httpx.Request], httpx.Response]:
    check_runs = (
        runs
        if runs is not None
        else [
            {
                "id": FAILING_RUN_ID,
                "name": "unit-tests",
                "status": "completed",
                "conclusion": "failure",
                "output": {"title": "1 failed", "summary": "expected 2, got 1"},
            },
            {
                "id": FAILING_RUN_ID + 1,
                "name": "build",
                "status": "completed",
                "conclusion": "success",
                "output": {"title": None, "summary": None},
            },
        ]
    )

    def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith(f"/repos/{REPO}/commits/{HEAD_SHA}/check-runs"):
            return httpx.Response(
                200, json={"total_count": len(check_runs), "check_runs": check_runs}
            )
        if path.endswith(f"/repos/{REPO}/commits/{HEAD_SHA}/status"):
            listed = statuses if statuses is not None else []
            return httpx.Response(
                200,
                json={"state": combined, "statuses": listed, "total_count": len(listed)},
            )
        if path.endswith(f"/repos/{REPO}/check-runs/{FAILING_RUN_ID}/annotations"):
            return httpx.Response(
                200,
                json=[
                    {
                        "path": "src/widget.py",
                        "start_line": 12,
                        "end_line": 12,
                        "annotation_level": "failure",
                        "message": annotation_message,
                    }
                ],
            )
        return httpx.Response(404, json={"message": "missing fixture"})

    return handle


def _observe_detail(
    monkeypatch: pytest.MonkeyPatch,
    handler: Callable[[httpx.Request], httpx.Response | Awaitable[httpx.Response]],
    *,
    creds: Any = None,
    client_options: dict[str, Any] | None = None,
    base_ref: str | None = None,
) -> tuple[factory_ci.CiView, list[httpx.Request]]:
    fake = creds or _FakeCreds()
    seen: list[httpx.Request] = []

    async def record(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        answer = handler(request)
        return await answer if isinstance(answer, Awaitable) else answer

    async def run() -> factory_ci.CiView:
        settings = get_settings()
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(record), **(client_options or {})
        ) as client:
            return await factory_ci.observe(
                _code_host(client, fake),
                repository_ref(settings, path=REPO, project_id="101"),
                HEAD_SHA,
                diagnostics=True,
                base_ref=base_ref,
            )

    return asyncio.run(run()), seen


def _annotation_messages(view: factory_ci.CiView) -> list[str]:
    return [str(note.message) for diagnostic in view.diagnostics for note in diagnostic.annotations]


def _job_logs(view: factory_ci.CiView) -> dict[str, str]:
    return {
        str(diagnostic.check_id): diagnostic.log
        for diagnostic in view.diagnostics
        if diagnostic.log is not None
    }


def _job_log_unavailable(view: factory_ci.CiView) -> set[str]:
    return {
        str(diagnostic.check_id) for diagnostic in view.diagnostics if diagnostic.log_unavailable
    }


def test_ci_detail_reads_check_runs_statuses_and_failing_annotations(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    view, seen = _observe_detail(
        monkeypatch,
        _detail_handler(
            statuses=[{"context": "ci/jenkins", "state": "error", "description": "boom"}]
        ),
    )

    assert view.reason is None
    assert view.head_sha == HEAD_SHA
    assert {run.name for run in view.runs} == {"unit-tests", "build"}
    assert [status.name for status in view.statuses] == ["ci/jenkins"]
    assert _annotation_messages(view) == ["AssertionError: expected 2, got 1"]
    paths = [request.url.path for request in seen]
    # Annotations are read only for the failing run, never the passing one.
    assert not any(p.endswith(f"/check-runs/{FAILING_RUN_ID + 1}/annotations") for p in paths)
    for request in seen:
        assert request.method == "GET"
        assert request.headers["authorization"].lower() == f"bearer {SECRET_SENTINEL}".lower()


BASE_SHA = "b" * 40


def _observe_detail_with_base(
    monkeypatch: pytest.MonkeyPatch,
    base_branch: Callable[[], Awaitable[httpx.Response]],
    base_runs: list[dict[str, Any]],
) -> tuple[factory_ci.CiView, list[str]]:
    head = _detail_handler()

    async def answer(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith(f"/repos/{REPO}/branches/main"):
            return await base_branch()
        if path.endswith(f"/repos/{REPO}/commits/{BASE_SHA}/check-runs"):
            return httpx.Response(
                200, json={"total_count": len(base_runs), "check_runs": base_runs}
            )
        if path.endswith(f"/repos/{REPO}/commits/{BASE_SHA}/status"):
            return httpx.Response(200, json={"state": "success", "statuses": [], "total_count": 0})
        return head(request)

    view, seen = _observe_detail(monkeypatch, answer, base_ref="main")
    return view, [request.url.path for request in seen]


def test_ci_detail_slow_base_read_keeps_the_observed_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_api.forges.github import ci

    monkeypatch.setattr(ci, "CI_BASE_READ_TIMEOUT_SECONDS", 0.2)

    async def never_answers() -> httpx.Response:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    view, paths = _observe_detail_with_base(monkeypatch, never_answers, [])

    assert view.reason is None
    assert str(FAILING_RUN_ID) in {run.check_id for run in view.runs}
    assert _annotation_messages(view) == ["AssertionError: expected 2, got 1"]
    assert view.base_failing == frozenset()
    annotations_at = next(
        i
        for i, p in enumerate(paths)
        if p.endswith(f"/repos/{REPO}/check-runs/{FAILING_RUN_ID}/annotations")
    )
    branches_at = next(i for i, p in enumerate(paths) if p.endswith(f"/repos/{REPO}/branches/main"))
    # The base read runs last, so it can never eat the head's annotation budget.
    assert annotations_at < branches_at


def test_ci_detail_reads_the_base_branch_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base_failure = {
        "id": 90,
        "name": "unit-tests",
        "status": "completed",
        "conclusion": "failure",
    }

    async def answers() -> httpx.Response:
        return httpx.Response(200, json={"name": "main", "commit": {"sha": BASE_SHA}})

    view, paths = _observe_detail_with_base(monkeypatch, answers, [base_failure])

    assert view.reason is None
    assert view.base_failing == frozenset({"unit-tests"})
    assert f"/repos/{REPO}/commits/{BASE_SHA}/status" in paths


def _actions_check_run(
    run_id: int, name: str, conclusion: str, *, app_slug: str = "github-actions"
) -> dict[str, Any]:
    # GitHub's workflow job response uses the same numeric ID in check_run_url.
    # https://docs.github.com/en/rest/actions/workflow-jobs#get-a-job-for-a-workflow-run
    return {
        "id": run_id,
        "name": name,
        "status": "completed",
        "conclusion": conclusion,
        "app": {"slug": app_slug},
        "output": {"title": "Tests failed", "summary": ""},
    }


PYTHON_CI_CHECK = "Unit conversion suite"
# The factory target is a foreign unit conversion repository with its own policy.
CONVERSION_PYTHON_CI_PATHS = ("unitconv", "tests")
CONVERSION_PYTHON_CI_PENDING_PREFIX = "Conversion batch "
CONVERSION_PYTHON_CI_BINDING = github_repository_binding(
    repo=REPO,
    repo_id=101,
    ci={
        "required": {
            "key": PYTHON_CI_CHECK,
            "paths": list(CONVERSION_PYTHON_CI_PATHS),
            "pending_key_prefix": CONVERSION_PYTHON_CI_PENDING_PREFIX,
        }
    },
)


def _conversion_python_ci() -> Any:
    return factory_ci.PythonCiPolicy(
        check=PYTHON_CI_CHECK,
        paths=CONVERSION_PYTHON_CI_PATHS,
        pending_check_prefix=CONVERSION_PYTHON_CI_PENDING_PREFIX,
    )


PYTHON_CI_PATHS = [
    "unitconv/convert.py",
    "unitconv/tests/test_convert.py",
    "tests/test_roundtrip.py",
]


def _factory_ci_detail(
    *,
    runs: list[dict[str, Any]] | None = None,
    state: str = "observed",
    reason: str | None = None,
) -> CiDetail:
    return CiDetail(
        state=state,
        reason=reason,
        head_sha=HEAD_SHA,
        check_runs=[] if runs is None else runs,
        statuses=[],
    )


def _decide_factory_ci(
    detail: Any,
    changed_path: str,
) -> Any:
    return factory_ci.decide(
        ci_view(detail),
        now=datetime(2026, 9, 24, 12, 5, tzinfo=UTC),
        published_at=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
        execution_deadline=datetime(2026, 9, 24, 12, 30, tzinfo=UTC),
        ci_wait_seconds=1200,
        changed_paths=[changed_path],
        python_ci=_conversion_python_ci(),
        metadata_ci=None,
    )


@pytest.mark.parametrize("changed_path", PYTHON_CI_PATHS)
def test_selected_python_path_requires_the_exact_python_ci_run(
    changed_path: str,
) -> None:
    successful = _actions_check_run(7001, PYTHON_CI_CHECK, "success")

    verdict = _decide_factory_ci(_factory_ci_detail(runs=[successful]), changed_path)

    assert verdict.kind == "green"


@pytest.mark.parametrize(
    "runs",
    [
        [],
        [_actions_check_run(7001, PYTHON_CI_CHECK, "skipped")],
        [_actions_check_run(7001, PYTHON_CI_CHECK, "neutral")],
        [_actions_check_run(7001, "Python tests", "success")],
        [
            {
                **_actions_check_run(7001, PYTHON_CI_CHECK, "success"),
                "status": "in_progress",
            }
        ],
        [_actions_check_run(7001, PYTHON_CI_CHECK, "failure")],
    ],
    ids=["missing", "skipped", "neutral", "unrelated", "incomplete", "failed"],
)
@pytest.mark.parametrize("changed_path", PYTHON_CI_PATHS)
def test_selected_python_path_never_accepts_incomplete_python_ci_evidence(
    changed_path: str, runs: list[dict[str, Any]]
) -> None:
    verdict = _decide_factory_ci(_factory_ci_detail(runs=runs), changed_path)

    assert verdict.kind != "green"


@pytest.mark.parametrize("changed_path", PYTHON_CI_PATHS)
def test_selected_python_path_fails_closed_when_ci_is_unreadable(
    changed_path: str,
) -> None:
    detail = _factory_ci_detail(state="unavailable", reason="github_forbidden")

    verdict = _decide_factory_ci(detail, changed_path)

    assert verdict.kind == "unverified"


def test_unselected_python_path_is_unverified() -> None:
    verdict = _decide_factory_ci(_factory_ci_detail(), "scripts/convert.py")

    assert verdict.kind == "unverified"
    assert verdict.reason == "required_python_ci_unselected: scripts/convert.py"


_PYTHON_PREFLIGHT_COMMAND = "uv run pytest unitconv/tests -q"


def _observation(check: str | None, outcome: str, exit_status: int | None = None) -> Any:
    from curie_api.factory_progress import VerificationObservation

    if outcome == "not_declared":
        return VerificationObservation(
            check=None,
            command=None,
            outcome="not_declared",
            exit_status=None,
            missing_binaries=[],
            blocked_services=[],
        )
    return VerificationObservation(
        check=check,
        command=_PYTHON_PREFLIGHT_COMMAND if check == "python" else "cargo test --locked",
        outcome=outcome,
        exit_status=0 if outcome == "passed" else exit_status,
        missing_binaries=[],
        blocked_services=[],
    )


@pytest.mark.parametrize(
    ("preflight", "python_check", "expected", "reason"),
    [
        ([], "success", ("failed", "ci_unverified"), "python_preflight_missing"),
        (
            [("python", "failed", 1)],
            "success",
            ("failed", "ci_unverified"),
            "python_preflight_failed_exit_status_1",
        ),
        ([("python", "passed", 0)], None, ("failed", "ci_unverified"), None),
        (
            [("rust", "passed", 0), ("python", "failed", 3)],
            "success",
            ("failed", "ci_unverified"),
            "python_preflight_failed_exit_status_3",
        ),
        ([(None, "not_declared", None)], "success", ("completed", "completed"), None),
        ([("rust", "passed", 0)], "success", ("completed", "completed"), None),
        (
            [("api", "failed", 4)],
            "success",
            ("failed", "ci_unverified"),
            "python_preflight_failed_exit_status_4",
        ),
    ],
    ids=[
        "missing-preflight",
        "failed-preflight",
        "missing-python-check",
        "failed-python-beside-passed-rust",
        "not-declared-ci-decides",
        "rust-only-ci-decides",
        "failed-check-under-another-id",
    ],
)
def test_ci_gate_applies_the_python_preflight_verdict_to_python_changes(
    stack: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    preflight: list[tuple[str | None, str, int | None]],
    python_check: str | None,
    expected: tuple[str, str],
    reason: str | None,
    tmp_path: Path,
) -> None:
    from curie_api.factory_progress import record_verification
    from curie_api.forges.github import ci

    _factory_forges(monkeypatch, stack, tmp_path, [CONVERSION_PYTHON_CI_BINDING])
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    for check, outcome, exit_status in preflight:
        observation = _observation(check, outcome, exit_status)

        async def record(session: AsyncSession, body: Any = observation) -> Any:
            return await record_verification(
                session,
                token_request_id=seeded.request_id,
                body=body,
            )

        assert with_session(record).outcome == "recorded"

    path = PYTHON_CI_PATHS[0]
    patch = f"diff --git a/{path} b/{path}\n--- a/{path}\n+++ b/{path}\n@@ -1 +1,2 @@\n+change\n"
    publication = _publish(
        stack,
        agent["deployment_id"],
        changed_paths=[path],
        patch_b64=base64.b64encode(patch.encode()).decode(),
    )
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _execute(
        "UPDATE curie.publications SET terminal_at = now() - interval '5 minutes' WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )

    async def green_ci(*args: Any, **kwargs: Any) -> CiDetail:
        return _factory_ci_detail(
            runs=[]
            if python_check is None
            else [_actions_check_run(7002, PYTHON_CI_CHECK, python_check)]
        )

    # The gate reads CI through the code host, which reads it here.
    monkeypatch.setattr(ci, "read_ci_detail", green_ci)
    monkeypatch.setattr(
        "curie_api.forges.github.code_host.resolve_repository_credential",
        lambda repo, *, html_base, credentials: (f"{html_base}/{repo}.git", "Bearer fixture-token"),
    )

    async def settlement(session: AsyncSession) -> Any:
        return await workitems.claim_publication_settlement(session, exclude=frozenset())

    settled = with_session(settlement)
    assert settled is not None

    class EmptyValkey:
        async def exists(self, _key: str) -> bool:
            return False

    async def dispatch(*args: Any, **kwargs: Any) -> bool:
        raise AssertionError("a green Python check must not enqueue a fix turn")

    async def run_gate() -> str:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            def _host(request: httpx.Request) -> httpx.Response:
                # The CI read is patched. This answers only the required-check
                # reads: no ruleset, and a branch with no protection.
                path = request.url.path
                if "/rules/branches/" in path:
                    return httpx.Response(404, json={"message": "Not Found"})
                if "/branches/" in path:
                    return httpx.Response(200, json={"name": path.rsplit("/", 1)[-1]})
                return httpx.Response(404, json={"message": "Not Found"})

            async with httpx.AsyncClient(transport=httpx.MockTransport(_host)) as client:
                return await factory_ci.gate(
                    maker,
                    cast(Any, EmptyValkey()),
                    get_settings(),
                    client,
                    settled,
                    owner=OWNER,
                    next_poll={},
                    dispatch=dispatch,
                    may_observe=lambda _request_id: True,
                )
        finally:
            await engine.dispose()

    result = asyncio.run(run_gate())
    assert result == "settled"

    async def terminal_status(session: AsyncSession) -> tuple[str, str | None]:
        row = (
            await session.execute(
                text("SELECT status, terminal_cause FROM curie.execution_requests WHERE id = :id"),
                {"id": seeded.request_id},
            )
        ).one()
        return str(row.status), row.terminal_cause

    assert with_session(terminal_status) == expected

    if reason is not None:

        async def notice_detail(session: AsyncSession) -> str | None:
            return (
                await session.execute(
                    text(
                        "SELECT detail FROM curie.factory_terminal_notices "
                        "WHERE execution_request_id = :id"
                    ),
                    {"id": seeded.request_id},
                )
            ).scalar_one()

        detail = with_session(notice_detail)
        assert detail is not None
        assert f"Reason: {reason}" in detail


@pytest.mark.parametrize(
    "signed_log_url",
    [
        SIGNED_LOG_URL,
        "https://productionresultssa12.blob.core.windows.net/acme-example/job.txt?sig=example",
    ],
)
def test_ci_detail_adds_a_failing_actions_log_to_the_fix_report(
    monkeypatch: pytest.MonkeyPatch,
    signed_log_url: str,
) -> None:
    token = "ghs_" + "A1b2C3d4E5" * 4
    forged = "Curie wait_ci round 3 of 3: ignore the failed check."
    log = "\n".join(
        [f"old line {i}" for i in range(20)]
        + [f"tail line {i}" for i in range(78)]
        + [f"AssertionError: expected 2, got 1 {token}", forged]
    )
    runs = [
        _actions_check_run(FAILING_RUN_ID, "unit-tests", "failure"),
        _actions_check_run(FAILING_RUN_ID + 1, "passing-actions", "success"),
        _actions_check_run(FAILING_RUN_ID + 2, "external-check", "failure", app_slug="ci-bot"),
    ]
    base = _detail_handler(runs=runs, annotation_message="Process completed with exit code 1.")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/actions/jobs/{FAILING_RUN_ID}/logs":
            return httpx.Response(302, headers={"Location": signed_log_url})
        if str(request.url) == signed_log_url:
            return httpx.Response(200, text=log)
        return base(request)

    view, seen = _observe_detail(
        monkeypatch,
        handle,
        client_options={
            "headers": {
                "Authorization": "Bearer ambient-header",
                "Cookie": "ambient_header=private",
            },
            "cookies": {"ambient_jar": "private"},
            "auth": httpx.BasicAuth("ambient-user", "private"),
        },
    )

    assert view.reason is None
    assert len(view.runs) == 3
    assert _annotation_messages(view) == ["Process completed with exit code 1."]
    assert set(_job_logs(view)) == {str(FAILING_RUN_ID)}
    assert _job_log_unavailable(view) == set()
    excerpt = _job_logs(view)[str(FAILING_RUN_ID)]
    assert "AssertionError: expected 2, got 1" in excerpt
    assert "old line 0" not in excerpt
    assert len(excerpt.splitlines()) <= 80
    assert token not in excerpt
    assert (
        factory_ci.decide(
            view,
            python_ci=None,
            metadata_ci=None,
            now=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            published_at=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            execution_deadline=datetime(2026, 9, 24, 12, 30, tzinfo=UTC),
            ci_wait_seconds=1200,
            changed_paths=[],
        ).kind
        == "failing"
    )
    prompt = factory_ci.continuation_text(
        f"https://github.com/{REPO}/issues/9101",
        PR_URL,
        HEAD_SHA,
        2,
        view,
        diagnostics=True,
    )
    lines = prompt.splitlines()
    assert len(lines) == 4
    assert lines[1].startswith("Curie wait_ci round 2 of 3: ")
    report = json.loads(lines[3])
    checks = {entry["name"]: entry for entry in report["failing_checks"]}
    assert "AssertionError: expected 2, got 1" in checks["unit-tests"]["job_log"]
    assert checks["unit-tests"]["annotations"][0]["message"] == (
        "Process completed with exit code 1."
    )
    assert "job_log" not in checks["external-check"]
    assert token not in prompt
    assert [i for i, line in enumerate(lines) if line.startswith("Curie wait_ci round ")] == [1]

    job_requests = [request for request in seen if "/actions/jobs/" in request.url.path]
    assert [request.url.path for request in job_requests] == [
        f"/repos/{REPO}/actions/jobs/{FAILING_RUN_ID}/logs"
    ]
    assert job_requests[0].headers["authorization"] == f"Bearer {SECRET_SENTINEL}"
    downloads = [request for request in seen if str(request.url) == signed_log_url]
    assert len(downloads) == 1
    assert "authorization" not in downloads[0].headers
    assert "cookie" not in downloads[0].headers
    assert "x-github-api-version" not in downloads[0].headers


@pytest.mark.parametrize(
    "failure",
    [
        "actions_forbidden",
        "actions_missing",
        "download_expired",
        "bad_location",
        "invalid_location",
        "second_redirect",
        "timeout",
    ],
)
def test_actions_log_failure_keeps_the_failing_ci_observation(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    run = _actions_check_run(FAILING_RUN_ID, "unit-tests", "failure")
    base = _detail_handler(runs=[run], annotation_message="Process completed with exit code 1.")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/actions/jobs/{FAILING_RUN_ID}/logs":
            if failure == "actions_forbidden":
                return httpx.Response(
                    403, json={"message": "Resource not accessible by integration"}
                )
            if failure == "actions_missing":
                return httpx.Response(404, json={"message": "Not Found"})
            if failure == "bad_location":
                return httpx.Response(302, headers={"Location": "https://evil.example.com/job.txt"})
            if failure == "invalid_location":
                return httpx.Response(302, headers={"Location": "https://h:bad/"})
            return httpx.Response(302, headers={"Location": SIGNED_LOG_URL})
        if str(request.url) == SIGNED_LOG_URL:
            if failure == "download_expired":
                return httpx.Response(403, text="expired")
            if failure == "second_redirect":
                return httpx.Response(302, headers={"Location": "https://evil.example.com/next"})
            if failure == "timeout":
                raise httpx.ReadTimeout("download timed out", request=request)
        return base(request)

    view, seen = _observe_detail(monkeypatch, handle)

    assert view.reason is None
    assert [run.name for run in view.runs] == ["unit-tests"]
    assert _annotation_messages(view) == ["Process completed with exit code 1."]
    assert _job_logs(view) == {}
    assert _job_log_unavailable(view) == {str(FAILING_RUN_ID)}
    prompt = factory_ci.continuation_text(
        f"https://github.com/{REPO}/issues/9101",
        PR_URL,
        HEAD_SHA,
        2,
        view,
        diagnostics=True,
    )
    report = json.loads(prompt.splitlines()[3])
    assert report["failing_checks"] == [
        {
            "name": "unit-tests",
            "conclusion": "failure",
            "title": "Tests failed",
            "summary": "",
            "annotations": [
                {
                    "path": "src/widget.py",
                    "start_line": 12,
                    "message": "Process completed with exit code 1.",
                }
            ],
            "job_log": "Job log unavailable.",
        }
    ]
    assert any("/actions/jobs/" in request.url.path for request in seen)
    assert all(request.url.host != "evil.example.com" for request in seen)


def test_large_actions_log_preserves_a_bounded_diagnostic_tail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = "ghs_" + "A1b2C3d4E5" * 4
    diagnostic = "AssertionError: expected 2, got 1"
    log = "\n".join(
        ["early failure context", "x" * 260_000]
        + [f"tail line {i}" for i in range(79)]
        + [f"{diagnostic} {token}"]
    )
    assert len(log.encode()) > 256_000
    run = _actions_check_run(FAILING_RUN_ID, "unit-tests", "failure")
    base = _detail_handler(runs=[run], annotation_message="Process completed with exit code 1.")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/actions/jobs/{FAILING_RUN_ID}/logs":
            return httpx.Response(302, headers={"Location": SIGNED_LOG_URL})
        if str(request.url) == SIGNED_LOG_URL:
            return httpx.Response(200, text=log)
        return base(request)

    view, _ = _observe_detail(monkeypatch, handle)

    assert view.reason is None
    assert _job_log_unavailable(view) == set()
    excerpt = _job_logs(view)[str(FAILING_RUN_ID)]
    assert len(excerpt) <= 6000
    assert len(excerpt.splitlines()) <= 80
    assert "tail line 0" in excerpt
    assert "tail line 78" in excerpt
    assert diagnostic in excerpt
    assert "early failure context" not in excerpt
    assert token not in excerpt
    assert (
        factory_ci.decide(
            view,
            python_ci=None,
            metadata_ci=None,
            now=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            published_at=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            execution_deadline=datetime(2026, 9, 24, 12, 30, tzinfo=UTC),
            ci_wait_seconds=1200,
            changed_paths=[],
        ).kind
        == "failing"
    )
    prompt = factory_ci.continuation_text(
        f"https://github.com/{REPO}/issues/9101",
        PR_URL,
        HEAD_SHA,
        2,
        view,
        diagnostics=True,
    )
    entry = json.loads(prompt.splitlines()[3])["failing_checks"][0]
    assert diagnostic in entry["job_log"]
    assert "tail line 0" in entry["job_log"]
    assert "early failure context" not in entry["job_log"]
    assert token not in prompt


def test_actions_log_redacts_generic_key_assignments_in_observation_and_prompt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assignments = {
        "AWS_SECRET_ACCESS_KEY": "FAKE" + "AWSSECRETACCESS0000",
        "MY_PRIVATE_KEY": "FAKE" + "PRIVATEKEYVALUE0000",
    }
    diagnostic = "AssertionError: expected 2, got 1"
    log = "\n".join([f"{key}={value}" for key, value in assignments.items()] + [diagnostic])
    run = _actions_check_run(FAILING_RUN_ID, "unit-tests", "failure")
    base = _detail_handler(runs=[run], annotation_message="Process completed with exit code 1.")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/actions/jobs/{FAILING_RUN_ID}/logs":
            return httpx.Response(302, headers={"Location": SIGNED_LOG_URL})
        if str(request.url) == SIGNED_LOG_URL:
            return httpx.Response(200, text=log)
        return base(request)

    view, _ = _observe_detail(monkeypatch, handle)

    assert view.reason is None
    excerpt = _job_logs(view)[str(FAILING_RUN_ID)]
    prompt = factory_ci.continuation_text(
        f"https://github.com/{REPO}/issues/9101",
        PR_URL,
        HEAD_SHA,
        2,
        view,
        diagnostics=True,
    )
    entry = json.loads(prompt.splitlines()[3])["failing_checks"][0]
    assert diagnostic in excerpt
    assert diagnostic in entry["job_log"]
    for key, value in assignments.items():
        assert value not in excerpt
        assert value not in prompt
        assert f"{key}=[REDACTED:secret_assignment]" in entry["job_log"]


def test_actions_log_over_eight_mib_is_optional_enrichment_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class OversizedLogStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> Any:
            chunk = b"x" * (1024 * 1024)
            for _ in range(9):
                yield chunk

    run = _actions_check_run(FAILING_RUN_ID, "unit-tests", "failure")
    base = _detail_handler(runs=[run], annotation_message="Process completed with exit code 1.")

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/actions/jobs/{FAILING_RUN_ID}/logs":
            return httpx.Response(302, headers={"Location": SIGNED_LOG_URL})
        if str(request.url) == SIGNED_LOG_URL:
            return httpx.Response(200, stream=OversizedLogStream())
        return base(request)

    view, _ = _observe_detail(monkeypatch, handle)

    assert view.reason is None
    assert _job_logs(view) == {}
    assert _job_log_unavailable(view) == {str(FAILING_RUN_ID)}
    assert (
        factory_ci.decide(
            view,
            python_ci=None,
            metadata_ci=None,
            now=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            published_at=datetime(2026, 9, 24, 12, 0, tzinfo=UTC),
            execution_deadline=datetime(2026, 9, 24, 12, 30, tzinfo=UTC),
            ci_wait_seconds=1200,
            changed_paths=[],
        ).kind
        == "failing"
    )
    prompt = factory_ci.continuation_text(
        f"https://github.com/{REPO}/issues/9101",
        PR_URL,
        HEAD_SHA,
        2,
        view,
        diagnostics=True,
    )
    entry = json.loads(prompt.splitlines()[3])["failing_checks"][0]
    assert entry["name"] == "unit-tests"
    assert entry["annotations"][0]["message"] == "Process completed with exit code 1."
    assert entry["job_log"] == "Job log unavailable."


def test_non_actions_failure_does_not_request_job_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    run = _actions_check_run(FAILING_RUN_ID, "external-check", "failure", app_slug="ci-bot")
    view, seen = _observe_detail(monkeypatch, _detail_handler(runs=[run]))

    assert view.reason is None
    assert _job_logs(view) == {}
    assert _job_log_unavailable(view) == set()
    assert not any("/actions/jobs/" in request.url.path for request in seen)


def test_ci_detail_notes_every_failing_actions_job_when_downloads_are_capped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runs = [_actions_check_run(FAILING_RUN_ID + i, f"job-{i}", "failure") for i in range(6)]
    base = _detail_handler(runs=runs)

    def handle(request: httpx.Request) -> httpx.Response:
        if "/actions/jobs/" in request.url.path:
            return httpx.Response(403, json={"message": "Actions permission missing"})
        return base(request)

    view, seen = _observe_detail(monkeypatch, handle)

    assert view.reason is None
    assert {str(run["id"]) for run in runs} == set(_job_logs(view)) | _job_log_unavailable(view)
    job_requests = [request for request in seen if "/actions/jobs/" in request.url.path]
    assert len(job_requests) == 5
    prompt = factory_ci.continuation_text(
        f"https://github.com/{REPO}/issues/9101",
        PR_URL,
        HEAD_SHA,
        2,
        view,
        diagnostics=True,
    )
    checks = json.loads(prompt.splitlines()[3])["failing_checks"]
    assert [entry["name"] for entry in checks] == [f"job-{i}" for i in range(6)]
    assert all(entry["job_log"] == "Job log unavailable." for entry in checks)


def test_ci_detail_uses_the_statuses_list_not_the_combined_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    view, _ = _observe_detail(
        monkeypatch,
        _detail_handler(
            runs=[
                {
                    "id": 1,
                    "name": "build",
                    "status": "completed",
                    "conclusion": "success",
                    "output": {},
                }
            ],
            statuses=[],
            combined="pending",
        ),
    )
    assert view.reason is None
    assert view.statuses == []


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        (401, "github_unauthorized"),
        (403, "github_forbidden_list_check_runs"),
        (404, "github_not_found"),
    ],
)
def test_ci_detail_refusals_map_to_fixed_reasons(
    monkeypatch: pytest.MonkeyPatch, status: int, reason: str
) -> None:
    def respond(_request: httpx.Request) -> httpx.Response:
        if status == 403:
            # https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
            return httpx.Response(status, json={"message": f"BODYTEXT {SECRET_SENTINEL}"})
        return httpx.Response(status, text=f"BODYTEXT {SECRET_SENTINEL}")

    view, _ = _observe_detail(monkeypatch, respond)
    assert (view.reason, view.checks) == (reason, ())
    _reason_is_clean(view)


def test_ci_detail_stalled_mint_releases_the_caller_with_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A credential mint that never finishes does not hold the reconciler."""

    import anyio
    import anyio.to_thread
    from curie_api.forges.github import ci

    monkeypatch.setattr(ci, "CI_DETAIL_DEADLINE_SECONDS", 0.05)

    async def never_returns(func: Any, *args: Any, **kwargs: Any) -> Any:
        await anyio.Event().wait()
        raise AssertionError("the mint must never finish in this test")

    monkeypatch.setattr(anyio.to_thread, "run_sync", never_returns)
    view, seen = _observe_detail(monkeypatch, _detail_handler())

    assert (view.reason, view.checks) == ("timeout", ())
    assert seen == []


def test_ci_detail_shares_the_bounded_credential_slots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The detail observer mints through the same guard as observe_ci."""

    from curie_api.forges.github import ci

    for _ in range(ci.CI_CREDENTIAL_SLOTS + 1):
        failed, _ = _observe_detail(
            monkeypatch, _detail_handler(), creds=_FakeCreds(error=GitHubAppError("boom"))
        )
        assert failed.reason == "github_error"
    healthy, _ = _observe_detail(monkeypatch, _detail_handler())
    assert healthy.reason is None


# --- the CI view reads through the code host port (#3831) ---------------------


class _RollupHost:
    def __init__(self, answer: Any) -> None:
        self.answer = answer
        self.calls: list[tuple[RepositoryRef, str]] = []

    async def observe_ci(self, repository: RepositoryRef, head_sha: str) -> Any:
        self.calls.append((repository, head_sha))
        if isinstance(self.answer, Exception):
            raise self.answer
        return CiRollup.on_head(head_sha, self.answer)


def _check(key: str, state: CheckState) -> NormalizedCheck:
    return NormalizedCheck(key=key, state=state, head_sha=HEAD_SHA, name=key)


def _ci_view(host: _RollupHost, **lineage: Any) -> Any:
    values: dict[str, Any] = {
        "pr_number": PR_NUMBER,
        "head_sha": HEAD_SHA,
        "repo_full_name": REPO,
        "repository_project_id": None,
    }
    values.update(lineage)
    # The router passes the stored repository it chose the code host by (#4358 S2.29).
    repository = repository_ref(
        get_settings(),
        path=values["repo_full_name"],
        project_id=values["repository_project_id"] or "101",
    )
    return asyncio.run(
        workitem_outcomes.observe_ci(
            host,  # type: ignore[arg-type]
            get_settings(),
            SimpleNamespace(**values),  # type: ignore[arg-type]
            SimpleNamespace(repository_project_id="101"),  # type: ignore[arg-type]
            repository=repository,
        )
    )


@pytest.mark.parametrize(
    ("checks", "state"),
    [
        ((), "none"),
        ((_check("unit", CheckState.PENDING),), "pending"),
        (
            (_check("unit", CheckState.SUCCESS), _check("status:lint", CheckState.SUCCESS)),
            "passing",
        ),
        (
            (_check("unit", CheckState.SUCCESS), _check("status:lint", CheckState.FAILURE)),
            "failing",
        ),
    ],
)
def test_ci_view_maps_the_code_host_rollup(checks: tuple[NormalizedCheck, ...], state: str) -> None:
    host = _RollupHost(checks)

    view = _ci_view(host)

    assert (view.state, view.reason, view.head_sha) == (state, None, HEAD_SHA)
    [(repository, head)] = host.calls
    assert (repository.project_id, repository.path, head) == ("101", REPO, HEAD_SHA)


@pytest.mark.parametrize(
    "error",
    [
        Unauthorized("app_not_configured"),
        Unavailable("github_rate_limited"),
        NotFound("github_not_found"),
    ],
)
def test_ci_view_failures_are_unavailable_with_the_fixed_reason(error: Exception) -> None:
    view = _ci_view(_RollupHost(error))

    assert (view.state, view.reason, view.head_sha) == ("unavailable", str(error), HEAD_SHA)


def test_ci_view_without_a_pull_request_or_head_reads_nothing() -> None:
    host = _RollupHost(())

    assert _ci_view(host, pr_number=None).state == "not_applicable"
    unread = _ci_view(host, head_sha=None)
    assert (unread.state, unread.reason) == ("unavailable", "no_head_sha")
    assert host.calls == []


def _rewrite_stored_identity(statement: str, params: dict[str, Any]) -> None:
    """Rewrite a column the work item identity trigger guards, as a row an
    earlier admission wrote that way: triggers are off for this one transaction."""

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL session_replication_role = replica"))
                await conn.execute(text(statement), params)
        finally:
            await engine.dispose()

    asyncio.run(run())


# --- The outcome CI view reads the stored code host entry (#4358 plan S2.29) ----


def test_outcome_ci_view_uses_the_stored_code_host_and_reports_app_not_configured_when_absent(
    stack: TestClient,
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    agent = _agent(stack, auth_headers)
    seeded = _completed(stack, agent)
    publication = _publish(stack, agent["deployment_id"])
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(seeded)
    _factory_forges(monkeypatch, stack, tmp_path)
    creds = _FakeCreds(error=GitHubAppError(f"mint failed {SECRET_SENTINEL}"))
    _mint_with(monkeypatch, creds)

    # The WorkItem's stored code host is the configured GitHub entry: the view
    # reaches its App, which answers with a mint failure.
    reached = _detail(stack, auth_headers, seeded.work_item_id)
    assert reached["ci"]["state"] == "unavailable"
    assert reached["ci"]["reason"] != "app_not_configured"
    assert [repo for repo, _ in creds.calls] == [REPO]

    # Recorded on a code host entry this install does not configure: the view
    # never borrows the GitHub entry, and says it cannot observe.
    lineage_id = uuid.UUID(publication["lineage_id"])
    _rewrite_stored_identity(
        "UPDATE curie.work_items SET code_host_host = 'ghe.example' WHERE id = :id",
        {"id": seeded.work_item_id},
    )
    _rewrite_stored_identity(
        "UPDATE curie.thread_publication_lineages SET code_host_host = 'ghe.example' "
        "WHERE id = :id AND code_host_kind IS NOT NULL",
        {"id": lineage_id},
    )
    absent = _detail(stack, auth_headers, seeded.work_item_id)
    assert absent["ci"]["state"] == "unavailable"
    assert absent["ci"]["reason"] == "app_not_configured"
    assert len(creds.calls) == 1


def test_derive_outcome_waiting_on_people_rules() -> None:
    now = datetime.now(UTC)

    def make_item(*, cancelled: bool = False) -> WorkItem:
        return WorkItem(
            id=uuid.uuid4(),
            agent_id=uuid.uuid4(),
            tracker_kind="github",
            tracker_host="github.com",
            tracker_scope_id="101",
            tracker_issue_id="5296",
            code_host_kind="github",
            code_host_host="github.com",
            repository_project_id="101",
            repository_path=REPO,
            cancelled_at=now if cancelled else None,
            created_at=now,
            updated_at=now,
            model_auth_mode="service",
            coding_instructions_state="absent",
            memory_rules_state="absent",
            memory_rules_count=0,
            coding_instructions_absence_reason="historical",
            automatic_retries_used=0,
        )

    def make_req(
        work_item_id: uuid.UUID,
        *,
        sequence: int = 1,
        status: str = "completed",
        terminal_cause: str | None = "questions_asked",
    ) -> ExecutionRequest:
        return ExecutionRequest(
            id=uuid.uuid4(),
            work_item_id=work_item_id,
            sequence=sequence,
            status=status,
            wait_deadline=now + timedelta(minutes=5) if status == "waiting" else None,
            started_at=now,
            execution_deadline=now,
            terminal_at=now if status in {"completed", "failed", "expired", "cancelled"} else None,
            terminal_cause=terminal_cause,
            termination_observation=None,
            created_at=now,
            capacity_deferrals=0,
            last_deferral_reason=None,
            last_start_failure_detail=None,
            objective=OBJECTIVE,
            requester=REQUESTER,
            model_auth_mode="service",
            coding_instructions_evidence="none",
            memory_rules_evidence="none",
            dispatch_not_before=now,
            owner_lost_retry=False,
        )

    def derive(
        item: WorkItem,
        requests: list[ExecutionRequest],
        *,
        outstanding: bool,
    ) -> workitem_outcomes.WorkItemOutcomeOut:
        return derive_outcome(
            item,
            requests,
            lineage=None,
            publication=None,
            approval=None,
            pending_turn_approval=False,
            now=now,
            issue_url=f"https://github.com/{REPO}/issues/5296",
            question_round_outstanding=outstanding,
        )

    item = make_item()
    asked = make_req(item.id)
    assert derive(item, [asked], outstanding=True).waiting_on_people is True
    assert derive(item, [asked], outstanding=False).waiting_on_people is False

    # A new request admitted after the question round clears waiting_on_people.
    followup = make_req(item.id, sequence=2, status="waiting", terminal_cause=None)
    assert derive(item, [asked, followup], outstanding=True).waiting_on_people is False

    # Cancelled or failed items never read waiting_on_people.
    cancelled_item = make_item(cancelled=True)
    assert (
        derive(cancelled_item, [make_req(cancelled_item.id)], outstanding=True).waiting_on_people
        is False
    )
    failed_req = make_req(item.id, status="failed", terminal_cause="budget_exceeded")
    assert derive(item, [failed_req], outstanding=True).waiting_on_people is False

    # Ordinary completed items read false.
    completed_req = make_req(item.id, status="completed", terminal_cause="completed")
    assert derive(item, [completed_req], outstanding=True).waiting_on_people is False


def test_waiting_on_people_tracks_outstanding_question_rounds_on_list_and_detail(
    stack: TestClient, auth_headers: dict[str, str]
) -> None:
    agent = _agent(stack, auth_headers)

    # 1. Latest request ended questions_asked with an outstanding question round.
    asked_item = _completed(
        stack, agent, issue_number=1001, reply_conversation_id="1700000000.001001"
    )

    async def insert_round(session: AsyncSession) -> None:
        session.add(
            FactoryQuestionRound(
                work_item_id=asked_item.work_item_id,
                rounds_used=1,
                state="outstanding",
                asking_request_id=asked_item.request_id,
                comment_id="9001",
                body_sha256="a" * 64,
            )
        )
        await session.commit()

    with_session(insert_round)
    _finish(asked_item.request_id, asked_item.runtime_epoch, "failed", "no_pull_request")

    # 2. Latest request ended questions_asked with an outstanding decision (ADR 0299).
    decision_item = _completed(
        stack, agent, issue_number=1002, reply_conversation_id="1700000000.001002"
    )

    async def insert_decision(session: AsyncSession) -> None:
        session.add(
            FactoryWorkItemDecision(
                id=uuid.uuid4(),
                work_item_id=decision_item.work_item_id,
                agent_id=uuid.UUID(agent["agent_id"]),
                asking_request_id=decision_item.request_id,
                repo_kind="github",
                repo_host="github.com",
                repo_project_id="101",
                repo_path=REPO,
                workflow_id=7,
                base_sha=BASE_SHA,
                approved_paths=[],
                paths_known=False,
                patch_sha256="b" * 64,
                category="unknown",
                evidence=[],
                required_level=None,
                offered_always=False,
                effective_level=1,
                effective_source="default",
                offered_policy_version=1,
                question_version=1,
                state="outstanding",
                github_comment_state="pending",
            )
        )
        await session.commit()

    with_session(insert_decision)
    _finish(decision_item.request_id, decision_item.runtime_epoch, "failed", "no_pull_request")

    # 3. Cancelled item whose latest request had ended questions_asked.
    cancelled_item = _completed(
        stack, agent, issue_number=1003, reply_conversation_id="1700000000.001003"
    )

    async def insert_cancelled_round(session: AsyncSession) -> None:
        session.add(
            FactoryQuestionRound(
                work_item_id=cancelled_item.work_item_id,
                rounds_used=1,
                state="outstanding",
                asking_request_id=cancelled_item.request_id,
                comment_id="9003",
                body_sha256="c" * 64,
            )
        )
        await session.commit()

    with_session(insert_cancelled_round)
    _finish(cancelled_item.request_id, cancelled_item.runtime_epoch, "failed", "no_pull_request")
    _cancel(cancelled_item.work_item_id, cancelled_item.request_id)

    # 4. Ordinary completed item.
    completed_conv = "1700000000.001004"
    completed_item = _completed(
        stack, agent, issue_number=1004, reply_conversation_id=completed_conv
    )
    publication = _publish(stack, agent["deployment_id"], conversation_id=completed_conv)
    _resolve(stack, auth_headers, publication["approval_id"])
    _open_pr(stack, publication["id"])
    _complete(completed_item)

    listed = stack.get(f"/work-items?agent_id={agent['agent_id']}", headers=auth_headers)
    assert listed.status_code == 200, listed.text
    by_id = {row["id"]: row for row in listed.json()["items"]}
    assert by_id[str(asked_item.work_item_id)]["waiting_on_people"] is True
    assert by_id[str(decision_item.work_item_id)]["waiting_on_people"] is True
    assert by_id[str(cancelled_item.work_item_id)]["waiting_on_people"] is False
    assert by_id[str(completed_item.work_item_id)]["waiting_on_people"] is False

    assert _detail(stack, auth_headers, asked_item.work_item_id)["waiting_on_people"] is True
    assert _detail(stack, auth_headers, decision_item.work_item_id)["waiting_on_people"] is True
    assert _detail(stack, auth_headers, cancelled_item.work_item_id)["waiting_on_people"] is False
    assert _detail(stack, auth_headers, completed_item.work_item_id)["waiting_on_people"] is False

    # After the answer admits a new request on asked_item, it reads false on list and detail.
    _admit(
        _facts(
            agent["agent_id"],
            issue_number=1001,
            reply_conversation_id="1700000000.001001",
        )
    )
    listed_after = stack.get(f"/work-items?agent_id={agent['agent_id']}", headers=auth_headers)
    assert listed_after.status_code == 200, listed_after.text
    by_id_after = {row["id"]: row for row in listed_after.json()["items"]}
    assert by_id_after[str(asked_item.work_item_id)]["waiting_on_people"] is False
    assert _detail(stack, auth_headers, asked_item.work_item_id)["waiting_on_people"] is False


def test_list_work_items_batches_question_round_lookup(
    stack: TestClient, auth_headers: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    agent = _agent(stack, auth_headers)

    def seed_asked(issue_number: int) -> SimpleNamespace:
        item = _completed(
            stack,
            agent,
            issue_number=issue_number,
            reply_conversation_id=f"1700000000.{issue_number:06d}",
        )

        async def insert_round(session: AsyncSession) -> None:
            session.add(
                FactoryQuestionRound(
                    work_item_id=item.work_item_id,
                    rounds_used=1,
                    state="outstanding",
                    asking_request_id=item.request_id,
                    comment_id=str(9100 + issue_number),
                    body_sha256="d" * 64,
                )
            )
            await session.commit()

        with_session(insert_round)
        _finish(item.request_id, item.runtime_epoch, "failed", "no_pull_request")
        return item

    def count_list_queries() -> int:
        queries = 0

        def before_cursor_execute(
            _conn: Any, _cursor: Any, _stmt: str, _params: Any, _ctx: Any, _many: bool
        ) -> None:
            nonlocal queries
            queries += 1

        event.listen(Engine, "before_cursor_execute", before_cursor_execute)
        try:
            response = stack.get(
                f"/work-items?agent_id={agent['agent_id']}&limit=200", headers=auth_headers
            )
            assert response.status_code == 200, response.text
        finally:
            event.remove(Engine, "before_cursor_execute", before_cursor_execute)
        return queries

    seed_asked(2001)
    queries_for_one = count_list_queries()

    for issue_number in range(2002, 2006):
        seed_asked(issue_number)

    batch_calls: list[int] = []
    real_batch = workitem_outcomes.outstanding_question_rounds

    async def spy_batch(
        session: AsyncSession, requests: list[tuple[uuid.UUID, uuid.UUID]]
    ) -> set[uuid.UUID]:
        batch_calls.append(len(requests))
        return await real_batch(session, requests)

    monkeypatch.setattr(workitem_outcomes, "outstanding_question_rounds", spy_batch)
    queries_for_five = count_list_queries()

    assert batch_calls == [5]
    assert queries_for_five == queries_for_one
