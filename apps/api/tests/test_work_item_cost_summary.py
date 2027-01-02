"""Cost summary for the Work page's merged-pull-request card (#6515).

These tests need Postgres, so the focused file is delegated to the required
pull request CI check "Factory database tests (api)". Every case seeds real
``curie`` rows (WorkItem, ExecutionRequest, usage, publication lineage) and
reads the operator route.
"""

from __future__ import annotations

import asyncio
import json
import uuid
import warnings
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import personal_execution_support as pe
import pytest
from curie_api import factory_usage
from curie_api.config import get_settings
from curie_api.db import create_sessionmaker
from curie_api.models import (
    ExecutionRequest,
    ExecutionRequestModelUsage,
    PublicationCandidate,
    PublicationCandidateGroup,
    WorkItem,
)
from fastapi.testclient import TestClient
from forge_fakes.github import INSTALLATION_ID, REPO, REPO_ID
from sqlalchemy import select, text
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import SAWarning
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from test_tenant_scoped_reads import _seed_agent, _two_tenant_stack

pytestmark = pytest.mark.usefixtures("clean_db")

AS_OF = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)
PRICE_SOURCE = "https://prices.example.test/api/v1/models"
MODEL = "example-org/implementer-model-PLACEHOLDER"


def _seed_lineage(
    agent_id: uuid.UUID,
    *,
    conversation: str,
    repo: str,
    pr_number: int,
    status: str,
) -> uuid.UUID:
    """A verified publication lineage, the shape ``_pick_lineage`` resolves."""

    lineage_id, version_id, deployment_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()

    async def body(session: AsyncSession) -> None:
        await session.execute(
            text(
                "INSERT INTO curie.agent_versions "
                "(id, agent_id, version_label, created_by) "
                "VALUES (:id, :agent, :label, 'fixture')"
            ),
            {"id": version_id, "agent": agent_id, "label": f"v-{lineage_id.hex[:8]}"},
        )
        await session.execute(
            text(
                "INSERT INTO curie.deployments "
                "(id, agent_id, version_id, environment, status) VALUES "
                "(:id, :agent, :version, CAST('dev' AS curie.environment), 'active')"
            ),
            {"id": deployment_id, "agent": agent_id, "version": version_id},
        )
        await session.execute(
            text(
                "INSERT INTO curie.thread_publication_lineages "
                "(id, agent_id, deployment_id, conversation_id, repo_full_name, "
                "base_sha, branch, pr_number, pr_url, head_sha, status, version, "
                "latest_revision, code_host_kind, code_host_host, "
                "repository_project_id, code_host_installation_id, code_host_pr_id, "
                "base_ref) VALUES "
                "(:id, :agent, :deployment, :conversation, :repo, "
                "'0123456789abcdef0123456789abcdef01234567', :branch, :pr, :url, "
                "'1123456789abcdef0123456789abcdef01234567', :status, 1, 1, "
                "'github', 'github.com', :project_id, :installation, :pr_id, 'main')"
            ),
            {
                "id": lineage_id,
                "agent": agent_id,
                "deployment": deployment_id,
                "conversation": conversation,
                "repo": repo,
                "branch": f"curie/publication-{lineage_id.hex}",
                "pr": pr_number,
                "url": f"https://github.com/{repo}/pull/{pr_number}",
                "status": status,
                "project_id": str(REPO_ID),
                "installation": INSTALLATION_ID,
                "pr_id": f"PR_kwDO{lineage_id.hex}",
            },
        )
        await session.commit()

    pe.with_session(body)
    return lineage_id


def _seed_ticket(
    agent_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
    issue_number: int,
    runs: list[dict[str, object]],
    conversation: str | None = None,
    repo: str = REPO,
    lineage_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """One WorkItem with its ExecutionRequests, usage rows and optional linked lineage."""

    work_item_id = uuid.uuid4()
    conversation = conversation or f"issue-{issue_number}"

    async def body(session: AsyncSession) -> None:
        session.add(
            WorkItem(
                id=work_item_id,
                tenant_id=tenant_id,
                model_auth_mode="service",
                tracker_kind="github",
                tracker_host="github.com",
                tracker_scope_id=str(REPO_ID),
                tracker_issue_id=str(issue_number),
                tracker_display_key=f"#{issue_number}",
                code_host_kind="github",
                code_host_host="github.com",
                repository_project_id=str(REPO_ID),
                repository_path=repo,
                code_host_installation_id=INSTALLATION_ID,
                agent_id=agent_id,
                conversation_id=conversation,
                publication_lineage_id=lineage_id,
            )
        )
        await session.flush()
        request_ids: list[uuid.UUID] = []
        group_added = False
        for sequence, run in enumerate(runs, start=1):
            request_id = uuid.uuid4()
            created = run["created_at"]
            assert isinstance(created, datetime)
            status = str(run.get("status", "completed"))
            execution_kind = str(run.get("execution_kind", "implementation"))
            recovery: dict[str, object] = {}
            candidate_id: uuid.UUID | None = None
            candidate_sha = ""
            predecessor: uuid.UUID | None = None
            if execution_kind == "publication_recovery":
                assert request_ids, "a recovery run follows a model run"
                predecessor = request_ids[-1]
                candidate_id = uuid.uuid4()
                candidate_sha = "c" * 64
                recovery = {
                    "execution_kind": "publication_recovery",
                    "retry_of_request_id": predecessor,
                    "retry_origin_request_id": predecessor,
                    "recovery_candidate_id": candidate_id,
                    "recovery_candidate_sha256": candidate_sha,
                }
            if status == "queued":
                request = ExecutionRequest(
                    id=request_id,
                    work_item_id=work_item_id,
                    tenant_id=tenant_id,
                    model_auth_mode="service",
                    sequence=sequence,
                    status="queued",
                    wait_deadline=None,
                    created_at=created,
                    **recovery,  # type: ignore[arg-type]
                )
            else:
                started = run.get("started_at")
                if not isinstance(started, datetime):
                    started = created + timedelta(minutes=1)
                terminal = run.get("terminal_at")
                if not isinstance(terminal, datetime):
                    terminal = started + timedelta(minutes=10)
                cause = str(
                    run.get(
                        "terminal_cause",
                        "completed" if status == "completed" else "runner_escalated",
                    )
                )
                request = ExecutionRequest(
                    id=request_id,
                    work_item_id=work_item_id,
                    tenant_id=tenant_id,
                    model_auth_mode="service",
                    sequence=sequence,
                    status=status,
                    wait_deadline=created + timedelta(hours=1),
                    started_at=started,
                    execution_deadline=started + timedelta(minutes=30),
                    terminal_at=terminal,
                    terminal_cause=cause,
                    execution_attempts=1,
                    created_at=created,
                    **recovery,  # type: ignore[arg-type]
                )
            session.add(request)
            await session.flush()
            if candidate_id is not None:
                assert predecessor is not None
                if not group_added:
                    session.add(
                        PublicationCandidateGroup(
                            work_item_id=work_item_id,
                            repository_provider="github",
                            repository_host="github.com",
                            repository_project_id=str(REPO_ID),
                            repository_path=repo,
                            base_commit="a" * 40,
                            target_branch="main",
                            base_sha256="b" * 64,
                        )
                    )
                    await session.flush()
                    group_added = True
                session.add(
                    PublicationCandidate(
                        id=candidate_id,
                        work_item_id=work_item_id,
                        origin_request_id=predecessor,
                        owner_request_id=request_id,
                        runtime_epoch=1,
                        dispatch_generation=1,
                        idempotency_key=f"recovery-{candidate_id.hex}",
                        content_sha256=candidate_sha,
                        changed_paths=["README.md"],
                        contains_workflow_files=False,
                        title="Recover publication",
                        body="Recover publication",
                        status="complete",
                        capture_deadline=created + timedelta(hours=1),
                        staging_expires_at=created + timedelta(hours=1),
                        created_at=created,
                        completed_at=created,
                        expires_at=None,
                    )
                )
                await session.flush()
            request_ids.append(request_id)
            if "cost" in run:
                cost = run["cost"]
                assert cost is None or isinstance(cost, Decimal)
                session.add(
                    ExecutionRequestModelUsage(
                        execution_request_id=request_id,
                        turn_id=f"turn-{sequence}",
                        model=MODEL,
                        role="implementer",
                        input_tokens=int(run.get("tokens", 1_000_000)),  # type: ignore[arg-type]
                        cached_input_tokens=0,
                        cache_write_tokens=0,
                        output_tokens=0,
                        estimated_cost_usd=cost,
                        price_source=PRICE_SOURCE if cost is not None else None,
                        price_as_of=AS_OF if cost is not None else None,
                    )
                )
        await session.commit()

    pe.with_session(body)
    return work_item_id


def _summary(client: TestClient, headers: dict[str, str], **params: Any) -> dict[str, Any]:
    with warnings.catch_warnings():
        warnings.filterwarnings(
            "error",
            message=".*cartesian product.*",
            category=SAWarning,
        )
        response = client.get("/work-items/cost-summary", headers=headers, params=params)
    assert response.status_code == 200, response.text
    assert response.headers.get("cache-control") == "no-store"
    return response.json()


class _RecordingSession:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.statements: list[Any] = []

    async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:
        self.statements.append(statement)
        return await self.session.execute(statement, *args, **kwargs)


def _walk_plan(node: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    if isinstance(node, dict):
        found.append(node)
        for value in node.values():
            found.extend(_walk_plan(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(_walk_plan(value))
    return found


def _has_tenant_predicate(node: Any) -> bool:
    if isinstance(node, dict):
        for field in ("Filter", "Index Cond", "Recheck Cond"):
            value = node.get(field)
            if isinstance(value, str) and "tenant_id" in value.lower():
                return True
        return any(_has_tenant_predicate(value) for value in node.values())
    if isinstance(node, list):
        return any(_has_tenant_predicate(value) for value in node)
    return False


def _cost_summary_plan(tenant_id: uuid.UUID) -> list[Any]:
    async def go() -> list[Any]:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with create_sessionmaker(engine)() as session:
                recorder = _RecordingSession(session)
                await factory_usage.cost_summary(
                    cast(AsyncSession, recorder),
                    days=30,
                    tenant_id=tenant_id,
                )
                statement = recorder.statements[-1]
                compiled = statement.compile(
                    dialect=postgresql.dialect(),
                    compile_kwargs={"literal_binds": True},
                )
                result = await session.execute(
                    text("EXPLAIN (FORMAT JSON) " + str(compiled))
                )
                raw = result.scalar_one()
                return json.loads(raw) if isinstance(raw, str) else raw
        finally:
            await engine.dispose()

    return asyncio.run(go())


def _money(value: object) -> Decimal:
    return Decimal(str(value))


def _days_ago(days: float) -> datetime:
    return datetime.now(UTC) - timedelta(days=days)


def test_cost_summary_exact_totals_for_merged_failed_retried_and_unpriced_tickets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        _platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-exact")
        merged_lineage = _seed_lineage(
            agent, conversation="issue-101", repo=REPO, pr_number=5101, status="merged"
        )
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=101,
            lineage_id=merged_lineage,
            runs=[{"created_at": _days_ago(5), "cost": Decimal("2.00")}],
        )
        # A failed run whose pull request was merged later; the ticket is an
        # older unlinked row whose PR is resolved from its conversation/repo.
        _seed_lineage(
            agent, conversation="issue-102", repo=REPO, pr_number=5102, status="merged"
        )
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=102,
            conversation="issue-102",
            repo=REPO.upper(),
            runs=[
                {
                    "created_at": _days_ago(3),
                    "status": "failed",
                    "terminal_cause": "runner_escalated",
                    "cost": Decimal("1.00"),
                }
            ],
        )
        # A second unlinked ticket resolving to the same lineage must not count
        # that pull request twice.
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=103,
            conversation="issue-102",
            repo=REPO.upper(),
            runs=[{"created_at": _days_ago(2), "status": "queued"}],
        )
        open_lineage = _seed_lineage(
            agent, conversation="issue-104", repo=REPO, pr_number=5104, status="open"
        )
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=104,
            lineage_id=open_lineage,
            runs=[
                {
                    "created_at": _days_ago(20),
                    "status": "failed",
                    "terminal_cause": "runner_escalated",
                    "cost": Decimal("1.50"),
                },
                {"created_at": _days_ago(2), "cost": Decimal("0.50")},
            ],
        )
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=105,
            runs=[{"created_at": _days_ago(1), "cost": None, "tokens": 5}],
        )
        # First admitted 40 days ago: belongs to that older period, so neither
        # this run nor its later run counts in the 30-day window.
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=106,
            runs=[
                {"created_at": _days_ago(40), "cost": Decimal("10.00")},
                {"created_at": _days_ago(1), "cost": Decimal("100.00")},
            ],
        )

        body = _summary(client, owner_a.headers(), days=30)
        assert body["days"] == 30
        assert body["tickets"] == 5
        assert body["pull_requests"] == 3
        assert body["merged_pull_requests"] == 2
        assert _money(body["total_estimated_cost_usd"]) == Decimal("5.00")
        assert _money(body["average_per_merged_pull_request_usd"]) == Decimal("2.50")
        assert body["incomplete_cost_tickets"] == 1


def test_cost_summary_empty_period_returns_zero_total_and_null_average(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        _platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-empty")
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=201,
            runs=[{"created_at": _days_ago(40), "cost": Decimal("9.00")}],
        )

        body = _summary(client, owner_a.headers(), days=30)
        assert body["tickets"] == 0
        assert body["pull_requests"] == 0
        assert body["merged_pull_requests"] == 0
        assert _money(body["total_estimated_cost_usd"]) == Decimal("0")
        assert body["average_per_merged_pull_request_usd"] is None
        assert body["incomplete_cost_tickets"] == 0


def test_cost_summary_all_unpriced_period_reports_incomplete_tickets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        _platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-unpriced")
        lineage = _seed_lineage(
            agent, conversation="issue-301", repo=REPO, pr_number=5301, status="merged"
        )
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=301,
            lineage_id=lineage,
            runs=[{"created_at": _days_ago(1), "cost": None, "tokens": 25}],
        )

        body = _summary(client, owner_a.headers(), days=30)
        assert body["tickets"] == 1
        assert body["pull_requests"] == 1
        assert body["merged_pull_requests"] == 1
        assert _money(body["total_estimated_cost_usd"]) == Decimal("0")
        assert _money(body["average_per_merged_pull_request_usd"]) == Decimal("0.00")
        assert body["incomplete_cost_tickets"] == 1


def test_cost_summary_keeps_a_priced_ticket_complete_with_a_model_free_recovery_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        _platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-recovery")
        _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=350,
            runs=[
                {"created_at": _days_ago(3), "cost": Decimal("3.00")},
                {
                    "created_at": _days_ago(1),
                    "execution_kind": "publication_recovery",
                },
            ],
        )

        body = _summary(client, owner_a.headers(), days=30)
        assert body["tickets"] == 1
        assert body["pull_requests"] == 0
        assert body["merged_pull_requests"] == 0
        assert _money(body["total_estimated_cost_usd"]) == Decimal("3.00")
        assert body["average_per_merged_pull_request_usd"] is None
        assert body["incomplete_cost_tickets"] == 0


@pytest.mark.parametrize(
    ("run", "marks", "incomplete"),
    [
        pytest.param({"cost": Decimal("3.00")}, ["open:a", "closed:a"], 0, id="every-turn-closed"),
        # A CI fix is a second turn of the run, and its sandbox died.
        pytest.param({"cost": Decimal("3.00")}, ["open:a", "closed:a", "open:b"], 1, id="one-lost"),
        pytest.param({"cost": Decimal("3.00")}, ["closed:a", "open:a"], 0, id="open-came-late"),
        pytest.param(
            {"cost": Decimal("3.00")}, ["open:a", "closed:a", "open:a"], 0, id="open-came-twice"
        ),
        pytest.param({}, ["open:a"], 1, id="only-turn-lost"),
        # No usage arrived, and a marker is not usage.
        pytest.param({}, ["closed:a", "open:a"], 1, id="nothing-reported"),
    ],
)
def test_cost_summary_reads_turn_markers_as_no_usage_and_an_open_turn_as_incomplete(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    run: dict[str, object],
    marks: list[str],
    incomplete: int,
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        _platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-markers")
        work_item_id = _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=351,
            runs=[{"created_at": _days_ago(3), **run}],
        )

        async def mark(session: AsyncSession) -> None:
            request_id = await session.scalar(
                select(ExecutionRequest.id).where(ExecutionRequest.work_item_id == work_item_id)
            )
            assert request_id is not None
            for turn_id in marks:
                assert await factory_usage.record_usage(
                    session,
                    request_id=request_id,
                    body=factory_usage.UsageReport(turn_id=turn_id, models=[]),
                    price_book=factory_usage._NoPriceBook(),
                )

        pe.with_session(mark)

        body = _summary(client, owner_a.headers(), days=30)
        assert body["incomplete_cost_tickets"] == incomplete
        assert _money(body["total_estimated_cost_usd"]) == run.get("cost", Decimal(0))
        # The ticket's own view says the same.
        usage = client.get(f"/work-items/{work_item_id}/usage", headers=owner_a.headers()).json()
        assert usage["cost_complete"] is (incomplete == 0)


def test_the_card_total_is_the_sum_of_the_ticket_totals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Work card and one ticket's own total may never tell two stories."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        _platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-agreement")
        tickets = {
            _seed_ticket(
                agent,
                tenant_id=owner_a.tenant_id,
                issue_number=353,
                runs=[
                    {"created_at": _days_ago(4), "cost": Decimal("5.06")},
                    {"created_at": _days_ago(3), "cost": Decimal("5.30")},
                    {"created_at": _days_ago(2), "execution_kind": "publication_recovery"},
                ],
            ): 2,
            _seed_ticket(
                agent,
                tenant_id=owner_a.tenant_id,
                issue_number=354,
                runs=[{"created_at": _days_ago(1), "cost": Decimal("0.18")}],
            ): 1,
        }

        total = Decimal(0)
        for work_item_id, runs in tickets.items():
            response = client.get(f"/work-items/{work_item_id}/usage", headers=owner_a.headers())
            assert response.status_code == 200, response.text
            usage = response.json()
            assert usage["runs"] == runs
            assert usage["cost_complete"] is True
            total += _money(usage["estimated_cost_usd"])

        body = _summary(client, owner_a.headers(), days=30)
        assert body["tickets"] == 2
        assert total == _money(body["total_estimated_cost_usd"]) == Decimal("10.54")
        assert body["incomplete_cost_tickets"] == 0


def test_cost_summary_is_scoped_to_the_callers_tenant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-cost-tenant-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-cost-tenant-b")
        lineage_a = _seed_lineage(
            agent_a, conversation="issue-401", repo=REPO, pr_number=5401, status="merged"
        )
        _seed_ticket(
            agent_a,
            tenant_id=owner_a.tenant_id,
            issue_number=401,
            lineage_id=lineage_a,
            runs=[{"created_at": _days_ago(2), "cost": Decimal("2.00")}],
        )
        lineage_b = _seed_lineage(
            agent_b, conversation="issue-402", repo=REPO, pr_number=5402, status="merged"
        )
        _seed_ticket(
            agent_b,
            tenant_id=owner_b.tenant_id,
            issue_number=402,
            lineage_id=lineage_b,
            runs=[{"created_at": _days_ago(2), "cost": Decimal("50.00")}],
        )
        lineage_legacy = _seed_lineage(
            agent_a, conversation="issue-403", repo=REPO, pr_number=5403, status="merged"
        )
        _seed_ticket(
            agent_a,
            tenant_id=None,
            issue_number=403,
            lineage_id=lineage_legacy,
            runs=[{"created_at": _days_ago(2), "cost": Decimal("10.00")}],
        )

        a = _summary(client, owner_a.headers(), days=30)
        assert (a["tickets"], a["pull_requests"], a["merged_pull_requests"]) == (1, 1, 1)
        assert _money(a["total_estimated_cost_usd"]) == Decimal("2.00")
        assert _money(a["average_per_merged_pull_request_usd"]) == Decimal("2.00")

        b = _summary(client, owner_b.headers(), days=30)
        assert (b["tickets"], b["pull_requests"], b["merged_pull_requests"]) == (1, 1, 1)
        assert _money(b["total_estimated_cost_usd"]) == Decimal("50.00")
        assert _money(b["average_per_merged_pull_request_usd"]) == Decimal("50.00")

        # Platform key and login-code admin keep installation-wide visibility.
        for admin_headers in (platform, login_code):
            admin = _summary(client, admin_headers, days=30)
            assert (
                admin["tickets"],
                admin["pull_requests"],
                admin["merged_pull_requests"],
            ) == (3, 3, 3)
            assert _money(admin["total_estimated_cost_usd"]) == Decimal("62.00")
            assert _money(admin["average_per_merged_pull_request_usd"]) == Decimal("20.67")


def test_cost_summary_route_validation_no_shadowing_and_started_without_usage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        _owner_b,
        platform,
        _login,
        _github,
    ):
        agent = _seed_agent(owner_a.tenant_id, "acme-cost-route")
        ticket = _seed_ticket(
            agent,
            tenant_id=owner_a.tenant_id,
            issue_number=501,
            runs=[{"created_at": _days_ago(1)}],
        )

        body = _summary(client, platform, days=30)
        assert body["tickets"] == 1
        assert body["incomplete_cost_tickets"] == 1
        assert body["average_per_merged_pull_request_usd"] is None

        assert client.get(f"/work-items/{ticket}", headers=platform).status_code == 200
        for days in (1, 365):
            assert _summary(client, platform, days=days)["days"] == days
        for days in (0, 366):
            assert (
                client.get(
                    "/work-items/cost-summary", headers=platform, params={"days": days}
                ).status_code
                == 422
            )
        assert client.get("/work-items/cost-summary", params={"days": 30}).status_code == 401


def test_cost_summary_query_uses_shared_tenant_scoped_period_cte_without_cartesian_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        _platform,
        _login,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-cost-cte-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-cost-cte-b")
        # First admitted 40 days ago: the later run must not move it into the period.
        _seed_ticket(
            agent_a,
            tenant_id=owner_a.tenant_id,
            issue_number=601,
            runs=[
                {"created_at": _days_ago(40), "cost": Decimal("100.00")},
                {"created_at": _days_ago(1), "cost": Decimal("100.00")},
            ],
        )
        # First admitted inside the period: every later run counts with it.
        _seed_ticket(
            agent_a,
            tenant_id=owner_a.tenant_id,
            issue_number=602,
            runs=[
                {"created_at": _days_ago(20), "cost": Decimal("3.00")},
                {"created_at": _days_ago(1), "cost": Decimal("1.00")},
            ],
        )
        _seed_ticket(
            agent_b,
            tenant_id=owner_b.tenant_id,
            issue_number=603,
            runs=[{"created_at": _days_ago(2), "cost": Decimal("50.00")}],
        )

        body = _summary(client, owner_a.headers(), days=30)
        assert body["tickets"] == 1
        assert _money(body["total_estimated_cost_usd"]) == Decimal("4.00")

        plan = _cost_summary_plan(owner_a.tenant_id)
        assert len(plan) == 1
        plan_nodes = _walk_plan(plan[0]["Plan"])
        producers = [
            node
            for node in plan_nodes
            if node.get("Subplan Name") == "CTE period"
        ]
        assert len(producers) == 1
        assert _has_tenant_predicate(producers[0])
        period_scans = [
            node
            for node in plan_nodes
            if node.get("CTE Name") == "period"
        ]
        # Every downstream aggregate reuses the one materialized period CTE.
        assert len(period_scans) >= 2
