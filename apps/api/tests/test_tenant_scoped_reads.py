"""Tenant scoping on administrative read routes for principal console sessions.

Every route under ``require_api_key`` / ``require_administrator`` accepts the
platform key, a platform-key-minted login-code console session, and an OIDC
principal-bound console session. A principal-bound session belongs to one
tenant and must never list, load, project, or observe another tenant's rows or
legacy ``tenant_id IS NULL`` / unowned rows. The platform key and login-code
sessions keep full cross-tenant administrative visibility.

All tests run against real PostgreSQL, real Valkey, and real RustFS without
artificial sleeps. Placeholder identifiers only.
"""

from __future__ import annotations

import asyncio
import io
import json
import uuid
import zipfile
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import personal_enrollment_support as enrollment
import personal_execution_support as pe
import pytest
import redis
from curie_api import hook_source_admin, workitem_outcomes
from curie_api.auth import CONSOLE_SESSION_COOKIE
from curie_api.config import get_settings
from curie_api.deps import get_langfuse, get_pod_lister, get_pod_log_reader
from curie_api.github_app import _RESOLVERS
from curie_api.models import (
    ActionStatus,
    AgentAction,
    Approval,
    ApprovalStatus,
    Deployment,
    Environment,
    ExecutionRequest,
    HookRun,
    Publication,
    PublicationCandidateGroup,
    RemediationBreaker,
    RemediationNomination,
    RemediationNominationSubmission,
    RemediationPolicy,
    RemediationPolicyGeneration,
    RemediationQualification,
    RemediationQualificationVerifierRun,
    WorkItem,
    WorkspaceRecoveryCheckpoint,
    WorkspaceRecoveryGroup,
)
from curie_internal.keyspace import THREAD_RESET_RESULT_PREFIX
from curie_test_support.valkey import connect_or_skip
from fastapi.testclient import TestClient
from forge_fakes.github import (
    INSTALLATION_ID,
    REPO,
    REPO_ID,
    GitHubRepositoryFake,
    fake_installation_tokens,
    forges_document,
    forges_env_json,
)
from personal_enrollment_support import FakeCustodyStore, Owner
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

API_KEY_HEADER = "X-API-Key"
UNKNOWN_ID = uuid.UUID("00000000-0000-4000-8000-000000000000")

pytestmark = pytest.mark.usefixtures("clean_db")


def _login_code_headers(client: TestClient, platform_headers: dict[str, str]) -> dict[str, str]:
    minted = client.post(
        "/console/login-codes", json={"subject": "U0ADMIN1"}, headers=platform_headers
    )
    assert minted.status_code == 201, minted.text
    exchanged = client.post("/console/session", json={"code": minted.json()["code"]})
    assert exchanged.status_code == 200, exchanged.text
    token = exchanged.cookies.get(CONSOLE_SESSION_COOKIE)
    assert token
    client.cookies.clear()
    return {"Cookie": f"{CONSOLE_SESSION_COOKIE}={token}", "Origin": enrollment.ORIGIN}


def _minimal_bundle_bytes(*, with_hooks: bool = False) -> bytes:
    buf = io.BytesIO()
    manifest: dict[str, Any] = {
        "name": "acme-bot",
        "version": "1.0.0",
        "description": "Acme test bundle",
    }
    if with_hooks:
        manifest["triggers"] = [
            {
                "type": "cron",
                "name": "nightly",
                "schedule": "0 3 * * *",
                "prompt": "Run nightly check.",
            },
            {
                "type": "webhook",
                "wake": True,
                "name": "wake-hook",
                "path": "/inbound",
                "prompt": "Handle wake.",
            },
        ]
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(".claude-plugin/plugin.json", json.dumps(manifest))
        zf.writestr("CLAUDE.md", "# Acme Bot\n")
    return buf.getvalue()


def _seed_agent(tenant_id: uuid.UUID, name: str) -> uuid.UUID:
    agent_id = uuid.uuid4()
    pe.rows(
        "INSERT INTO curie.agents (id, tenant_id, name, repo_full_name) "
        "VALUES (:id, :tenant, :name, :repo)",
        {"id": agent_id, "tenant": tenant_id, "name": name, "repo": REPO},
    )
    return agent_id


def _seed_work_item(
    agent_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
    issue_number: int,
) -> tuple[uuid.UUID, uuid.UUID]:
    work_item_id = uuid.uuid4()
    request_id = uuid.uuid4()

    async def body(session: AsyncSession) -> None:
        item = WorkItem(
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
            repository_path=REPO,
            code_host_installation_id=INSTALLATION_ID,
            agent_id=agent_id,
            conversation_id=f"issue-{issue_number}",
        )
        req = ExecutionRequest(
            id=request_id,
            work_item_id=work_item_id,
            tenant_id=tenant_id,
            model_auth_mode="service",
            sequence=1,
            objective="Investigate tenant isolation",
            requester="U0EXAMPLE1",
            reply_kind="github",
            reply_address=REPO,
            reply_conversation_id=f"issue-{issue_number}",
            status="queued",
            wait_deadline=None,
        )
        session.add_all([item, req])
        await session.commit()

    pe.with_session(body)
    return work_item_id, request_id


@contextmanager
def _two_tenant_stack(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    extra_env: dict[str, str] | None = None,
) -> Iterator[
    tuple[
        TestClient,
        Owner,
        Owner,
        dict[str, str],
        dict[str, str],
        GitHubRepositoryFake,
    ]
]:
    github = GitHubRepositoryFake()
    fake_installation_tokens(monkeypatch)
    forges = forges_env_json(forges_document(), tmp_path)
    _RESOLVERS.clear()
    env = {"CURIE_FORGES": forges, **(extra_env or {})}
    with (
        enrollment.identity_provider() as idp,
        enrollment.environment(env),
        enrollment.enrollment_app(FakeCustodyStore()) as client,
    ):
        # Patch app's http_client transport so any GitHub lookup hits the fake.
        orig_client = client.app.state.http_client  # type: ignore[attr-defined]
        fake_http = httpx.AsyncClient(transport=httpx.MockTransport(github.handle))
        client.app.state.http_client = fake_http  # type: ignore[attr-defined]
        try:
            platform = {API_KEY_HEADER: get_settings().api_key}
            login_code = _login_code_headers(client, platform)
            tenant_a = enrollment.seed_tenant()
            tenant_b = enrollment.seed_tenant()
            owner_a = enrollment.seed_owner(tenant_a, issuer=idp.issuer)
            owner_b = enrollment.seed_owner(tenant_b, issuer=idp.issuer)
            yield client, owner_a, owner_b, platform, login_code, github
        finally:
            client.app.state.http_client = orig_client  # type: ignore[attr-defined]
            pe.with_session(lambda _s: fake_http.aclose())


def _assert_same_404(foreign_resp: httpx.Response, unknown_resp: httpx.Response) -> None:
    assert unknown_resp.status_code == 404, unknown_resp.text
    assert foreign_resp.status_code == 404, foreign_resp.text
    assert foreign_resp.json() == unknown_resp.json()
    if "cache-control" in unknown_resp.headers:
        assert foreign_resp.headers.get("cache-control") == unknown_resp.headers["cache-control"]


def test_work_items_list_detail_usage_and_retry_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET /work-items, /{id}, /{id}/usage, and POST /{id}/retry scope by caller tenant
    before loading/projecting, and hide NULL-tenant legacy rows from principal sessions."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-factory-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-factory-b")
        item_a, _ = _seed_work_item(agent_a, tenant_id=owner_a.tenant_id, issue_number=101)
        item_b, _ = _seed_work_item(agent_b, tenant_id=owner_b.tenant_id, issue_number=102)
        legacy_null_item, _ = _seed_work_item(agent_a, tenant_id=None, issue_number=103)

        # List: principal B sees only item_b; principal A sees only item_a (not legacy NULL);
        # platform key and login-code admin session see all three.
        list_b = client.get("/work-items", headers=owner_b.headers())
        assert list_b.status_code == 200, list_b.text
        assert [row["id"] for row in list_b.json()["items"]] == [str(item_b)]

        list_a = client.get("/work-items", headers=owner_a.headers())
        assert list_a.status_code == 200, list_a.text
        assert [row["id"] for row in list_a.json()["items"]] == [str(item_a)]

        # Filtering by a foreign agent_id returns the exact same 404 as an unknown agent_id.
        _assert_same_404(
            client.get(f"/work-items?agent_id={agent_a}", headers=owner_b.headers()),
            client.get(f"/work-items?agent_id={UNKNOWN_ID}", headers=owner_b.headers()),
        )

        # Platform key and login-code session keep full visibility including NULL-tenant legacy row.
        for admin_headers in (platform, login_code):
            admin_list = client.get("/work-items", headers=admin_headers)
            assert admin_list.status_code == 200, admin_list.text
            ids = {row["id"] for row in admin_list.json()["items"]}
            assert {str(item_a), str(item_b), str(legacy_null_item)} <= ids

        # Detail: principal B cannot fetch item_a or legacy NULL item; must not project (_views).
        projected: list[list[uuid.UUID]] = []
        real_views = workitem_outcomes._views

        async def spy_views(session: AsyncSession, items: Any, settings: Any) -> Any:
            projected.append([it.id for it in items])
            return await real_views(session, items, settings)

        monkeypatch.setattr(workitem_outcomes, "_views", spy_views)

        unknown_detail = client.get(f"/work-items/{UNKNOWN_ID}", headers=owner_b.headers())
        foreign_detail = client.get(f"/work-items/{item_a}", headers=owner_b.headers())
        null_detail_a = client.get(f"/work-items/{legacy_null_item}", headers=owner_a.headers())
        null_detail_b = client.get(f"/work-items/{legacy_null_item}", headers=owner_b.headers())
        _assert_same_404(foreign_detail, unknown_detail)
        _assert_same_404(null_detail_a, unknown_detail)
        _assert_same_404(null_detail_b, unknown_detail)
        # Foreign and NULL-tenant reads returned 404 before projection ran.
        assert projected == []

        # Liveness: owner A reads item_a; platform key reads item_a and legacy NULL item.
        assert client.get(f"/work-items/{item_a}", headers=owner_a.headers()).status_code == 200
        assert client.get(f"/work-items/{legacy_null_item}", headers=platform).status_code == 200
        assert client.get(f"/work-items/{legacy_null_item}", headers=login_code).status_code == 200

        # Usage sub-route: 404 matches unknown id for foreign and NULL-tenant rows.
        unknown_usage = client.get(f"/work-items/{UNKNOWN_ID}/usage", headers=owner_b.headers())
        _assert_same_404(
            client.get(f"/work-items/{item_a}/usage", headers=owner_b.headers()), unknown_usage
        )
        _assert_same_404(
            client.get(f"/work-items/{legacy_null_item}/usage", headers=owner_a.headers()),
            unknown_usage,
        )
        assert (
            client.get(f"/work-items/{item_a}/usage", headers=owner_a.headers()).status_code == 200
        )
        assert (
            client.get(f"/work-items/{legacy_null_item}/usage", headers=platform).status_code == 200
        )

        # Retry route on the same router: 404 identical to unknown id for foreign & NULL-tenant.
        retry_body = {
            "request_id": str(uuid.uuid4()),
            "expected_version": 1,
            "reason": "test dry run",
            "dry_run": True,
        }
        unknown_retry = client.post(
            f"/work-items/{UNKNOWN_ID}/retry", json=retry_body, headers=owner_b.headers()
        )
        _assert_same_404(
            client.post(f"/work-items/{item_a}/retry", json=retry_body, headers=owner_b.headers()),
            unknown_retry,
        )
        _assert_same_404(
            client.post(
                f"/work-items/{legacy_null_item}/retry", json=retry_body, headers=owner_a.headers()
            ),
            unknown_retry,
        )
        # Owner A reaches the work item's domain check (409 active/no_failed, not 404).
        own_retry = client.post(
            f"/work-items/{item_a}/retry", json=retry_body, headers=owner_a.headers()
        )
        assert own_retry.status_code == 409, own_retry.text


def test_work_item_recovery_and_publication_candidates_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Per-work-item sub-routes under /recovery and /publication-candidates scope by tenant."""

    extra = {
        "CURIE_WORKSPACE_RECOVERY_ENABLED": "true",
        "CURIE_WORKSPACE_RECOVERY_MAX_BYTES": "10485760",
        "GITHUB_REPO_ALLOWLIST": REPO,
    }
    with _two_tenant_stack(tmp_path, monkeypatch, extra_env=extra) as (
        client,
        owner_a,
        owner_b,
        platform,
        _login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-rec-a")
        item_a, req_a = _seed_work_item(agent_a, tenant_id=owner_a.tenant_id, issue_number=201)
        null_item, _ = _seed_work_item(agent_a, tenant_id=None, issue_number=202)
        checkpoint_id = uuid.uuid4()
        now = datetime.now(UTC)

        async def seed_rows(session: AsyncSession) -> None:
            session.add(
                WorkspaceRecoveryGroup(
                    work_item_id=item_a,
                    repository_provider="github",
                    repository_host="github.com",
                    repository_project_id=str(REPO_ID),
                    repository_path=REPO,
                    base_commit="a" * 40,
                    target_branch="main",
                )
            )
            await session.flush()
            session.add(
                WorkspaceRecoveryCheckpoint(
                    id=checkpoint_id,
                    work_item_id=item_a,
                    source_request_id=req_a,
                    runtime_epoch=1,
                    dispatch_generation=1,
                    idempotency_key=f"cp-{checkpoint_id}",
                    content_sha256="b" * 64,
                    status="complete",
                    capture_deadline=now + timedelta(hours=1),
                    staging_expires_at=now + timedelta(hours=1),
                    completed_at=now,
                    expires_at=now + timedelta(days=1),
                )
            )
            session.add(
                PublicationCandidateGroup(
                    work_item_id=item_a,
                    repository_provider="github",
                    repository_host="github.com",
                    repository_project_id=str(REPO_ID),
                    repository_path=REPO,
                    base_commit="a" * 40,
                    target_branch="main",
                    base_sha256="c" * 64,
                )
            )
            await session.commit()

        pe.with_session(seed_rows)

        # Workspace recovery list, detail, and object download
        _assert_same_404(
            client.get(f"/work-items/{item_a}/recovery", headers=owner_b.headers()),
            client.get(f"/work-items/{UNKNOWN_ID}/recovery", headers=owner_b.headers()),
        )
        _assert_same_404(
            client.get(f"/work-items/{null_item}/recovery", headers=owner_a.headers()),
            client.get(f"/work-items/{UNKNOWN_ID}/recovery", headers=owner_a.headers()),
        )
        assert (
            client.get(f"/work-items/{item_a}/recovery", headers=owner_a.headers()).status_code
            == 200
        )
        assert client.get(f"/work-items/{null_item}/recovery", headers=platform).status_code == 200

        _assert_same_404(
            client.get(
                f"/work-items/{item_a}/recovery/{checkpoint_id}", headers=owner_b.headers()
            ),
            client.get(
                f"/work-items/{UNKNOWN_ID}/recovery/{checkpoint_id}", headers=owner_b.headers()
            ),
        )
        assert (
            client.get(
                f"/work-items/{item_a}/recovery/{checkpoint_id}", headers=owner_a.headers()
            ).status_code
            == 200
        )

        _assert_same_404(
            client.get(
                f"/work-items/{item_a}/recovery/{checkpoint_id}/objects/manifest",
                headers=owner_b.headers(),
            ),
            client.get(
                f"/work-items/{UNKNOWN_ID}/recovery/{checkpoint_id}/objects/manifest",
                headers=owner_b.headers(),
            ),
        )

        # Publication candidates
        _assert_same_404(
            client.get(f"/work-items/{item_a}/publication-candidates", headers=owner_b.headers()),
            client.get(
                f"/work-items/{UNKNOWN_ID}/publication-candidates", headers=owner_b.headers()
            ),
        )
        _assert_same_404(
            client.get(
                f"/work-items/{null_item}/publication-candidates", headers=owner_a.headers()
            ),
            client.get(
                f"/work-items/{UNKNOWN_ID}/publication-candidates", headers=owner_a.headers()
            ),
        )
        assert (
            client.get(
                f"/work-items/{item_a}/publication-candidates", headers=owner_a.headers()
            ).status_code
            == 200
        )
        assert (
            client.get(
                f"/work-items/{null_item}/publication-candidates", headers=platform
            ).status_code
            == 200
        )


def test_agents_and_agent_subroutes_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET /agents and every per-agent/version/bundle/access-policy read route scope by tenant."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-agent-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-agent-b")

        # Create a version + upload a bundle for agent_a via platform key.
        ver = client.post(
            f"/agents/{agent_a}/versions",
            json={"version_label": "1.0.0", "created_by": "test"},
            headers=platform,
        )
        assert ver.status_code == 201, ver.text
        version_id = ver.json()["id"]
        uploaded = client.put(
            f"/agents/{agent_a}/versions/{version_id}/bundle",
            files={"file": ("bundle.zip", _minimal_bundle_bytes(), "application/zip")},
            headers=platform,
        )
        assert uploaded.status_code == 201, uploaded.text

        # GET /agents
        list_b = client.get("/agents", headers=owner_b.headers())
        assert list_b.status_code == 200, list_b.text
        assert [row["id"] for row in list_b.json()] == [str(agent_b)]
        for admin in (platform, login_code):
            assert {row["id"] for row in client.get("/agents", headers=admin).json()} >= {
                str(agent_a),
                str(agent_b),
            }

        # Per-agent routes
        for suffix in (
            "",
            "/hook-secret",
            "/channels/approvers",
            "/versions",
            "/connectors",
            "/access-policy",
        ):
            _assert_same_404(
                client.get(f"/agents/{agent_a}{suffix}", headers=owner_b.headers()),
                client.get(f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers()),
            )
            own = client.get(f"/agents/{agent_a}{suffix}", headers=owner_a.headers())
            assert own.status_code == 200, (suffix, own.text)

        # Version sub-routes (connectors, files, bundle download)
        for suffix in (
            f"/versions/{version_id}/connectors?release=r&namespace=ns&app_name=app",
            f"/versions/{version_id}/files",
            f"/versions/{version_id}/bundle",
        ):
            _assert_same_404(
                client.get(f"/agents/{agent_a}{suffix}", headers=owner_b.headers()),
                client.get(f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers()),
            )
            own = client.get(f"/agents/{agent_a}{suffix}", headers=owner_a.headers())
            assert own.status_code == 200, (suffix, own.text)


def test_deployments_and_publications_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET /deployments, /deployments/{id}, /publications, /publications/{id} scope by tenant."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-dep-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-dep-b")

        ver_a = client.post(
            f"/agents/{agent_a}/versions",
            json={"version_label": "1.0.0", "created_by": "test"},
            headers=platform,
        ).json()["id"]
        ver_b = client.post(
            f"/agents/{agent_b}/versions",
            json={"version_label": "1.0.0", "created_by": "test"},
            headers=platform,
        ).json()["id"]

        dep_a = uuid.uuid4()
        dep_b = uuid.uuid4()
        pub_a = uuid.uuid4()
        pub_b = uuid.uuid4()

        async def seed(session: AsyncSession) -> None:
            session.add_all(
                [
                    Deployment(
                        id=dep_a,
                        tenant_id=owner_a.tenant_id,
                        agent_id=agent_a,
                        version_id=uuid.UUID(ver_a),
                        environment=Environment.dev,
                        status="active",
                    ),
                    Deployment(
                        id=dep_b,
                        tenant_id=owner_b.tenant_id,
                        agent_id=agent_b,
                        version_id=uuid.UUID(ver_b),
                        environment=Environment.dev,
                        status="active",
                    ),
                ]
            )
            appr_a = Approval(
                id=uuid.uuid4(),
                agent_id=agent_a,
                conversation_id="conv-a",
                author="U0EXAMPLE1",
                summary="pub a",
                reply_kind="slack",
                reply_channel="C0EXAMPLE1",
                dedupe_key=f"dedupe-pub-a-{uuid.uuid4()}",
                status=ApprovalStatus.pending,
            )
            appr_b = Approval(
                id=uuid.uuid4(),
                agent_id=agent_b,
                conversation_id="conv-b",
                author="U0EXAMPLE2",
                summary="pub b",
                reply_kind="slack",
                reply_channel="C0EXAMPLE2",
                dedupe_key=f"dedupe-pub-b-{uuid.uuid4()}",
                status=ApprovalStatus.pending,
            )
            session.add_all([appr_a, appr_b])
            await session.flush()
            session.add_all(
                [
                    Publication(
                        id=pub_a,
                        approval_id=appr_a.id,
                        deployment_id=dep_a,
                        repo_full_name=REPO,
                        status="succeeded",
                        base_sha="a" * 40,
                        changed_paths=["README.md"],
                        title="Tenant A PR",
                        body="Body A",
                        reply_kind="slack",
                        reply_channel="C0EXAMPLE1",
                    ),
                    Publication(
                        id=pub_b,
                        approval_id=appr_b.id,
                        deployment_id=dep_b,
                        repo_full_name=REPO,
                        status="succeeded",
                        base_sha="b" * 40,
                        changed_paths=["README.md"],
                        title="Tenant B PR",
                        body="Body B",
                        reply_kind="slack",
                        reply_channel="C0EXAMPLE2",
                    ),
                ]
            )
            await session.commit()

        pe.with_session(seed)

        # Deployments
        assert [
            row["id"] for row in client.get("/deployments", headers=owner_b.headers()).json()
        ] == [str(dep_b)]
        assert (
            client.get(f"/deployments?agent_id={agent_a}", headers=owner_b.headers()).json() == []
        )
        _assert_same_404(
            client.get(f"/deployments/{dep_a}", headers=owner_b.headers()),
            client.get(f"/deployments/{UNKNOWN_ID}", headers=owner_b.headers()),
        )
        assert client.get(f"/deployments/{dep_a}", headers=owner_a.headers()).status_code == 200
        for admin in (platform, login_code):
            assert {row["id"] for row in client.get("/deployments", headers=admin).json()} >= {
                str(dep_a),
                str(dep_b),
            }

        # Publications
        assert [
            row["id"] for row in client.get("/publications", headers=owner_b.headers()).json()
        ] == [str(pub_b)]
        _assert_same_404(
            client.get(f"/publications/{pub_a}", headers=owner_b.headers()),
            client.get(f"/publications/{UNKNOWN_ID}", headers=owner_b.headers()),
        )
        assert client.get(f"/publications/{pub_a}", headers=owner_a.headers()).status_code == 200
        for admin in (platform, login_code):
            assert {row["id"] for row in client.get("/publications", headers=admin).json()} >= {
                str(pub_a),
                str(pub_b),
            }


def test_approvals_and_actions_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """GET /approvals, /approvals/{id}, /approvals/{id}/audit, GET /actions, /actions/{id},
    and /actions/{id}/audit scope by tenant and hide agentless rows from principals."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-appr-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-appr-b")

        appr_a = uuid.uuid4()
        appr_b = uuid.uuid4()
        appr_null = uuid.uuid4()
        act_a = uuid.uuid4()
        act_b = uuid.uuid4()
        act_null = uuid.uuid4()

        async def seed(session: AsyncSession) -> None:
            session.add_all(
                [
                    Approval(
                        id=appr_a,
                        agent_id=agent_a,
                        conversation_id="conv-a",
                        author="U0EXAMPLE1",
                        summary="a",
                        reply_kind="slack",
                        reply_channel="C0EXAMPLE1",
                        dedupe_key=f"ap-a-{uuid.uuid4()}",
                        status=ApprovalStatus.pending,
                    ),
                    Approval(
                        id=appr_b,
                        agent_id=agent_b,
                        conversation_id="conv-b",
                        author="U0EXAMPLE2",
                        summary="b",
                        reply_kind="slack",
                        reply_channel="C0EXAMPLE2",
                        dedupe_key=f"ap-b-{uuid.uuid4()}",
                        status=ApprovalStatus.pending,
                    ),
                    Approval(
                        id=appr_null,
                        agent_id=None,
                        conversation_id="conv-null",
                        author="U0EXAMPLE3",
                        summary="unowned",
                        reply_kind="slack",
                        reply_channel="C0EXAMPLE3",
                        dedupe_key=f"ap-null-{uuid.uuid4()}",
                        status=ApprovalStatus.pending,
                    ),
                    AgentAction(
                        id=act_a,
                        agent_id=agent_a,
                        conversation_id="conv-a",
                        call_id="call-a",
                        tool="mcp__acme__act",
                        dedupe_key=f"act-a-{uuid.uuid4()}",
                        status=ActionStatus.succeeded,
                    ),
                    AgentAction(
                        id=act_b,
                        agent_id=agent_b,
                        conversation_id="conv-b",
                        call_id="call-b",
                        tool="mcp__acme__act",
                        dedupe_key=f"act-b-{uuid.uuid4()}",
                        status=ActionStatus.succeeded,
                    ),
                    AgentAction(
                        id=act_null,
                        agent_id=None,
                        conversation_id="conv-null",
                        call_id="call-null",
                        tool="mcp__acme__act",
                        dedupe_key=f"act-null-{uuid.uuid4()}",
                        status=ActionStatus.succeeded,
                    ),
                ]
            )
            await session.commit()

        pe.with_session(seed)

        # Approvals
        assert [
            row["id"] for row in client.get("/approvals", headers=owner_b.headers()).json()
        ] == [str(appr_b)]
        assert [
            row["id"] for row in client.get("/approvals", headers=owner_a.headers()).json()
        ] == [str(appr_a)]
        for admin in (platform, login_code):
            assert {row["id"] for row in client.get("/approvals", headers=admin).json()} >= {
                str(appr_a),
                str(appr_b),
                str(appr_null),
            }
        for suffix in ("", "/audit"):
            unknown = client.get(f"/approvals/{UNKNOWN_ID}{suffix}", headers=owner_b.headers())
            _assert_same_404(
                client.get(f"/approvals/{appr_a}{suffix}", headers=owner_b.headers()), unknown
            )
            _assert_same_404(
                client.get(f"/approvals/{appr_null}{suffix}", headers=owner_a.headers()), unknown
            )
            assert (
                client.get(f"/approvals/{appr_a}{suffix}", headers=owner_a.headers()).status_code
                == 200
            )
            assert (
                client.get(f"/approvals/{appr_null}{suffix}", headers=platform).status_code == 200
            )

        # Actions
        assert [row["id"] for row in client.get("/actions", headers=owner_b.headers()).json()] == [
            str(act_b)
        ]
        assert [row["id"] for row in client.get("/actions", headers=owner_a.headers()).json()] == [
            str(act_a)
        ]
        for admin in (platform, login_code):
            assert {row["id"] for row in client.get("/actions", headers=admin).json()} >= {
                str(act_a),
                str(act_b),
                str(act_null),
            }
        for suffix in ("", "/audit"):
            unknown = client.get(f"/actions/{UNKNOWN_ID}{suffix}", headers=owner_b.headers())
            _assert_same_404(
                client.get(f"/actions/{act_a}{suffix}", headers=owner_b.headers()), unknown
            )
            _assert_same_404(
                client.get(f"/actions/{act_null}{suffix}", headers=owner_a.headers()), unknown
            )
            assert (
                client.get(f"/actions/{act_a}{suffix}", headers=owner_a.headers()).status_code
                == 200
            )
            assert client.get(f"/actions/{act_null}{suffix}", headers=platform).status_code == 200


def test_control_memory_and_schedules_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Control, memory, and schedules read routes scope by caller tenant."""

    class _FakeLangfuse:
        def __init__(self) -> None:
            self.calls = 0

        async def query_metrics(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.calls += 1
            return []

        async def list_traces(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.calls += 1
            return []

    fake_lf = _FakeLangfuse()

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        _login_code,
        _github,
    ):
        client.app.dependency_overrides[get_langfuse] = lambda: fake_lf  # type: ignore[attr-defined]
        try:
            agent_a = _seed_agent(owner_a.tenant_id, "acme-ctrl-a")
            agent_b = _seed_agent(owner_b.tenant_id, "acme-ctrl-b")

            # Seed one memory entry for agent_a via platform key
            created_mem = client.post(
                f"/agents/{agent_a}/memory",
                json={"content": "Tenant A secret lesson"},
                headers=platform,
            )
            assert created_mem.status_code == 201, created_mem.text

            # Seed active deployments with scheduled hook bundles for both agents
            for agent_id in (agent_a, agent_b):
                ver_id = client.post(
                    f"/agents/{agent_id}/versions",
                    json={"version_label": "1.0.0", "created_by": "test"},
                    headers=platform,
                ).json()["id"]
                up = client.put(
                    f"/agents/{agent_id}/versions/{ver_id}/bundle",
                    files={
                        "file": (
                            "bundle.zip",
                            _minimal_bundle_bytes(with_hooks=True),
                            "application/zip",
                        )
                    },
                    headers=platform,
                )
                assert up.status_code == 201, up.text
                dep = client.post(
                    "/deployments",
                    json={
                        "agent_id": str(agent_id),
                        "version_id": ver_id,
                        "environment": "dev",
                    },
                    headers=platform,
                )
                assert dep.status_code == 201, dep.text

            # Control routes (thread reset status is tested separately since principal sessions
            # are refused outright across thread keys).
            for suffix in (
                "/kill",
                "/budget",
                "/behavior-packs",
                "/cost",
            ):
                calls_before = fake_lf.calls
                _assert_same_404(
                    client.get(f"/agents/{agent_a}{suffix}", headers=owner_b.headers()),
                    client.get(f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers()),
                )
                assert fake_lf.calls == calls_before
                own = client.get(f"/agents/{agent_a}{suffix}", headers=owner_a.headers())
                assert own.status_code == 200, (suffix, own.text)

            # Memory routes
            for suffix in ("/memory", "/memory/guidance", "/memory/0/provenance"):
                _assert_same_404(
                    client.get(f"/agents/{agent_a}{suffix}", headers=owner_b.headers()),
                    client.get(f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers()),
                )
                own = client.get(f"/agents/{agent_a}{suffix}", headers=owner_a.headers())
                assert own.status_code == 200, (suffix, own.text)

            # Schedules: unfiltered list excludes tenant A; ?agent=<id|name> 404s like unknown.
            sched_b = client.get("/schedules", headers=owner_b.headers())
            assert sched_b.status_code == 200, sched_b.text
            assert [s["agent_id"] for s in sched_b.json()["schedules"]] == [str(agent_b)]

            _assert_same_404(
                client.get(f"/schedules?agent={agent_a}", headers=owner_b.headers()),
                client.get(f"/schedules?agent={UNKNOWN_ID}", headers=owner_b.headers()),
            )
            _assert_same_404(
                client.get("/schedules?agent=acme-ctrl-a", headers=owner_b.headers()),
                client.get("/schedules?agent=no-such-agent", headers=owner_b.headers()),
            )
            assert (
                client.get(f"/schedules?agent={agent_a}", headers=owner_a.headers()).status_code
                == 200
            )
        finally:
            client.app.dependency_overrides.clear()  # type: ignore[attr-defined]


def test_hooks_remediation_and_factory_facts_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hook runs, hook source policy & secrets, wake secrets, remediation policy/breakers,
    verifier runs, remediation nominations, and factory facts scope by caller tenant."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        _login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-hook-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-hook-b")

        ver_a = client.post(
            f"/agents/{agent_a}/versions",
            json={"version_label": "1.0.0", "created_by": "test"},
            headers=platform,
        ).json()["id"]
        up = client.put(
            f"/agents/{agent_a}/versions/{ver_a}/bundle",
            files={
                "file": (
                    "bundle.zip",
                    _minimal_bundle_bytes(with_hooks=True),
                    "application/zip",
                )
            },
            headers=platform,
        )
        assert up.status_code == 201, up.text
        dep = client.post(
            "/deployments",
            json={"agent_id": str(agent_a), "version_id": ver_a, "environment": "dev"},
            headers=platform,
        )
        assert dep.status_code == 201, dep.text

        # Bind a github channel for factory facts on agent_a
        ch = client.post(
            f"/agents/{agent_a}/channels",
            json={
                "kind": "github",
                "address": REPO,
                "trigger_label": "curie-auto",
            },
            headers=platform,
        )
        assert ch.status_code == 201, ch.text

        hook_run_id = uuid.uuid4()
        nom_a = uuid.uuid4()
        nom_b = uuid.uuid4()
        qual_id = uuid.uuid4()
        vrun_id = uuid.uuid4()
        now = datetime.now(UTC)

        async def seed(session: AsyncSession) -> None:
            session.add(
                HookRun(
                    id=hook_run_id,
                    agent_id=agent_a,
                    name="nightly",
                    slot_utc=now,
                    version_id=uuid.UUID(ver_a),
                    source="manual",
                    outcome="ran",
                    started_at=now,
                    ended_at=now,
                )
            )
            session.add(
                RemediationPolicyGeneration(
                    agent_id=agent_a,
                    hook="nightly",
                    generation=1,
                    operation_id=uuid.uuid4(),
                    intent_sha256="a" * 64,
                    document={"actions": []},
                    armed=False,
                    active=True,
                    bound_by="operator:test",
                )
            )
            await session.flush()
            session.add(
                RemediationPolicy(
                    agent_id=agent_a,
                    hook="nightly",
                    generation=1,
                    operation_id=uuid.uuid4(),
                    armed=False,
                    active=True,
                )
            )
            session.add(
                RemediationBreaker(
                    id=uuid.uuid4(),
                    agent_id=agent_a,
                    connector="acme",
                    tool="restart",
                    target="svc-a",
                )
            )
            session.add(
                RemediationQualification(
                    id=qual_id,
                    agent_id=agent_a,
                    connector="acme",
                    tool="restart",
                    connector_digest="sha256:" + "d" * 64,
                    verifier_sha256="e" * 64,
                    reversibility="reversible",
                    recorded_by="operator:test",
                    worst_case="restart pod",
                    evidence={},
                    hook="nightly",
                    action="restart",
                    generation=1,
                )
            )
            await session.flush()
            session.add(
                RemediationQualificationVerifierRun(
                    id=vrun_id,
                    agent_id=agent_a,
                    qualification_id=qual_id,
                    hook="nightly",
                    action="restart",
                    generation=1,
                    verifier_sha256="e" * 64,
                    target="svc-a",
                    started_by="operator:test",
                )
            )
            session.add_all(
                [
                    RemediationNominationSubmission(
                        event_id="evt-a",
                        agent_id=agent_a,
                        hook="nightly",
                        block_sha256="a" * 64,
                    ),
                    RemediationNominationSubmission(
                        event_id="evt-b",
                        agent_id=agent_b,
                        hook="nightly",
                        block_sha256="b" * 64,
                    ),
                ]
            )
            await session.flush()
            session.add_all(
                [
                    RemediationNomination(
                        id=nom_a,
                        agent_id=agent_a,
                        hook="nightly",
                        event_id="evt-a",
                        action="restart",
                        arguments="{}",
                        arguments_sha256="a" * 64,
                        state="received",
                    ),
                    RemediationNomination(
                        id=nom_b,
                        agent_id=agent_b,
                        hook="nightly",
                        event_id="evt-b",
                        action="restart",
                        arguments="{}",
                        arguments_sha256="b" * 64,
                        state="received",
                    ),
                ]
            )
            await session.commit()

        pe.with_session(seed)

        # Hook run
        _assert_same_404(
            client.get(
                f"/agents/{agent_a}/hooks/nightly/runs/{hook_run_id}", headers=owner_b.headers()
            ),
            client.get(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/runs/{hook_run_id}", headers=owner_b.headers()
            ),
        )
        assert (
            client.get(
                f"/agents/{agent_a}/hooks/nightly/runs/{hook_run_id}", headers=owner_a.headers()
            ).status_code
            == 200
        )

        # Hook source policy & secret
        _assert_same_404(
            client.get(
                f"/agents/{agent_a}/hooks/nightly/source-policy", headers=owner_b.headers()
            ),
            client.get(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/source-policy", headers=owner_b.headers()
            ),
        )
        assert (
            client.get(
                f"/agents/{agent_a}/hooks/nightly/source-policy", headers=owner_a.headers()
            ).status_code
            == 200
        )
        _assert_same_404(
            client.get(
                f"/agents/{agent_a}/hooks/nightly/source-policy/secret",
                headers=owner_b.headers(),
            ),
            client.get(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/source-policy/secret",
                headers=owner_b.headers(),
            ),
        )
        # Owner A reaches the hook policy state check (409 source_not_protected, not 404).
        assert (
            client.get(
                f"/agents/{agent_a}/hooks/nightly/source-policy/secret",
                headers=owner_a.headers(),
            ).status_code
            == 409
        )

        # Hook wake secret
        _assert_same_404(
            client.get(
                f"/agents/{agent_a}/hooks/wake-hook/wake-secret", headers=owner_b.headers()
            ),
            client.get(
                f"/agents/{UNKNOWN_ID}/hooks/wake-hook/wake-secret", headers=owner_b.headers()
            ),
        )
        assert (
            client.get(
                f"/agents/{agent_a}/hooks/wake-hook/wake-secret", headers=owner_a.headers()
            ).status_code
            == 200
        )

        # Remediation policy & breakers
        for suffix in (
            "/hooks/nightly/remediation-policy",
            "/hooks/nightly/remediation-policy/breakers",
        ):
            _assert_same_404(
                client.get(f"/agents/{agent_a}{suffix}", headers=owner_b.headers()),
                client.get(f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers()),
            )
            assert (
                client.get(f"/agents/{agent_a}{suffix}", headers=owner_a.headers()).status_code
                == 200
            )

        # Remediation qualification verifier run
        _assert_same_404(
            client.get(
                f"/agents/{agent_a}/remediation-qualifications/{qual_id}/verifier-runs/{vrun_id}",
                headers=owner_b.headers(),
            ),
            client.get(
                f"/agents/{UNKNOWN_ID}/remediation-qualifications/{qual_id}/verifier-runs/{vrun_id}",
                headers=owner_b.headers(),
            ),
        )
        assert (
            client.get(
                f"/agents/{agent_a}/remediation-qualifications/{qual_id}/verifier-runs/{vrun_id}",
                headers=owner_a.headers(),
            ).status_code
            == 200
        )

        # Remediation nominations list & detail
        noms_b = client.get("/remediation-nominations", headers=owner_b.headers())
        assert noms_b.status_code == 200, noms_b.text
        assert [row["id"] for row in noms_b.json()] == [str(nom_b)]
        _assert_same_404(
            client.get(f"/remediation-nominations/{nom_a}", headers=owner_b.headers()),
            client.get(f"/remediation-nominations/{UNKNOWN_ID}", headers=owner_b.headers()),
        )
        assert (
            client.get(f"/remediation-nominations/{nom_a}", headers=owner_a.headers()).status_code
            == 200
        )

        # Factory facts: tenant B gets 404 matching an absent repo, never resolving tenant A's repo.
        facts_url = f"/factory/facts?repository={REPO}&trigger_label=curie-auto"
        absent_url = "/factory/facts?repository=acme-corp/absent-repo&trigger_label=curie-auto"
        facts_a = client.get(facts_url, headers=owner_a.headers())
        assert facts_a.status_code == 200, facts_a.text
        assert facts_a.json()["binding"]["state"] == "bound"

        _assert_same_404(
            client.get(facts_url, headers=owner_b.headers()),
            client.get(absent_url, headers=owner_b.headers()),
        )

        facts_admin = client.get(facts_url, headers=platform)
        assert facts_admin.status_code == 200, facts_admin.text
        assert facts_admin.json()["binding"]["state"] == "bound"


def test_shared_backend_reads_refuse_principal_sessions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shared-backend routes (/langfuse/*, /observability/*, /evals/matrix) refuse
    principal sessions without touching Langfuse or K8s; detail routes return the
    exact same refusal as an unknown resource, and platform/login-code admins stay open."""

    class _FakeSharedLangfuse:
        def __init__(self) -> None:
            self.calls = 0

        async def list_traces(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.calls += 1
            return [{"id": "trace-tenant-a", "name": "curie-run:agent-a", "input": "secret-a"}]

        async def get_trace(self, trace_id: str) -> dict[str, Any]:
            self.calls += 1
            return {
                "id": trace_id,
                "name": "curie-run:agent-a",
                "input": "tenant A prompt",
                "output": "tenant A answer",
            }

        async def get_observations(self, trace_id: str) -> list[dict[str, Any]]:
            self.calls += 1
            return [
                {
                    "id": "obs-1",
                    "traceId": trace_id,
                    "type": "GENERATION",
                    "name": "turn",
                    "input": [{"role": "user", "content": "tenant A prompt"}],
                    "output": "tenant A answer",
                }
            ]

        async def query_metrics(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.calls += 1
            return []

        async def list_traces_by_tags(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            self.calls += 1
            return []

    class _FakePodLister:
        def __init__(self) -> None:
            self.calls = 0

        def list_runner_pods(self, namespace: str, selector: str) -> list[str]:
            self.calls += 1
            return ["runner-pod-a"]

        def is_runner_pod(self, namespace: str, selector: str, pod: str) -> bool:
            self.calls += 1
            return pod == "runner-pod-a"

    class _FakePodLogReader:
        def __init__(self) -> None:
            self.calls = 0

        def read(
            self,
            namespace: str,
            pod: str,
            container: str | None,
            tail_lines: int | None,
            previous: bool,
        ) -> str:
            self.calls += 1
            return "tenant A runner log line\n"

    fake_lf = _FakeSharedLangfuse()
    fake_lister = _FakePodLister()
    fake_reader = _FakePodLogReader()

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        client.app.dependency_overrides[get_langfuse] = lambda: fake_lf  # type: ignore[attr-defined]
        client.app.dependency_overrides[get_pod_lister] = lambda: fake_lister  # type: ignore[attr-defined]
        client.app.dependency_overrides[get_pod_log_reader] = lambda: fake_reader  # type: ignore[attr-defined]
        try:
            agent_a = _seed_agent(owner_a.tenant_id, "acme-obs-a")
            ns = get_settings().runner_namespace

            # List / aggregate routes refuse principal sessions outright (403) before backend calls.
            for path in (
                "/langfuse/traces",
                f"/langfuse/traces?agent_id={agent_a}",
                f"/observability/metrics/summary?agent=agent-{agent_a}",
                f"/observability/metrics/series?metric=runs&agent=agent-{agent_a}",
                "/observability/runners",
                "/evals/matrix?suite=smoke",
            ):
                resp = client.get(path, headers=owner_b.headers())
                assert resp.status_code == 403, (path, resp.text)

            # Detail routes return the exact unknown-resource refusal with zero backend calls.
            _assert_same_404(
                client.get("/langfuse/traces/trace-tenant-a", headers=owner_b.headers()),
                client.get("/langfuse/traces/trace-unknown", headers=owner_b.headers()),
            )
            _assert_same_404(
                client.post("/langfuse/traces/trace-tenant-a/eval-case", headers=owner_b.headers()),
                client.post("/langfuse/traces/trace-unknown/eval-case", headers=owner_b.headers()),
            )

            pod_foreign = client.get(
                f"/observability/runners/{ns}/runner-pod-a/logs", headers=owner_b.headers()
            )
            pod_unknown = client.get(
                f"/observability/runners/{ns}/runner-pod-unknown/logs", headers=platform
            )
            assert pod_foreign.status_code == 403, pod_foreign.text
            assert pod_unknown.status_code == 403, pod_unknown.text
            assert pod_foreign.json() == {
                "detail": f"'runner-pod-a' is not a runner pod in namespace {ns!r}"
            }

            # Neither Langfuse nor K8s reader was contacted by any principal request above
            # (only platform's pod_unknown check touched fake_lister once).
            assert fake_lf.calls == 0
            assert fake_lister.calls == 1
            assert fake_reader.calls == 0

            # Liveness: platform key and login-code admin sessions retain access to every route.
            for admin in (platform, login_code):
                for path in (
                    "/langfuse/traces",
                    f"/langfuse/traces?agent_id={agent_a}",
                    "/langfuse/traces/trace-tenant-a",
                    f"/observability/metrics/summary?agent=agent-{agent_a}",
                    f"/observability/metrics/series?metric=runs&agent=agent-{agent_a}",
                    "/observability/runners",
                    f"/observability/runners/{ns}/runner-pod-a/logs",
                    "/evals/matrix?suite=smoke",
                ):
                    ok = client.get(path, headers=admin)
                    assert ok.status_code == 200, (path, ok.text)
                promoted = client.post("/langfuse/traces/trace-tenant-a/eval-case", headers=admin)
                assert promoted.status_code == 200, promoted.text
        finally:
            client.app.dependency_overrides.clear()  # type: ignore[attr-defined]


def test_thread_reset_status_refuses_principal_sessions_across_thread_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Holding tenant B's own agent constant and varying thread_key across tenant A's
    pending and drained resets never leaks requested=True or route_existed."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-rst-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-rst-b")
        pending_key = f"thread-pending-{uuid.uuid4().hex[:8]}"
        released_key = f"thread-released-{uuid.uuid4().hex[:8]}"
        unknown_key = f"thread-unknown-{uuid.uuid4().hex[:8]}"

        # Queue a pending reset for tenant A's thread and record a drained outcome in real Valkey.
        queued = client.post(
            f"/agents/{agent_a}/threads/{pending_key}/reset", headers=platform
        )
        assert queued.status_code == 200, queued.text
        valkey: redis.Redis = connect_or_skip(decode_responses=True)
        try:
            valkey.set(f"{THREAD_RESET_RESULT_PREFIX}{released_key}", "released", ex=120)

            # Hold agent_b constant and vary thread_key across pending, drained, and unknown keys.
            resp_pending = client.get(
                f"/agents/{agent_b}/threads/{pending_key}/reset", headers=owner_b.headers()
            )
            resp_released = client.get(
                f"/agents/{agent_b}/threads/{released_key}/reset", headers=owner_b.headers()
            )
            resp_unknown = client.get(
                f"/agents/{agent_b}/threads/{unknown_key}/reset", headers=owner_b.headers()
            )
            for resp in (resp_pending, resp_released, resp_unknown):
                assert resp.status_code == 403, resp.text
            assert resp_pending.json() == resp_released.json() == resp_unknown.json()

            # Platform key and login-code sessions still read the real Valkey state.
            for admin in (platform, login_code):
                st_pending = client.get(
                    f"/agents/{agent_a}/threads/{pending_key}/reset", headers=admin
                )
                assert st_pending.status_code == 200, st_pending.text
                assert st_pending.json()["requested"] is True

                st_released = client.get(
                    f"/agents/{agent_a}/threads/{released_key}/reset", headers=admin
                )
                assert st_released.status_code == 200, st_released.text
                assert st_released.json() == {"requested": False, "route_existed": True}
        finally:
            valkey.delete(f"{THREAD_RESET_RESULT_PREFIX}{released_key}")
            valkey.close()


def test_factory_facts_authorizes_repository_before_forge_resolution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """For principal sessions, GET /factory/facts authorizes repository binding before
    contacting the forge so a foreign private repository and an absent repository return
    the exact same 404 and neither contacts the forge."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        _login_code,
        github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-ff-a")
        ch = client.post(
            f"/agents/{agent_a}/channels",
            json={"kind": "github", "address": REPO, "trigger_label": "curie-auto"},
            headers=platform,
        )
        assert ch.status_code == 201, ch.text

        forge_calls: list[str] = []

        def counting_handle(request: httpx.Request) -> httpx.Response:
            forge_calls.append(str(request.url))
            return github.handle(request)

        orig_http = client.app.state.http_client  # type: ignore[attr-defined]
        counted_http = httpx.AsyncClient(transport=httpx.MockTransport(counting_handle))
        client.app.state.http_client = counted_http  # type: ignore[attr-defined]
        try:
            foreign_resp = client.get(
                f"/factory/facts?repository={REPO}&trigger_label=curie-auto",
                headers=owner_b.headers(),
            )
            absent_resp = client.get(
                "/factory/facts?repository=acme-corp/no-such-repo&trigger_label=curie-auto",
                headers=owner_b.headers(),
            )
            _assert_same_404(foreign_resp, absent_resp)
            assert foreign_resp.headers.get("cache-control") == "no-store"
            assert forge_calls == []

            # Tenant A owns the binding: contacts the forge and gets 200 with repository_id.
            own_resp = client.get(
                f"/factory/facts?repository={REPO}&trigger_label=curie-auto",
                headers=owner_a.headers(),
            )
            assert own_resp.status_code == 200, own_resp.text
            assert own_resp.json()["binding"]["state"] == "bound"
            assert own_resp.json()["subject"]["repository_id"] == str(REPO_ID)
            assert len(forge_calls) >= 1

            # Platform key still gets 200 for existing repo and 503 for absent repo.
            assert (
                client.get(
                    f"/factory/facts?repository={REPO}&trigger_label=curie-auto", headers=platform
                ).status_code
                == 200
            )
            assert (
                client.get(
                    "/factory/facts?repository=acme-corp/no-such-repo&trigger_label=curie-auto",
                    headers=platform,
                ).status_code
                == 503
            )
        finally:
            client.app.state.http_client = orig_http  # type: ignore[attr-defined]
            pe.with_session(lambda _s: counted_http.aclose())


def test_held_foreign_hook_source_gate_returns_404_not_503(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When tenant A's real PostgreSQL source gate is held, tenant B receives the exact
    same 404 as an unknown agent on every gated read route rather than 503."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        _login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-gate-a")

        # Bound gate acquisition only while the advisory lock is held so held-lock
        # probes fail fast with 503 instead of blocking, while the unlocked 200 check
        # below runs with the normal production timeout.
        gate = client.app.state.source_gate  # type: ignore[attr-defined]
        real_hold = gate.hold

        @asynccontextmanager
        async def bounded_hold(
            aid: uuid.UUID, *, wait_seconds: float | None = None
        ) -> AsyncIterator[Any]:
            async with real_hold(aid, wait_seconds=min(wait_seconds or 0.1, 0.1)) as ctx:
                yield ctx

        # Acquire the real PostgreSQL advisory lock for agent_a on an independent session.
        lock_key = f"hook-source:{agent_a}"
        lock_engine = create_async_engine(get_settings().database_url)
        lock_loop = asyncio.new_event_loop()
        lock_conn = lock_loop.run_until_complete(lock_engine.connect())
        try:
            lock_loop.run_until_complete(
                lock_conn.execute(
                    text("SELECT pg_advisory_lock(hashtextextended(:lock_key, 0))"),
                    {"lock_key": lock_key},
                )
            )
            lock_loop.run_until_complete(lock_conn.commit())

            with monkeypatch.context() as held_mp:
                held_mp.setattr(hook_source_admin, "GATE_WAIT_SECONDS", 0.1)
                held_mp.setattr(gate, "hold", bounded_hold)

                # Falsifiable control: the real held gate DOES make platform key fail with 503.
                held_platform = client.get(f"/agents/{agent_a}/hook-secret", headers=platform)
                assert held_platform.status_code == 503, held_platform.text

                # Tenant B must get the exact same 404 as an unknown agent on all 4 gated routes.
                for suffix in (
                    "/hook-secret",
                    "/hooks/nightly/source-policy",
                    "/hooks/nightly/source-policy/secret",
                    "/hooks/wake-hook/wake-secret",
                ):
                    _assert_same_404(
                        client.get(f"/agents/{agent_a}{suffix}", headers=owner_b.headers()),
                        client.get(f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers()),
                    )
        finally:
            lock_loop.run_until_complete(
                lock_conn.execute(
                    text("SELECT pg_advisory_unlock(hashtextextended(:lock_key, 0))"),
                    {"lock_key": lock_key},
                )
            )
            lock_loop.run_until_complete(lock_conn.commit())
            lock_loop.run_until_complete(lock_conn.close())
            lock_loop.run_until_complete(lock_engine.dispose())
            lock_loop.close()

        # Once unlocked, platform key succeeds again under normal production gate timing.
        assert client.get(f"/agents/{agent_a}/hook-secret", headers=platform).status_code == 200


def test_git_flow_routing_check_is_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """POST /git-flow/routing-check scopes repository agents and named-elsewhere lookups
    to the caller's tenant for principal sessions."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        repo_a = "acme-corp/tenant-a-repo"
        repo_b = "acme-corp/tenant-b-repo"
        for tid, name, repo in (
            (owner_a.tenant_id, "acme-gf-a1", repo_a),
            (owner_a.tenant_id, "acme-gf-a2", repo_a),
            (owner_b.tenant_id, "acme-gf-b1", repo_b),
        ):
            pe.rows(
                "INSERT INTO curie.agents (id, tenant_id, name, repo_full_name) "
                "VALUES (:id, :tenant, :name, :repo)",
                {"id": uuid.uuid4(), "tenant": tid, "name": name, "repo": repo},
            )

        # Tenant B checking tenant A's repo sees zero agents (neither count nor names leak).
        foreign = client.post(
            "/git-flow/routing-check",
            json={"repo_full_name": repo_a},
            headers=owner_b.headers(),
        )
        assert foreign.status_code == 200, foreign.text
        assert foreign.json() == {
            "repo_full_name": repo_a,
            "agent_count": 0,
            "agents": [],
            "resolvable": True,
            "unresolvable": [],
        }

        # Tenant B referencing tenant A's agent name in deploy.yaml gets agent_not_found
        # rather than leaking tenant A's repository via agent_other_repo.
        deploy_yaml = "targets:\n  dev:\n    agent: acme-gf-a1\n"
        cross_name = client.post(
            "/git-flow/routing-check",
            json={"repo_full_name": repo_b, "content": deploy_yaml},
            headers=owner_b.headers(),
        )
        assert cross_name.status_code == 200, cross_name.text
        body = cross_name.json()
        assert body["agents"] == ["acme-gf-b1"]
        assert body["resolvable"] is False
        assert all(p["code"] != "agent_other_repo" for p in body["unresolvable"])
        assert all(repo_a not in p["message"] for p in body["unresolvable"])

        # Tenant A sees its own two agents on repo_a.
        own = client.post(
            "/git-flow/routing-check",
            json={"repo_full_name": repo_a},
            headers=owner_a.headers(),
        )
        assert own.status_code == 200, own.text
        assert own.json()["agent_count"] == 2
        assert own.json()["agents"] == ["acme-gf-a1", "acme-gf-a2"]

        # Platform key and login-code admin sessions retain cross-tenant visibility.
        for admin in (platform, login_code):
            admin_resp = client.post(
                "/git-flow/routing-check",
                json={"repo_full_name": repo_a},
                headers=admin,
            )
            assert admin_resp.status_code == 200, admin_resp.text
            assert admin_resp.json()["agents"] == ["acme-gf-a1", "acme-gf-a2"]
