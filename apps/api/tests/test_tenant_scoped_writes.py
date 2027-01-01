"""Tenant scoping on administrative write routes for principal console sessions.

Every write route under ``require_api_key`` / ``require_administrator`` or
approval/undo principal auth that accepts an OIDC principal-bound console
session must check the caller's tenant before any mutation, row/advisory lock,
or external call. A foreign id receives the exact response an unknown id gets.
Write routes with no reliable tenant ownership signal refuse principal sessions
with ``403``. The platform key and platform-key-minted login-code sessions keep
their full cross-tenant administrative behavior.

All DB-backed tests run against real PostgreSQL, real Valkey, and real RustFS
without artificial sleeps. Placeholder identifiers only.
"""

from __future__ import annotations

import asyncio
import base64
import inspect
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
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from curie_api import (
    agent_access,
    hook_source_admin,
    hook_source_mutation,
    remediation_policy_store,
    remediation_qualifications,
)
from curie_api.approval_auth import AuthenticatedApprovalPrincipal
from curie_api.auth import CONSOLE_SESSION_COOKIE
from curie_api.config import get_settings
from curie_api.crud import (
    actions as crud_actions,
)
from curie_api.crud import (
    agents as crud_agents,
)
from curie_api.crud import (
    approvals as crud_approvals,
)
from curie_api.crud import (
    channels as crud_channels,
)
from curie_api.crud import (
    deployments as crud_deployments,
)
from curie_api.crud import (
    publication_queries as crud_publication_queries,
)
from curie_api.crud import (
    versions as crud_versions,
)
from curie_api.deps import get_github_reporter
from curie_api.github_app import _RESOLVERS
from curie_api.models import (
    DEFAULT_TENANT_ID,
    ActionStatus,
    AgentAction,
    Approval,
    ApprovalStatus,
    ExecutionRequest,
    FactoryWorkItemDecision,
    RemediationBreaker,
    RemediationPolicy,
    RemediationPolicyGeneration,
    RemediationQualification,
    WorkItem,
)
from curie_api.routers import hook_source_policy as hook_source_policy_router
from curie_internal.keyspace import (
    KILL_KEY_PREFIX,
    THREAD_RESET_SET,
)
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
REMEDIATION_AUTH_KEY = "acme-remediation-authority-test-key"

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


def _remediation_operator_token(client: TestClient, platform_headers: dict[str, str]) -> str:
    resp = client.post(
        "/approvals/principals/remediation-operator",
        json={"subject": "U0OPER1"},
        headers=platform_headers,
    )
    assert resp.status_code == 201, resp.text
    return str(resp.json()["token"])


def _ed25519_public_b64() -> str:
    pub = Ed25519PrivateKey.generate().public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return base64.urlsafe_b64encode(pub).rstrip(b"=").decode()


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


def _seed_agent(tenant_id: uuid.UUID, name: str, *, repo: str = REPO) -> uuid.UUID:
    agent_id = uuid.uuid4()
    pe.rows(
        "INSERT INTO curie.agents (id, tenant_id, name, repo_full_name) "
        "VALUES (:id, :tenant, :name, :repo)",
        {"id": agent_id, "tenant": tenant_id, "name": name, "repo": repo},
    )
    return agent_id


def _seed_work_item_with_decision(
    agent_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
    issue_number: int,
) -> tuple[uuid.UUID, uuid.UUID]:
    work_item_id = uuid.uuid4()
    request_id = uuid.uuid4()
    decision_id = uuid.uuid4()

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
            objective="Verify decision tenant isolation",
            requester="U0EXAMPLE1",
            reply_kind="github",
            reply_address=REPO,
            reply_conversation_id=f"issue-{issue_number}",
            status="queued",
            wait_deadline=None,
        )
        decision = FactoryWorkItemDecision(
            id=decision_id,
            work_item_id=work_item_id,
            agent_id=agent_id,
            asking_request_id=request_id,
            repo_kind="github",
            repo_host="github.com",
            repo_project_id=str(REPO_ID),
            repo_path=REPO,
            workflow_id=42,
            base_sha="a" * 40,
            approved_paths=["README.md"],
            paths_known=True,
            patch_sha256="b" * 64,
            category="repair",
            evidence=["diff touches README.md"],
            required_level=2,
            offered_always=True,
            effective_level=1,
            effective_source="default",
            offered_policy_version=1,
            question_version=1,
            state="outstanding",
        )
        session.add_all([item, req])
        await session.flush()
        session.add(decision)
        await session.commit()

    pe.with_session(body)
    return work_item_id, decision_id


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


def _assert_same_response(foreign_resp: httpx.Response, unknown_resp: httpx.Response) -> None:
    assert foreign_resp.status_code == unknown_resp.status_code, (
        foreign_resp.status_code,
        foreign_resp.text,
        unknown_resp.status_code,
        unknown_resp.text,
    )
    assert foreign_resp.json() == unknown_resp.json()
    if "cache-control" in unknown_resp.headers:
        assert foreign_resp.headers.get("cache-control") == unknown_resp.headers["cache-control"]


def _assert_same_404(foreign_resp: httpx.Response, unknown_resp: httpx.Response) -> None:
    assert unknown_resp.status_code == 404, unknown_resp.text
    _assert_same_response(foreign_resp, unknown_resp)


def test_crud_and_store_helpers_require_explicit_tenant_id() -> None:
    """Every tenant-scoped CRUD and store helper requires keyword-only ``tenant_id``
    with no default so a new route cannot omit tenant scoping silently."""

    required_targets: list[tuple[str, Any]] = [
        ("crud_agents.create_agent", crud_agents.create_agent),
        ("crud_agents.list_agents", crud_agents.list_agents),
        ("crud_agents.get_agent", crud_agents.get_agent),
        ("crud_agents.delete_agent", crud_agents.delete_agent),
        ("crud_agents.get_agents_by_repo", crud_agents.get_agents_by_repo),
        ("crud_agents.get_agent_by_name", crud_agents.get_agent_by_name),
        ("crud_versions.get_version", crud_versions.get_version),
        ("crud_versions.create_version", crud_versions.create_version),
        ("crud_versions.create_version_row", crud_versions.create_version_row),
        ("AuthenticatedApprovalPrincipal", AuthenticatedApprovalPrincipal),
        ("crud_deployments.get_deployment", crud_deployments.get_deployment),
        ("crud_deployments.list_deployments", crud_deployments.list_deployments),
        ("crud_approvals.get_approval", crud_approvals.get_approval),
        ("crud_approvals.list_approvals", crud_approvals.list_approvals),
        ("crud_actions.get_action", crud_actions.get_action),
        ("crud_actions.list_actions", crud_actions.list_actions),
        ("crud_publication_queries.get_publication", crud_publication_queries.get_publication),
        ("crud_publication_queries.list_publications", crud_publication_queries.list_publications),
        ("crud_channels.refuse_label_overlap", crud_channels.refuse_label_overlap),
        ("crud_channels.bindings_for_route", crud_channels.bindings_for_route),
        ("crud_channels.binding_for_route", crud_channels.binding_for_route),
        ("agent_access.replace_policy", agent_access.replace_policy),
        ("hook_source_admin.read_policy", hook_source_admin.SourceAdminService.read_policy),
        ("hook_source_admin.refuse_secret", hook_source_admin.SourceAdminService.refuse_secret),
        ("hook_source_mutation.mutate", hook_source_mutation.SourceMutationCoordinator.mutate),
        ("hook_source_mutation.remove", hook_source_mutation.SourceMutationCoordinator.remove),
        ("hook_source_mutation.rotate", hook_source_mutation.SourceMutationCoordinator.rotate),
        ("remediation_policy_store.read_policy", remediation_policy_store.read_policy),
        ("remediation_policy_store.write_policy", remediation_policy_store.write_policy),
        (
            "remediation_qualifications.record_qualification",
            remediation_qualifications.record_qualification,
        ),
        (
            "remediation_qualifications.start_verifier_run",
            remediation_qualifications.start_verifier_run,
        ),
        (
            "remediation_qualifications.read_verifier_run",
            remediation_qualifications.read_verifier_run,
        ),
    ]

    for label, fn in required_targets:
        sig = inspect.signature(fn)
        assert "tenant_id" in sig.parameters, f"{label} missing tenant_id parameter"
        param = sig.parameters["tenant_id"]
        assert param.kind is inspect.Parameter.KEYWORD_ONLY, f"{label}.tenant_id not keyword-only"
        assert param.default is inspect.Parameter.empty, f"{label}.tenant_id must have no default"
        # Prove binding fails closed at runtime if tenant_id is omitted.
        pos_args = [
            object()
            for p in sig.parameters.values()
            if p.kind
            in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            and p.default is inspect.Parameter.empty
        ]
        kw_args = {
            name: object()
            for name, p in sig.parameters.items()
            if p.kind is inspect.Parameter.KEYWORD_ONLY
            and p.default is inspect.Parameter.empty
            and name != "tenant_id"
        }
        with pytest.raises(TypeError, match="tenant_id"):
            sig.bind(*pos_args, **kw_args)


def test_agent_create_update_delete_and_subresource_writes_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """POST/PATCH/DELETE /agents, channel mutations, versions, connectors, and
    access-policy writes scope by caller tenant before mutating state."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        # POST /agents assigns caller's tenant to both agent and initial channel.
        created_a = client.post(
            "/agents",
            json={
                "name": "acme-secret-alpha",
                "channel": {"kind": "github", "address": REPO, "trigger_label": "curie-auto"},
            },
            headers=owner_a.headers(),
        )
        assert created_a.status_code == 201, created_a.text
        agent_a = uuid.UUID(created_a.json()["id"])

        row_tenants = pe.rows(
            "SELECT a.tenant_id AS agent_tid, c.tenant_id AS chan_tid "
            "FROM curie.agents a JOIN curie.agent_channels c ON c.agent_id = a.id "
            "WHERE a.id = :id",
            {"id": agent_a},
        )
        assert len(row_tenants) == 1
        assert row_tenants[0]["agent_tid"] == owner_a.tenant_id
        assert row_tenants[0]["chan_tid"] == owner_a.tenant_id

        # Platform key still creates agents in DEFAULT_TENANT_ID.
        created_plat = client.post(
            "/agents",
            json={
                "name": "acme-plat-agent",
                "channel": {"kind": "slack", "address": "C0EXAMPLE9"},
            },
            headers=platform,
        )
        assert created_plat.status_code == 201, created_plat.text
        plat_tid = pe.rows(
            "SELECT tenant_id FROM curie.agents WHERE id = :id",
            {"id": uuid.UUID(created_plat.json()["id"])},
        )[0]["tenant_id"]
        assert plat_tid == DEFAULT_TENANT_ID

        # Overlapping tracker surface from tenant B returns 409 without leaking tenant A's name/id.
        overlap = client.post(
            "/agents",
            json={
                "name": "acme-beta-overlap",
                "channel": {"kind": "github", "address": REPO, "trigger_label": "curie-auto"},
            },
            headers=owner_b.headers(),
        )
        assert overlap.status_code == 409, overlap.text
        assert "acme-secret-alpha" not in overlap.text
        assert str(agent_a) not in overlap.text

        # Tenant B creates its own agent in tenant B.
        created_b = client.post(
            "/agents",
            json={
                "name": "acme-beta-own",
                "channel": {"kind": "slack", "address": "C0EXAMPLE2"},
            },
            headers=owner_b.headers(),
        )
        assert created_b.status_code == 201, created_b.text
        agent_b = uuid.UUID(created_b.json()["id"])

        # Add a Slack binding to agent_a so we can test PATCH/DELETE/approvers/callers on it.
        add_slack_a = client.post(
            f"/agents/{agent_a}/channels",
            json={"kind": "slack", "address": "C0EXAMPLE1"},
            headers=owner_a.headers(),
        )
        assert add_slack_a.status_code == 201, add_slack_a.text

        pub_key = _ed25519_public_b64()
        cred_sha = "a" * 64

        # Every per-agent write route must return the exact unknown-agent 404 to tenant B.
        foreign_checks: list[tuple[str, str, dict[str, Any] | None]] = [
            ("PATCH", "", {"model": "claude-sonnet-4-6"}),
            ("POST", "/channels", {"kind": "slack", "address": "C0EXAMPLE8"}),
            (
                "PATCH",
                "/channels?kind=slack&address=C0EXAMPLE1",
                {
                    "kind": "slack",
                    "address": "C0EXAMPLE1",
                },
            ),
            ("DELETE", "/channels?kind=slack&address=C0EXAMPLE1", None),
            (
                "PUT",
                "/channels/approvers?kind=slack&address=C0EXAMPLE1",
                {"allowed_approvers": ["U0EXAMPLE2"]},
            ),
            (
                "PUT",
                "/channels/callers?kind=slack&address=C0EXAMPLE1",
                {"allowed_callers": ["U0EXAMPLE2"]},
            ),
            ("POST", "/versions", {"version_label": "9.9.9", "created_by": "tenant-b"}),
            ("PUT", "/connectors/acme-conn", {"proof_required": True}),
            (
                "PUT",
                "/connectors/acme-conn/proxy-key",
                {"key_generation": 1, "proxy_public_key": pub_key},
            ),
            (
                "PUT",
                "/connectors/acme-conn/peer-credential",
                {"credential_sha256": cred_sha},
            ),
            (
                "PUT",
                "/access-policy",
                {
                    "invocation_team_id": None,
                    "approver_team_id": None,
                    "expected_version": 0,
                },
            ),
            ("DELETE", "", None),
        ]
        for method, suffix, body in foreign_checks:
            kwargs = {"json": body} if body is not None else {}
            foreign_resp = client.request(
                method, f"/agents/{agent_a}{suffix}", headers=owner_b.headers(), **kwargs
            )
            unknown_resp = client.request(
                method, f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers(), **kwargs
            )
            _assert_same_404(foreign_resp, unknown_resp)

        # Verify tenant A's agent, channels, versions, connectors, and policy are untouched.
        assert (
            pe.rows("SELECT model FROM curie.agents WHERE id = :id", {"id": agent_a})[0]["model"]
            is None
        )
        assert (
            len(
                pe.rows("SELECT id FROM curie.agent_channels WHERE agent_id = :id", {"id": agent_a})
            )
            == 2
        )
        assert (
            pe.rows("SELECT id FROM curie.agent_versions WHERE agent_id = :id", {"id": agent_a})
            == []
        )
        assert (
            pe.rows(
                "SELECT id FROM curie.hosted_connector_registrations WHERE agent_id = :id",
                {"id": agent_a},
            )
            == []
        )
        assert (
            pe.rows(
                "SELECT agent_id FROM curie.agent_access_policies WHERE agent_id = :id",
                {"id": agent_a},
            )
            == []
        )

        # Positive liveness: own tenant, platform key, and login-code session still mutate.
        assert (
            client.patch(
                f"/agents/{agent_a}", json={"model": "claude-sonnet-4-6"}, headers=owner_a.headers()
            ).status_code
            == 200
        )
        assert (
            client.put(
                f"/agents/{agent_a}/access-policy",
                json={
                    "invocation_team_id": None,
                    "approver_team_id": None,
                    "expected_version": 0,
                },
                headers=owner_a.headers(),
            ).status_code
            == 200
        )
        assert (
            client.put(
                f"/agents/{agent_a}/connectors/acme-conn",
                json={"proof_required": True},
                headers=owner_a.headers(),
            ).status_code
            == 200
        )
        assert (
            client.put(
                f"/agents/{agent_a}/connectors/acme-conn/proxy-key",
                json={"key_generation": 1, "proxy_public_key": pub_key},
                headers=owner_a.headers(),
            ).status_code
            == 200
        )
        assert (
            client.put(
                f"/agents/{agent_a}/connectors/acme-conn/peer-credential",
                json={"credential_sha256": cred_sha},
                headers=owner_a.headers(),
            ).status_code
            == 200
        )
        ver_own = client.post(
            f"/agents/{agent_a}/versions",
            json={"version_label": "1.0.0", "created_by": "owner-a"},
            headers=owner_a.headers(),
        )
        assert ver_own.status_code == 201, ver_own.text
        assert (
            pe.rows(
                "SELECT tenant_id FROM curie.agent_versions WHERE id = :id",
                {"id": uuid.UUID(ver_own.json()["id"])},
            )[0]["tenant_id"]
            == owner_a.tenant_id
        )
        # Principal sessions cannot attach arbitrary bundle_ref directly on version creation.
        forged_ref = client.post(
            f"/agents/{agent_a}/versions",
            json={
                "version_label": "1.0.1",
                "created_by": "owner-a",
                "bundle_ref": f"bundles/{agent_b}/stolen.zip",
            },
            headers=owner_a.headers(),
        )
        assert forged_ref.status_code == 403, forged_ref.text
        assert (
            len(
                pe.rows(
                    "SELECT id FROM curie.agent_versions WHERE agent_id = :id",
                    {"id": agent_a},
                )
            )
            == 1
        )
        # Platform key retains direct bundle_ref attachment.
        plat_ref = client.post(
            f"/agents/{agent_a}/versions",
            json={
                "version_label": "1.0.2",
                "created_by": "platform",
                "bundle_ref": f"bundles/{agent_a}/ok.zip",
            },
            headers=platform,
        )
        assert plat_ref.status_code == 201, plat_ref.text
        assert (
            client.delete(
                f"/agents/{agent_a}/channels?kind=slack&address=C0EXAMPLE1",
                headers=owner_a.headers(),
            ).status_code
            == 204
        )
        assert (
            client.patch(
                f"/agents/{agent_b}", json={"deploy_notifications": True}, headers=login_code
            ).status_code
            == 200
        )
        assert client.delete(f"/agents/{agent_b}", headers=owner_b.headers()).status_code == 204
        assert client.delete(f"/agents/{agent_a}", headers=platform).status_code == 204


def test_control_deployments_bundles_memory_and_schedules_writes_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Control, thread reset, bundles, deployments, memory, and schedule writes
    enforce caller tenant isolation and leave Valkey and DB untouched on refusal."""

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-ops-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-ops-b")

        ver_a_empty = uuid.UUID(
            client.post(
                f"/agents/{agent_a}/versions",
                json={"version_label": "0.1.0", "created_by": "owner-a"},
                headers=owner_a.headers(),
            ).json()["id"]
        )
        ver_a = uuid.UUID(
            client.post(
                f"/agents/{agent_a}/versions",
                json={"version_label": "1.0.0", "created_by": "owner-a"},
                headers=owner_a.headers(),
            ).json()["id"]
        )
        up_a = client.put(
            f"/agents/{agent_a}/versions/{ver_a}/bundle",
            files={
                "file": (
                    "bundle.zip",
                    _minimal_bundle_bytes(with_hooks=True),
                    "application/zip",
                )
            },
            headers=owner_a.headers(),
        )
        assert up_a.status_code == 201, up_a.text
        dep_a = uuid.UUID(
            client.post(
                "/deployments",
                json={"agent_id": str(agent_a), "version_id": str(ver_a), "environment": "dev"},
                headers=owner_a.headers(),
            ).json()["id"]
        )
        assert (
            client.post(
                f"/agents/{agent_a}/memory",
                json={"content": "Tenant A lesson"},
                headers=owner_a.headers(),
            ).status_code
            == 201
        )
        assert (
            client.put(
                f"/agents/{agent_a}/memory/guidance",
                json={"text": "Tenant A guidance"},
                headers=owner_a.headers(),
            ).status_code
            == 200
        )

        # Control writes: kill, resume, budget, behavior-packs.
        valkey: redis.Redis = connect_or_skip(decode_responses=True)
        thread_key = f"thread-reset-write-{uuid.uuid4().hex[:8]}"
        try:
            for method, suffix, body in (
                ("POST", "/kill", None),
                ("POST", "/resume", None),
                ("PUT", "/budget", {"max_usd_per_day": 5.0}),
                ("PATCH", "/budget", {"max_usd_per_day": 5.0}),
                ("PUT", "/behavior-packs", {"tips": {"enabled": True}}),
            ):
                kwargs = {"json": body} if body is not None else {}
                _assert_same_404(
                    client.request(
                        method, f"/agents/{agent_a}{suffix}", headers=owner_b.headers(), **kwargs
                    ),
                    client.request(
                        method, f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers(), **kwargs
                    ),
                )
            assert valkey.get(f"{KILL_KEY_PREFIX}{agent_a}") is None
            assert (
                pe.rows("SELECT max_usd_per_day FROM curie.agents WHERE id = :id", {"id": agent_a})[
                    0
                ]["max_usd_per_day"]
                is None
            )

            # POST /agents/{id}/threads/{key}/reset refuses principal sessions (own and foreign).
            for target_agent in (agent_a, agent_b, UNKNOWN_ID):
                denied = client.post(
                    f"/agents/{target_agent}/threads/{thread_key}/reset",
                    headers=owner_b.headers(),
                )
                assert denied.status_code == 403, denied.text
            assert not valkey.sismember(THREAD_RESET_SET, thread_key)

            # Platform key and login-code session retain thread reset access.
            for admin in (platform, login_code):
                ok_rst = client.post(f"/agents/{agent_a}/threads/{thread_key}/reset", headers=admin)
                assert ok_rst.status_code == 200, ok_rst.text
            assert valkey.sismember(THREAD_RESET_SET, thread_key)

            # Own tenant retains kill/resume/budget/behavior-packs.
            assert (
                client.post(f"/agents/{agent_a}/kill", headers=owner_a.headers()).status_code == 200
            )
            assert valkey.get(f"{KILL_KEY_PREFIX}{agent_a}") is not None
            assert (
                client.post(f"/agents/{agent_a}/resume", headers=owner_a.headers()).status_code
                == 200
            )
            assert (
                client.put(
                    f"/agents/{agent_a}/budget",
                    json={"max_usd_per_day": 12.5},
                    headers=owner_a.headers(),
                ).status_code
                == 200
            )
        finally:
            valkey.srem(THREAD_RESET_SET, thread_key)
            valkey.delete(f"{KILL_KEY_PREFIX}{agent_a}")
            valkey.close()

        # Bundle upload to foreign agent/version returns 404 and leaves bundle_ref NULL.
        bundle_files = {"file": ("bundle.zip", _minimal_bundle_bytes(), "application/zip")}
        _assert_same_404(
            client.put(
                f"/agents/{agent_a}/versions/{ver_a_empty}/bundle",
                files=bundle_files,
                headers=owner_b.headers(),
            ),
            client.put(
                f"/agents/{UNKNOWN_ID}/versions/{ver_a_empty}/bundle",
                files=bundle_files,
                headers=owner_b.headers(),
            ),
        )
        assert (
            pe.rows(
                "SELECT bundle_ref FROM curie.agent_versions WHERE id = :id",
                {"id": ver_a_empty},
            )[0]["bundle_ref"]
            is None
        )

        # Deployments: POST and DELETE for foreign agent/deployment return 404 without mutating.
        _assert_same_404(
            client.post(
                "/deployments",
                json={"agent_id": str(agent_a), "version_id": str(ver_a), "environment": "prod"},
                headers=owner_b.headers(),
            ),
            client.post(
                "/deployments",
                json={"agent_id": str(UNKNOWN_ID), "version_id": str(ver_a), "environment": "prod"},
                headers=owner_b.headers(),
            ),
        )
        _assert_same_404(
            client.delete(f"/deployments/{dep_a}", headers=owner_b.headers()),
            client.delete(f"/deployments/{UNKNOWN_ID}", headers=owner_b.headers()),
        )
        assert (
            pe.rows("SELECT status FROM curie.deployments WHERE id = :id", {"id": dep_a})[0][
                "status"
            ]
            == "active"
        )

        # Memory writes: add, guidance put/delete, entry put/delete.
        for method, suffix, body in (
            ("POST", "/memory", {"content": "injected"}),
            ("PUT", "/memory/guidance", {"text": "overwritten"}),
            ("DELETE", "/memory/guidance", None),
            ("PUT", "/memory/0", {"content": "overwritten", "expected_version": 1}),
            ("DELETE", "/memory/0?expected_version=1", None),
        ):
            kwargs = {"json": body} if body is not None else {}
            _assert_same_404(
                client.request(
                    method, f"/agents/{agent_a}{suffix}", headers=owner_b.headers(), **kwargs
                ),
                client.request(
                    method, f"/agents/{UNKNOWN_ID}{suffix}", headers=owner_b.headers(), **kwargs
                ),
            )
        mem_after = client.get(f"/agents/{agent_a}/memory", headers=owner_a.headers()).json()
        assert [e["content"] for e in mem_after] == ["Tenant A lesson"]
        assert (
            client.get(f"/agents/{agent_a}/memory/guidance", headers=owner_a.headers()).json()[
                "text"
            ]
            == "Tenant A guidance"
        )

        # Schedule pause and resume: foreign UUID and foreign name both match unknown 404.
        for verb in ("pause", "resume"):
            _assert_same_404(
                client.post(f"/schedules/{agent_a}/nightly/{verb}", headers=owner_b.headers()),
                client.post(f"/schedules/{UNKNOWN_ID}/nightly/{verb}", headers=owner_b.headers()),
            )
            _assert_same_404(
                client.post(f"/schedules/acme-ops-a/nightly/{verb}", headers=owner_b.headers()),
                client.post(f"/schedules/no-such-agent/nightly/{verb}", headers=owner_b.headers()),
            )
        assert pe.rows("SELECT agent_id FROM curie.schedule_controls") == []

        # Own tenant can pause/resume its own schedule and end its deployment.
        assert (
            client.post(
                f"/schedules/{agent_a}/nightly/pause", headers=owner_a.headers()
            ).status_code
            == 200
        )
        assert (
            client.post(
                f"/schedules/{agent_a}/nightly/resume", headers=owner_a.headers()
            ).status_code
            == 200
        )
        assert client.delete(f"/deployments/{dep_a}", headers=owner_a.headers()).status_code == 204


def test_hook_fire_wake_source_policy_and_remediation_writes_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hook fire, wake secret rotation, source-policy mutations, remediation policy
    writes, breaker close, and remediation qualification writes check caller tenant
    before acquiring source gates or mutating rows."""

    extra = {
        "CURIE_REMEDIATION_AUTHORITY_KEY": REMEDIATION_AUTH_KEY,
        "CURIE_PROTECTED_RUNTIME_DIR": str(tmp_path),
    }
    authority_calls = 0
    load_admin_calls = 0

    class _FakeAuthority:
        def __init__(self, _runtime: Any, _slot: Any) -> None:
            pass

        def check_references(
            self, runtime_id: str | None, qualification_id: str | None, bundle_digest: str | None
        ) -> None:
            return None

        def check_target(self, *_args: Any, **_kwargs: Any) -> None:
            nonlocal authority_calls
            authority_calls += 1

        def __call__(self, *_args: Any, **_kwargs: Any) -> Any:
            nonlocal authority_calls
            authority_calls += 1
            raise AssertionError("authority must not be called for foreign tenant")

    def _counting_load_admin(_d: Any) -> object:
        nonlocal load_admin_calls
        load_admin_calls += 1
        return object()

    monkeypatch.setattr(hook_source_policy_router, "load_administration", _counting_load_admin)
    monkeypatch.setattr(hook_source_policy_router, "ProvisionedSourceAuthority", _FakeAuthority)

    with _two_tenant_stack(tmp_path, monkeypatch, extra_env=extra) as (
        client,
        owner_a,
        owner_b,
        platform,
        _login_code,
        _github,
    ):
        agent_a = _seed_agent(owner_a.tenant_id, "acme-hookw-a")
        agent_b = _seed_agent(owner_b.tenant_id, "acme-hookw-b")
        ver_a = uuid.UUID(
            client.post(
                f"/agents/{agent_a}/versions",
                json={"version_label": "1.0.0", "created_by": "owner-a"},
                headers=owner_a.headers(),
            ).json()["id"]
        )
        assert (
            client.put(
                f"/agents/{agent_a}/versions/{ver_a}/bundle",
                files={
                    "file": (
                        "bundle.zip",
                        _minimal_bundle_bytes(with_hooks=True),
                        "application/zip",
                    )
                },
                headers=owner_a.headers(),
            ).status_code
            == 201
        )
        assert (
            client.post(
                "/deployments",
                json={"agent_id": str(agent_a), "version_id": str(ver_a), "environment": "dev"},
                headers=owner_a.headers(),
            ).status_code
            == 201
        )

        # Seed remediation policy, breaker, and qualification for tenant A.
        breaker_id = uuid.uuid4()
        qual_id = uuid.uuid4()

        async def seed_rem(session: AsyncSession) -> None:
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
                    id=breaker_id,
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
            await session.commit()

        pe.with_session(seed_rem)

        # Hold tenant A's real PostgreSQL advisory source gate so we prove tenant B's
        # writes fail with 404 BEFORE attempting to acquire tenant A's gate (never 503).
        gate = client.app.state.source_gate  # type: ignore[attr-defined]
        real_hold = gate.hold

        @asynccontextmanager
        async def bounded_hold(
            aid: uuid.UUID, *, wait_seconds: float | None = None
        ) -> AsyncIterator[Any]:
            async with real_hold(aid, wait_seconds=min(wait_seconds or 0.1, 0.1)) as ctx:
                yield ctx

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
                held_mp.setattr(hook_source_mutation, "GATE_WAIT_SECONDS", 0.1)
                held_mp.setattr(gate, "hold", bounded_hold)

                # Falsifiable control: held gate makes platform's wake rotate return 503.
                held_plat = client.post(
                    f"/agents/{agent_a}/hooks/wake-hook/wake-secret/rotate",
                    headers=platform,
                )
                assert held_plat.status_code == 503, held_plat.text

                # Hook fire & wake-secret rotate return exact unknown-agent 404 to tenant B.
                _assert_same_404(
                    client.post(
                        f"/agents/{agent_a}/hooks/nightly/fire",
                        headers=owner_b.headers(),
                    ),
                    client.post(
                        f"/agents/{UNKNOWN_ID}/hooks/nightly/fire",
                        headers=owner_b.headers(),
                    ),
                )
                _assert_same_404(
                    client.post(
                        f"/agents/{agent_a}/hooks/wake-hook/wake-secret/rotate",
                        headers=owner_b.headers(),
                    ),
                    client.post(
                        f"/agents/{UNKNOWN_ID}/hooks/wake-hook/wake-secret/rotate",
                        headers=owner_b.headers(),
                    ),
                )

                # Source-policy PUT, DELETE, and rotate return exact unknown-agent 404.
                sp_write = {
                    "expected_generation": "0",
                    "operation_id": str(uuid.uuid4()),
                    "runtime_id": str(uuid.uuid4()),
                    "qualification_id": str(uuid.uuid4()),
                    "bundle_digest": "f" * 64,
                }
                sp_mut = {
                    "expected_generation": "0",
                    "operation_id": str(uuid.uuid4()),
                }
                _assert_same_404(
                    client.put(
                        f"/agents/{agent_a}/hooks/nightly/source-policy",
                        json=sp_write,
                        headers=owner_b.headers(),
                    ),
                    client.put(
                        f"/agents/{UNKNOWN_ID}/hooks/nightly/source-policy",
                        json=sp_write,
                        headers=owner_b.headers(),
                    ),
                )
                _assert_same_404(
                    client.delete(
                        f"/agents/{agent_a}/hooks/nightly/source-policy",
                        params=sp_mut,
                        headers=owner_b.headers(),
                    ),
                    client.delete(
                        f"/agents/{UNKNOWN_ID}/hooks/nightly/source-policy",
                        params=sp_mut,
                        headers=owner_b.headers(),
                    ),
                )
                _assert_same_404(
                    client.post(
                        f"/agents/{agent_a}/hooks/nightly/source-policy/rotate",
                        json=sp_mut,
                        headers=owner_b.headers(),
                    ),
                    client.post(
                        f"/agents/{UNKNOWN_ID}/hooks/nightly/source-policy/rotate",
                        json=sp_mut,
                        headers=owner_b.headers(),
                    ),
                )
                assert authority_calls == 0
                assert load_admin_calls == 0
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

        # No hook runs created; wake-secret rotation succeeds for own tenant once unlocked.
        assert pe.rows("SELECT id FROM curie.hook_runs WHERE agent_id = :id", {"id": agent_a}) == []
        own_rot = client.post(
            f"/agents/{agent_a}/hooks/wake-hook/wake-secret/rotate",
            headers=owner_a.headers(),
        )
        assert own_rot.status_code == 200, own_rot.text

        # Remediation writes (even with valid operator principal + remediation authority key).
        op_token = _remediation_operator_token(client, platform)
        rem_headers_b = {
            **owner_b.headers(),
            "X-Curie-Approval-Principal": op_token,
            "X-Curie-Remediation-Authority": REMEDIATION_AUTH_KEY,
        }
        rem_doc: dict[str, Any] = {
            "route": "ops-approval",
            "limits": {
                "per_policy_per_hour": 3,
                "per_incident_per_target": 1,
                "incident_window_seconds": 3600,
                "approval_ttl_seconds": 14400,
            },
            "actions": [
                {
                    "name": "restart",
                    "kind": "remediate",
                    "connector": "acme",
                    "tool": "restart",
                    "arguments": {
                        "service": {"type": "string", "allowed": ["svc-a"]},
                    },
                    "target": {"argument": "service", "allowed": ["svc-a"]},
                    "reversibility": "idempotent",
                    "precondition": {
                        "connector": "acme-check",
                        "tool": "health",
                        "arguments": {"query": "scalar(example_error_ratio)"},
                        "pointer": "/data/1",
                        "comparator": "gt",
                        "value": 0.5,
                    },
                    "verifier": {
                        "connector": "acme-check",
                        "tool": "health",
                        "arguments": {"query": "scalar(example_error_ratio)"},
                        "pointer": "/data/1",
                        "comparator": "lt",
                        "value": 0.05,
                        "settle_seconds": 30,
                        "deadline_seconds": 60,
                        "interval_seconds": 30,
                        "consecutive": 1,
                    },
                    "automatic": False,
                }
            ],
        }
        rem_put = {
            "expected_generation": "1",
            "operation_id": str(uuid.uuid4()),
            "policy": rem_doc,
        }
        rem_mut = {"expected_generation": "1", "operation_id": str(uuid.uuid4())}

        _assert_same_404(
            client.put(
                f"/agents/{agent_a}/hooks/nightly/remediation-policy",
                json=rem_put,
                headers=rem_headers_b,
            ),
            client.put(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/remediation-policy",
                json=rem_put,
                headers=rem_headers_b,
            ),
        )
        _assert_same_404(
            client.delete(
                f"/agents/{agent_a}/hooks/nightly/remediation-policy",
                params=rem_mut,
                headers=rem_headers_b,
            ),
            client.delete(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/remediation-policy",
                params=rem_mut,
                headers=rem_headers_b,
            ),
        )
        _assert_same_404(
            client.post(
                f"/agents/{agent_a}/hooks/nightly/remediation-policy/arm",
                json=rem_mut,
                headers=rem_headers_b,
            ),
            client.post(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/remediation-policy/arm",
                json=rem_mut,
                headers=rem_headers_b,
            ),
        )
        _assert_same_404(
            client.post(
                f"/agents/{agent_a}/hooks/nightly/remediation-policy/disarm",
                json=rem_mut,
                headers=rem_headers_b,
            ),
            client.post(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/remediation-policy/disarm",
                json=rem_mut,
                headers=rem_headers_b,
            ),
        )
        _assert_same_404(
            client.post(
                f"/agents/{agent_a}/hooks/nightly/remediation-policy/breakers/{breaker_id}/close",
                json={"reason": "cross-tenant close attempt"},
                headers=rem_headers_b,
            ),
            client.post(
                f"/agents/{UNKNOWN_ID}/hooks/nightly/remediation-policy/breakers/{breaker_id}/close",
                json={"reason": "cross-tenant close attempt"},
                headers=rem_headers_b,
            ),
        )

        # Remediation qualifications: PUT and POST verifier-runs match unknown agent 422.
        qual_write = {
            "hook": "nightly",
            "action": "restart",
            "generation": "1",
            "evidence": {},
            "worst_case": "restart one service",
        }
        vrun_start = {"hook": "nightly", "action": "restart", "target": "svc-a"}
        for method, suffix, body in (
            ("PUT", f"/remediation-qualifications/{qual_id}", qual_write),
            ("POST", f"/remediation-qualifications/{qual_id}/verifier-runs", vrun_start),
        ):
            foreign_q = client.request(
                method, f"/agents/{agent_a}{suffix}", json=body, headers=rem_headers_b
            )
            unknown_q = client.request(
                method, f"/agents/{UNKNOWN_ID}{suffix}", json=body, headers=rem_headers_b
            )
            assert unknown_q.status_code == 422, unknown_q.text
            _assert_same_response(foreign_q, unknown_q)

        # Foreign qualification_id submitted against tenant B's OWN agent must match an
        # unknown qualification_id (422 unknown_action), never 409 qualification_conflict.
        own_agent_foreign_qid = client.put(
            f"/agents/{agent_b}/remediation-qualifications/{qual_id}",
            json=qual_write,
            headers=rem_headers_b,
        )
        own_agent_unknown_qid = client.put(
            f"/agents/{agent_b}/remediation-qualifications/{UNKNOWN_ID}",
            json=qual_write,
            headers=rem_headers_b,
        )
        assert own_agent_unknown_qid.status_code == 422, own_agent_unknown_qid.text
        _assert_same_response(own_agent_foreign_qid, own_agent_unknown_qid)

        # Confirm remediation policy generation and breaker are completely untouched.
        pol = pe.rows(
            "SELECT generation, armed, active FROM curie.remediation_policies "
            "WHERE agent_id = :id AND hook = 'nightly'",
            {"id": agent_a},
        )[0]
        assert (pol["generation"], pol["armed"], pol["active"]) == (1, False, True)
        brk = pe.rows(
            "SELECT closed_at FROM curie.remediation_breakers WHERE id = :id",
            {"id": breaker_id},
        )[0]
        assert brk["closed_at"] is None


def test_channels_actions_approvals_evals_and_factory_decisions_writes_are_tenant_scoped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """POST /channels/token, /channels/admission, /actions, /actions/{id}/complete,
    /actions/{id}/undo, /approvals, /approvals/{id}/resolve, /evals/trigger,
    /evals/report, and /agents/{id}/work-items/{wid}/decision enforce tenant boundaries."""

    class _FakeGitHubReporter:
        def __init__(self) -> None:
            self.calls = 0

        async def report_eval(self, *args: Any, **kwargs: Any) -> str:
            self.calls += 1
            return "success"

    fake_reporter = _FakeGitHubReporter()

    with _two_tenant_stack(tmp_path, monkeypatch) as (
        client,
        owner_a,
        owner_b,
        platform,
        login_code,
        _github,
    ):
        client.app.dependency_overrides[get_github_reporter] = lambda: fake_reporter  # type: ignore[attr-defined]
        try:
            agent_a = _seed_agent(owner_a.tenant_id, "acme-ch-a")
            agent_b = _seed_agent(owner_b.tenant_id, "acme-ch-b")

            # Channel bindings for tenant A and tenant B.
            assert (
                client.post(
                    f"/agents/{agent_a}/channels",
                    json={"kind": "slack", "address": "C0EXAMPLE1"},
                    headers=owner_a.headers(),
                ).status_code
                == 201
            )
            assert (
                client.post(
                    f"/agents/{agent_b}/channels",
                    json={"kind": "slack", "address": "C0EXAMPLE2"},
                    headers=owner_b.headers(),
                ).status_code
                == 201
            )

            # POST /channels/token: foreign binding gets exact 404 and does NOT bump generation.
            gen_before = pe.rows(
                "SELECT generation FROM curie.agent_channels "
                "WHERE agent_id = :id AND address = 'C0EXAMPLE1'",
                {"id": agent_a},
            )[0]["generation"]
            foreign_tok = client.post(
                "/channels/token",
                json={"kind": "slack", "address": "C0EXAMPLE1"},
                headers=owner_b.headers(),
            )
            unknown_tok = client.post(
                "/channels/token",
                json={"kind": "slack", "address": "C0EXAMPLE0"},
                headers=owner_b.headers(),
            )
            assert foreign_tok.status_code == 404, foreign_tok.text
            assert unknown_tok.status_code == 404, unknown_tok.text
            assert foreign_tok.json()["detail"].replace("C0EXAMPLE1", "ADDR") == unknown_tok.json()[
                "detail"
            ].replace("C0EXAMPLE0", "ADDR")
            gen_after = pe.rows(
                "SELECT generation FROM curie.agent_channels "
                "WHERE agent_id = :id AND address = 'C0EXAMPLE1'",
                {"id": agent_a},
            )[0]["generation"]
            assert gen_after == gen_before

            # Own binding, platform key, and login-code session still mint and bump generation.
            for hdrs in (owner_a.headers(), platform, login_code):
                minted = client.post(
                    "/channels/token",
                    json={"kind": "slack", "address": "C0EXAMPLE1"},
                    headers=hdrs,
                )
                assert minted.status_code == 200, minted.text
            assert (
                pe.rows(
                    "SELECT generation FROM curie.agent_channels "
                    "WHERE agent_id = :id AND address = 'C0EXAMPLE1'",
                    {"id": agent_a},
                )[0]["generation"]
                == gen_before + 3
            )

            # POST /channels/admission refuses principal sessions with 403; platform/login_code ok.
            adm_body = {"kind": "slack", "address": "C0EXAMPLE1", "callers": ["U0EXAMPLE1"]}
            assert (
                client.post(
                    "/channels/admission", json=adm_body, headers=owner_b.headers()
                ).status_code
                == 403
            )
            for admin in (platform, login_code):
                assert (
                    client.post("/channels/admission", json=adm_body, headers=admin).status_code
                    == 200
                )

            # Seed approvals and actions (tenant A + agentless).
            appr_a = uuid.uuid4()
            appr_null = uuid.uuid4()
            act_a = uuid.uuid4()
            act_null = uuid.uuid4()

            async def seed_rows(session: AsyncSession) -> None:
                session.add_all(
                    [
                        Approval(
                            id=appr_a,
                            agent_id=agent_a,
                            conversation_id="conv-a",
                            author="U0EXAMPLE1",
                            summary="Tenant A approval",
                            reply_kind="slack",
                            reply_channel="C0EXAMPLE1",
                            dedupe_key=f"ap-w-a-{uuid.uuid4()}",
                            status=ApprovalStatus.pending,
                            expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
                        ),
                        Approval(
                            id=appr_null,
                            agent_id=None,
                            conversation_id="conv-null",
                            author="U0EXAMPLE1",
                            summary="Agentless approval",
                            reply_kind="slack",
                            reply_channel="C0EXAMPLE1",
                            dedupe_key=f"ap-w-null-{uuid.uuid4()}",
                            status=ApprovalStatus.pending,
                            expires_at=datetime.now(UTC).replace(tzinfo=None) + timedelta(hours=1),
                        ),
                        AgentAction(
                            id=act_a,
                            agent_id=agent_a,
                            conversation_id="conv-a",
                            call_id="call-w-a",
                            tool="mcp__acme__act",
                            dedupe_key=f"act-w-a-{uuid.uuid4()}",
                            status=ActionStatus.succeeded,
                        ),
                        AgentAction(
                            id=act_null,
                            agent_id=None,
                            conversation_id="conv-null",
                            call_id="call-w-null",
                            tool="mcp__acme__act",
                            dedupe_key=f"act-w-null-{uuid.uuid4()}",
                            status=ActionStatus.succeeded,
                        ),
                    ]
                )
                await session.commit()

            pe.with_session(seed_rows)

            # Worker-only writes refuse principal sessions with 403 without mutating rows.
            action_create = {
                "agent_id": str(agent_a),
                "conversation_id": "conv-injected",
                "call_id": "call-inj",
                "tool": "mcp__acme__act",
                "dedupe_key": f"inj-{uuid.uuid4()}",
            }
            assert (
                client.post("/actions", json=action_create, headers=owner_b.headers()).status_code
                == 403
            )
            assert (
                client.post(
                    f"/actions/{act_a}/complete",
                    json={"status": "failed", "error": "injected"},
                    headers=owner_b.headers(),
                ).status_code
                == 403
            )
            approval_create = {
                "agent_id": str(agent_a),
                "conversation_id": "conv-inj",
                "author": "U0EXAMPLE2",
                "summary": "injected",
                "reply_kind": "slack",
                "reply_channel": "C0EXAMPLE1",
                "reply_placeholder": "p-1",
                "dedupe_key": f"ap-inj-{uuid.uuid4()}",
            }
            assert (
                client.post(
                    "/approvals", json=approval_create, headers=owner_b.headers()
                ).status_code
                == 403
            )
            eval_report = {
                "repo_full_name": REPO,
                "sha": "a" * 40,
                "passed_count": 1,
                "total": 1,
            }
            assert (
                client.post(
                    "/evals/report", json=eval_report, headers=owner_b.headers()
                ).status_code
                == 403
            )
            assert fake_reporter.calls == 0

            # Platform key retains POST /actions, /approvals, /evals/report.
            assert client.post("/actions", json=action_create, headers=platform).status_code == 201
            assert (
                client.post("/approvals", json=approval_create, headers=platform).status_code == 201
            )
            assert (
                client.post("/evals/report", json=eval_report, headers=platform).status_code == 200
            )
            assert fake_reporter.calls == 1

            # POST /approvals/{id}/resolve: foreign & agentless return exact unknown 404.
            resolve_body = {"decision": "rejected", "note": "cross-tenant"}
            unknown_resolve = client.post(
                f"/approvals/{UNKNOWN_ID}/resolve",
                json=resolve_body,
                headers=owner_b.headers(),
            )
            _assert_same_404(
                client.post(
                    f"/approvals/{appr_a}/resolve", json=resolve_body, headers=owner_b.headers()
                ),
                unknown_resolve,
            )
            _assert_same_404(
                client.post(
                    f"/approvals/{appr_null}/resolve",
                    json=resolve_body,
                    headers=owner_a.headers(),
                ),
                unknown_resolve,
            )
            assert (
                pe.rows("SELECT status FROM curie.approvals WHERE id = :id", {"id": appr_a})[0][
                    "status"
                ]
                == "pending"
            )
            # Own tenant reaches approval authz/selection (403, not 404); login-code session
            # sees the agentless approval (403, not 404) and resolves a default-tenant approval.
            own_res = client.post(
                f"/approvals/{appr_a}/resolve", json=resolve_body, headers=owner_a.headers()
            )
            assert own_res.status_code == 403, own_res.text
            null_res = client.post(
                f"/approvals/{appr_null}/resolve", json=resolve_body, headers=login_code
            )
            assert null_res.status_code == 403, null_res.text
            default_agent_resp = client.post(
                "/agents",
                json={
                    "name": "acme-default-appr",
                    "channel": {"kind": "slack", "address": "C0EXAMPLE7"},
                    "approval_routes": {
                        "ops": {
                            "resolution": {"kind": "slack", "address": "C0EXAMPLE8"},
                            "approvers": {"users": ["U0ADMIN1"]},
                        }
                    },
                },
                headers=platform,
            )
            assert default_agent_resp.status_code == 201, default_agent_resp.text
            default_agent = default_agent_resp.json()["id"]
            appr_def_resp = client.post(
                "/approvals",
                json={
                    "agent_id": default_agent,
                    "conversation_id": "conv-def",
                    "author": "U0EXAMPLE1",
                    "summary": "default tenant approval",
                    "reply_kind": "slack",
                    "reply_channel": "C0EXAMPLE7",
                    "reply_placeholder": "p-def",
                    "route": "ops",
                    "card_channel": "C0EXAMPLE8",
                    "dedupe_key": f"ap-def-{uuid.uuid4()}",
                },
                headers=platform,
            )
            assert appr_def_resp.status_code == 201, appr_def_resp.text
            appr_def = appr_def_resp.json()["id"]
            assert (
                client.post(
                    f"/approvals/{appr_def}/resolve", json=resolve_body, headers=login_code
                ).status_code
                == 200
            )

            # POST /actions/{id}/undo: foreign & agentless return exact unknown 404, and a
            # console session scopes the very first action lookup (never tenant_id=None).
            undo_lookups: list[uuid.UUID | None] = []
            real_get_action = crud_actions.get_action

            async def _spy_get_action(
                session: AsyncSession, aid: uuid.UUID, *, tenant_id: uuid.UUID | None
            ) -> Any:
                undo_lookups.append(tenant_id)
                return await real_get_action(session, aid, tenant_id=tenant_id)

            monkeypatch.setattr(crud_actions, "get_action", _spy_get_action)
            undo_body = {"reason": "cross-tenant"}
            unknown_undo = client.post(
                f"/actions/{UNKNOWN_ID}/undo", json=undo_body, headers=owner_b.headers()
            )
            undo_lookups.clear()
            _assert_same_404(
                client.post(f"/actions/{act_a}/undo", json=undo_body, headers=owner_b.headers()),
                unknown_undo,
            )
            assert undo_lookups == [owner_b.tenant_id]
            _assert_same_404(
                client.post(f"/actions/{act_null}/undo", json=undo_body, headers=owner_a.headers()),
                unknown_undo,
            )
            monkeypatch.setattr(crud_actions, "get_action", real_get_action)
            # Own tenant reaches the domain check (not 404: 409 not undoable).
            own_undo = client.post(
                f"/actions/{act_a}/undo", json=undo_body, headers=owner_a.headers()
            )
            assert own_undo.status_code != 404, own_undo.text

            # POST /evals/trigger: foreign agent or version returns exact 404, queue untouched.
            ver_a = uuid.UUID(
                client.post(
                    f"/agents/{agent_a}/versions",
                    json={"version_label": "1.0.0", "created_by": "owner-a"},
                    headers=owner_a.headers(),
                ).json()["id"]
            )
            assert (
                client.put(
                    f"/agents/{agent_a}/versions/{ver_a}/bundle",
                    files={"file": ("bundle.zip", _minimal_bundle_bytes(), "application/zip")},
                    headers=owner_a.headers(),
                ).status_code
                == 201
            )
            valkey: redis.Redis = connect_or_skip(decode_responses=True)
            eval_stream = get_settings().eval_stream
            try:
                valkey.delete(eval_stream)
                _assert_same_404(
                    client.post(
                        "/evals/trigger",
                        json={"agent_id": str(agent_a), "version_id": str(ver_a)},
                        headers=owner_b.headers(),
                    ),
                    client.post(
                        "/evals/trigger",
                        json={"agent_id": str(UNKNOWN_ID), "version_id": str(ver_a)},
                        headers=owner_b.headers(),
                    ),
                )
                _assert_same_404(
                    client.post(
                        "/evals/trigger",
                        json={"agent_id": str(agent_b), "version_id": str(ver_a)},
                        headers=owner_b.headers(),
                    ),
                    client.post(
                        "/evals/trigger",
                        json={"agent_id": str(agent_b), "version_id": str(UNKNOWN_ID)},
                        headers=owner_b.headers(),
                    ),
                )
                assert valkey.xlen(eval_stream) == 0

                # Own tenant and platform still enqueue.
                assert (
                    client.post(
                        "/evals/trigger",
                        json={"agent_id": str(agent_a), "version_id": str(ver_a)},
                        headers=owner_a.headers(),
                    ).status_code
                    == 200
                )
                assert valkey.xlen(eval_stream) == 1
            finally:
                valkey.delete(eval_stream)
                valkey.close()

            # POST /agents/{id}/work-items/{wid}/decision: foreign AND legacy NULL-tenant hidden.
            wi_a, dec_a = _seed_work_item_with_decision(
                agent_a, tenant_id=owner_a.tenant_id, issue_number=301
            )
            wi_null, dec_null = _seed_work_item_with_decision(
                agent_a, tenant_id=None, issue_number=302
            )
            dec_body_a = {
                "decision_id": str(dec_a),
                "question_version": 1,
                "choice": "once",
                "displayed_level": 2,
                "request_key": str(uuid.uuid4()),
            }
            dec_body_null = {
                "decision_id": str(dec_null),
                "question_version": 1,
                "choice": "once",
                "displayed_level": 2,
                "request_key": str(uuid.uuid4()),
            }
            dec_unknown = client.post(
                f"/agents/{UNKNOWN_ID}/work-items/{UNKNOWN_ID}/decision",
                json=dec_body_a,
                headers=owner_b.headers(),
            )
            _assert_same_404(
                client.post(
                    f"/agents/{agent_a}/work-items/{wi_a}/decision",
                    json=dec_body_a,
                    headers=owner_b.headers(),
                ),
                dec_unknown,
            )
            _assert_same_404(
                client.post(
                    f"/agents/{agent_a}/work-items/{wi_null}/decision",
                    json=dec_body_null,
                    headers=owner_a.headers(),
                ),
                dec_unknown,
            )
        finally:
            client.app.dependency_overrides.clear()  # type: ignore[attr-defined]
