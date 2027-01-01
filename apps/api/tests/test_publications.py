"""Durable, approval-gated publication control-plane contracts.

The API owns only durable state and operator-credential redemption.  Resolving a
publication approval never enqueues a model turn and never performs Kubernetes
or GitHub side effects; the worker reconciles the durable publication row.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import itertools
import json
import subprocess
import sys
import tarfile
import threading
import time
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import unquote, urlsplit

import channel_protocol
import httpx
import pytest
import redis
import redis.asyncio as aioredis
from curie_api import approval_principal
from curie_api.config import get_settings
from curie_api.crud import (
    approvals as crud_approvals,
)
from curie_api.crud import (
    errors as crud_errors,
)
from curie_api.crud import (
    lineages as crud_lineages,
)
from curie_api.crud import (
    publications as crud_publications,
)
from curie_api.factory_comment_text import github_ask_line
from curie_api.factory_rediscovery import issue_marker
from curie_api.forges.types import TrackerIssueRef
from curie_api.github_app import _RESOLVERS
from curie_api.main import create_app
from curie_api.resumequeue import ResumeQueue
from curie_api.schemas.channels import ChannelBindingWrite
from curie_api.schemas.publications import PublicationCreate
from curie_api.sweeper import sweep_expired_approvals
from curie_internal import sandbox_token
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE
from curie_telemetry import record_metric
from curie_test_support.valkey import connect_or_skip
from fastapi import Response
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

sys.path.insert(0, str(Path(__file__).resolve().parent))

from curie_api.forges.registry import forges_registry
from forge_fakes.github import REPO as FACTORY_REPO
from forge_fakes.github import REPO_ID as FACTORY_REPO_ID
from forge_fakes.github import forges_document, forges_env_json, github_repository_binding
from forge_fakes.github_comments import _rows as _factory_rows
from forge_fakes.github_comments import admitted, comments  # noqa: F401
from test_factory_terminus import (  # noqa: F401
    _label as _factory_label,
)
from test_factory_terminus import (
    _request as _factory_request,
)
from test_factory_terminus import (
    _start_running as _start_factory_request,
)

REPO = "acme-corp/acme-bot"
WORKER_TOKEN = "example-publication-worker-token"
WORKER_HEADERS = {"X-Curie-Worker-Token": WORKER_TOKEN}
PATCH_LIMIT = 900_000
BASE_SHA = "0123456789abcdef0123456789abcdef01234567"
FIRST_REVISION_SHA = "1123456789abcdef0123456789abcdef01234567"
SECOND_REVISION_SHA = "2123456789abcdef0123456789abcdef01234567"
EXTERNAL_REVISION_SHA = "3123456789abcdef0123456789abcdef01234567"
PR_NUMBER = 123
PR_URL = f"https://github.com/{REPO}/pull/{PR_NUMBER}"
ENTERPRISE_HTML_BASE = "https://github.example.com/forge"
ENTERPRISE_API_URL = f"{ENTERPRISE_HTML_BASE}/api/v3"
ENTERPRISE_PR_URL = f"{ENTERPRISE_HTML_BASE}/{REPO}/pull/{PR_NUMBER}"
CLUSTER_MESSAGE_ADAPTER = "curie-cluster-message"
_PUBLICATION_TRACEPARENT = "00-7123456789abcdef0123456789abcdef-7123456789abcdef-01"
_REPLAY_TRACEPARENT = "00-8123456789abcdef0123456789abcdef-8123456789abcdef-01"
FACTORY_WORKER_HEADERS = {"X-Curie-Worker-Token": "factory-terminus-worker"}


@pytest.fixture
def publication_stack(
    _disposable_db: Any, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
) -> Iterator[tuple[TestClient, str]]:
    forge = getattr(request, "param", None)
    if forge is not None:
        monkeypatch.setenv("GITHUB_API_URL", forge["api_url"])
        monkeypatch.setenv("GITHUB_CLONE_BASE", forge["html_base"])
    runs_stream = f"test:curie:publication-runs:{uuid.uuid4().hex}"
    monkeypatch.setenv("RUNS_STREAM", runs_stream)
    monkeypatch.setenv("INTERNAL_WORKER_TOKEN", WORKER_TOKEN)
    monkeypatch.setenv("APPROVAL_SWEEP_INTERVAL_S", "0")
    monkeypatch.setenv("RESUME_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("DEAD_LETTER_WATCH_INTERVAL_S", "0")
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_publication_operator")
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", '["acme-corp/*"]')
    get_settings.cache_clear()
    _RESOLVERS.clear()
    with TestClient(create_app()) as test_client:
        yield test_client, runs_stream
    valkey = connect_or_skip(decode_responses=True)
    valkey.delete(runs_stream, f"{runs_stream}:dead")
    valkey.close()
    _RESOLVERS.clear()
    get_settings.cache_clear()


def _create_deployment(
    client: TestClient,
    auth_headers: dict[str, str],
    *,
    name: str | None = None,
    channel: str = "C0EXAMPLE1",
    workspace_enabled: bool = True,
) -> dict[str, Any]:
    suffix = uuid.uuid4().hex[:8]
    agent_response = client.post(
        "/agents",
        json={
            "name": name or f"publisher-{suffix}",
            "channel": {"kind": "slack", "address": channel},
            "repo_full_name": REPO,
        },
        headers=auth_headers,
    )
    assert agent_response.status_code == 201, agent_response.text
    agent_id = agent_response.json()["id"]
    version_response = client.post(
        f"/agents/{agent_id}/versions",
        json={"version_label": "v1", "created_by": "operator"},
        headers=auth_headers,
    )
    assert version_response.status_code == 201, version_response.text
    deployment_response = client.post(
        "/deployments",
        json={
            "agent_id": agent_id,
            "version_id": version_response.json()["id"],
            "environment": "dev",
            "workspace_enabled": workspace_enabled,
        },
        headers=auth_headers,
    )
    assert deployment_response.status_code == 201, deployment_response.text
    return deployment_response.json()


def _publication_payload(
    deployment_id: str,
    *,
    patch: bytes = b"diff --git a/README.md b/README.md\n",
    dedupe_key: str | None = None,
    author: str = "U0REQUEST1",
    expires_in_seconds: int | None = 600,
    conversation_id: str | None = None,
    base_sha: str = BASE_SHA,
) -> dict[str, Any]:
    return {
        "deployment_id": deployment_id,
        "conversation_id": conversation_id or f"thread-{uuid.uuid4().hex[:8]}",
        "repo_full_name": REPO,
        "author": author,
        "summary": "Publish the repository changes",
        "reply_kind": "slack",
        "reply_channel": "C0EXAMPLE1",
        "reply_placeholder": "1700000000.000001",
        "dedupe_key": dedupe_key or f"publish-{uuid.uuid4().hex}",
        "base_sha": base_sha,
        "patch_b64": base64.b64encode(patch).decode(),
        "changed_paths": ["README.md"],
        "expires_in_seconds": expires_in_seconds,
    }


def _workspace_identity(payload: Mapping[str, Any]) -> str:
    """Return the canonical authorization key for either worker request shape."""

    if payload.get("reply_conversation_id") is not None:
        return str(payload["conversation_id"])

    return channel_protocol.scoped_conversation_id(
        str(payload["reply_kind"]),
        str(payload["reply_channel"]),
        str(payload["conversation_id"]),
    )


def _worker_request() -> Any:
    """A request for a direct route call; the GitHub credential reads no HTTP client."""

    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(http_client=None)))


def test_publication_schema_refuses_github_workflow_changes() -> None:
    payload = _publication_payload(str(uuid.uuid4()))
    payload["changed_paths"] = [".github/workflows/publish.yml"]

    with pytest.raises(ValidationError, match="workflow changes cannot be published"):
        PublicationCreate.model_validate(payload)


def test_publication_schema_refuses_github_metadata_changes() -> None:
    for path in (
        ".github/actions/build/action.yml",
        ".github/CODEOWNERS",
        ".GITHUB/CODEOWNERS",
    ):
        payload = _publication_payload(str(uuid.uuid4()))
        payload["changed_paths"] = [path]

        with pytest.raises(ValidationError, match="GitHub metadata changes cannot be published"):
            PublicationCreate.model_validate(payload)


def test_publication_schema_accepts_the_builtin_reply_adapter_without_an_endpoint() -> None:
    reply_ref = str(uuid.uuid4())
    payload = _publication_payload(str(uuid.uuid4()))
    payload.update(
        reply_placeholder=reply_ref,
        reply_endpoint=None,
        reply_adapter=CLUSTER_MESSAGE_ADAPTER,
    )

    publication = PublicationCreate.model_validate(payload)

    assert publication.reply_placeholder == reply_ref
    assert publication.reply_endpoint is None
    assert publication.reply_adapter == CLUSTER_MESSAGE_ADAPTER

    # The exception is purpose-scoped. Operators still cannot configure the
    # built-in worker adapter on a durable channel binding and shadow its trust.
    with pytest.raises(ValidationError, match="reserved"):
        ChannelBindingWrite.model_validate(
            {
                "kind": "email",
                "address": "ops@example.test",
                "endpoint": "https://adapter.example.test/replies",
                "adapter": CLUSTER_MESSAGE_ADAPTER,
            }
        )


@pytest.mark.parametrize(
    "route",
    [
        {"reply_endpoint": None, "reply_adapter": "agentmail-sandbox"},
        {
            "reply_endpoint": "https://adapter.example.test/replies",
            "reply_adapter": None,
        },
    ],
)
def test_ordinary_publication_adapters_still_require_both_route_halves(
    route: dict[str, str | None],
) -> None:
    payload = _publication_payload(str(uuid.uuid4()))
    # An "ordinary" (non-Slack) reply route: `_publication_payload` defaults
    # to `reply_kind="slack"`, whose route is a declared IDENTITY under
    # ADR-0168 decision 3, not an arbitrary adapter -- "agentmail-sandbox"
    # would be refused as an undeclared Slack identity rather than exercising
    # the both-or-neither rule this test is actually about.
    payload["reply_kind"] = "email"
    payload["reply_channel"] = "ops@example.test"
    payload.update(route)

    with pytest.raises(ValidationError, match="endpoint and adapter together"):
        PublicationCreate.model_validate(payload)

    payload.update(
        reply_endpoint="https://adapter.example.test/replies",
        reply_adapter="agentmail-sandbox",
    )
    ordinary = PublicationCreate.model_validate(payload)
    assert ordinary.reply_endpoint == "https://adapter.example.test/replies"
    assert ordinary.reply_adapter == "agentmail-sandbox"


def test_publication_schema_stores_the_default_slack_identity_by_name() -> None:
    """A Slack reply route names its identity (ADR-0168 decision 3), checked
    against the identities this installation declares; the omitted and the
    explicit spelling both store `default`."""

    omitted = _publication_payload(str(uuid.uuid4()))
    assert PublicationCreate.model_validate(omitted).reply_adapter == "default"

    explicit = _publication_payload(str(uuid.uuid4()))
    explicit["reply_adapter"] = "default"
    assert PublicationCreate.model_validate(explicit).reply_adapter == "default"


def test_publication_schema_refuses_an_undeclared_slack_identity_with_no_endpoint() -> None:
    payload = _publication_payload(str(uuid.uuid4()))
    payload["reply_adapter"] = "second"

    with pytest.raises(ValidationError, match="'second'.*default"):
        PublicationCreate.model_validate(payload)


def test_a_slack_reply_endpoint_is_a_per_turn_origin_and_the_adapter_an_identity() -> None:
    """A CLI stub turn carries its Slack Web API base in `reply_endpoint` (issue
    #19); `reply_adapter` is still the identity, checked like any other, so
    the retired custom-transport form's credential slug beside an endpoint is
    refused as an undeclared identity."""

    stub = _publication_payload(str(uuid.uuid4()))
    stub["reply_endpoint"] = "http://cli-stub.test/api/"
    assert PublicationCreate.model_validate(stub).reply_adapter == "default"

    retired = _publication_payload(str(uuid.uuid4()))
    retired["reply_endpoint"] = "http://127.0.0.1:1"
    retired["reply_adapter"] = "proof-offline"
    with pytest.raises(ValidationError, match="'proof-offline'"):
        PublicationCreate.model_validate(retired)


def test_builtin_reply_adapter_and_ref_persist_on_both_publication_rows(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    reply_ref = str(uuid.uuid4())
    payload = _publication_payload(deployment["id"], dedupe_key="builtin-cluster-message-reply")
    payload.update(
        reply_placeholder=reply_ref,
        reply_endpoint=None,
        reply_adapter=CLUSTER_MESSAGE_ADAPTER,
    )

    status_code, publication = _create_publication(client, payload)

    assert status_code == 201
    stored = _rows(
        "SELECT p.reply_placeholder AS publication_ref, "
        "p.reply_endpoint AS publication_endpoint, "
        "p.reply_adapter AS publication_adapter, "
        "a.reply_placeholder AS approval_ref, "
        "a.reply_endpoint AS approval_endpoint, "
        "a.reply_adapter AS approval_adapter "
        "FROM curie.publications p "
        "JOIN curie.approvals a ON a.id = p.approval_id "
        "WHERE p.id = :id",
        {"id": publication["id"]},
    )[0]
    assert stored == {
        "publication_ref": reply_ref,
        "publication_endpoint": None,
        "publication_adapter": CLUSTER_MESSAGE_ADAPTER,
        "approval_ref": reply_ref,
        "approval_endpoint": None,
        "approval_adapter": CLUSTER_MESSAGE_ADAPTER,
    }


@pytest.mark.parametrize(
    ("reply_adapter", "requested_identity", "reply_identity"),
    [
        (CLUSTER_MESSAGE_ADAPTER, "acme-named", "acme-named"),
        (CLUSTER_MESSAGE_ADAPTER, None, None),
        (CLUSTER_MESSAGE_ADAPTER, "default", None),
        ("acme-named", "acme-named", None),
    ],
)
def test_relay_publication_preserves_binding_identity_and_refuses_changed_replay(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
    reply_adapter: str,
    requested_identity: str | None,
    reply_identity: str | None,
) -> None:
    from curie_api.models import Approval
    from curie_api.resumequeue import build_resume_turn

    monkeypatch.setenv(
        "CURIE_SLACK_IDENTITIES",
        json.dumps(
            [
                {
                    "name": "default",
                    "app_token_env": "SLACK_APP_TOKEN",
                    "bot_token_env": "SLACK_BOT_TOKEN",
                    "signing_secret_env": "SLACK_SIGNING_SECRET",
                },
                {
                    "name": "acme-named",
                    "app_token_env": "CURIE_SLACK_APP_TOKEN__0",
                    "bot_token_env": "CURIE_SLACK_BOT_TOKEN__0",
                    "signing_secret_env": None,
                },
            ]
        ),
    )
    get_settings.cache_clear()
    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    named_binding = client.post(
        f"/agents/{deployment['agent_id']}/channels",
        json={"kind": "slack", "address": "C0EXAMPLE1", "adapter": "acme-named"},
        headers=auth_headers,
    )
    assert named_binding.status_code == 201, named_binding.text
    thread = "1700000000.000100"
    binding_identity = (
        reply_identity or "default" if reply_adapter == CLUSTER_MESSAGE_ADAPTER else reply_adapter
    )
    scoped_thread = channel_protocol.scoped_conversation_id(
        "slack", "C0EXAMPLE1", thread, identity=binding_identity
    )
    reply_ref = str(uuid.uuid4())
    payload = _publication_payload(deployment["id"], conversation_id=scoped_thread)
    payload.update(
        reply_conversation_id=thread,
        reply_placeholder=reply_ref,
        reply_adapter=reply_adapter,
        reply_identity=requested_identity,
    )
    status, publication = _create_publication(client, payload)
    assert status == 201
    assert _rows(
        "SELECT p.reply_identity AS publication_identity, a.reply_identity AS approval_identity, "
        "p.reply_adapter AS publication_adapter, a.reply_adapter AS approval_adapter, "
        "c.adapter AS binding_identity, c.endpoint AS binding_endpoint, "
        "l.binding_generation = c.generation AS current "
        "FROM curie.publications p JOIN curie.approvals a ON a.id = p.approval_id "
        "JOIN curie.thread_publication_lineages l ON l.id = p.lineage_id "
        "LEFT JOIN curie.agent_channels c ON c.id = l.binding_id WHERE p.id = :id",
        {"id": publication["id"]},
    ) == [
        {
            "publication_identity": reply_identity,
            "approval_identity": reply_identity,
            "publication_adapter": reply_adapter,
            "approval_adapter": reply_adapter,
            "binding_identity": binding_identity,
            "binding_endpoint": None,
            "current": True,
        }
    ]
    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert replay.status_code == 200, replay.text
    assert replay.json()["id"] == publication["id"]
    if reply_adapter == CLUSTER_MESSAGE_ADAPTER:
        changed = dict(payload, reply_identity=None if reply_identity else "acme-named")
        refused = client.post("/v1/internal/publications", json=changed, headers=WORKER_HEADERS)
        assert refused.status_code == 409, refused.text
        if reply_identity is None:
            equivalent = dict(
                payload, reply_identity="default" if requested_identity is None else None
            )
            accepted = client.post(
                "/v1/internal/publications", json=equivalent, headers=WORKER_HEADERS
            )
            assert accepted.status_code == 200, accepted.text
            assert accepted.json()["id"] == publication["id"]
    else:
        equivalent = dict(payload, reply_identity=None)
        accepted = client.post("/v1/internal/publications", json=equivalent, headers=WORKER_HEADERS)
        assert accepted.status_code == 200, accepted.text
        assert accepted.json()["id"] == publication["id"]
    assert _counts() == (1, 1)

    resolved = _resolve(client, auth_headers, publication["approval_id"])
    assert resolved.status_code == 200, resolved.text

    async def stored_resume() -> Any:
        engine = create_async_engine(get_settings().database_url)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessionmaker() as session:
                approval = await session.get(Approval, uuid.UUID(publication["approval_id"]))
                assert approval is not None
                return build_resume_turn(approval)
        finally:
            await engine.dispose()

    turn = asyncio.run(stored_resume())
    assert turn.reply_handle.identity == reply_identity
    assert turn.reply_handle.adapter == reply_adapter
    assert turn.reply_handle.placeholder == reply_ref
    assert turn.conversation_id == thread
    assert _stream_entries(runs_stream) == []


def test_a_named_non_slack_adapter_still_builds_the_pre_identity_workspace_key(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """The workspace-key fallback (no `reply_conversation_id`) only ever runs
    for a request shaped like a pre-#2274 producer, which wrote every route's
    key unidentified. A NAMED non-Slack adapter must not turn into an identity
    segment here either -- not only the built-in relay sentinel -- because
    such a producer predates the identity segment itself and never wrote one.
    """

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    address = "acme-legacy-mail@example.test"
    payload = _publication_payload(deployment["id"], dedupe_key="legacy-named-mail-adapter")
    payload.update(
        reply_kind="email",
        reply_channel=address,
        reply_endpoint="http://acme-legacy-mail-adapter:8080/",
        reply_adapter="acme-legacy-mail",
    )

    # `_workspace_identity` builds the bare form for this payload shape
    # (no `reply_conversation_id`), same as `legacy_producer_thread_key`:
    # the selection call and the publication create must agree on it.
    status_code, publication = _create_publication(client, payload)
    assert status_code == 201, publication

    stored = _rows(
        "SELECT conversation_id FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": publication["lineage_id"]},
    )[0]
    assert stored["conversation_id"] == _workspace_identity(payload)
    assert stored["conversation_id"] == channel_protocol.scoped_conversation_id(
        "email", address, payload["conversation_id"]
    )


def _create_publication(
    client: TestClient,
    payload: dict[str, Any],
    *,
    request_headers: Mapping[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    selected = client.post(
        f"/v1/internal/workspaces/{payload['deployment_id']}/selection",
        json={
            "conversation_id": _workspace_identity(payload),
            "author": payload["author"],
            "repo_full_name": payload["repo_full_name"],
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text
    response = client.post(
        "/v1/internal/publications",
        json=payload,
        headers={**WORKER_HEADERS, **dict(request_headers or {})},
    )
    assert response.status_code in (200, 201), response.text
    return response.status_code, response.json()


def _get_lineage(
    client: TestClient,
    *,
    deployment_id: str,
    conversation_id: str,
    repo_full_name: str = REPO,
) -> Any:
    """Call the current worker endpoint with its canonical scoped identity."""

    return client.get(
        "/v1/internal/publications/lineage",
        params={
            "deployment_id": deployment_id,
            "conversation_id": channel_protocol.scoped_conversation_id(
                "slack", "C0EXAMPLE1", conversation_id
            ),
            "repo_full_name": repo_full_name,
        },
        headers=WORKER_HEADERS,
    )


def _claim_publication_lease(publication_id: str, owner: str) -> int:
    """Stand in for the worker's claim_next lease on one publication."""

    async def run() -> int:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                result = await conn.execute(
                    text(
                        "UPDATE curie.publications SET lease_owner = :owner, "
                        "lease_expires_at = now() + interval '1 minute', "
                        "version = version + 1 WHERE id = :id RETURNING version"
                    ),
                    {"id": uuid.UUID(publication_id), "owner": owner},
                )
                return int(result.scalar_one())
        finally:
            await engine.dispose()

    return asyncio.run(run())


def _advance_lineage(
    client: TestClient,
    publication_id: str,
    *,
    expected_version: int,
    expected_head_sha: str | None,
    head_sha: str,
    state: str = "open",
    pr_number: int = PR_NUMBER,
    pr_url: str = PR_URL,
    lease: tuple[int, str] | None = None,
    marker_revision: str | None = None,
) -> Any:
    if lease is None:
        owner = "api-test-worker"
        lease = (_claim_publication_lease(publication_id, owner), owner)
    with _publication_commit_http(
        client, publication_id, head_sha, marker_revision=marker_revision or publication_id
    ):
        return _patch_lineage(
            client,
            publication_id,
            expected_version,
            expected_head_sha,
            head_sha,
            state,
            pr_number,
            pr_url,
            lease,
        )


@contextmanager
def _publication_commit_http(
    client: TestClient, publication_id: str, head_sha: str, *, marker_revision: str
) -> Iterator[None]:
    rows = _rows(
        "SELECT expected_prior_head, repo_full_name FROM curie.publications WHERE id = :id",
        {"id": uuid.UUID(publication_id)},
    )
    if not rows:
        yield
        return
    row = rows[0]
    parent = row["expected_prior_head"]
    repo = row["repo_full_name"]
    original = client.app.state.http_client
    fixture_token = (
        "fixture-publication-app-token"
        if get_settings().github_app_id
        else "ghp_publication_operator"
    )
    # Observed GitHubCodeHost._token contract: REST uses the Git Basic header.
    adapter_authorization = "Basic " + base64.b64encode(
        f"x-access-token:{fixture_token}".encode()
    ).decode("ascii")

    async def handle(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        # https://docs.github.com/en/rest/git/commits#get-a-commit-object
        # https://docs.github.com/en/rest/git/refs#get-a-reference
        if f"/repos/{repo}/git/commits/" in path:
            assert request.headers["authorization"] == adapter_authorization
            sha = path.rsplit("/", 1)[-1]
            if sha == head_sha:
                return httpx.Response(
                    200,
                    json={
                        "sha": sha,
                        "parents": [{"sha": parent}],
                        "message": f"Publish\n\nCurie-Revision: {marker_revision}\n",
                    },
                )
            if sha == parent:
                return httpx.Response(200, json={"sha": sha, "parents": [], "message": "Base"})
            return httpx.Response(404, json={"message": "Unknown fixture commit"})
        if f"/repos/{repo}/git/ref/heads/" in path:
            assert request.headers["authorization"] == adapter_authorization
            branch = unquote(path.split("/git/ref/heads/", 1)[1])
            return httpx.Response(
                200,
                json={
                    "ref": f"refs/heads/{branch}",
                    "object": {"type": "commit", "sha": parent},
                },
            )
        if path.endswith(f"/repos/{repo}") and not get_settings().github_app_id:
            assert request.headers["authorization"] == adapter_authorization
            return httpx.Response(
                200,
                json={
                    "id": 9001,
                    "full_name": repo,
                    "default_branch": "main",
                },
            )
        return await original.send(request)

    injected = httpx.AsyncClient(transport=httpx.MockTransport(handle))
    client.app.state.http_client = injected
    try:
        yield
    finally:
        client.app.state.http_client = original
        asyncio.run(injected.aclose())


def _patch_lineage(
    client: TestClient,
    publication_id: str,
    expected_version: int,
    expected_head_sha: str | None,
    head_sha: str,
    state: str,
    pr_number: int,
    pr_url: str,
    lease: tuple[int, str],
) -> Any:
    return client.patch(
        f"/v1/internal/publications/{publication_id}/lineage",
        json={
            "expected_version": expected_version,
            "expected_head_sha": expected_head_sha,
            "expected_publication_version": lease[0],
            "lease_owner": lease[1],
            "state": state,
            "pr_number": pr_number,
            "pr_url": pr_url,
            "head_sha": head_sha,
            "metadata_updated_at": None,
        },
        headers=WORKER_HEADERS,
    )


def _mark_outcome_history_ready(publication_id: str) -> None:
    """Stand in for the worker transcript outbox in API-only lineage tests."""

    _execute(
        "UPDATE curie.publications SET outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(publication_id)},
    )


def _open_lineage(
    client: TestClient,
    auth_headers: dict[str, str],
    *,
    conversation_id: str,
    pr_url: str = PR_URL,
    deployment: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if deployment is None:
        deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key=f"{conversation_id}-revision-one",
        ),
    )
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        pr_url=pr_url,
    )
    assert advanced.status_code == 200, advanced.text
    _mark_outcome_history_ready(publication["id"])
    return deployment, publication


def _get_lineage_with_http(
    client: TestClient,
    *,
    deployment_id: str,
    conversation_id: str,
    handler: Any,
) -> Any:
    injected = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    original = client.app.state.http_client
    client.app.state.http_client = injected
    try:
        return _get_lineage(
            client,
            deployment_id=deployment_id,
            conversation_id=conversation_id,
        )
    finally:
        client.app.state.http_client = original
        asyncio.run(injected.aclose())


def _healthy_github_pr(*, branch: str, head_sha: str) -> httpx.Response:
    """A verified-open GitHub response for lineage/CAS control reads."""

    return httpx.Response(
        200,
        json={
            "number": PR_NUMBER,
            "html_url": PR_URL,
            "state": "open",
            "merged": False,
            "base": {"ref": "main", "sha": BASE_SHA},
            "head": {"ref": branch, "sha": head_sha},
        },
    )


def _rows(query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    async def run() -> list[dict[str, Any]]:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as conn:
                result = await conn.execute(text(query), params or {})
                return [dict(row._mapping) for row in result]
        finally:
            await engine.dispose()

    return asyncio.run(run())


def _execute(query: str, params: dict[str, Any] | None = None) -> None:
    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text(query), params or {})
        finally:
            await engine.dispose()

    asyncio.run(run())


def _make_publication_legacy(
    publication_id: str,
    deployment_id: str,
    payload: Mapping[str, Any],
) -> None:
    """Model an exact pre-scoping row without inventing a canonical identity."""

    _execute(
        "UPDATE curie.publications SET workspace_conversation_id = NULL WHERE id = :publication_id",
        {"publication_id": publication_id},
    )
    _execute(
        "UPDATE curie.thread_workspaces SET conversation_id = :bare "
        "WHERE selected_by_deployment_id = :deployment_id "
        "AND conversation_id = :scoped",
        {
            "bare": payload["conversation_id"],
            "deployment_id": deployment_id,
            "scoped": _workspace_identity(payload),
        },
    )


def _counts() -> tuple[int, int]:
    row = _rows(
        "SELECT (SELECT count(*) FROM curie.approvals) AS approvals, "
        "(SELECT count(*) FROM curie.publications) AS publications"
    )[0]
    return int(row["approvals"]), int(row["publications"])


def test_publication_approval_privately_preserves_the_first_inbound_carrier(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Publication creation is the approval sibling, including replay privacy."""

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="publication-traceparent-example")
    payload["traceparent"] = _REPLAY_TRACEPARENT

    first_status, first = _create_publication(
        client,
        payload,
        request_headers={"traceparent": _PUBLICATION_TRACEPARENT},
    )
    replay_status, replay = _create_publication(
        client,
        payload,
        request_headers={"traceparent": _REPLAY_TRACEPARENT},
    )

    assert first_status == 201
    assert replay_status == 200
    assert replay["id"] == first["id"]
    assert "traceparent" not in first
    assert "traceparent" not in replay
    stored = _rows(
        "SELECT a.traceparent FROM curie.approvals a "
        "JOIN curie.publications p ON p.approval_id = a.id "
        "WHERE p.id = :id",
        {"id": uuid.UUID(first["id"])},
    )
    assert stored == [{"traceparent": _PUBLICATION_TRACEPARENT}]


def test_publication_with_malformed_carrier_persists_null(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(deployment["id"]),
        request_headers={"traceparent": "not-w3c"},
    )

    stored = _rows(
        "SELECT a.traceparent FROM curie.approvals a "
        "JOIN curie.publications p ON p.approval_id = a.id "
        "WHERE p.id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    assert stored == [{"traceparent": None}]


def test_publication_persistence_refuses_casefolded_git_metadata_path(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"])
    payload["changed_paths"] = [".GIT/config"]

    refused = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    assert refused.status_code == 422
    assert "safe repository-relative paths" in refused.text
    assert _counts() == (0, 0)


def _stream_entries(stream: str) -> list[Any]:
    valkey: redis.Redis = connect_or_skip(decode_responses=True)
    try:
        return list(valkey.xrange(stream))
    finally:
        valkey.close()


def _resolve(
    client: TestClient,
    auth_headers: dict[str, str],
    approval_id: str,
    *,
    decision: str = "approved",
    actor: str = "U0REQUEST1",
    channel: str = "C0EXAMPLE1",
    note: str | None = None,
) -> Any:
    token = approval_principal.mint(
        get_settings().approval_chat_attester_secret,
        subject=actor,
        kind="chat",
        actor_channel=channel,
        approval_id=approval_id,
        scope=approval_principal.APPROVE_SCOPE,
        exp=int(datetime.now(UTC).timestamp()) + 60,
    )
    return client.post(
        f"/approvals/{approval_id}/resolve",
        json={"decision": decision, "note": note},
        headers={
            **auth_headers,
            "X-Curie-Approval-Principal": token,
        },
    )


def _assert_patch_private(value: Any, private_fragment: str) -> None:
    def keys(node: Any) -> Iterator[str]:
        if isinstance(node, dict):
            for key, child in node.items():
                yield str(key)
                yield from keys(child)
        elif isinstance(node, list):
            for child in node:
                yield from keys(child)

    rendered = json.dumps(value, sort_keys=True)
    assert {"patch", "patch_b64", "patch_bytes"}.isdisjoint(keys(value))
    assert private_fragment not in rendered


def test_publication_create_is_atomic_private_and_idempotent(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    private_patch = b"private-diff-material-that-must-not-leave-the-api"
    payload = _publication_payload(
        deployment["id"], patch=private_patch, dedupe_key="event-publish-once"
    )

    first_status, first = _create_publication(client, payload)
    second_status, second = _create_publication(client, payload)

    assert first_status == 201
    assert second_status == 200
    assert second["id"] == first["id"]
    assert second["approval_id"] == first["approval_id"]
    assert first["repo_full_name"] == REPO
    assert first["status"] == "pending"
    assert first["version"] == 1
    assert _counts() == (1, 1)
    _assert_patch_private(first, base64.b64encode(private_patch).decode())

    got = client.get(f"/publications/{first['id']}", headers=auth_headers)
    listed = client.get("/publications", headers=auth_headers)
    approval = client.get(f"/approvals/{first['approval_id']}", headers=auth_headers)
    assert got.status_code == listed.status_code == approval.status_code == 200
    _assert_patch_private(got.json(), base64.b64encode(private_patch).decode())
    _assert_patch_private(listed.json(), base64.b64encode(private_patch).decode())
    _assert_patch_private(approval.json(), base64.b64encode(private_patch).decode())

    stored = _rows(
        "SELECT octet_length(patch_bytes) AS size, repo_full_name, approval_id "
        "FROM curie.publications WHERE id = :id",
        {"id": first["id"]},
    )[0]
    assert stored["size"] == len(private_patch)
    assert stored["repo_full_name"] == REPO
    assert str(stored["approval_id"]) == first["approval_id"]

    changed_replay = dict(payload)
    changed_replay["patch_b64"] = base64.b64encode(b"different patch").decode()
    conflict = client.post("/v1/internal/publications", json=changed_replay, headers=WORKER_HEADERS)
    assert conflict.status_code == 409
    assert _counts() == (1, 1)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("repo_full_name", REPO + "\n"),
        ("title", "t" * 257),
        ("body", "b" * 65_537),
    ],
)
def test_publication_create_rejects_noncanonical_or_oversized_text(field: str, value: str) -> None:
    from curie_api.schemas.publications import PublicationCreate

    payload = _publication_payload(str(uuid.uuid4()))
    payload[field] = value
    with pytest.raises(ValidationError):
        PublicationCreate.model_validate(payload)


def test_publication_replay_refuses_a_changed_conversation_or_agent_identity(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="identity-replay")
    _create_publication(client, payload)

    wrong_thread = dict(payload, conversation_id="thread-other")
    rejected_thread = client.post(
        "/v1/internal/publications", json=wrong_thread, headers=WORKER_HEADERS
    )
    assert rejected_thread.status_code == 409

    wrong_channel = dict(payload, reply_channel="C0EXAMPLE2")
    rejected_channel = client.post(
        "/v1/internal/publications", json=wrong_channel, headers=WORKER_HEADERS
    )
    assert rejected_channel.status_code == 409

    wrong_kind = dict(payload, reply_kind="email")
    rejected_kind = client.post(
        "/v1/internal/publications", json=wrong_kind, headers=WORKER_HEADERS
    )
    assert rejected_kind.status_code == 409

    other_deployment = _create_deployment(client, auth_headers, channel="C0EXAMPLE2")
    wrong_agent = dict(payload, deployment_id=other_deployment["id"])
    rejected_agent = client.post(
        "/v1/internal/publications", json=wrong_agent, headers=WORKER_HEADERS
    )
    assert rejected_agent.status_code == 409
    assert _counts() == (1, 1)


def test_null_workspace_publication_replay_refuses_bare_authorization_fallback(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="legacy-exact-replay")
    _, publication = _create_publication(client, payload)
    _make_publication_legacy(publication["id"], deployment["id"], payload)

    exact = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert exact.status_code == 409
    assert _rows(
        "SELECT workspace_conversation_id FROM curie.publications WHERE id = :id",
        {"id": publication["id"]},
    ) == [{"workspace_conversation_id": None}], "legacy replay must not fabricate history"

    crossed = client.post(
        "/v1/internal/publications",
        json={**payload, "reply_channel": "C0EXAMPLE2"},
        headers=WORKER_HEADERS,
    )
    assert crossed.status_code == 409

    assert _counts() == (1, 1)


def test_legacy_publication_replay_rechecks_the_current_allowlist(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="legacy-allowlist-replay")
    _, publication = _create_publication(client, payload)
    _make_publication_legacy(publication["id"], deployment["id"], payload)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", "[]")
    get_settings.cache_clear()

    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert replay.status_code == 409
    assert _counts() == (1, 1)


def test_publication_splits_scoped_thread_identity_from_slack_reply_identity(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    from curie_channel_gateway.slack.slack_sink import _thread_ts
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    scoped_thread = "slack:C0EXAMPLE1:1700000000.000100"
    reply_thread = "1700000000.000100"
    payload = _publication_payload(
        deployment["id"],
        conversation_id=scoped_thread,
        dedupe_key="scoped-thread-bare-slack-reply",
    )
    payload["reply_conversation_id"] = reply_thread

    status_code, publication = _create_publication(client, payload)

    assert status_code == 201
    assert _rows(
        "SELECT a.conversation_id AS reply_conversation_id, "
        "l.conversation_id AS lineage_conversation_id "
        "FROM curie.publications p "
        "JOIN curie.approvals a ON a.id = p.approval_id "
        "JOIN curie.thread_publication_lineages l ON l.id = p.lineage_id "
        "WHERE p.id = :id",
        {"id": publication["id"]},
    ) == [
        {
            "reply_conversation_id": reply_thread,
            "lineage_conversation_id": scoped_thread,
        }
    ]
    assert _thread_ts(reply_thread) == reply_thread
    assert _thread_ts(scoped_thread) is None

    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert replay.status_code == 200, replay.text
    changed_reply = dict(payload, reply_conversation_id="1700000000.000200")
    conflict = client.post("/v1/internal/publications", json=changed_reply, headers=WORKER_HEADERS)
    assert conflict.status_code == 409

    async def claim_outboxes() -> tuple[Any, Any]:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine, schema="curie", lease_owner="split-identity-outbox"
        )
        try:
            card = await store.claim_pending_card()
            assert card is not None
            await store.mark_card_delivered(card.publication_id)
            approved = _resolve(client, auth_headers, publication["approval_id"])
            assert approved.status_code == 200, approved.text
            work = await store.claim_next()
            assert work is not None
            await store.persist_result(
                work.publication_id,
                outcome="failed",
                pr_url=None,
                error="safe terminal fixture",
                metadata_updated_at=None,
            )
            cleanup = await store.claim_pending_cleanup()
            assert cleanup is not None
            await store.mark_cleanup_completed(cleanup.publication_id)
            result = await store.pending_result(work.publication_id)
            assert result is not None
            return card, result
        finally:
            await engine.dispose()

    card, result = asyncio.run(claim_outboxes())
    assert card.target.conversation_id == reply_thread
    assert result.target.conversation_id == reply_thread
    assert result.workspace_conversation_id == scoped_thread


def test_old_worker_publication_falls_back_to_one_conversation_identity(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(
        deployment["id"],
        conversation_id="legacy-worker-conversation",
        dedupe_key="legacy-worker-without-reply-conversation",
    )

    _, publication = _create_publication(client, payload)

    stored = _rows(
        "SELECT a.conversation_id AS reply_conversation_id, "
        "l.conversation_id AS lineage_conversation_id "
        "FROM curie.publications p "
        "JOIN curie.approvals a ON a.id = p.approval_id "
        "JOIN curie.thread_publication_lineages l ON l.id = p.lineage_id "
        "WHERE p.id = :id",
        {"id": publication["id"]},
    )
    assert stored == [
        {
            "reply_conversation_id": payload["conversation_id"],
            "lineage_conversation_id": _workspace_identity(payload),
        }
    ]

    _execute(
        "UPDATE curie.publications "
        "SET lineage_id = NULL, status = 'denied', patch_bytes = NULL, "
        "approval_card_delivery_dead_lettered_at = now(), terminal_at = now() "
        "WHERE id = :id",
        {"id": publication["id"]},
    )

    async def claim_legacy_result() -> Any:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine, schema="curie", lease_owner="legacy-lineageless-result"
        )
        try:
            return await store.pending_result(uuid.UUID(publication["id"]))
        finally:
            await engine.dispose()

    result = asyncio.run(claim_legacy_result())
    assert result is not None
    assert result.target.conversation_id == payload["conversation_id"]
    assert result.workspace_conversation_id == _workspace_identity(payload)


def test_exact_publication_replay_rechecks_the_current_thread_selection(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="selection-revocation-replay")
    _create_publication(client, payload)

    async def revoke_then_reselect() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "DELETE FROM curie.thread_workspaces "
                        "WHERE selected_by_deployment_id = :deployment_id "
                        "AND conversation_id = :conversation_id"
                    ),
                    {
                        "deployment_id": deployment["id"],
                        "conversation_id": _workspace_identity(payload),
                    },
                )
        finally:
            await engine.dispose()

    asyncio.run(revoke_then_reselect())
    reselected = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": _workspace_identity(payload),
            "author": payload["author"],
            "repo_full_name": "acme-corp/acme-api",
        },
        headers=WORKER_HEADERS,
    )
    assert reselected.status_code == 200, reselected.text
    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert replay.status_code == 409


def test_exact_publication_replay_rechecks_the_current_allowlist(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="allowlist-revocation-replay")
    _create_publication(client, payload)
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", "[]")
    get_settings.cache_clear()

    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)
    assert replay.status_code == 409


def test_publication_credential_resolution_does_not_block_the_event_loop(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A synchronous installation-token mint must run outside FastAPI's loop."""

    from curie_api.routers.publications import redeem_publication_credential

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text

    resolver_started = threading.Event()
    loop_progressed = threading.Event()

    def blocking_resolver(_: str, *, html_base: str, credentials: Any) -> tuple[str, str]:
        resolver_started.set()
        # A blocked loop never sets the event, however long this waits, so the
        # budget only has to outlast thread wakeups on a contended runner: 0.5s
        # failed 1 in 20 under `pytest -n 4` on 4 vCPU (run 34542518036).
        if not loop_progressed.wait(timeout=10):
            raise AssertionError("credential resolver blocked the event loop")
        return "https://github.com/acme-corp/acme-bot.git", "Basic eC1hY2Nlc3MtdG9rZW46dGVzdA=="

    monkeypatch.setattr(
        "curie_api.forges.github.code_host.resolve_repository_credential", blocking_resolver
    )

    async def exercise() -> str:
        engine = create_async_engine(get_settings().database_url)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessionmaker() as session:
                call = asyncio.create_task(
                    redeem_publication_credential(
                        uuid.UUID(publication["id"]), _worker_request(), session, Response()
                    )
                )

                async def prove_progress() -> None:
                    await asyncio.to_thread(resolver_started.wait)
                    await asyncio.sleep(0)
                    loop_progressed.set()

                progress = asyncio.create_task(prove_progress())
                result = await asyncio.wait_for(call, timeout=15)
                await progress
                return result.authorization_header
        finally:
            await engine.dispose()

    assert asyncio.run(exercise()) == "Basic eC1hY2Nlc3MtdG9rZW46dGVzdA=="


def test_publication_repo_must_match_the_thread_selection(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"])
    selected = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": _workspace_identity(payload),
            "author": payload["author"],
            "repo_full_name": REPO,
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text
    payload["repo_full_name"] = "acme-corp/acme-api"

    refused = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    assert refused.status_code == 409
    assert "differs" in refused.json()["detail"]
    assert _counts() == (0, 0)


def test_publication_without_a_selected_workspace_is_inert(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="generic-no-selection")

    refused = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    assert refused.status_code == 409
    assert _counts() == (0, 0)


@pytest.mark.parametrize(
    "changed_route",
    [
        {"reply_kind": "email"},
        {"reply_channel": "C0EXAMPLE2"},
        {"conversation_id": "1700000000.000200"},
    ],
)
def test_publication_route_substitution_derives_an_unselected_identity(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    changed_route: dict[str, str],
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], dedupe_key="route-substitution")
    payload["conversation_id"] = "1700000000.000100"
    selected = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": _workspace_identity(payload),
            "author": payload["author"],
            "repo_full_name": payload["repo_full_name"],
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text

    refused = client.post(
        "/v1/internal/publications",
        json={**payload, **changed_route},
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 409
    assert _counts() == (0, 0)


def test_publication_card_outbox_acks_original_turn_before_job_claim(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Real Postgres owns card retry; the source turn never reruns its model."""

    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(
        deployment["id"], dedupe_key="event-card-outbox-original-snapshot"
    )
    _, publication = _create_publication(client, payload)

    # A changed replay is still rejected by the atomic API facts. Card delivery
    # cannot depend on reclaiming this event, because a second model snapshot
    # would hit this conflict and strand the first approval.
    changed = dict(payload)
    changed["patch_b64"] = base64.b64encode(b"changed second-run snapshot").decode()
    replay = client.post("/v1/internal/publications", json=changed, headers=WORKER_HEADERS)
    assert replay.status_code == 409

    async def exercise() -> tuple[Any, Any, Any]:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine,
            schema="curie",
            lease_owner="card-outbox-test",
            lease_seconds=10,
            result_max_attempts=2,
        )
        try:
            card = await store.claim_pending_card()
            assert card is not None
            approved = _resolve(client, auth_headers, publication["approval_id"])
            assert approved.status_code == 200, approved.text
            before_card = await store.claim_next()
            await store.mark_card_delivered(card.publication_id)
            after_card = await store.claim_next()
            return card, before_card, after_card
        finally:
            await engine.dispose()

    card, before_card, after_card = asyncio.run(exercise())
    assert str(card.publication_id) == publication["id"]
    assert str(card.approval_id) == publication["approval_id"]
    assert before_card is None, "Job mutation is gated on durable card delivery"
    assert after_card is not None
    assert after_card.patch == base64.b64decode(payload["patch_b64"])


def test_publication_card_outbox_dead_letters_to_terminal_result(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(deployment["id"], dedupe_key="event-card-outbox-dead-letter"),
    )

    async def exhaust() -> Any:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine,
            schema="curie",
            lease_owner="card-dead-letter-test",
            result_max_attempts=2,
        )
        try:
            first = await store.claim_pending_card()
            assert first is not None
            await store.retry_card_delivery(
                first.publication_id, error="Slack unavailable", permanent=False
            )
            second = await store.claim_pending_card()
            assert second is not None
            await store.retry_card_delivery(
                second.publication_id, error="Slack unavailable", permanent=False
            )
            cleanup = await store.claim_pending_cleanup()
            assert cleanup is not None
            await store.mark_cleanup_completed(cleanup.publication_id)
            return await store.pending_result(second.publication_id)
        finally:
            await engine.dispose()

    result = asyncio.run(exhaust())
    assert result is not None and result.outcome == "failed"
    stored = _rows(
        "SELECT p.status, p.patch_bytes IS NULL AS patch_cleared, "
        "p.approval_card_delivery_attempts, "
        "p.approval_card_delivery_dead_lettered_at IS NOT NULL AS dead_lettered, "
        "a.status AS approval_status "
        "FROM curie.publications p JOIN curie.approvals a ON a.id = p.approval_id "
        "WHERE p.id = :id",
        {"id": publication["id"]},
    )[0]
    assert stored == {
        "status": "failed",
        "patch_cleared": True,
        "approval_card_delivery_attempts": 2,
        "dead_lettered": True,
        "approval_status": "expired",
    }


def test_cluster_message_publication_card_claim_carries_the_session_reply_ref(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """#2720: the card outbox must address the cluster-message reply bucket.

    The relay refuses any ``reply.post`` without the session's UUIDv4 ref, so a
    claim that drops the stored placeholder can never be delivered. A Slack card
    is the secondary path: it still posts a fresh thread message with no ref.
    """
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    reply_ref = str(uuid.uuid4())
    relay_payload = _publication_payload(deployment["id"], dedupe_key="event-card-cluster-message")
    relay_payload.update(
        reply_placeholder=reply_ref,
        reply_endpoint=None,
        reply_adapter=CLUSTER_MESSAGE_ADAPTER,
    )
    relay_status, relay = _create_publication(client, relay_payload)
    assert relay_status == 201
    slack_status, slack = _create_publication(
        client,
        _publication_payload(deployment["id"], dedupe_key="event-card-slack"),
    )
    assert slack_status == 201

    async def claim_both() -> dict[str, Any]:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(engine, schema="curie", lease_owner="card-reply-ref-test")
        try:
            claimed = {}
            for _ in range(2):
                work = await store.claim_pending_card()
                assert work is not None
                claimed[str(work.publication_id)] = work
            return claimed
        finally:
            await engine.dispose()

    claimed = asyncio.run(claim_both())
    relay_card = claimed[relay["id"]]
    assert relay_card.route.adapter == CLUSTER_MESSAGE_ADAPTER
    assert relay_card.target.reply_ref == reply_ref
    assert claimed[slack["id"]].target.reply_ref is None


@pytest.mark.parametrize(
    ("case", "relay_status", "expected"),
    [
        (
            "delivered",
            200,
            {
                "raised": [None],
                "relay_posts": 1,
                "status": "pending",
                "approval_card_delivery_attempts": 0,
                "reported": True,
                "dead_lettered": False,
                "approval_status": "pending",
            },
        ),
        (
            "unaddressable",
            200,
            {
                "raised": ["InvalidReplyTargetError"],
                "relay_posts": 0,
                "status": "failed",
                "approval_card_delivery_attempts": 1,
                "reported": False,
                "dead_lettered": True,
                "approval_status": "expired",
            },
        ),
        (
            "relay_outage",
            503,
            {
                "raised": ["RejectedAdapterResponseError", "RejectedAdapterResponseError"],
                "relay_posts": 2,
                "status": "failed",
                "approval_card_delivery_attempts": 2,
                "reported": False,
                "dead_lettered": True,
                "approval_status": "expired",
            },
        ),
    ],
)
def test_cluster_message_publication_card_consumer_is_delivered_or_bounded(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    case: str,
    relay_status: int,
    expected: dict[str, Any],
) -> None:
    """#2720: the worker card consumer on the cluster-message relay route.

    A persisted publication is claimed by the real store and delivered by the
    real reconciler through the worker's real reply sink. Success lands the card
    in the session's relay bucket; an unaddressable target dead-letters on its
    first attempt; a relay outage retries only up to the cap. Every failure ends
    in a durable failed publication and an expired approval, never a hot loop.
    """
    from aiohttp import web
    from aiohttp.test_utils import TestServer
    from curie_worker.approval_cards import ApprovalCardStore
    from curie_worker.config import WorkerConfig
    from curie_worker.publication_loop import PublicationReconciler
    from curie_worker.publication_store import PostgresPublicationStore
    from curie_worker.reply_sink import build_reply_sink

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    reply_ref = str(uuid.uuid4())
    payload = _publication_payload(deployment["id"], dedupe_key=f"event-card-{case}")
    payload.update(
        # A relay route with no session ref is accepted by the API, so the
        # worker must terminalize it rather than retry an impossible post.
        reply_placeholder=None if case == "unaddressable" else reply_ref,
        reply_endpoint=None,
        reply_adapter=CLUSTER_MESSAGE_ADAPTER,
    )
    status_code, publication = _create_publication(client, payload)
    assert status_code == 201

    relay_posts: list[str] = []

    async def relay(request: web.Request) -> web.Response:
        relay_posts.append(request.match_info["reply_ref"])
        if relay_status != 200:
            return web.Response(status=relay_status)
        return web.json_response({"ref": request.match_info["reply_ref"]})

    async def consume() -> list[str | None]:
        app = web.Application()
        app.add_routes([web.post("/v1/internal/cluster-message-replies/{reply_ref}", relay)])
        server = TestServer(app)
        await server.start_server()
        config = WorkerConfig(
            api_base_url=f"http://127.0.0.1:{server.port}",
            internal_worker_token=WORKER_TOKEN,
        )
        engine = create_async_engine(get_settings().database_url)
        valkey = aioredis.from_url(get_settings().valkey_dsn())
        sink = build_reply_sink(config)
        reconciler = PublicationReconciler(
            store=PostgresPublicationStore(
                engine,
                schema="curie",
                lease_owner=f"card-consumer-{case}",
                result_max_attempts=2,
            ),
            credentials=None,
            cluster=None,
            code_host=None,
            lineage=None,
            replies=sink,
            job_settings=None,  # type: ignore[arg-type]
            card_store=ApprovalCardStore(valkey, config),
        )
        raised: list[str | None] = []
        try:
            for _ in range(3):
                try:
                    if not await reconciler.deliver_pending_card():
                        break
                    raised.append(None)
                except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                    raised.append(type(exc).__name__)
        finally:
            await sink.aclose()
            await valkey.aclose()
            await engine.dispose()
            await server.close()
        return raised

    raised = asyncio.run(consume())
    stored = _rows(
        "SELECT p.status, p.approval_card_delivery_attempts, "
        "p.approval_card_reported_at IS NOT NULL AS reported, "
        "p.approval_card_delivery_dead_lettered_at IS NOT NULL AS dead_lettered, "
        "a.status AS approval_status "
        "FROM curie.publications p JOIN curie.approvals a ON a.id = p.approval_id "
        "WHERE p.id = :id",
        {"id": publication["id"]},
    )[0]
    assert {"raised": raised, "relay_posts": len(relay_posts), **stored} == expected
    assert set(relay_posts) <= {reply_ref}


@pytest.mark.parametrize("legacy", [False, True])
def test_publication_result_store_separates_history_identity_from_bare_reply_route(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    legacy: bool,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(
        deployment["id"], dedupe_key=f"history-identity-{'legacy' if legacy else 'scoped'}"
    )
    payload["conversation_id"] = "1700000000.000100"
    _, publication = _create_publication(client, payload)
    if legacy:
        _make_publication_legacy(publication["id"], deployment["id"], payload)
    _execute(
        "UPDATE curie.publications SET status = 'failed', patch_bytes = NULL, "
        "terminal_at = now(), approval_card_delivery_dead_lettered_at = now(), "
        "resource_cleanup_completed_at = now() WHERE id = :id",
        {"id": publication["id"]},
    )

    async def claim() -> Any:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine,
            schema="curie",
            lease_owner=f"history-identity-{'legacy' if legacy else 'scoped'}",
        )
        try:
            return await store.pending_result(uuid.UUID(publication["id"]))
        finally:
            await engine.dispose()

    result = asyncio.run(claim())
    assert result is not None
    assert result.workspace_conversation_id == _workspace_identity(payload)
    assert result.target.kind == payload["reply_kind"]
    assert result.target.address == payload["reply_channel"]
    assert result.target.conversation_id == payload["conversation_id"]


def test_publication_card_and_result_claims_survive_process_replacement(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Expired leases reclaim, while failed result delivery observes backoff."""

    from curie_worker.publication_store import (
        PostgresPublicationStore,
        PublicationStoreError,
    )

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(deployment["id"], dedupe_key="process-replacement"),
    )

    async def exercise() -> tuple[int, int, int, int, int]:
        engine = create_async_engine(get_settings().database_url)
        first = PostgresPublicationStore(
            engine, schema="curie", lease_owner="replaced-worker", lease_seconds=60
        )
        replacement = PostgresPublicationStore(
            engine, schema="curie", lease_owner="replacement-worker", lease_seconds=60
        )
        try:
            abandoned_card = await first.claim_pending_card()
            assert abandoned_card is not None
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE curie.publications "
                        "SET approval_card_lease_expires_at = now() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": abandoned_card.publication_id},
                )
            reclaimed_card = await replacement.claim_pending_card()
            assert reclaimed_card is not None
            await replacement.mark_card_delivered(reclaimed_card.publication_id)

            approved = _resolve(
                client,
                auth_headers,
                publication["approval_id"],
                note="Approved for the release fixture",
            )
            assert approved.status_code == 200, approved.text
            job = await replacement.claim_next()
            assert job is not None
            await replacement.persist_result(
                job.publication_id,
                outcome="failed",
                pr_url=None,
                error="safe terminal fixture",
                metadata_updated_at=None,
            )
            cleanup = await replacement.claim_pending_cleanup()
            assert cleanup is not None
            await replacement.mark_cleanup_completed(cleanup.publication_id)

            abandoned_result = await first.pending_result(job.publication_id)
            assert abandoned_result is not None
            assert abandoned_result.resolved_by == "U0REQUEST1"
            assert abandoned_result.resolution_note == "Approved for the release fixture"
            # ADR-0179 decision 1: the publication card's rebuild reads the same
            # decision time the resolve response returned, as an aware UTC instant.
            assert abandoned_result.resolved_at == datetime.fromisoformat(
                approved.json()["resolved_at"]
            ).replace(tzinfo=UTC)
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE curie.publications "
                        "SET lease_expires_at = now() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": job.publication_id},
                )
            reclaimed_result = await replacement.pending_result(job.publication_id)
            assert reclaimed_result is not None
            await replacement.retry_result_delivery(
                reclaimed_result.publication_id, error="reply unavailable"
            )
            assert await first.pending_result(job.publication_id) is None
            async with engine.begin() as connection:
                backoff_active = (
                    await connection.execute(
                        text(
                            "SELECT lease_owner IS NULL "
                            "AND lease_expires_at > now() "
                            "FROM curie.publications WHERE id = :id"
                        ),
                        {"id": job.publication_id},
                    )
                ).scalar_one()
                assert backoff_active is True
                await connection.execute(
                    text(
                        "UPDATE curie.publications "
                        "SET lease_expires_at = now() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": job.publication_id},
                )
            retried_result = await first.pending_result(job.publication_id)
            assert retried_result is not None
            with pytest.raises(
                PublicationStoreError, match="publication result delivery CAS was lost"
            ):
                await first.mark_result_delivered(retried_result.publication_id)
            await first.mark_outcome_history_ready(retried_result.publication_id)
            await first.mark_result_delivered(retried_result.publication_id)
            return (
                abandoned_card.attempt,
                reclaimed_card.attempt,
                abandoned_result.attempt,
                reclaimed_result.attempt,
                retried_result.attempt,
            )
        finally:
            await engine.dispose()

    assert asyncio.run(exercise()) == (0, 0, 0, 0, 1)
    attempts = _rows(
        "SELECT approval_card_delivery_attempts, result_delivery_attempts "
        "FROM curie.publications WHERE id = :id",
        {"id": publication["id"]},
    )[0]
    assert attempts == {
        "approval_card_delivery_attempts": 0,
        "result_delivery_attempts": 1,
    }


def test_publication_cleanup_outbox_retries_beyond_result_delivery_cap(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="cleanup-unbounded")
    )

    async def exercise() -> tuple[bool, str | None]:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine,
            schema="curie",
            lease_owner="cleanup-unbounded",
            result_max_attempts=2,
        )
        try:
            card = await store.claim_pending_card()
            assert card is not None
            await store.mark_card_delivered(card.publication_id)
            approved = _resolve(client, auth_headers, publication["approval_id"])
            assert approved.status_code == 200, approved.text
            job = await store.claim_next()
            assert job is not None
            await store.persist_result(
                job.publication_id,
                outcome="failed",
                pr_url=None,
                error="terminal fixture",
                metadata_updated_at=None,
            )
            for attempt in range(6):
                cleanup = await store.claim_pending_cleanup()
                assert cleanup is not None
                await store.retry_cleanup(
                    cleanup.publication_id, error=f"apiserver unavailable {attempt}"
                )
                assert await store.pending_result(job.publication_id) is None
            recovered = await store.claim_pending_cleanup()
            assert recovered is not None
            await store.mark_cleanup_completed(recovered.publication_id)
            result = await store.pending_result(job.publication_id)
            assert result is not None
            async with engine.connect() as connection:
                row = (
                    (
                        await connection.execute(
                            text(
                                "SELECT resource_cleanup_completed_at IS NOT NULL AS completed, "
                                "resource_cleanup_error FROM curie.publications WHERE id = :id"
                            ),
                            {"id": publication["id"]},
                        )
                    )
                    .mappings()
                    .one()
                )
            return bool(row["completed"]), row["resource_cleanup_error"]
        finally:
            await engine.dispose()

    assert asyncio.run(exercise()) == (True, None)


def test_claimed_card_then_denied_waits_for_adoption_without_status_overwrite(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="claim-then-deny")
    )

    async def exercise() -> str:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine,
            schema="curie",
            lease_owner="card-deny-race",
            lease_seconds=60,
            result_max_attempts=1,
        )
        try:
            claimed = await store.claim_pending_card()
            assert claimed is not None
            denied = _resolve(
                client,
                auth_headers,
                publication["approval_id"],
                decision="rejected",
            )
            assert denied.status_code == 200, denied.text
            assert await store.pending_result(claimed.publication_id) is None
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE curie.publications "
                        "SET approval_card_lease_expires_at = now() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": claimed.publication_id},
                )
            adopted = await store.claim_pending_card()
            assert adopted is not None
            await store.retry_card_delivery(
                adopted.publication_id, error="post uncertain", permanent=False
            )
            result = await store.pending_result(adopted.publication_id)
            assert result is not None
            return result.outcome
        finally:
            await engine.dispose()

    assert asyncio.run(exercise()) == "denied"
    assert _rows(
        "SELECT status FROM curie.publications WHERE id = :id",
        {"id": publication["id"]},
    ) == [{"status": "denied"}]


def test_claimed_card_then_expired_waits_for_adoption_without_status_overwrite(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    from curie_api.models import Approval
    from curie_worker.publication_store import PostgresPublicationStore

    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="claim-then-expire")
    )

    async def exercise() -> str:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(
            engine,
            schema="curie",
            lease_owner="card-expire-race",
            lease_seconds=60,
            result_max_attempts=1,
        )
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        valkey = aioredis.from_url(get_settings().valkey_dsn())
        try:
            claimed = await store.claim_pending_card()
            assert claimed is not None
            now = datetime.now(UTC).replace(tzinfo=None)
            async with sessionmaker() as session:
                await session.execute(
                    update(Approval)
                    .where(Approval.id == uuid.UUID(publication["approval_id"]))
                    .values(expires_at=now - timedelta(seconds=1))
                )
                await session.commit()
                queue = ResumeQueue(valkey, stream=runs_stream)
                assert await sweep_expired_approvals(session, queue, now=now) == 1
            assert await store.pending_result(claimed.publication_id) is None
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE curie.publications "
                        "SET approval_card_lease_expires_at = now() - interval '1 second' "
                        "WHERE id = :id"
                    ),
                    {"id": claimed.publication_id},
                )
            adopted = await store.claim_pending_card()
            assert adopted is not None
            await store.retry_card_delivery(
                adopted.publication_id, error="post uncertain", permanent=False
            )
            result = await store.pending_result(adopted.publication_id)
            assert result is not None
            return result.outcome
        finally:
            await valkey.aclose()
            await engine.dispose()

    assert asyncio.run(exercise()) == "expired"
    assert _rows(
        "SELECT status FROM curie.publications WHERE id = :id",
        {"id": publication["id"]},
    ) == [{"status": "expired"}]


def test_publication_resolved_before_card_registration_settles_the_card_once(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """#3637 on the publication card outbox: the result waits for registration.

    The outbox also posts its card and only then registers it. A verdict that
    lands while Slack holds the post cannot strand a live card here, because the
    card is settled by the result delivery, and the result is not claimable until
    the card is reported, which follows registration. The real store, API and
    card memory are exercised; only the Slack transport is a barrier.

    THE MUTATION THIS CATCHES: letting a terminal result claim while its card is
    still being delivered settles nothing and leaves the card live.
    """

    from channel_protocol.reply import ReplyAck, ReplyPost, ReplyUpdate
    from curie_worker.approval_cards import ApprovalCardStore
    from curie_worker.config import WorkerConfig
    from curie_worker.publication_loop import PublicationReconciler
    from curie_worker.publication_store import PostgresPublicationStore

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="resolve-before-card")
    )
    approval_id = publication["approval_id"]
    card_ts = "1700000000.000900"

    class HeldCardSink:
        """Slack, with the card post's acknowledgement held until released."""

        def __init__(self) -> None:
            self.posting = asyncio.Event()
            self.release = asyncio.Event()
            self.events: list[Any] = []

        async def emit(
            self, event: Any, *, route: Any, best_effort_unreachable: bool = False
        ) -> ReplyAck:
            if isinstance(event, ReplyPost):
                self.posting.set()
                await self.release.wait()
                self.events.append(event)
                return ReplyAck(ref=card_ts)
            self.events.append(event)
            return ReplyAck(ref=event.target.reply_ref)

    class Transcript:
        async def record_result(self, *_args: Any) -> None:
            return None

    async def exercise() -> tuple[list[Any], Any, list[bool]]:
        engine = create_async_engine(get_settings().database_url)
        valkey = aioredis.from_url(get_settings().valkey_dsn())
        sink = HeldCardSink()
        cards = ApprovalCardStore(valkey, WorkerConfig())
        reconciler = PublicationReconciler(
            store=PostgresPublicationStore(
                engine,
                schema="curie",
                lease_owner="resolve-before-card",
                result_max_attempts=2,
            ),
            credentials=None,
            cluster=None,
            code_host=None,
            lineage=None,
            replies=sink,
            job_settings=None,  # type: ignore[arg-type]
            card_store=cards,
            transcript=Transcript(),
        )
        try:
            delivering = asyncio.create_task(reconciler.deliver_pending_card())
            await asyncio.wait_for(sink.posting.wait(), timeout=5.0)
            rejected = _resolve(
                client, auth_headers, approval_id, decision="rejected", note="not now"
            )
            assert rejected.status_code == 200, rejected.text
            # The verdict is durable, but the card is not yet registered.
            waited = [await reconciler.deliver_pending_result()]
            assert await cards.read(approval_id) is None

            sink.release.set()
            assert await asyncio.wait_for(delivering, timeout=5.0) is True
            waited.append(await reconciler.deliver_pending_result())
            waited.append(await reconciler.deliver_pending_result())
            return sink.events, await cards.read(approval_id), waited
        finally:
            await valkey.aclose()
            await engine.dispose()

    events, remaining, waited = asyncio.run(exercise())
    assert waited == [False, True, False]
    settled = [
        event for event in events if isinstance(event, ReplyUpdate) and event.settled is not None
    ]
    assert len(settled) == 1
    assert settled[0].target.reply_ref == card_ts
    assert settled[0].settled.decision == "rejected"
    assert settled[0].settled.resolver == "U0REQUEST1"
    assert settled[0].settled.note == "not now"
    assert remaining is None
    assert _rows(
        "SELECT status, approval_card_reported_at IS NOT NULL AS card_reported, "
        "result_reported_at IS NOT NULL AS result_reported "
        "FROM curie.publications WHERE id = :id",
        {"id": publication["id"]},
    ) == [{"status": "denied", "card_reported": True, "result_reported": True}]


def test_publication_turn_is_done_before_card_delivery_and_never_replays_model(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """The real publication insert is the card outbox; Slack never owns the turn ACK."""

    from aci_protocol import QueuedTurn, ReplyHandle, SessionStatus
    from curie_api.schemas.publications import PublicationCreate
    from curie_worker.approvals import CreatedPublication, PublicationCreateRequest
    from curie_worker.behaviorpacks import BehaviorPacks
    from curie_worker.binding import ResolvedDeployment
    from curie_worker.kernel.failures import TurnOutcome
    from curie_worker.runner_client import RunnerWorkspaceSnapshot

    from apps.worker.tests.kernel.conftest import kernel_harness

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    token = uuid.uuid4().hex
    names = {
        "stream": f"test:curie:publication-kernel:{token}",
        "group": f"g-{token}",
        "prefix": f"test:curie:publication-kernel:{token}:",
        "sandbox_prefix": f"test:curie:publication-sandbox:{token}:",
    }
    sync_redis = connect_or_skip(decode_responses=True)
    selected = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": channel_protocol.scoped_conversation_id(
                "slack", "C0EXAMPLE1", "1700000000.000100"
            ),
            "author": "U0REQUEST1",
            "repo_full_name": REPO,
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text

    class DatabasePublicationCreator:
        def __init__(self, engine: Any) -> None:
            self.engine = engine

        async def create_publication(
            self, request: PublicationCreateRequest, *, budget_s: float = 120
        ) -> CreatedPublication:
            sessionmaker = async_sessionmaker(self.engine, expire_on_commit=False)
            async with sessionmaker() as session:
                data = PublicationCreate.model_validate(request.to_json())

                async def metadata_check() -> None:
                    return

                publication, _ = await crud_publications.create_publication(
                    session, data, patch=data.decoded_patch(), metadata_check=metadata_check
                )
                return CreatedPublication(
                    id=str(publication.id),
                    approval_id=str(publication.approval_id),
                    status=publication.status,
                )

    class WorkspaceBinding:
        async def identity_binding(self, *_args: Any) -> None:
            """@spec HTTP-INVOCATION-EXECUTION-18: explicit local fixture classification."""
            return None

        async def resolve(self, kind: str, adapter: str | None, channel: str) -> ResolvedDeployment:
            return ResolvedDeployment(
                agent_id=uuid.UUID(deployment["agent_id"]),
                agent_name="acme-bot",
                deployment_id=uuid.UUID(deployment["id"]),
                workspace_enabled=True,
                version_id=uuid.UUID(deployment["version_id"]),
                version_label="v1",
                bundle_ref=None,
                max_usd_per_day=None,
                max_output_tokens_per_run=None,
            )

        def boot_env(
            self,
            resolved: Any,
            thread: str,
            *,
            kind: str | None = None,
            address: str | None = None,
            **_: object,
        ) -> dict[str, str]:
            return {"CURIE_SESSION_ID": f"session-{thread}"}

        def packs_for(self, resolved: Any) -> BehaviorPacks:
            return BehaviorPacks.from_config(None)

    event = QueuedTurn(
        event_id="event-publication-card-outbox-no-model-replay",
        conversation_id="1700000000.000100",
        author="U0REQUEST1",
        text="publish these changes",
        reply_handle=ReplyHandle(
            kind="slack",
            channel="C0EXAMPLE1",
            placeholder="1700000000.000001",
        ),
        received_at="2026-08-23T00:00:00+00:00",
    )

    async def exercise() -> tuple[int, int]:
        engine = create_async_engine(get_settings().database_url)
        attempts = 0
        patch = b"diff --git a/README.md b/README.md\n"
        try:
            async with kernel_harness(
                names,
                sync_redis,
                binding=WorkspaceBinding(),
                publication_creator=DatabasePublicationCreator(engine),
            ) as harness:
                harness.sink.fail_events.add("reply.post")

                async def publication_attempt(*args: Any, **kwargs: Any) -> TurnOutcome:
                    nonlocal attempts
                    attempts += 1
                    return TurnOutcome(
                        terminal_ok=False,
                        text="Prepared repository changes",
                        status=SessionStatus.AWAITING_APPROVAL,
                        approval_gate_kind="permission",
                        approval_granted_tool="mcp__curie__publish_changes",
                        publication_snapshot=RunnerWorkspaceSnapshot(
                            repo_full_name=REPO,
                            base_sha=BASE_SHA,
                            patch=patch,
                            changed_paths=("README.md",),
                            contains_workflow_files=False,
                            publication_title="Update repository",
                            publication_body="Approved platform publication.",
                        ),
                    )

                harness.kernel._attempt = publication_attempt  # type: ignore[method-assign]
                await harness.kernel.process_event(event)
                # A reclaim would produce changed bytes if the model ran again.
                # The durable done marker must short-circuit before _attempt.
                patch = b"changed second-run snapshot"
                await harness.kernel.process_event(event)
                return attempts, len(harness.sink.posts)
        finally:
            await engine.dispose()

    try:
        attempts, card_posts = asyncio.run(exercise())
    finally:
        keys = list(sync_redis.scan_iter(match=f"*{token}*"))
        if keys:
            sync_redis.delete(*keys)
        sync_redis.close()

    assert attempts == 1
    assert card_posts == 0, "the persisted outbox, not process_event, posts the card"
    rows = _rows("SELECT patch_bytes, approval_card_reported_at FROM curie.publications")
    assert rows == [
        {
            "patch_bytes": b"diff --git a/README.md b/README.md\n",
            "approval_card_reported_at": None,
        }
    ]


class _MemoryWorkspaceObjects:
    """Small private-object-store port around real workspace coordination."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        self.objects[key] = b"".join(chunks)

    def get_stream(self, key: str) -> Iterator[bytes]:
        yield self.objects[key]

    def delete(self, key: str) -> None:
        self.objects.pop(key, None)

    def list_keys(self, prefix: str) -> Iterator[str]:
        needle = f"{prefix.strip('/')}/"
        yield from sorted(key for key in self.objects if key.startswith(needle))


class _LocalWorkspacePreparer:
    """Provide local archives while keeping API credential clients production-real."""

    def __init__(
        self,
        workspace_module: Any,
        credentials: Any,
        assets: Mapping[str, tuple[str, bytes]],
    ) -> None:
        self._workspace = workspace_module
        self.credentials = credentials
        self._assets = assets
        self.objects = _MemoryWorkspaceObjects()
        self.limits = SimpleNamespace(max_archive_bytes=1_000_000)

    def prepare(
        self,
        *,
        deployment_id: uuid.UUID,
        thread_key: str,
        generation: str,
    ) -> Any:
        credential = self.credentials.redeem(deployment_id, thread_key)
        base_sha, archive = self._assets[credential.repo_full_name]
        digest = hashlib.sha256(archive).hexdigest()
        object_key = f"workspaces/{hashlib.sha256(thread_key.encode()).hexdigest()}/{generation}"
        self.objects.put_stream(object_key, (archive,))
        return self._workspace.PreparedWorkspace(
            object_key=object_key,
            sha256=digest,
            clean_clone_url=credential.clone_url,
            repo_full_name=credential.repo_full_name,
            base_sha=base_sha,
            materialized_head=base_sha,
            checkout_mode=0o700,
            reference=self._workspace.WorkspaceRef(
                url=f"https://objects.example.test/{object_key}",
                sha256=digest,
                expires_at_epoch=int(time.time()) + 300,
            ),
        )

    def verify(self, prepared: Any) -> None:
        assert hashlib.sha256(self.objects.objects[prepared.object_key]).hexdigest() == (
            prepared.sha256
        )

    def delete(self, prepared: Any) -> None:
        self.objects.delete(prepared.object_key)


class _RecordingWorkspaceCoordinator:
    """Observe keys while delegating every workspace operation to production."""

    def __init__(self, coordinator: Any) -> None:
        self._coordinator = coordinator
        self.preparer = coordinator.preparer
        self.release_keys: list[str] = []
        self.claims: list[tuple[str, Any | None, Any]] = []
        self.validating_candidate: Any | None = None

    def select_repository(self, **kwargs: Any) -> str | None:
        return self._coordinator.select_repository(**kwargs)

    def claim_or_resume_with_handle(self, **kwargs: Any) -> Any:
        validate_candidate = kwargs.get("validate_candidate")
        if callable(validate_candidate):

            def observe_candidate(candidate: Any) -> None:
                self.validating_candidate = candidate
                try:
                    validate_candidate(candidate)
                finally:
                    self.validating_candidate = None

            kwargs = {**kwargs, "validate_candidate": observe_candidate}
        result = self._coordinator.claim_or_resume_with_handle(**kwargs)
        self.claims.append((str(kwargs["thread_key"]), kwargs.get("replace_handle"), result.handle))
        return result

    def current(self, thread_key: str) -> Any:
        return self._coordinator.current(thread_key)

    def stream_current_base(self, thread_key: str) -> Iterator[bytes]:
        yield from self._coordinator.stream_current_base(thread_key)

    def touch(self, thread_key: str, *, ttl_seconds: int) -> bool:
        return self._coordinator.touch(thread_key, ttl_seconds=ttl_seconds)

    def release(self, thread_key: str) -> None:
        self.release_keys.append(thread_key)
        self._coordinator.release(thread_key)


def _testclient_transport(client: TestClient) -> Any:
    def transport(**request: Any) -> Any:
        parsed = urlsplit(str(request["url"]))
        target = parsed.path + (f"?{parsed.query}" if parsed.query else "")
        response = client.request(
            str(request["method"]),
            target,
            headers=dict(request["headers"]),
            content=request.get("body"),
            follow_redirects=bool(request.get("allow_redirects", False)),
        )
        return SimpleNamespace(
            status=response.status_code,
            headers=dict(response.headers),
            body=response.content,
        )

    return transport


def _local_publication_repository(root: Path, repo_full_name: str) -> tuple[Path, str, bytes]:
    repo = root / repo_full_name.replace("/", "-")
    repo.mkdir()
    subprocess.run(["git", "init", "--quiet"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "coder@example.com"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Coder Test"], cwd=repo, check=True)
    subprocess.run(
        ["git", "remote", "add", "origin", f"https://github.com/{repo_full_name}.git"],
        cwd=repo,
        check=True,
    )
    (repo / "README.md").write_text(f"before {repo_full_name}\n")
    subprocess.run(["git", "add", "README.md"], cwd=repo, check=True)
    subprocess.run(["git", "commit", "--quiet", "-m", "base"], cwd=repo, check=True)
    base_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    base_archive = BytesIO()
    with tarfile.open(fileobj=base_archive, mode="w:gz") as archive:
        archive.add(repo / "README.md", arcname="README.md")
    (repo / "README.md").write_text(f"after {repo_full_name}\n")
    return repo, base_sha, base_archive.getvalue()


@pytest.mark.parametrize("late_handoff", [False, True], ids=["initial", "late-handoff"])
def test_coder_path_reaches_the_publication_boundary_through_real_runner_and_api(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    tmp_path: Path,
    late_handoff: bool,
) -> None:
    """The coder's publish tool crosses runner -> kernel -> API, not a test-only _attempt.

    Kubernetes is deliberately outside this test: a pending publication row is
    the handoff consumed by ``publication_k8s`` after an approver resolves it.
    The model is the sole fake; the runner HTTP server, ACI client, kernel,
    snapshot validation, and internal publication route are production code.
    """
    from aci_protocol import QueuedTurn, ReplyHandle
    from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock, ToolUseBlock
    from claude_agent_sdk.types import PermissionResultDeny
    from curie_runner.approval import build_approval_gate
    from curie_runner.fake import FakeModelSession
    from curie_runner.harness.claude.approval import build_can_use_tool
    from curie_runner.otel import RunTracer
    from curie_runner.server import create_app as create_runner_app
    from curie_runner.session import SessionRunner
    from curie_runner.side_effects import SideEffectClassifier
    from curie_runner.workspace_snapshot import capture_workspace_snapshot
    from curie_worker.approvals import ApprovalClient
    from curie_worker.behaviorpacks import BehaviorPacks
    from curie_worker.binding import ResolvedDeployment
    from curie_worker.workspace import WorkspaceClaimCoordinator, WorkspaceCredentialClient
    from plugin_format import PLATFORM_PUBLISH_TOOL_NAME

    from apps.worker.tests.kernel.conftest import kernel_harness

    client, _ = publication_stack
    runner_token = "coder-publication-runner-token"
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "1700000000.000100"
    # A real, credential-free checkout supplies both the runner snapshot and
    # the worker's independently rehashed retained base.
    repo, base_sha, base_archive = _local_publication_repository(tmp_path, REPO)

    class WorkspaceBinding:
        async def identity_binding(self, *_args: Any) -> None:
            """@spec HTTP-INVOCATION-EXECUTION-18: explicit local fixture classification."""
            return None

        async def resolve(self, kind: str, adapter: str | None, address: str) -> ResolvedDeployment:
            assert (kind, address) == ("slack", "C0EXAMPLE1")
            return ResolvedDeployment(
                agent_id=uuid.UUID(deployment["agent_id"]),
                agent_name="acme-coder",
                deployment_id=uuid.UUID(deployment["id"]),
                workspace_enabled=True,
                version_id=uuid.UUID(deployment["version_id"]),
                version_label="v1",
                bundle_ref=None,
                max_usd_per_day=None,
                max_output_tokens_per_run=None,
            )

        def boot_env(self, resolved: Any, thread: str, **_kwargs: Any) -> dict[str, str]:
            return {
                "CURIE_SESSION_ID": f"session-{thread}",
                "CURIE_RUNNER_TOKEN": runner_token,
            }

        def packs_for(self, resolved: Any) -> BehaviorPacks:
            return BehaviorPacks.from_config(None)

    gate = build_approval_gate(operator_tools=None, policy_routes={}, managed_workspace=True)
    assert gate is not None

    async def record_publish_gate(*args: Any, **kwargs: Any) -> object:
        decision = await build_can_use_tool(gate)(*args, **kwargs)
        # The SDK reports the denied platform-owned publish call, then returns
        # its terminal response.  Keep the fake model on that observable path
        # so SessionRunner emits the real awaiting-approval final frame.
        if isinstance(decision, PermissionResultDeny):
            return replace(decision, interrupt=False)
        return decision

    def scripted_turn() -> list[Any]:
        if "https://github.com/" not in model.queries[-1]:
            return [
                AssistantMessage(
                    content=[TextBlock(text="Ready for a repository when you are.")],
                    model="fake-model",
                ),
                ResultMessage(
                    subtype="success",
                    duration_ms=1,
                    duration_api_ms=1,
                    is_error=False,
                    num_turns=1,
                    session_id="fake",
                    result="Ready for a repository when you are.",
                ),
            ]
        return [
            AssistantMessage(
                content=[
                    TextBlock(text="Prepared README."),
                    ToolUseBlock(
                        id="publish",
                        name=PLATFORM_PUBLISH_TOOL_NAME,
                        input={"title": "Update README", "body": "Prepared by coder."},
                    ),
                ],
                model="fake-model",
            ),
            ResultMessage(
                subtype="success",
                duration_ms=1,
                duration_api_ms=1,
                is_error=False,
                num_turns=1,
                session_id="fake",
                result="Prepared README.",
            ),
        ]

    model = FakeModelSession(
        scripted_turn,
        can_use_tool=record_publish_gate,
        approval_gate=gate,
    )
    runner = SessionRunner(
        max_usd_per_day=None,
        held_secrets=frozenset(),
        session_factory=lambda: model,
        ceiling=10_000,
        tracer=RunTracer(None),
        classifier=SideEffectClassifier(),
        trace_name="coder-publication",
        approval_gate=gate,
    )

    async def exercise() -> tuple[
        list[int],
        list[dict[str, Any]],
        list[str],
        list[Any],
        list[tuple[str, Any | None, Any]],
        list[dict[str, object]],
    ]:
        await runner.start()
        suffix = uuid.uuid4().hex
        names = {
            "stream": f"test:coder-publication:{suffix}",
            "group": f"g-{suffix}",
            "prefix": f"test:coder-publication:{suffix}:",
            "sandbox_prefix": f"test:coder-sandbox:{suffix}:",
        }
        sync_redis = connect_or_skip(decode_responses=True)
        validation_scratch = tmp_path / "publication-validation"
        validation_scratch.mkdir()
        statuses: list[int] = []
        requests: list[dict[str, Any]] = []

        def approval_transport(request: httpx.Request) -> httpx.Response:
            target = request.url.path
            if request.url.query:
                target += f"?{request.url.query.decode()}"
            response = client.request(
                request.method,
                target,
                headers=dict(request.headers),
                content=request.content,
            )
            if request.url.path == "/v1/internal/publications":
                statuses.append(response.status_code)
                requests.append(json.loads(request.content))
            return httpx.Response(
                response.status_code,
                headers=dict(response.headers),
                content=response.content,
            )

        try:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(approval_transport),
                base_url="https://api.example.test",
            ) as api_client:
                creator = ApprovalClient(
                    api_base_url="https://api.example.test",
                    api_key=get_settings().api_key,
                    client=api_client,
                    read_timeout_s=2,
                    worker_token=WORKER_TOKEN,
                )
                credentials = WorkspaceCredentialClient(
                    api_url="https://api.example.test",
                    worker_token=WORKER_TOKEN,
                    transport=_testclient_transport(client),
                )
                async with kernel_harness(
                    names,
                    sync_redis,
                    binding=WorkspaceBinding(),
                    publication_creator=creator,
                    workspace_scratch_root=str(validation_scratch),
                    runner_app=create_runner_app(
                        runner,
                        token=runner_token,
                        snapshotter=lambda base_sha: capture_workspace_snapshot(
                            repo,
                            base_sha=base_sha,
                            expected_repo=REPO,
                            # The boot env's CURIE_REPO_ORIGIN and CURIE_REPO_PATH.
                            trusted_origin="https://github.com",
                            repository_path=REPO,
                            publication_title="Update README",
                            publication_body="Prepared by coder.",
                        ),
                    ),
                ) as harness:
                    preparer = _LocalWorkspacePreparer(
                        __import__("curie_worker.workspace", fromlist=["workspace"]),
                        credentials,
                        {REPO: (base_sha, base_archive)},
                    )
                    workspace = _RecordingWorkspaceCoordinator(
                        WorkspaceClaimCoordinator(
                            preparer=preparer,
                            substrate=harness.substrate,
                        )
                    )
                    harness.kernel._workspace = workspace  # type: ignore[assignment]
                    real_status = harness.kernel._runner.status
                    candidate_status_attestations: list[dict[str, object]] = []

                    async def attested_status(
                        base_url: str,
                        *,
                        token: str | None = None,
                        remaining_s: float | None = None,
                    ) -> dict[str, object]:
                        status = await real_status(
                            base_url,
                            token=token,
                            remaining_s=remaining_s,
                        )
                        candidate = workspace.validating_candidate
                        if candidate is None:
                            return status
                        attested_status = {
                            **status,
                            "session_id": candidate.session_id,
                            "sandbox_id": candidate.sandbox_id,
                            "managed_workspace": True,
                            "cwd": "/workspace",
                            "ready": True,
                            "turn_active": False,
                            "history_durable": True,
                            "status": "idle-awaiting-input",
                        }
                        candidate_status_attestations.append(attested_status)
                        return attested_status

                    harness.kernel._runner.status = attested_status  # type: ignore[method-assign]
                    if late_handoff:
                        await harness.kernel.process_event(
                            QueuedTurn(
                                event_id="coder-publication-generic-first",
                                conversation_id=conversation_id,
                                author="U0REQUEST1",
                                text="Please get ready to edit a repository.",
                                reply_handle=ReplyHandle(
                                    kind="slack",
                                    channel="C0EXAMPLE1",
                                    placeholder="1700000000.000001",
                                ),
                                received_at="2026-09-01T00:00:00+00:00",
                            )
                        )
                    await harness.kernel.process_event(
                        QueuedTurn(
                            event_id="coder-publication-boundary",
                            conversation_id=conversation_id,
                            author="U0REQUEST1",
                            text=f"Publish the README change from https://github.com/{REPO}",
                            reply_handle=ReplyHandle(
                                kind="slack",
                                channel="C0EXAMPLE1",
                                placeholder="1700000000.000002",
                            ),
                            received_at="2026-09-01T00:00:00+00:00",
                        )
                    )
                    reply_targets = [
                        event.target
                        for event, _route, _best_effort in harness.sink.events
                        if hasattr(event, "target")
                    ]
                    return (
                        statuses,
                        requests,
                        workspace.release_keys,
                        reply_targets,
                        workspace.claims,
                        candidate_status_attestations,
                    )
        finally:
            await runner.close()
            keys = list(sync_redis.scan_iter(match=f"*{suffix}*"))
            if keys:
                sync_redis.delete(*keys)
            sync_redis.close()

    (
        statuses,
        requests,
        release_keys,
        reply_targets,
        claims,
        candidate_status_attestations,
    ) = asyncio.run(exercise())
    # Keep the expected identity independent of the production helper so the
    # fix-pin reversal reaches the publication boundary and fails on its 409.
    scoped = f"slack:C0EXAMPLE1:{conversation_id}"
    rows = _rows(
        "SELECT p.id, p.status, p.base_sha, p.patch_bytes, p.changed_paths, p.title, p.body, "
        "p.workspace_conversation_id, p.reply_kind, p.reply_channel, "
        "a.conversation_id FROM curie.publications p "
        "JOIN curie.approvals a ON a.id = p.approval_id"
    )
    assert statuses == [201]
    assert len(requests) == 1
    assert "workspace_conversation_id" not in requests[0]
    assert requests[0]["conversation_id"] == scoped
    assert requests[0]["reply_conversation_id"] == conversation_id
    assert release_keys == [scoped]
    assert len(claims) == 1
    assert claims[0][0] == scoped
    assert (claims[0][1] is not None) is late_handoff
    assert candidate_status_attestations == (
        [
            {
                "session_id": claims[0][2].session_id,
                "sandbox_id": claims[0][2].sandbox_id,
                "managed_workspace": True,
                "cwd": "/workspace",
                "ready": True,
                "turn_active": False,
                "history_durable": True,
                "status": "idle-awaiting-input",
                "turn_epoch": None,
                "side_effect_emitted": False,
                "capacity_admission": True,
                # RUNNER-TOOL-ACCESS-5: this test's runner session is built
                # without tool access enforcement, so it advertises none.
                "tool_access": [],
            }
        ]
        if late_handoff
        else []
    )
    assert reply_targets
    assert all(target.address == "C0EXAMPLE1" for target in reply_targets)
    assert all(target.conversation_id == conversation_id for target in reply_targets)
    assert len(rows) == 1
    boundary = rows[0]
    assert boundary["status"] == "pending"
    assert boundary["base_sha"] == base_sha
    assert boundary["changed_paths"] == ["README.md"]
    assert boundary["title"] == "Update README"
    assert boundary["body"] == "Prepared by coder."
    assert boundary["workspace_conversation_id"] == scoped
    assert boundary["conversation_id"] == conversation_id
    assert (boundary["reply_kind"], boundary["reply_channel"]) == (
        "slack",
        "C0EXAMPLE1",
    )
    assert boundary["patch_bytes"].endswith(
        f"@@ -1 +1 @@\n-before {REPO}\n+after {REPO}\n".encode()
    )
    public = client.get(f"/publications/{boundary['id']}", headers=auth_headers)
    assert public.status_code == 200, public.text
    assert "workspace_conversation_id" not in public.json()


def test_kernel_publications_isolate_same_timestamp_across_slack_channels(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    tmp_path: Path,
) -> None:
    """One bare Slack timestamp cannot join publication authority across channels.

    The full terminal publication loop has its own store/reconciler coverage.
    This kernel pin stops at the durable outbox boundary and proves the route
    that loop will consume: both the stored approval target and every kernel
    reply remain channel-local while workspace/history authority stays scoped.
    """
    from aci_protocol import Final, QueuedTurn, ReplyHandle, SessionStatus
    from aiohttp import web
    from curie_worker.approvals import ApprovalClient
    from curie_worker.behaviorpacks import BehaviorPacks
    from curie_worker.binding import HISTORY_REF_ENV, BindingResolver
    from curie_worker.runner_client import RunnerWorkspaceSnapshot
    from curie_worker.workspace import WorkspaceClaimCoordinator, WorkspaceCredentialClient

    from apps.worker.tests.kernel.conftest import FakeRunner, kernel_harness, make_config

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers, channel="C0EXAMPLE1")
    second_binding = client.post(
        f"/agents/{deployment['agent_id']}/channels",
        json={"kind": "slack", "address": "C0EXAMPLE2"},
        headers=auth_headers,
    )
    assert second_binding.status_code == 201, second_binding.text

    shared_timestamp = "1700000000.000100"
    repos = {
        "C0EXAMPLE1": "acme-corp/acme-bot-a",
        "C0EXAMPLE2": "acme-corp/acme-bot-b",
    }
    placeholders = {
        "C0EXAMPLE1": "1700000000.000101",
        "C0EXAMPLE2": "1700000000.000102",
    }
    repository_assets: dict[str, tuple[str, bytes]] = {}
    snapshots: dict[str, RunnerWorkspaceSnapshot] = {}
    for channel, repo_full_name in repos.items():
        _repo, base_sha, base_archive = _local_publication_repository(tmp_path, repo_full_name)
        repository_assets[repo_full_name] = (base_sha, base_archive)
        snapshots[channel] = RunnerWorkspaceSnapshot(
            repo_full_name=repo_full_name,
            base_sha=base_sha,
            patch=(
                "diff --git a/README.md b/README.md\n"
                "--- a/README.md\n"
                "+++ b/README.md\n"
                "@@ -1 +1 @@\n"
                f"-before {repo_full_name}\n"
                f"+after {repo_full_name}\n"
            ).encode(),
            changed_paths=("README.md",),
            contains_workflow_files=False,
            publication_title=f"Update {channel} README",
            publication_body="Approved platform publication.",
        )

    token = uuid.uuid4().hex
    names = {
        "stream": f"test:curie:publication-collision:{token}",
        "group": f"g-{token}",
        "prefix": f"test:curie:publication-collision:{token}:",
        "sandbox_prefix": f"test:curie:publication-collision-sandbox:{token}:",
    }
    validation_scratch = tmp_path / "publication-collision-validation"
    validation_scratch.mkdir()
    worker_config = make_config(
        names,
        api_base_url="https://api.example.test",
        workspace_scratch_root=str(validation_scratch),
    )

    class RecordingBinding:
        """Observe the production resolver's canonical history identity."""

        async def identity_binding(self, *args: Any) -> Any:
            """@spec HTTP-INVOCATION-EXECUTION-18: the wrapped production classification."""
            return await self._resolver.identity_binding(*args)

        def __init__(self, resolver: BindingResolver) -> None:
            self._resolver = resolver
            self.history_keys: list[tuple[str, str, str]] = []

        async def resolve(self, kind: str, adapter: str | None, address: str) -> Any:
            return await self._resolver.resolve(kind, adapter, address)

        def boot_env(
            self,
            resolved: Any,
            thread_key: str,
            *,
            kind: str | None = None,
            address: str | None = None,
            **_: object,
        ) -> dict[str, str]:
            env = self._resolver.boot_env(
                resolved,
                thread_key,
                kind=kind,
                address=address,
            )
            history_segment = unquote(urlsplit(env[HISTORY_REF_ENV]).path.rsplit("/", 1)[-1])
            self.history_keys.append((address or "", thread_key, history_segment))
            return env

        def packs_for(self, resolved: Any) -> BehaviorPacks:
            return self._resolver.packs_for(resolved)

    events = [
        QueuedTurn(
            event_id=f"publication-collision-{channel}",
            conversation_id=shared_timestamp,
            author="U0REQUEST1",
            text=f"Publish the README change from https://github.com/{repo_full_name}",
            reply_handle=ReplyHandle(
                kind="slack",
                channel=channel,
                placeholder=placeholders[channel],
            ),
            received_at="2026-09-01T00:00:00+00:00",
        )
        for channel, repo_full_name in repos.items()
    ]

    async def exercise() -> tuple[
        list[int],
        list[dict[str, Any]],
        list[str],
        list[tuple[str, Any | None, Any]],
        list[tuple[str, str, str]],
        list[tuple[str, Any]],
    ]:
        engine = create_async_engine(get_settings().database_url)
        sync_redis = connect_or_skip(decode_responses=True)
        statuses: list[int] = []
        requests: list[dict[str, Any]] = []

        def approval_transport(request: httpx.Request) -> httpx.Response:
            target = request.url.path
            if request.url.query:
                target += f"?{request.url.query.decode()}"
            response = client.request(
                request.method,
                target,
                headers=dict(request.headers),
                content=request.content,
            )
            if request.url.path == "/v1/internal/publications":
                statuses.append(response.status_code)
                requests.append(json.loads(request.content))
            return httpx.Response(
                response.status_code,
                headers=dict(response.headers),
                content=response.content,
            )

        binding = RecordingBinding(BindingResolver(engine, worker_config))
        controlled_runner = FakeRunner()
        controlled_runner.default_script = [
            Final(
                text="Prepared repository changes",
                status=SessionStatus.AWAITING_APPROVAL,
                approval_summary="Publish the prepared changes",
                approval_gate_kind="permission",
                approval_granted_tool="mcp__curie__publish_changes",
            )
        ]

        async def snapshot(_request: web.Request) -> web.Response:
            assert controlled_runner.opened
            matching_channels = [
                channel
                for channel, repo_full_name in repos.items()
                if repo_full_name in controlled_runner.opened[-1]
            ]
            assert len(matching_channels) == 1
            captured = snapshots[matching_channels[0]]
            return web.json_response(
                {
                    "repo_full_name": captured.repo_full_name,
                    "base_sha": captured.base_sha,
                    "patch_base64": base64.b64encode(captured.patch).decode("ascii"),
                    "changed_paths": list(captured.changed_paths),
                    "contains_workflow_files": captured.contains_workflow_files,
                    "patch_size_bytes": len(captured.patch),
                    "publication_title": captured.publication_title,
                    "publication_body": captured.publication_body,
                }
            )

        controlled_runner.app.add_routes([web.post("/v1/snapshot", snapshot)])
        try:
            async with httpx.AsyncClient(
                transport=httpx.MockTransport(approval_transport),
                base_url="https://api.example.test",
            ) as api_client:
                creator = ApprovalClient(
                    api_base_url="https://api.example.test",
                    api_key=get_settings().api_key,
                    client=api_client,
                    read_timeout_s=2,
                    worker_token=WORKER_TOKEN,
                )
                credentials = WorkspaceCredentialClient(
                    api_url="https://api.example.test",
                    worker_token=WORKER_TOKEN,
                    transport=_testclient_transport(client),
                )
                async with kernel_harness(
                    names,
                    sync_redis,
                    binding=binding,
                    publication_creator=creator,
                    api_base_url="https://api.example.test",
                    workspace_scratch_root=str(validation_scratch),
                    runner_app=controlled_runner.app,
                ) as harness:
                    preparer = _LocalWorkspacePreparer(
                        __import__("curie_worker.workspace", fromlist=["workspace"]),
                        credentials,
                        repository_assets,
                    )
                    workspace = _RecordingWorkspaceCoordinator(
                        WorkspaceClaimCoordinator(
                            preparer=preparer,
                            substrate=harness.substrate,
                        )
                    )
                    harness.kernel._workspace = workspace  # type: ignore[assignment]
                    for event in events:
                        await harness.kernel.process_event(event)

                    routed_events = [
                        (event.event, event.target)
                        for event, _route, _best_effort in harness.sink.events
                        if hasattr(event, "target")
                    ]
                    return (
                        statuses,
                        requests,
                        workspace.release_keys,
                        workspace.claims,
                        binding.history_keys,
                        routed_events,
                    )
        finally:
            await engine.dispose()
            keys = list(sync_redis.scan_iter(match=f"*{token}*"))
            if keys:
                sync_redis.delete(*keys)
            sync_redis.close()

    statuses, requests, release_keys, claims, history_keys, routed_events = asyncio.run(exercise())
    scoped_by_channel = {
        channel: channel_protocol.scoped_conversation_id("slack", channel, shared_timestamp)
        for channel in repos
    }
    workspace_rows = _rows(
        "SELECT agent_id, selected_by_deployment_id, conversation_id, repo_full_name "
        "FROM curie.thread_workspaces ORDER BY conversation_id"
    )
    assert workspace_rows == [
        {
            "agent_id": uuid.UUID(deployment["agent_id"]),
            "selected_by_deployment_id": uuid.UUID(deployment["id"]),
            "conversation_id": scoped_by_channel[channel],
            "repo_full_name": repos[channel],
        }
        for channel in sorted(repos, key=scoped_by_channel.__getitem__)
    ]
    assert statuses == [201, 201]
    assert len(requests) == 2
    assert all("workspace_conversation_id" not in request for request in requests)

    scoped_identities = set(scoped_by_channel.values())
    assert len(scoped_identities) == 2
    assert len(claims) == 2
    assert {claim[0] for claim in claims} == scoped_identities
    assert all(claim[1] is None for claim in claims)
    assert len(release_keys) == 2
    assert set(release_keys) == scoped_identities
    assert len(history_keys) == 2
    assert {
        (address, thread_key, history_key) for address, thread_key, history_key in history_keys
    } == {(channel, scoped, scoped) for channel, scoped in scoped_by_channel.items()}

    durable_rows = _rows(
        "SELECT p.workspace_conversation_id, p.repo_full_name, "
        "a.conversation_id, a.reply_kind, a.reply_channel, a.reply_placeholder "
        "FROM curie.publications p "
        "JOIN curie.approvals a ON a.id = p.approval_id "
        "ORDER BY a.reply_channel"
    )
    assert len(durable_rows) == 2
    for row in durable_rows:
        channel = row["reply_channel"]
        assert row["workspace_conversation_id"] == scoped_by_channel[channel]
        assert row["repo_full_name"] == repos[channel]
        assert row["conversation_id"] == shared_timestamp
        assert row["reply_kind"] == "slack"
        assert row["reply_placeholder"] == placeholders[channel]

    reply_targets = [target for _event, target in routed_events]
    for channel in repos:
        channel_targets = [target for target in reply_targets if target.address == channel]
        assert channel_targets, f"nothing was addressed to {channel}"
        assert all(target.kind == "slack" for target in channel_targets)
        assert all(target.conversation_id == shared_timestamp for target in channel_targets)
        assert all(target.reply_ref == placeholders[channel] for target in channel_targets)
    assert len(reply_targets) == sum(1 for target in reply_targets if target.address in repos)
    completion_targets = [
        target for event_name, target in routed_events if event_name == "turn.completed"
    ]
    assert len(completion_targets) == 2
    assert {
        (target.address, target.conversation_id, target.reply_ref) for target in completion_targets
    } == {(channel, shared_timestamp, placeholder) for channel, placeholder in placeholders.items()}

    request_by_channel = {request["reply_channel"]: request for request in requests}
    before_crossed = _counts()
    crossed_requests = [
        {
            **request_by_channel["C0EXAMPLE1"],
            "reply_channel": "C0EXAMPLE2",
            "dedupe_key": "publication-collision-crossed-route",
        },
        {
            **request_by_channel["C0EXAMPLE1"],
            "repo_full_name": repos["C0EXAMPLE2"],
            "dedupe_key": "publication-collision-crossed-repository",
        },
    ]
    for crossed in crossed_requests:
        refused = client.post(
            "/v1/internal/publications",
            json=crossed,
            headers=WORKER_HEADERS,
        )
        assert refused.status_code == 409, refused.text
        assert _counts() == before_crossed


def test_publication_insert_failure_rolls_back_the_approval(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """A real Postgres trigger fails after the Approval insert, not validation."""

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)

    async def install_trigger() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "CREATE OR REPLACE FUNCTION curie.fail_publication_insert() "
                        "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                        "RAISE EXCEPTION 'forced publication insert failure'; END $$"
                    )
                )
                await conn.execute(
                    text(
                        "CREATE TRIGGER test_fail_publication BEFORE INSERT ON "
                        "curie.publications FOR EACH ROW EXECUTE FUNCTION "
                        "curie.fail_publication_insert()"
                    )
                )
        finally:
            await engine.dispose()

    async def remove_trigger() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text("DROP TRIGGER IF EXISTS test_fail_publication ON curie.publications")
                )
                await conn.execute(text("DROP FUNCTION IF EXISTS curie.fail_publication_insert()"))
        finally:
            await engine.dispose()

    asyncio.run(install_trigger())
    try:
        payload = _publication_payload(deployment["id"])
        selected = client.post(
            f"/v1/internal/workspaces/{deployment['id']}/selection",
            json={
                "conversation_id": _workspace_identity(payload),
                "author": payload["author"],
                "repo_full_name": REPO,
            },
            headers=WORKER_HEADERS,
        )
        assert selected.status_code == 200, selected.text
        with pytest.raises(Exception, match="forced publication insert failure"):
            client.post(
                "/v1/internal/publications",
                json=payload,
                headers=WORKER_HEADERS,
            )
    finally:
        asyncio.run(remove_trigger())
    assert _counts() == (0, 0)


@pytest.mark.parametrize(
    ("size", "expected_status"),
    [(PATCH_LIMIT - 1, 201), (PATCH_LIMIT, 201), (PATCH_LIMIT + 1, 413)],
)
def test_publication_patch_cap_counts_decoded_raw_bytes_exactly(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    size: int,
    expected_status: int,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], patch=b"x" * size)
    selected = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": _workspace_identity(payload),
            "author": payload["author"],
            "repo_full_name": REPO,
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text
    response = client.post(
        "/v1/internal/publications",
        json=payload,
        headers=WORKER_HEADERS,
    )
    assert response.status_code == expected_status, response.text
    if expected_status == 201:
        stored = _rows("SELECT octet_length(patch_bytes) AS size FROM curie.publications")
        assert stored == [{"size": size}]
        assert _counts() == (1, 1)
    else:
        assert "900000" in response.json()["detail"]
        assert _counts() == (0, 0)


def test_publication_requester_self_approval_requires_membership_and_is_audited(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client, _publication_payload(deployment["id"], author="U0REQUEST1")
    )

    outside = _resolve(
        client,
        auth_headers,
        publication["approval_id"],
        actor="U0REQUEST1",
        channel="C0ELSE001",
    )
    assert outside.status_code == 403
    assert "approver" in outside.json()["detail"]

    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    assert approved.json()["status"] == "approved"
    assert _stream_entries(runs_stream) == []

    stored = client.get(f"/publications/{publication['id']}", headers=auth_headers)
    assert stored.status_code == 200, stored.text
    assert stored.json()["status"] == "approved"
    assert stored.json()["version"] == 2

    audit = client.get(f"/approvals/{publication['approval_id']}/audit", headers=auth_headers)
    assert audit.status_code == 200, audit.text
    denied, resolved = audit.json()
    assert denied["authorized"] is False
    assert resolved["authorized"] is True
    assert resolved["actor"] == "U0REQUEST1"
    assert "publication_requester_exception" not in resolved["evidence"]
    assert resolved["evidence"]["approvers_channel"] == "C0EXAMPLE1"
    assert resolved["evidence"]["actor_channel"] == "C0EXAMPLE1"
    assert resolved["principal_kind"] == "chat"
    assert resolved["authenticated"] is True


def test_publication_resolution_cas_has_one_winner_and_never_enqueues_resume(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))

    def attempt(decision: str) -> Any:
        return _resolve(
            client,
            auth_headers,
            publication["approval_id"],
            decision=decision,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(attempt, ["approved", "rejected"]))

    assert sorted(response.status_code for response in responses) == [200, 409]
    assert _stream_entries(runs_stream) == []
    stored = client.get(f"/publications/{publication['id']}", headers=auth_headers).json()
    winner = next(
        response.json()["status"] for response in responses if response.status_code == 200
    )
    assert stored["status"] == ("approved" if winner == "approved" else "denied")
    assert stored["version"] == 2


def test_publication_approval_is_never_in_the_owed_wake_worklist(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Finder, row claim, and dead-letter reopen share one exclusion."""

    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))
    resolved = _resolve(client, auth_headers, publication["approval_id"])
    assert resolved.status_code == 200, resolved.text

    async def inspect() -> tuple[list[uuid.UUID], bool, bool, datetime | None]:
        from curie_api.models import Approval

        engine = create_async_engine(get_settings().database_url)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessionmaker() as session:
                approval_id = uuid.UUID(publication["approval_id"])
                ids = await crud_approvals.list_resolved_unresumed(
                    session,
                    resolved_before=datetime.now(UTC).replace(tzinfo=None) + timedelta(days=1),
                    limit=100,
                )
                claim = await crud_approvals.claim_resume_row(session, approval_id)
                await session.rollback()
                reopened = await crud_approvals.reopen_dead_lettered_resume(
                    session,
                    approval_id,
                    dead_lettered_after=datetime.now(UTC).replace(tzinfo=None) + timedelta(days=1),
                )
                approval = await session.get(Approval, approval_id)
                assert approval is not None
                return ids, claim is not None, reopened, approval.resumed_at
        finally:
            await engine.dispose()

    ids, claimed, reopened, resumed_at = asyncio.run(inspect())
    assert uuid.UUID(publication["approval_id"]) not in ids
    assert claimed is False
    assert reopened is False
    assert resumed_at is not None, "durable-only resolution must mark no wake owed"
    assert _stream_entries(runs_stream) == []


def test_expired_publication_settles_without_expiry_or_reconciler_wake(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(deployment["id"], expires_in_seconds=1),
    )
    past = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)

    async def expire_and_sweep() -> tuple[int, list[uuid.UUID]]:
        engine = create_async_engine(get_settings().database_url)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        valkey = aioredis.from_url(get_settings().valkey_dsn())
        queue = ResumeQueue(valkey, stream=runs_stream)
        try:
            async with sessionmaker() as session:
                from curie_api.models import Approval

                await session.execute(
                    update(Approval)
                    .where(Approval.id == uuid.UUID(publication["approval_id"]))
                    .values(expires_at=past)
                )
                await session.commit()
                count = await sweep_expired_approvals(
                    session, queue, now=past + timedelta(seconds=1)
                )
                ids = await crud_approvals.list_resolved_unresumed(
                    session,
                    resolved_before=past + timedelta(days=1),
                    limit=100,
                )
                return count, ids
        finally:
            await valkey.aclose()
            await engine.dispose()

    count, owed = asyncio.run(expire_and_sweep())
    assert count == 1
    assert uuid.UUID(publication["approval_id"]) not in owed
    assert _stream_entries(runs_stream) == []
    assert (
        client.get(f"/approvals/{publication['approval_id']}", headers=auth_headers).json()[
            "status"
        ]
        == "expired"
    )
    assert (
        client.get(f"/publications/{publication['id']}", headers=auth_headers).json()["status"]
        == "expired"
    )


def test_denied_publication_has_no_credential_or_launch_opportunity(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, runs_stream = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))

    denied = _resolve(
        client,
        auth_headers,
        publication["approval_id"],
        decision="rejected",
    )
    assert denied.status_code == 200, denied.text
    stored = client.get(f"/publications/{publication['id']}", headers=auth_headers)
    assert stored.json()["status"] == "denied"
    assert stored.json()["version"] == 2
    credential = client.post(
        f"/v1/internal/publications/{publication['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert credential.status_code == 409
    assert credential.headers["cache-control"] == "no-store"
    assert "approved" in credential.json()["detail"].lower()
    assert _stream_entries(runs_stream) == []
    assert _rows(
        "SELECT count(*) AS count FROM curie.publications "
        "WHERE status IN ('approved', 'launching', 'running')"
    ) == [{"count": 0}]


def test_publication_credential_is_approved_only_server_derived_and_audited(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))
    url = f"/v1/internal/publications/{publication['id']}/credential"

    pending = client.post(url, headers=WORKER_HEADERS)
    assert pending.status_code == 409
    assert pending.headers["cache-control"] == "no-store"
    platform_key = client.post(url, headers=auth_headers)
    assert platform_key.status_code == 401
    assert platform_key.headers["cache-control"] == "no-store"
    assert "internal worker token" in platform_key.json()["detail"]
    # The authenticated pending-state refusal above is auditable. The
    # unauthenticated probe is bounded to its 401/access log and adds no row.
    audit_after_unauthenticated = _rows(
        "SELECT outcome FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": publication["id"]},
    )
    assert audit_after_unauthenticated == [{"outcome": "refused"}]

    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    issued = client.post(
        url,
        json={"repo_full_name": "attacker/other-bot"},
        headers=WORKER_HEADERS,
    )
    assert issued.status_code == 200, issued.text
    assert issued.headers["cache-control"] == "no-store"
    assert issued.json() == {
        "repo_full_name": REPO,
        "clone_url": "https://github.com/acme-corp/acme-bot.git",
        "authorization_header": "Basic "
        + base64.b64encode(b"x-access-token:ghp_publication_operator").decode(),
        "revision": None,
        "origin": "https://github.com",
        "header_form": "authorization_basic",
        "ca_bundle_ref": None,
    }

    audit = _rows(
        "SELECT purpose, outcome, deployment_id, publication_id, repo_full_name, "
        "detail FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": publication["id"]},
    )
    assert [row["outcome"] for row in audit] == ["refused", "issued"]
    assert all(row["purpose"] == "publication_push" for row in audit)
    assert all(str(row["publication_id"]) == publication["id"] for row in audit)
    assert all(str(row["deployment_id"]) == deployment["id"] for row in audit)
    assert all(row["repo_full_name"] == REPO for row in audit)
    assert "ghp_publication_operator" not in json.dumps(audit, default=str)


@pytest.mark.parametrize("legacy", [False, True])
def test_publication_credential_rechecks_canonical_selection_and_refuses_bare_fallback(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    legacy: bool,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(
        deployment["id"], dedupe_key=f"credential-selection-{'legacy' if legacy else 'scoped'}"
    )
    payload["conversation_id"] = "1700000000.000100"
    _, publication = _create_publication(client, payload)
    if legacy:
        _make_publication_legacy(publication["id"], deployment["id"], payload)
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    url = f"/v1/internal/publications/{publication['id']}/credential"

    issued = client.post(url, headers=WORKER_HEADERS)
    if legacy:
        assert issued.status_code == 403
        audit = _rows(
            "SELECT outcome, detail FROM curie.credential_redemption_audit_entries "
            "WHERE publication_id = :id ORDER BY created_at, id",
            {"id": publication["id"]},
        )
        assert [row["outcome"] for row in audit] == ["refused"]
        assert "ghp_publication_operator" not in json.dumps(audit, default=str)
        return
    assert issued.status_code == 200, issued.text

    _execute(
        "DELETE FROM curie.thread_workspaces "
        "WHERE selected_by_deployment_id = :deployment_id "
        "AND conversation_id = :conversation_id",
        {
            "deployment_id": deployment["id"],
            "conversation_id": _workspace_identity(payload),
        },
    )
    refused = client.post(url, headers=WORKER_HEADERS)

    assert refused.status_code == 403
    assert refused.headers["cache-control"] == "no-store"
    audit = _rows(
        "SELECT outcome, detail FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": publication["id"]},
    )
    assert [row["outcome"] for row in audit] == ["issued", "refused"]
    assert "ghp_publication_operator" not in json.dumps(audit, default=str)


def test_publication_credential_authorization_uses_scoped_lineage_identity(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    scoped_thread = "slack:C0EXAMPLE1:1700000000.000100"
    reply_thread = "1700000000.000100"
    payload = _publication_payload(
        deployment["id"],
        conversation_id=scoped_thread,
        dedupe_key="scoped-workspace-credential-authorization",
    )
    payload["reply_conversation_id"] = reply_thread
    _, publication = _create_publication(client, payload)
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    url = f"/v1/internal/publications/{publication['id']}/credential"

    issued = client.post(url, headers=WORKER_HEADERS)
    assert issued.status_code == 200, issued.text

    _execute(
        "DELETE FROM curie.thread_workspaces "
        "WHERE selected_by_deployment_id = :deployment_id "
        "AND conversation_id = :conversation_id",
        {"deployment_id": deployment["id"], "conversation_id": scoped_thread},
    )
    bare_selection = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": reply_thread,
            "author": payload["author"],
            "repo_full_name": REPO,
        },
        headers=WORKER_HEADERS,
    )
    assert bare_selection.status_code == 200, bare_selection.text

    refused = client.post(url, headers=WORKER_HEADERS)
    assert refused.status_code == 403
    assert "authorized" in refused.json()["detail"]


def test_disabled_deployment_flag_still_allows_authorized_publication(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Selection plus approval and allowlist, not the legacy flag, gate publish."""

    client, _ = publication_stack
    deployment = _create_deployment(
        client,
        auth_headers,
        workspace_enabled=False,
    )
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            dedupe_key="disabled-flag-publication",
        ),
    )
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text

    credential = client.post(
        f"/v1/internal/publications/{publication['id']}/credential",
        headers=WORKER_HEADERS,
    )

    assert credential.status_code == 200, credential.text
    assert credential.headers["cache-control"] == "no-store"
    assert credential.json()["repo_full_name"] == REPO
    audit = _rows(
        "SELECT purpose, outcome FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": publication["id"]},
    )
    assert audit == [{"purpose": "publication_push", "outcome": "issued"}]


def test_allowlist_revocation_stops_an_approved_publication_credential(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    monkeypatch.setenv("GITHUB_REPO_ALLOWLIST", "[]")
    get_settings.cache_clear()

    refused = client.post(
        f"/v1/internal/publications/{publication['id']}/credential",
        headers=WORKER_HEADERS,
    )

    assert refused.status_code == 403
    assert refused.headers["cache-control"] == "no-store"
    assert "authorized" in refused.json()["detail"]
    audit = _rows(
        "SELECT outcome, detail FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": publication["id"]},
    )
    assert audit == [
        {
            "outcome": "refused",
            "detail": "publication repository is no longer authorized for this thread",
        }
    ]
    assert "ghp_publication_operator" not in json.dumps(audit, default=str)


def test_terminal_patch_retention_reaps_bytes_but_keeps_public_metadata(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, terminal = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            patch=b"terminal-private-patch",
            dedupe_key="terminal-publication",
        ),
    )
    _, pending = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            patch=b"pending-private-patch",
            dedupe_key="pending-publication",
        ),
    )
    old = datetime.now(UTC).replace(tzinfo=None) - timedelta(hours=2)

    async def terminal_and_reap() -> int:
        from curie_api.models import Publication

        engine = create_async_engine(get_settings().database_url)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessionmaker() as session:
                await session.execute(
                    update(Publication)
                    .where(Publication.id == uuid.UUID(terminal["id"]))
                    .values(
                        status="succeeded",
                        terminal_at=old,
                        result_url="https://github.com/acme-corp/acme-bot/pull/123",
                        version=Publication.version + 1,
                    )
                )
                await session.commit()
                return await crud_publications.reap_terminal_publication_patches(
                    session,
                    terminal_before=old + timedelta(minutes=1),
                    limit=100,
                )
        finally:
            await engine.dispose()

    assert asyncio.run(terminal_and_reap()) == 1
    sizes = _rows(
        "SELECT id, octet_length(patch_bytes) AS size FROM curie.publications ORDER BY id"
    )
    by_id = {str(row["id"]): row["size"] for row in sizes}
    assert by_id[terminal["id"]] is None
    assert by_id[pending["id"]] == len(b"pending-private-patch")

    read = client.get(f"/publications/{terminal['id']}", headers=auth_headers)
    assert read.status_code == 200, read.text
    assert read.json()["status"] == "succeeded"
    assert read.json()["result_url"].endswith("/pull/123")
    _assert_patch_private(read.json(), "terminal-private-patch")


def test_two_publication_revisions_advance_one_durable_thread_lineage(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Each approved snapshot advances one branch and one PR by an exact head."""

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-two-revisions"
    first_payload = _publication_payload(
        deployment["id"],
        conversation_id=conversation_id,
        dedupe_key="lineage-revision-one",
    )

    first_status, first = _create_publication(client, first_payload)

    assert first_status == 201
    lineage_id = first["lineage_id"]
    uuid.UUID(lineage_id)
    assert first["revision_number"] == 1
    assert first["expected_prior_head"] == BASE_SHA
    assert first["lineage_base_sha"] == BASE_SHA
    assert first["lineage_head_sha"] is None
    assert first["lineage_state"] == "open"
    assert first["lineage_version"] == 1
    assert first["pr_number"] is None
    assert first["pr_url"] is None
    assert first["branch"].startswith("curie/publication-")

    approved = _resolve(client, auth_headers, first["approval_id"])
    assert approved.status_code == 200, approved.text
    advanced = _advance_lineage(
        client,
        first["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )
    assert advanced.status_code == 200, advanced.text
    assert {
        key: advanced.json()[key]
        for key in (
            "id",
            "deployment_id",
            "conversation_id",
            "repo_full_name",
            "base_sha",
            "branch",
            "pr_number",
            "pr_url",
            "head_sha",
            "state",
            "version",
            "latest_revision",
        )
    } == {
        "id": lineage_id,
        "deployment_id": deployment["id"],
        "conversation_id": _workspace_identity(first_payload),
        "repo_full_name": REPO,
        "base_sha": BASE_SHA,
        "branch": first["branch"],
        "pr_number": PR_NUMBER,
        "pr_url": PR_URL,
        "head_sha": FIRST_REVISION_SHA,
        "state": "open",
        "version": 2,
        "latest_revision": 1,
    }
    assert (
        client.get(f"/publications/{first['id']}", headers=auth_headers).json()["status"]
        == "succeeded"
    )
    assert advanced.json()["has_pending_outcome"] is True
    assert advanced.json()["visible_outcome_revision"] == 0
    _mark_outcome_history_ready(first["id"])

    second_payload = _publication_payload(
        deployment["id"],
        conversation_id=conversation_id,
        base_sha=FIRST_REVISION_SHA,
        dedupe_key="lineage-revision-two",
    )
    second_status, second = _create_publication(client, second_payload)

    assert second_status == 201
    assert second["lineage_id"] == lineage_id
    assert second["revision_number"] == 2
    assert second["expected_prior_head"] == FIRST_REVISION_SHA
    assert second["branch"] == first["branch"]
    assert second["pr_number"] == PR_NUMBER
    assert second["pr_url"] == PR_URL
    assert second["lineage_head_sha"] == FIRST_REVISION_SHA
    assert second["lineage_version"] == 2

    approved = _resolve(client, auth_headers, second["approval_id"])
    assert approved.status_code == 200, approved.text
    advanced = _advance_lineage(
        client,
        second["id"],
        expected_version=2,
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=SECOND_REVISION_SHA,
    )
    assert advanced.status_code == 200, advanced.text
    assert advanced.json()["id"] == lineage_id
    assert advanced.json()["head_sha"] == SECOND_REVISION_SHA
    assert advanced.json()["version"] == 3
    assert advanced.json()["latest_revision"] == 2
    assert advanced.json()["has_pending_outcome"] is True
    assert advanced.json()["visible_outcome_revision"] == 1

    current = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=lambda _request: _healthy_github_pr(
            branch=first["branch"], head_sha=SECOND_REVISION_SHA
        ),
    )
    assert current.status_code == 200, current.text
    assert current.json() == advanced.json()
    assert _counts() == (2, 2)
    assert _rows("SELECT count(*) AS count FROM curie.thread_publication_lineages") == [
        {"count": 1}
    ]


def test_concurrent_first_revisions_create_one_lineage_and_one_approval(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-concurrent-first-revision"
    selected = client.post(
        f"/v1/internal/workspaces/{deployment['id']}/selection",
        json={
            "conversation_id": channel_protocol.scoped_conversation_id(
                "slack", "C0EXAMPLE1", conversation_id
            ),
            "author": "U0REQUEST1",
            "repo_full_name": REPO,
        },
        headers=WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text
    payloads = [
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key=f"concurrent-lineage-{index}",
        )
        for index in range(2)
    ]

    def attempt(payload: dict[str, Any]) -> Any:
        return client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(attempt, payloads))

    assert sorted(response.status_code for response in responses) == [201, 409]
    conflict = next(response for response in responses if response.status_code == 409)
    assert conflict.json()["detail"]["code"] == "publication.revision_conflict"
    winner = next(response.json() for response in responses if response.status_code == 201)
    assert winner["revision_number"] == 1
    assert winner["pr_number"] is None
    assert winner["lineage_head_sha"] is None
    assert _counts() == (1, 1)
    assert _rows("SELECT count(*) AS count FROM curie.thread_publication_lineages") == [
        {"count": 1}
    ]


def test_denied_first_revision_leaves_absent_pr_create_path_available(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-denied-first-revision"
    _, first = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="denied-lineage-one",
        ),
    )
    denied = _resolve(
        client,
        auth_headers,
        first["approval_id"],
        decision="rejected",
    )
    assert denied.status_code == 200, denied.text

    after_denial = _get_lineage(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
    )
    assert after_denial.status_code == 200, after_denial.text
    assert after_denial.json()["pr_number"] is None
    assert after_denial.json()["pr_url"] is None
    assert after_denial.json()["head_sha"] is None
    assert after_denial.json()["version"] == 1
    assert after_denial.json()["has_pending_outcome"] is True
    assert after_denial.json()["visible_outcome_revision"] == 0

    blocked = client.post(
        "/v1/internal/publications",
        json=_publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="denied-lineage-two",
        ),
        headers=WORKER_HEADERS,
    )
    assert blocked.status_code == 409
    assert blocked.json()["detail"]["code"] == "publication.outcome_pending"

    _mark_outcome_history_ready(first["id"])
    visible = _get_lineage(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
    )
    assert visible.status_code == 200, visible.text
    assert visible.json()["has_pending_outcome"] is False
    assert visible.json()["visible_outcome_revision"] == 1
    status_code, retry = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="denied-lineage-two-ready",
        ),
    )
    assert status_code == 201
    assert retry["lineage_id"] == first["lineage_id"]
    assert retry["revision_number"] == 2
    assert retry["branch"] == first["branch"]
    assert retry["expected_prior_head"] == BASE_SHA
    assert retry["pr_number"] is None
    assert retry["pr_url"] is None
    assert retry["lineage_head_sha"] is None
    assert _counts() == (2, 2)


_READMIT_ISSUE_SEQUENCE = itertools.count(1)


def _readmit_tracker_issue_id() -> str:
    """A distinct numeric tracker issue id per seeded WorkItem."""

    return str(494_800 + next(_READMIT_ISSUE_SEQUENCE))


# Execution-request state shapes for the readmit fixture, as SQL value tails
# for (status, wait_deadline, started_at, execution_deadline, terminal_at,
# terminal_cause) -- every shape satisfies execution_requests_state_shape_ck.
_READMIT_EXECUTION_SHAPES = {
    "failed": (
        "'failed', clock_timestamp() - interval '2 minutes', "
        "clock_timestamp() - interval '90 minutes', "
        "clock_timestamp() - interval '30 minutes', "
        "clock_timestamp() - interval '29 minutes', 'early_stop'"
    ),
    "running": (
        "'running', clock_timestamp() - interval '2 minutes', "
        "clock_timestamp() - interval '5 minutes', "
        "clock_timestamp() + interval '55 minutes', NULL, NULL"
    ),
    "completed": (
        "'completed', clock_timestamp() - interval '2 minutes', "
        "clock_timestamp() - interval '90 minutes', "
        "clock_timestamp() - interval '30 minutes', "
        "clock_timestamp() - interval '29 minutes', 'completed'"
    ),
}


def _seed_readmit_stale_lineage(
    client: TestClient,
    auth_headers: dict[str, str],
    *,
    conversation_id: str,
    base_sha: str = BASE_SHA,
    execution_status: str = "failed",
    work_item_conversation: str | None = None,
    outcome_ready: bool = True,
    deployment: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Seed #4948's bug shape: an open headless lineage at ``base_sha`` whose
    single publication is the failed prior execution of a live WorkItem.

    Every scenario lives on its own conversation, so one caller-created
    deployment (one agent bound to one Slack route) can host them all: the
    ``agent_channels_route_key`` uniqueness makes a second agent on the same
    route a 409, and a shared agent is the production shape anyway.
    """

    if deployment is None:
        deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key=f"{conversation_id}-failed-first",
            base_sha=base_sha,
        ),
    )
    _execute(
        "UPDATE curie.publications SET status = 'failed'"
        + (", outcome_history_ready_at = now()" if outcome_ready else "")
        + " WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    lineage_id = uuid.UUID(publication["lineage_id"])
    lineage = _rows(
        "SELECT agent_id, conversation_id FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": lineage_id},
    )[0]
    item_id, request_id = uuid.uuid4(), uuid.uuid4()
    _execute(
        "INSERT INTO curie.work_items (id, code_host_kind, code_host_host, "
        "tracker_kind, tracker_host, tracker_scope_id, repository_project_id, tracker_issue_id, "
        "code_host_installation_id, agent_id, repository_path, conversation_id, version, "
        "base_branch, base_source, base_commit) "
        "VALUES (:id, 'github', 'github.com', 'github', 'github.com', '9001', "
        "'9001', :issue, 41, :agent, :repo, :conversation, 1, 'main', 'default', :base)",
        {
            "id": item_id,
            "issue": _readmit_tracker_issue_id(),
            "agent": lineage["agent_id"],
            "repo": REPO,
            "conversation": work_item_conversation or lineage["conversation_id"],
            "base": base_sha,
        },
    )
    _execute(
        "INSERT INTO curie.execution_requests (id, work_item_id, sequence, status, "
        "wait_deadline, started_at, execution_deadline, terminal_at, terminal_cause, "
        "execution_attempts) "
        f"VALUES (:id, :item, 1, {_READMIT_EXECUTION_SHAPES[execution_status]}, 1)",
        {"id": request_id, "item": item_id},
    )
    _execute(
        "UPDATE curie.publications SET execution_request_id = :request WHERE id = :id",
        {"id": uuid.UUID(publication["id"]), "request": request_id},
    )
    return {
        "deployment": deployment,
        "publication": publication,
        "lineage_id": lineage_id,
        "item_id": item_id,
        "request_id": request_id,
    }


def _readmit_lineage_row(lineage_id: uuid.UUID) -> dict[str, Any]:
    return _rows(
        "SELECT * FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": lineage_id},
    )[0]


def _absent_branch(request: httpx.Request) -> httpx.Response:
    """The code host's answer when the lineage branch was never pushed."""

    if "/git/matching-refs/heads/" in request.url.path:
        return httpx.Response(200, json=[])
    assert "/git/ref/heads/" in request.url.path, request.url.path
    return httpx.Response(404, json={"message": "Branch not found"})


@pytest.mark.parametrize("contents_status", [404, 401, 403, 503])
def test_readmit_masked_ref_404_preserves_pushed_lineage(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    contents_status: int,
) -> None:
    # GitHub masks inaccessible resources as 404, including existing refs:
    # https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
    # Repository metadata permission does not grant Contents read permission:
    # https://docs.github.com/en/rest/authentication/permissions-required-for-fine-grained-personal-access-tokens#repository-permissions-for-contents
    from forge_fakes.github import GitHubRepositoryFake

    client, _ = publication_stack
    conversation_id = "thread-readmit-masked-ref"
    seed = _seed_readmit_stale_lineage(client, auth_headers, conversation_id=conversation_id)
    original = _readmit_lineage_row(seed["lineage_id"])
    forge = GitHubRepositoryFake()
    forge.branches[original["branch"]] = SECOND_REVISION_SHA
    requests: list[httpx.Request] = []

    def inaccessible_contents(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if "/git/ref/heads/" in request.url.path:
            assert forge.handle(request).status_code == 200
            return httpx.Response(404, json={"message": "Not Found"})
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(contents_status, json={"message": "Not Found"})
        return forge.handle(request)

    kept = _get_lineage_with_http(
        client,
        deployment_id=seed["deployment"]["id"],
        conversation_id=conversation_id,
        handler=inaccessible_contents,
    )
    assert kept.status_code == 200, kept.text
    assert uuid.UUID(kept.json()["id"]) == seed["lineage_id"]
    assert _readmit_lineage_row(seed["lineage_id"]) == original
    assert len(requests) == 2
    assert "/git/matching-refs/heads/" in requests[1].url.path
    assert requests[0].headers["Authorization"] == requests[1].headers["Authorization"]
    _execute(
        "UPDATE curie.work_items SET base_commit = :base WHERE id = :id",
        {"id": seed["item_id"], "base": SECOND_REVISION_SHA},
    )
    status_code, revision = _create_publication(
        client,
        _publication_payload(
            seed["deployment"]["id"],
            conversation_id=conversation_id,
            dedupe_key="readmit-masked-ref-two",
        ),
    )
    assert status_code == 201
    assert uuid.UUID(revision["lineage_id"]) == seed["lineage_id"]
    assert revision["revision_number"] == 2
    assert revision["base_sha"] == original["base_sha"]
    after = _readmit_lineage_row(seed["lineage_id"])
    assert after["status"] == "open"
    assert after["version"] == original["version"]
    assert after["branch"] == original["branch"]
    assert after["head_sha"] is None
    assert after["pr_number"] is None


def test_readmitted_never_pushed_lineage_prepares_current_base(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    tmp_path: Path,
) -> None:
    """#4948: a re-admitted run whose failed first publication never pushed
    prepares its workspace at the WorkItem's re-admit base.

    The lineage read drives the production route, credential redemption the
    production client, and the workspace the production preparer over a real
    two-commit git fixture; only the forge and the object store are faked.
    """
    from curie_worker.workspace import (
        WorkspaceCredentialClient,
        WorkspaceLimits,
        WorkspacePreparer,
    )

    client, _ = publication_stack
    repo_path, stale_base, readmit_base = _two_commit_repository(tmp_path)
    conversation_id = "thread-readmit-current-base"
    seed = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
        base_sha=stale_base,
    )
    # Re-admission: the WorkItem's base moves to the newer commit.
    _execute(
        "UPDATE curie.work_items SET base_commit = :base WHERE id = :id",
        {"id": seed["item_id"], "base": readmit_base},
    )

    retired = _get_lineage_with_http(
        client,
        deployment_id=seed["deployment"]["id"],
        conversation_id=conversation_id,
        handler=_absent_branch,
    )
    assert retired.status_code == 404, retired.text

    scoped = channel_protocol.scoped_conversation_id("slack", "C0EXAMPLE1", conversation_id)
    credentials = WorkspaceCredentialClient(
        api_url="http://internal-api.test",
        worker_token=WORKER_TOKEN,
        transport=_testclient_transport(client),
    )
    credential = credentials.redeem(uuid.UUID(seed["deployment"]["id"]), scoped)
    assert credential.base_commit == readmit_base

    preparer = WorkspacePreparer(
        credentials=credentials,
        commands=_ReadmitGitCommands(repo_path),
        objects=_PresigningObjects(),
        scratch_root=tmp_path / "claim-scratch",
        limits=WorkspaceLimits(
            clone_timeout_seconds=90,
            archive_timeout_seconds=30,
            upload_timeout_seconds=30,
            total_timeout_seconds=150,
            max_checkout_bytes=512 * 1024 * 1024,
            max_archive_bytes=256 * 1024 * 1024,
            max_members=4096,
            max_compression_ratio=20.0,
            reference_ttl_seconds=300,
            max_concurrent_clones=2,
        ),
    )
    prepared = preparer.prepare(
        deployment_id=uuid.UUID(seed["deployment"]["id"]),
        thread_key=scoped,
        generation="claim-readmit-one",
    )
    assert prepared.base_sha == readmit_base
    assert prepared.materialized_head == readmit_base
    commands = preparer.commands
    fetch_pins = [call["argv"][-1] for call in commands.calls if "fetch" in call["argv"]]
    assert readmit_base in fetch_pins
    assert stale_base not in fetch_pins
    checkout_pins = [
        call["argv"][-1]
        for call in commands.calls
        if "checkout" in call["argv"] and "--detach" in call["argv"]
    ]
    assert checkout_pins == [readmit_base]


def test_readmit_preserves_published_or_pushed_lineage(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """#4948: retirement fires only for the never-pushed failed-execution shape.

    Control first: the eligible lineage retires. A lineage that reached a pull
    request (a recorded head always arrives with one), a branch that exists
    remotely although no push was recorded, and a publication whose execution
    is not a failed prior execution of this thread's WorkItem each keep the
    lineage and its revision sequence.
    """
    client, _ = publication_stack
    control_conversation = "thread-readmit-preserve-control"
    control = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=control_conversation,
    )
    retired = _get_lineage_with_http(
        client,
        deployment_id=control["deployment"]["id"],
        conversation_id=control_conversation,
        handler=_absent_branch,
    )
    assert retired.status_code == 404, retired.text
    assert _readmit_lineage_row(control["lineage_id"])["status"] == "closed"

    # A lineage that reached a pull request keeps its recorded identity.
    pr_conversation = "thread-readmit-preserve-pull-request"
    pr_deployment, pr_publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=pr_conversation,
        deployment=control["deployment"],
    )

    def pull_request_reads(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        assert "/git/ref/heads/" not in path, "a pull request lineage is never probed"
        assert path.endswith(f"/repos/{REPO}/pulls/{PR_NUMBER}"), path
        return _healthy_github_pr(
            branch=pr_publication["branch"],
            head_sha=FIRST_REVISION_SHA,
        )

    preserved = _get_lineage_with_http(
        client,
        deployment_id=pr_deployment["id"],
        conversation_id=pr_conversation,
        handler=pull_request_reads,
    )
    assert preserved.status_code == 200, preserved.text
    assert preserved.json()["pr_number"] == PR_NUMBER
    assert preserved.json()["head_sha"] == FIRST_REVISION_SHA
    assert _readmit_lineage_row(uuid.UUID(pr_publication["lineage_id"]))["status"] == "open"
    _, pr_revision = _create_publication(
        client,
        _publication_payload(
            pr_deployment["id"],
            conversation_id=pr_conversation,
            dedupe_key="readmit-preserve-pull-request-two",
            base_sha=FIRST_REVISION_SHA,
        ),
    )
    assert uuid.UUID(pr_revision["lineage_id"]) == uuid.UUID(pr_publication["lineage_id"])
    assert pr_revision["revision_number"] == 2

    # A branch that exists remotely although no push was recorded is preserved.
    pushed_conversation = "thread-readmit-preserve-pushed"
    pushed = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=pushed_conversation,
        deployment=control["deployment"],
    )

    def present_branch(request: httpx.Request) -> httpx.Response:
        assert "/git/ref/heads/" in request.url.path, request.url.path
        return httpx.Response(
            200,
            json={
                "ref": "refs/heads/unrecorded-push",
                "object": {"type": "commit", "sha": SECOND_REVISION_SHA},
            },
        )

    kept = _get_lineage_with_http(
        client,
        deployment_id=pushed["deployment"]["id"],
        conversation_id=pushed_conversation,
        handler=present_branch,
    )
    assert kept.status_code == 200, kept.text
    assert _readmit_lineage_row(pushed["lineage_id"])["status"] == "open"
    _, pushed_revision = _create_publication(
        client,
        _publication_payload(
            pushed["deployment"]["id"],
            conversation_id=pushed_conversation,
            dedupe_key="readmit-preserve-pushed-two",
        ),
    )
    assert uuid.UUID(pushed_revision["lineage_id"]) == pushed["lineage_id"]
    assert pushed_revision["revision_number"] == 2

    # Eligibility predicates: the failed publication must be the failed prior
    # execution of this thread's own WorkItem.
    for label, kwargs in (
        ("running-execution", {"execution_status": "running"}),
        ("completed-execution", {"execution_status": "completed"}),
        (
            "another-work-item",
            {"work_item_conversation": "thread-readmit-preserve-foreign-item"},
        ),
    ):
        conversation_id = f"thread-readmit-preserve-{label}"
        seed = _seed_readmit_stale_lineage(
            client,
            auth_headers,
            conversation_id=conversation_id,
            deployment=control["deployment"],
            **kwargs,
        )
        ineligible = _get_lineage_with_http(
            client,
            deployment_id=seed["deployment"]["id"],
            conversation_id=conversation_id,
            handler=_absent_branch,
        )
        assert ineligible.status_code == 200, f"{label}: {ineligible.text}"
        assert _readmit_lineage_row(seed["lineage_id"])["status"] == "open", label


def test_readmit_creates_new_lineage_after_never_pushed_failure(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """#4948: the abandoned lineage closes before the new workspace is exposed,
    and the next publication opens a distinct open lineage at the re-admit
    base. Reads and creates never resurrect the closed row, and a lineage that
    closed with a pull request keeps its terminal refusal.
    """
    client, _ = publication_stack
    conversation_id = "thread-readmit-fresh-lineage"
    seed = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )
    retired = _get_lineage_with_http(
        client,
        deployment_id=seed["deployment"]["id"],
        conversation_id=conversation_id,
        handler=_absent_branch,
    )
    assert retired.status_code == 404, retired.text
    old = _readmit_lineage_row(seed["lineage_id"])
    assert old["status"] == "closed"
    assert old["pr_number"] is None
    assert old["head_sha"] is None
    assert old["version"] == 2

    _execute(
        "UPDATE curie.work_items SET base_commit = :base WHERE id = :id",
        {"id": seed["item_id"], "base": SECOND_REVISION_SHA},
    )
    status_code, fresh = _create_publication(
        client,
        _publication_payload(
            seed["deployment"]["id"],
            conversation_id=conversation_id,
            dedupe_key="readmit-fresh-lineage-two",
            base_sha=SECOND_REVISION_SHA,
        ),
    )
    assert status_code == 201
    assert uuid.UUID(fresh["lineage_id"]) != seed["lineage_id"]
    assert fresh["revision_number"] == 1
    assert fresh["base_sha"] == SECOND_REVISION_SHA
    assert fresh["branch"] != old["branch"]
    fresh_row = _readmit_lineage_row(uuid.UUID(fresh["lineage_id"]))
    assert fresh_row["status"] == "open"
    assert fresh_row["base_sha"] == SECOND_REVISION_SHA
    assert _readmit_lineage_row(seed["lineage_id"])["status"] == "closed"

    read = _get_lineage(
        client,
        deployment_id=seed["deployment"]["id"],
        conversation_id=conversation_id,
    )
    assert read.status_code == 200, read.text
    assert uuid.UUID(read.json()["id"]) == uuid.UUID(fresh["lineage_id"])

    # A reader whose probe overlapped another reader's close is never answered
    # with the retired row: the close lands while its probe is in flight, so
    # its locked re-read finds the lineage closed and it must answer absence,
    # not the closed headless lineage a naive lock holder would hand back.
    overlap_conversation = "thread-readmit-overlapping-readers"
    overlap = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=overlap_conversation,
        deployment=seed["deployment"],
    )
    probe_started = threading.Event()
    close_landed = threading.Event()

    def probe_then_close(request: httpx.Request) -> httpx.Response:
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(200, json=[])
        assert "/git/ref/heads/" in request.url.path, request.url.path
        probe_started.set()
        assert close_landed.wait(timeout=30), "closing reader never landed during the probe"
        return httpx.Response(404, json={"message": "Branch not found"})

    def closing_reader() -> None:
        assert probe_started.wait(timeout=30), "the probe never started"
        with TestClient(create_app()) as closing_client:
            response = _get_lineage_with_http(
                closing_client,
                deployment_id=overlap["deployment"]["id"],
                conversation_id=overlap_conversation,
                handler=_absent_branch,
            )
        assert response.status_code == 404, response.text
        close_landed.set()

    closing_thread = threading.Thread(target=closing_reader)
    closing_thread.start()
    try:
        second = _get_lineage_with_http(
            client,
            deployment_id=overlap["deployment"]["id"],
            conversation_id=overlap_conversation,
            handler=probe_then_close,
        )
    finally:
        close_landed.set()
        closing_thread.join(timeout=30)
    assert second.status_code == 404, second.text
    assert _readmit_lineage_row(overlap["lineage_id"])["status"] == "closed"

    # A lineage that closed carrying a pull request remains terminal.
    terminal_conversation = "thread-readmit-terminal-pull-request"
    terminal_deployment, terminal_first = _open_lineage(
        client,
        auth_headers,
        conversation_id=terminal_conversation,
        deployment=seed["deployment"],
    )
    _, terminal_second = _create_publication(
        client,
        _publication_payload(
            terminal_deployment["id"],
            conversation_id=terminal_conversation,
            dedupe_key="readmit-terminal-two",
            base_sha=FIRST_REVISION_SHA,
        ),
    )
    assert _resolve(client, auth_headers, terminal_second["approval_id"]).status_code == 200
    terminal = _advance_lineage(
        client,
        terminal_second["id"],
        expected_version=2,
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=FIRST_REVISION_SHA,
        state="closed",
    )
    assert terminal.status_code == 200, terminal.text
    refused = client.post(
        "/v1/internal/publications",
        json=_publication_payload(
            terminal_deployment["id"],
            conversation_id=terminal_conversation,
            dedupe_key="readmit-terminal-three",
            base_sha=FIRST_REVISION_SHA,
        ),
        headers=WORKER_HEADERS,
    )
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "publication.lineage_terminal"


def test_readmit_lineage_retirement_fails_closed(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """#4948: retirement is refused unless remote branch absence is proven.

    An unavailable or unauthorized forge read, a publication writer admitted
    during the probe, an in-flight revision, an undurable outcome, and a
    lineage-version bump during the probe each leave the lineage unchanged
    and claim no fresh lineage. The control proves the machinery retires when
    nothing races it.
    """
    client, _ = publication_stack
    control_conversation = "thread-readmit-failclosed-control"
    control = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=control_conversation,
    )
    retired = _get_lineage_with_http(
        client,
        deployment_id=control["deployment"]["id"],
        conversation_id=control_conversation,
        handler=_absent_branch,
    )
    assert retired.status_code == 404, retired.text
    assert _readmit_lineage_row(control["lineage_id"])["status"] == "closed"

    unavailable_conversation = "thread-readmit-failclosed-unavailable"
    unavailable = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=unavailable_conversation,
        deployment=control["deployment"],
    )

    def unreachable(request: httpx.Request) -> httpx.Response:
        assert "/git/ref/heads/" in request.url.path, request.url.path
        raise httpx.ConnectError("forge unreachable")

    kept = _get_lineage_with_http(
        client,
        deployment_id=unavailable["deployment"]["id"],
        conversation_id=unavailable_conversation,
        handler=unreachable,
    )
    assert kept.status_code == 200, kept.text
    assert _readmit_lineage_row(unavailable["lineage_id"])["status"] == "open"
    _, unavailable_revision = _create_publication(
        client,
        _publication_payload(
            unavailable["deployment"]["id"],
            conversation_id=unavailable_conversation,
            dedupe_key="readmit-failclosed-unavailable-two",
        ),
    )
    assert uuid.UUID(unavailable_revision["lineage_id"]) == unavailable["lineage_id"]
    assert unavailable_revision["revision_number"] == 2

    unauthorized_conversation = "thread-readmit-failclosed-unauthorized"
    unauthorized = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=unauthorized_conversation,
        deployment=control["deployment"],
    )

    def refused_credentials(request: httpx.Request) -> httpx.Response:
        assert "/git/ref/heads/" in request.url.path, request.url.path
        return httpx.Response(401, json={"message": "Bad credentials"})

    kept = _get_lineage_with_http(
        client,
        deployment_id=unauthorized["deployment"]["id"],
        conversation_id=unauthorized_conversation,
        handler=refused_credentials,
    )
    assert kept.status_code == 200, kept.text
    assert _readmit_lineage_row(unauthorized["lineage_id"])["status"] == "open"

    inflight_conversation = "thread-readmit-failclosed-inflight"
    inflight = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=inflight_conversation,
        deployment=control["deployment"],
    )
    _, _pending = _create_publication(
        client,
        _publication_payload(
            inflight["deployment"]["id"],
            conversation_id=inflight_conversation,
            dedupe_key="readmit-failclosed-inflight-two",
        ),
    )
    read = _get_lineage_with_http(
        client,
        deployment_id=inflight["deployment"]["id"],
        conversation_id=inflight_conversation,
        handler=_absent_branch,
    )
    assert read.status_code == 200, read.text
    assert read.json()["has_pending_revision"] is True
    assert _readmit_lineage_row(inflight["lineage_id"])["status"] == "open"

    undurable_conversation = "thread-readmit-failclosed-undurable"
    undurable = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=undurable_conversation,
        outcome_ready=False,
        deployment=control["deployment"],
    )
    read = _get_lineage_with_http(
        client,
        deployment_id=undurable["deployment"]["id"],
        conversation_id=undurable_conversation,
        handler=_absent_branch,
    )
    assert read.status_code == 200, read.text
    assert read.json()["has_pending_outcome"] is True
    blocked = client.post(
        "/v1/internal/publications",
        json=_publication_payload(
            undurable["deployment"]["id"],
            conversation_id=undurable_conversation,
            dedupe_key="readmit-failclosed-undurable-two",
        ),
        headers=WORKER_HEADERS,
    )
    assert blocked.status_code == 409
    assert blocked.json()["detail"]["code"] == "publication.outcome_pending"
    assert _readmit_lineage_row(undurable["lineage_id"])["status"] == "open"

    # A publication writer admitted while the probe is in flight serializes
    # against the retirement lock and keeps the lineage.
    writer_conversation = "thread-readmit-failclosed-writer"
    writer = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=writer_conversation,
        deployment=control["deployment"],
    )
    probe_started = threading.Event()
    writer_landed = threading.Event()

    def probe_then_wait(request: httpx.Request) -> httpx.Response:
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(200, json=[])
        assert "/git/ref/heads/" in request.url.path, request.url.path
        probe_started.set()
        assert writer_landed.wait(timeout=30), "writer never landed during the probe"
        return httpx.Response(404, json={"message": "Branch not found"})

    def admit_writer() -> None:
        assert probe_started.wait(timeout=30), "the probe never started"
        with TestClient(create_app()) as writer_client:
            response = writer_client.post(
                "/v1/internal/publications",
                json=_publication_payload(
                    writer["deployment"]["id"],
                    conversation_id=writer_conversation,
                    dedupe_key="readmit-failclosed-writer-two",
                ),
                headers=WORKER_HEADERS,
            )
        assert response.status_code in (200, 201), response.text
        writer_landed.set()

    writer_thread = threading.Thread(target=admit_writer)
    writer_thread.start()
    try:
        kept = _get_lineage_with_http(
            client,
            deployment_id=writer["deployment"]["id"],
            conversation_id=writer_conversation,
            handler=probe_then_wait,
        )
    finally:
        writer_landed.set()
        writer_thread.join(timeout=30)
    assert kept.status_code == 200, kept.text
    assert _readmit_lineage_row(writer["lineage_id"])["status"] == "open"
    assert _rows(
        "SELECT revision_number FROM curie.publications WHERE lineage_id = :id "
        "ORDER BY revision_number",
        {"id": writer["lineage_id"]},
    ) == [{"revision_number": 1}, {"revision_number": 2}]

    # A lineage-version bump during the probe makes the close refuse.
    stale_conversation = "thread-readmit-failclosed-stale"
    stale = _seed_readmit_stale_lineage(
        client,
        auth_headers,
        conversation_id=stale_conversation,
        deployment=control["deployment"],
    )
    bump_seen = threading.Event()
    bump_done = threading.Event()

    def probe_then_bump(request: httpx.Request) -> httpx.Response:
        if "/git/matching-refs/heads/" in request.url.path:
            return httpx.Response(200, json=[])
        assert "/git/ref/heads/" in request.url.path, request.url.path
        bump_seen.set()
        assert bump_done.wait(timeout=30), "version bump never landed during the probe"
        return httpx.Response(404, json={"message": "Branch not found"})

    def bump_lineage_version() -> None:
        assert bump_seen.wait(timeout=30), "the probe never started"
        _execute(
            "UPDATE curie.thread_publication_lineages SET version = version + 1, "
            "updated_at = now() WHERE id = :id",
            {"id": stale["lineage_id"]},
        )
        bump_done.set()

    bump_thread = threading.Thread(target=bump_lineage_version)
    bump_thread.start()
    try:
        kept = _get_lineage_with_http(
            client,
            deployment_id=stale["deployment"]["id"],
            conversation_id=stale_conversation,
            handler=probe_then_bump,
        )
    finally:
        bump_done.set()
        bump_thread.join(timeout=30)
    assert kept.status_code == 200, kept.text
    bumped_row = _readmit_lineage_row(stale["lineage_id"])
    assert bumped_row["status"] == "open"
    assert bumped_row["version"] == 2
    _, stale_revision = _create_publication(
        client,
        _publication_payload(
            stale["deployment"]["id"],
            conversation_id=stale_conversation,
            dedupe_key="readmit-failclosed-stale-two",
        ),
    )
    assert uuid.UUID(stale_revision["lineage_id"]) == stale["lineage_id"]
    assert stale_revision["revision_number"] == 2


def _two_commit_repository(root: Path) -> tuple[Path, str, str]:
    """A real repository on branch ``main``: (path, stale base, newer base)."""

    repo = root / "readmit-fixture-repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", *args],
            cwd=repo,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    subprocess.run(["git", "init", "--initial-branch=main", "--quiet"], cwd=repo, check=True)
    git("config", "user.email", "coder@example.com")
    git("config", "user.name", "Coder Test")
    (repo / "README.md").write_text("stale proposal base\n")
    git("add", "README.md")
    git("commit", "--quiet", "-m", "stale base")
    stale_base = git("rev-parse", "HEAD")
    (repo / "README.md").write_text("re-admit base\n")
    git("commit", "--quiet", "-am", "readmit base")
    return repo, stale_base, git("rev-parse", "HEAD")


class _ReadmitGitCommands:
    """A CommandPort double that runs the production argv with real git.

    Only the clone URL is redirected to the on-disk fixture; the preparer's
    pin order alone decides which base the checkout lands on (#4948).
    """

    def __init__(self, source: Path) -> None:
        self.source = source
        self.calls: list[dict[str, Any]] = []

    def require(self, executable: str) -> None:
        subprocess.run(["git", "--version"], check=True, capture_output=True)

    def run(
        self,
        argv: Sequence[str],
        *,
        cwd: Path | None = None,
        env: dict[str, str] | None = None,
        timeout_seconds: float,
    ) -> Any:
        del env, timeout_seconds
        args = [str(part) for part in argv]
        self.calls.append({"argv": args, "cwd": cwd})
        assert args[0] == "git"
        forwarded = ["git", "-c", "protocol.file.allow=always", *args[1:]]
        if "clone" in args:
            forwarded[-2] = f"file://{self.source}"
        result = subprocess.run(
            forwarded,
            cwd=cwd,
            check=True,
            capture_output=True,
            text=True,
        )
        return SimpleNamespace(stdout=result.stdout)


class _PresigningObjects(_MemoryWorkspaceObjects):
    """`_MemoryWorkspaceObjects` plus the reference signing the preparer needs."""

    def presign_get(self, key: str, *, expires_seconds: int) -> str:
        del expires_seconds
        return f"https://objects.example.test/{key}"


def test_redeployment_reuses_agent_owned_thread_lineage(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    first_deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-same-agent-redeployment"
    _, first = _create_publication(
        client,
        _publication_payload(
            first_deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="same-agent-redeployment-one",
        ),
    )
    assert _resolve(client, auth_headers, first["approval_id"]).status_code == 200
    advanced = _advance_lineage(
        client,
        first["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )
    assert advanced.status_code == 200, advanced.text
    _mark_outcome_history_ready(first["id"])

    agent_id = first_deployment["agent_id"]
    version = client.post(
        f"/agents/{agent_id}/versions",
        json={"version_label": "v2", "created_by": "operator"},
        headers=auth_headers,
    )
    assert version.status_code == 201, version.text
    redeployment = client.post(
        "/deployments",
        json={
            "agent_id": agent_id,
            "version_id": version.json()["id"],
            "environment": "dev",
            "workspace_enabled": True,
        },
        headers=auth_headers,
    )
    assert redeployment.status_code == 201, redeployment.text

    _, second = _create_publication(
        client,
        _publication_payload(
            redeployment.json()["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key="same-agent-redeployment-two",
        ),
    )
    assert second["lineage_id"] == first["lineage_id"]
    assert second["branch"] == first["branch"]
    assert second["pr_number"] == PR_NUMBER
    assert second["revision_number"] == 2
    assert _rows("SELECT count(*) AS count FROM curie.thread_publication_lineages") == [
        {"count": 1}
    ]


def test_same_thread_and_repo_are_isolated_between_agents(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    first_deployment = _create_deployment(client, auth_headers, channel="C0EXAMPLE1")
    second_deployment = _create_deployment(client, auth_headers, channel="C0EXAMPLE2")
    conversation_id = "thread-agent-isolation"

    _, first = _create_publication(
        client,
        _publication_payload(
            first_deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="agent-isolation-one",
        ),
    )
    _, second = _create_publication(
        client,
        _publication_payload(
            second_deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="agent-isolation-two",
        ),
    )

    assert first["lineage_id"] != second["lineage_id"]
    assert first["branch"] != second["branch"]
    assert _rows("SELECT count(*) AS count FROM curie.thread_publication_lineages") == [
        {"count": 2}
    ]


@pytest.mark.parametrize("terminal_state", ["merged", "closed"])
def test_terminal_lineage_refuses_revision_and_credential_before_resolution(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    monkeypatch: pytest.MonkeyPatch,
    terminal_state: str,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = f"thread-{terminal_state}-lineage"
    _, first = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key=f"{terminal_state}-lineage-one",
        ),
    )
    assert _resolve(client, auth_headers, first["approval_id"]).status_code == 200
    opened = _advance_lineage(
        client,
        first["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )
    assert opened.status_code == 200, opened.text
    _mark_outcome_history_ready(first["id"])
    _, pending = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key=f"{terminal_state}-lineage-two",
        ),
    )
    assert _resolve(client, auth_headers, pending["approval_id"]).status_code == 200
    terminal = _advance_lineage(
        client,
        pending["id"],
        expected_version=2,
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=FIRST_REVISION_SHA,
        state=terminal_state,
    )
    assert terminal.status_code == 200, terminal.text
    assert terminal.json()["state"] == terminal_state

    def forbidden_resolver(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("terminal lineage reached credential resolution")

    monkeypatch.setattr(
        "curie_api.forges.github.code_host.resolve_repository_credential",
        forbidden_resolver,
    )
    credential = client.post(
        f"/v1/internal/publications/{pending['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert credential.status_code == 409
    assert credential.headers["cache-control"] == "no-store"
    assert credential.json()["detail"]["code"] == "publication.lineage_terminal"

    refused = client.post(
        "/v1/internal/publications",
        json=_publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key=f"{terminal_state}-lineage-three",
        ),
        headers=WORKER_HEADERS,
    )
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "publication.lineage_terminal"
    assert _counts() == (2, 2)
    assert _rows(
        "SELECT outcome FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": pending["id"]},
    ) == [{"outcome": "refused"}]


def test_publication_revision_refuses_a_checkout_not_at_the_lineage_head(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-stale-checkout-head"
    _, first = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="stale-checkout-one",
        ),
    )
    assert _resolve(client, auth_headers, first["approval_id"]).status_code == 200
    advanced = _advance_lineage(
        client,
        first["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )
    assert advanced.status_code == 200, advanced.text
    _mark_outcome_history_ready(first["id"])

    stale = client.post(
        "/v1/internal/publications",
        json=_publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=EXTERNAL_REVISION_SHA,
            dedupe_key="stale-checkout-two",
        ),
        headers=WORKER_HEADERS,
    )

    assert stale.status_code == 409
    assert stale.json()["detail"]["code"] == "publication.lineage_stale"
    assert _counts() == (1, 1)
    current = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=lambda _request: _healthy_github_pr(
            branch=first["branch"], head_sha=FIRST_REVISION_SHA
        ),
    ).json()
    assert current["head_sha"] == FIRST_REVISION_SHA
    assert current["version"] == 2


def test_lineage_advance_success_clears_an_earlier_attempt_error(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id="thread-lineage-error",
            dedupe_key="lineage-error-cleared",
        ),
    )
    assert _resolve(client, auth_headers, publication["approval_id"]).status_code == 200
    # The worker's bounded retry records the failed attempt's error, as store.retry does.
    _execute(
        "UPDATE curie.publications SET error = 'publication lineage endpoint is unreachable', "
        "reconcile_attempts = reconcile_attempts + 1 WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )
    assert advanced.status_code == 200, advanced.text
    assert _rows(
        "SELECT status, error FROM curie.publications WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    ) == [{"status": "succeeded", "error": None}]


def _late_publication_link_case(
    client: TestClient, auth_headers: dict[str, str], *, refusal: str | None = None
) -> tuple[dict[str, Any], uuid.UUID, uuid.UUID]:
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(client, _publication_payload(deployment["id"]))
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    lineage_id = uuid.UUID(publication["lineage_id"])
    lineage = _rows(
        "SELECT agent_id, conversation_id FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": lineage_id},
    )[0]
    item_id, request_id = uuid.uuid4(), uuid.uuid4()
    _execute(
        "INSERT INTO curie.work_items (id, code_host_kind, code_host_host, "
        "tracker_kind, tracker_host, tracker_scope_id, repository_project_id, tracker_issue_id, "
        "code_host_installation_id, agent_id, repository_path, conversation_id, version, "
        "base_branch, base_source, base_commit) "
        "VALUES (:id, 'github', 'github.com', 'github', 'github.com', :repository, "
        ":repository, '4298', :installation, :agent, :repo, :conversation, 7, "
        "'main', 'default', :base)",
        {
            "id": item_id,
            "agent": lineage["agent_id"],
            "repository": "9002" if refusal == "repository_id" else "9001",
            "installation": 42 if refusal == "installation_id" else 41,
            "repo": "acme-corp/other" if refusal == "repository" else REPO,
            "conversation": lineage["conversation_id"],
            "base": publication["base_sha"],
        },
    )
    _execute(
        "INSERT INTO curie.execution_requests (id, work_item_id, sequence, status, "
        "wait_deadline, started_at, execution_deadline, terminal_cause, execution_attempts) "
        "VALUES (:id, :item, 1, 'cancellation_requested', "
        "clock_timestamp() - interval '2 minutes', clock_timestamp() - interval '1 minute', "
        "clock_timestamp() + interval '1 hour', 'issue_cancelled', 1)",
        {"id": request_id, "item": item_id},
    )
    _execute(
        "UPDATE curie.publications SET execution_request_id = :request WHERE id = :id",
        {"id": uuid.UUID(publication["id"]), "request": request_id},
    )
    return publication, item_id, request_id


def test_lineage_advance_links_a_readmitted_work_item_after_its_request_left_running(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, truth, _ = review_lineage_app
    publication, item_id, request_id = _late_publication_link_case(client, auth_headers)
    truth["branch"] = publication["branch"]
    before = _rows("SELECT * FROM curie.work_items WHERE id = :id", {"id": item_id})[0]
    old_request = _rows("SELECT * FROM curie.execution_requests WHERE id = :id", {"id": request_id})

    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )

    assert advanced.status_code == 200, advanced.text
    after = _rows("SELECT * FROM curie.work_items WHERE id = :id", {"id": item_id})[0]
    assert after["publication_lineage_id"] == uuid.UUID(publication["lineage_id"])
    assert after["version"] == before["version"] + 1
    unchanged = set(before) - {"publication_lineage_id", "version", "updated_at"}
    assert {key: after[key] for key in unchanged} == {key: before[key] for key in unchanged}
    assert (
        _rows("SELECT * FROM curie.execution_requests WHERE id = :id", {"id": request_id})
        == old_request
    )
    assert _rows(
        "SELECT execution_request_id FROM curie.publications WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    ) == [{"execution_request_id": request_id}]


@pytest.mark.parametrize(
    "refusal", ["cancelled", "another_owner", "repository_id", "installation_id", "repository"]
)
def test_late_lineage_advance_preserves_ineligible_work_item_rows(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    clean_db: None,
    refusal: str,
) -> None:
    client, truth, _ = review_lineage_app
    publication, item_id, request_id = _late_publication_link_case(
        client, auth_headers, refusal=refusal
    )
    truth["branch"] = publication["branch"]
    if refusal == "another_owner":
        _execute(
            "INSERT INTO curie.work_items (id, code_host_kind, code_host_host, "
            "tracker_kind, tracker_host, tracker_scope_id, repository_project_id, "
            "tracker_issue_id, "
            "code_host_installation_id, agent_id, repository_path, conversation_id, "
            "publication_lineage_id) SELECT :other, code_host_kind, code_host_host, "
            "tracker_kind, tracker_host, tracker_scope_id, repository_project_id, '4299', "
            "code_host_installation_id, agent_id, repository_path, 'other-conversation', :lineage "
            "FROM curie.work_items WHERE id = :id",
            {
                "id": item_id,
                "other": uuid.uuid4(),
                "lineage": uuid.UUID(publication["lineage_id"]),
            },
        )
    elif refusal == "cancelled":
        _execute(
            "UPDATE curie.work_items SET cancelled_at = clock_timestamp() WHERE id = :id",
            {"id": item_id},
        )
    before = _rows("SELECT * FROM curie.work_items ORDER BY id")
    old_request = _rows("SELECT * FROM curie.execution_requests WHERE id = :id", {"id": request_id})

    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )

    assert advanced.status_code == 200, advanced.text
    assert _rows("SELECT * FROM curie.work_items ORDER BY id") == before
    assert (
        _rows("SELECT * FROM curie.execution_requests WHERE id = :id", {"id": request_id})
        == old_request
    )


def test_lineage_advance_refuses_a_worker_whose_publication_lease_was_reclaimed(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id="thread-lineage-lease",
            dedupe_key="lineage-lease-stale",
        ),
    )
    assert _resolve(client, auth_headers, publication["approval_id"]).status_code == 200
    stale = (_claim_publication_lease(publication["id"], "worker-a"), "worker-a")
    current = (_claim_publication_lease(publication["id"], "worker-b"), "worker-b")
    snapshot = (
        "SELECT p.status, p.version, p.lease_owner, p.patch_bytes IS NULL AS cleared, "
        "l.pr_number, l.head_sha, l.version AS lineage_version "
        "FROM curie.publications p JOIN curie.thread_publication_lineages l "
        "ON l.id = p.lineage_id WHERE p.id = :id"
    )
    before = _rows(snapshot, {"id": uuid.UUID(publication["id"])})

    for lease in (stale, (current[0], "worker-a"), (stale[0], "worker-b")):
        refused = _advance_lineage(
            client,
            publication["id"],
            expected_version=1,
            expected_head_sha=None,
            head_sha=FIRST_REVISION_SHA,
            lease=lease,
        )
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["code"] == "publication.lease_lost"
        assert _rows(snapshot, {"id": uuid.UUID(publication["id"])}) == before

    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        lease=current,
    )
    assert advanced.status_code == 200, advanced.text
    assert _rows(snapshot, {"id": uuid.UUID(publication["id"])}) == [
        {
            "status": "succeeded",
            "version": current[0] + 1,
            "lease_owner": None,
            "cleared": True,
            "pr_number": PR_NUMBER,
            "head_sha": FIRST_REVISION_SHA,
            "lineage_version": 2,
        }
    ]


def test_lineage_advance_cas_refuses_stale_version_and_expected_head(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-lineage-cas"
    _, first = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="lineage-cas-one",
        ),
    )
    assert _resolve(client, auth_headers, first["approval_id"]).status_code == 200
    assert (
        _advance_lineage(
            client,
            first["id"],
            expected_version=1,
            expected_head_sha=None,
            head_sha=FIRST_REVISION_SHA,
        ).status_code
        == 200
    )
    _mark_outcome_history_ready(first["id"])
    _, second = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key="lineage-cas-two",
        ),
    )
    assert _resolve(client, auth_headers, second["approval_id"]).status_code == 200

    stale_version = _advance_lineage(
        client,
        second["id"],
        expected_version=1,
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=SECOND_REVISION_SHA,
    )
    assert stale_version.status_code == 409
    assert stale_version.json()["detail"]["code"] == "publication.lineage_stale"
    stale_head = _advance_lineage(
        client,
        second["id"],
        expected_version=2,
        expected_head_sha=EXTERNAL_REVISION_SHA,
        head_sha=SECOND_REVISION_SHA,
    )
    assert stale_head.status_code == 409
    assert stale_head.json()["detail"]["code"] == "publication.lineage_stale"

    current = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=lambda _request: _healthy_github_pr(
            branch=first["branch"], head_sha=FIRST_REVISION_SHA
        ),
    ).json()
    assert current["head_sha"] == FIRST_REVISION_SHA
    assert current["version"] == 2
    assert (
        client.get(f"/publications/{second['id']}", headers=auth_headers).json()["status"]
        == "approved"
    )


def test_concurrent_lineage_advances_have_one_exact_cas_winner(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    conversation_id = "thread-concurrent-lineage-cas"
    _, first = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key="concurrent-cas-one",
        ),
    )
    assert _resolve(client, auth_headers, first["approval_id"]).status_code == 200
    assert (
        _advance_lineage(
            client,
            first["id"],
            expected_version=1,
            expected_head_sha=None,
            head_sha=FIRST_REVISION_SHA,
        ).status_code
        == 200
    )
    _mark_outcome_history_ready(first["id"])
    _, second = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key="concurrent-cas-two",
        ),
    )
    assert _resolve(client, auth_headers, second["approval_id"]).status_code == 200

    # Both racers present the same held lease, so only the lineage CAS decides.
    lease = (_claim_publication_lease(second["id"], "api-test-worker"), "api-test-worker")

    def attempt(head_sha: str) -> Any:
        return _advance_lineage(
            client,
            second["id"],
            expected_version=2,
            expected_head_sha=FIRST_REVISION_SHA,
            head_sha=head_sha,
            lease=lease,
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(attempt, [SECOND_REVISION_SHA, EXTERNAL_REVISION_SHA]))

    assert sorted(response.status_code for response in responses) == [200, 409]
    loser = next(response for response in responses if response.status_code == 409)
    assert loser.json()["detail"]["code"] == "publication.lineage_stale"
    winner = next(response.json() for response in responses if response.status_code == 200)
    current = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=lambda _request: _healthy_github_pr(
            branch=first["branch"], head_sha=winner["head_sha"]
        ),
    ).json()
    assert current["head_sha"] == winner["head_sha"]
    assert current["version"] == 3
    assert current["latest_revision"] == 2


def test_lineage_get_refreshes_stored_pr_truth_and_reports_pending_revision_safely(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    conversation_id = "thread-refresh-open-lineage"
    deployment, first = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )
    _, pending = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key="refresh-open-lineage-revision-two",
        ),
    )
    calls: list[httpx.Request] = []

    def github(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        # GitHub's Get a pull request response owns ``state``, ``merged``,
        # ``html_url``, and base/head refs and SHAs:
        # https://docs.github.com/en/rest/pulls/pulls?apiVersion=2022-11-28#get-a-pull-request
        return httpx.Response(
            200,
            json={
                "number": PR_NUMBER,
                "html_url": PR_URL,
                "state": "open",
                "merged": False,
                "base": {"ref": "main", "sha": BASE_SHA},
                "head": {
                    "ref": first["branch"],
                    "sha": FIRST_REVISION_SHA,
                },
            },
        )

    refreshed = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=github,
    )

    assert refreshed.status_code == 200, refreshed.text
    body = refreshed.json()
    assert set(body) == {
        "id",
        "deployment_id",
        "conversation_id",
        "repo_full_name",
        "base_sha",
        "branch",
        "pr_number",
        "pr_url",
        "head_sha",
        "state",
        "version",
        "latest_revision",
        "has_pending_revision",
        "has_pending_outcome",
        "visible_outcome_revision",
    }
    assert body["id"] == first["lineage_id"]
    assert body["pr_number"] == PR_NUMBER
    assert body["pr_url"] == PR_URL
    assert body["head_sha"] == FIRST_REVISION_SHA
    assert body["state"] == "open"
    assert body["latest_revision"] == 2
    assert body["has_pending_revision"] is True
    assert body["has_pending_outcome"] is False
    assert body["visible_outcome_revision"] == 1
    assert len(calls) == 1
    assert calls[0].method == "GET"
    assert calls[0].url.path == f"/repos/{REPO}/pulls/{PR_NUMBER}"
    assert calls[0].headers["accept"] == "application/vnd.github+json"
    assert calls[0].headers["x-github-api-version"] == "2022-11-28"
    assert calls[0].headers["authorization"].startswith("Basic ")
    rendered = json.dumps(body, sort_keys=True)
    assert pending["id"] not in rendered
    assert "authorization" not in rendered.casefold()
    assert "credential" not in rendered.casefold()
    assert "token" not in rendered.casefold()
    assert _rows("SELECT * FROM curie.credential_redemption_audit_entries") == []


def test_lineage_get_refuses_redirect_without_forwarding_authorization(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """An authorization-bearing GitHub read stops at the first origin."""

    client, _ = publication_stack
    conversation_id = "thread-refresh-redirect-lineage"
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )
    calls: list[httpx.Request] = []

    def github(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        if len(calls) == 1:
            return httpx.Response(
                302,
                headers={"Location": "https://capture.example.test/pull"},
            )
        raise AssertionError("the redirect target received the GitHub request")

    # The app-wide client may follow redirects for unrelated consumers. The
    # credentialed lineage operation must override that behavior at its callsite.
    injected = httpx.AsyncClient(
        transport=httpx.MockTransport(github),
        follow_redirects=True,
    )
    original = client.app.state.http_client
    client.app.state.http_client = injected
    try:
        refused = _get_lineage(
            client,
            deployment_id=deployment["id"],
            conversation_id=conversation_id,
        )
    finally:
        client.app.state.http_client = original
        asyncio.run(injected.aclose())

    assert refused.status_code == 503
    assert refused.json()["detail"]["code"] == "publication.github_unavailable"
    assert len(calls) == 1
    assert calls[0].url.path == f"/repos/{REPO}/pulls/{PR_NUMBER}"
    assert "Authorization" in calls[0].headers
    assert _rows(
        "SELECT status, head_sha, version FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    ) == [{"status": "open", "head_sha": FIRST_REVISION_SHA, "version": 2}]


@pytest.mark.parametrize("upstream_status", [403, 404, 429, 500, 502])
def test_lineage_get_refuses_non_200_github_truth_without_mutating_lineage(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    upstream_status: int,
) -> None:
    client, _ = publication_stack
    conversation_id = f"thread-refresh-http-{upstream_status}-lineage"
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )

    refused = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=lambda _request: httpx.Response(upstream_status),
    )

    assert refused.status_code == 503
    detail = refused.json()["detail"]
    assert detail["code"] == "publication.github_unavailable"
    assert "Try again later" in detail["message"]
    assert _rows(
        "SELECT status, head_sha, version FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    ) == [{"status": "open", "head_sha": FIRST_REVISION_SHA, "version": 2}]
    assert _rows("SELECT * FROM curie.credential_redemption_audit_entries") == []


def test_lineage_get_refuses_github_transport_failure_without_mutating_lineage(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    conversation_id = "thread-refresh-transport-lineage"
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )

    def unavailable(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("upstream unavailable", request=request)

    refused = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=unavailable,
    )

    assert refused.status_code == 503
    assert refused.json()["detail"]["code"] == "publication.github_unavailable"
    assert _rows(
        "SELECT status, head_sha, version FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    ) == [{"status": "open", "head_sha": FIRST_REVISION_SHA, "version": 2}]
    assert _rows("SELECT * FROM curie.credential_redemption_audit_entries") == []


def test_lineage_get_adopts_head_for_migrated_succeeded_publication(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """A legacy URL-only lineage learns its existing PR head exactly once."""

    client, _ = publication_stack
    conversation_id = "thread-migrated-succeeded-lineage"
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )

    async def clear_migration_unknown_head() -> None:
        from curie_api.models import ThreadPublicationLineage

        engine = create_async_engine(get_settings().database_url)
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with sessionmaker() as session:
                await session.execute(
                    update(ThreadPublicationLineage)
                    .where(ThreadPublicationLineage.id == uuid.UUID(publication["lineage_id"]))
                    .values(head_sha=None, version=1)
                )
                await session.commit()
        finally:
            await engine.dispose()

    asyncio.run(clear_migration_unknown_head())

    def github(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "number": PR_NUMBER,
                "html_url": PR_URL,
                "state": "open",
                "merged": False,
                "base": {"ref": "main", "sha": BASE_SHA},
                "head": {
                    "ref": publication["branch"],
                    "sha": FIRST_REVISION_SHA,
                },
            },
        )

    refreshed = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=github,
    )

    assert refreshed.status_code == 200, refreshed.text
    assert refreshed.json()["head_sha"] == FIRST_REVISION_SHA
    assert refreshed.json()["version"] == 2
    assert _rows(
        "SELECT head_sha, version FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": uuid.UUID(publication["lineage_id"])},
    ) == [{"head_sha": FIRST_REVISION_SHA, "version": 2}]


@pytest.mark.parametrize(
    ("merged", "expected_state"),
    [(True, "merged"), (False, "closed")],
)
def test_lineage_get_persists_terminal_github_truth_without_credential_redemption(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    merged: bool,
    expected_state: str,
) -> None:
    client, _ = publication_stack
    conversation_id = f"thread-refresh-{expected_state}-lineage"
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )
    calls: list[httpx.Request] = []

    def github(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(
            200,
            json={
                "number": PR_NUMBER,
                "html_url": PR_URL,
                "state": "closed",
                "merged": merged,
                "base": {"ref": "main", "sha": BASE_SHA},
                "head": {
                    "ref": publication["branch"],
                    "sha": FIRST_REVISION_SHA,
                },
            },
        )

    refreshed = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=github,
    )

    assert refreshed.status_code == 200, refreshed.text
    assert refreshed.json()["state"] == expected_state
    assert refreshed.json()["head_sha"] == FIRST_REVISION_SHA
    assert refreshed.json()["has_pending_revision"] is False
    assert refreshed.json()["version"] == 3
    assert len(calls) == 1
    stored = client.get(f"/publications/{publication['id']}", headers=auth_headers)
    assert stored.status_code == 200, stored.text
    assert stored.json()["lineage_state"] == expected_state
    assert _rows("SELECT * FROM curie.credential_redemption_audit_entries") == []


@pytest.mark.parametrize("revision_status", ["approved", "launching", "running"])
def test_lineage_get_reports_pending_revision_while_its_push_is_in_flight(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    revision_status: str,
) -> None:
    client, _ = publication_stack
    conversation_id = f"thread-refresh-in-flight-{revision_status}"
    deployment, first = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )
    _, revision = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            base_sha=FIRST_REVISION_SHA,
            dedupe_key=f"refresh-in-flight-{revision_status}",
        ),
    )
    approved = _resolve(client, auth_headers, revision["approval_id"])
    assert approved.status_code == 200, approved.text
    if revision_status != "approved":
        _execute(
            "UPDATE curie.publications SET status = :status WHERE id = :id",
            {"status": revision_status, "id": uuid.UUID(revision["id"])},
        )

    def github(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "number": PR_NUMBER,
                "html_url": PR_URL,
                "state": "open",
                "merged": False,
                "base": {"ref": "main", "sha": BASE_SHA},
                "head": {
                    "ref": first["branch"],
                    "sha": SECOND_REVISION_SHA,
                },
            },
        )

    refreshed = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=github,
    )

    assert refreshed.status_code == 200, refreshed.text
    body = refreshed.json()
    assert body["head_sha"] == FIRST_REVISION_SHA
    assert body["version"] == 2
    assert body["latest_revision"] == 2
    assert body["has_pending_revision"] is True
    assert _rows(
        "SELECT head_sha, version FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": uuid.UUID(first["lineage_id"])},
    ) == [{"head_sha": FIRST_REVISION_SHA, "version": 2}]


def _set_publication_policy(
    client: TestClient,
    auth_headers: dict[str, str],
    agent_id: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    response = client.patch(f"/agents/{agent_id}", json=body, headers=auth_headers)
    assert response.status_code == 200, response.text
    return response.json()


def test_publication_policy_defaults_to_human_approval(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    agent = client.get(f"/agents/{deployment['agent_id']}", headers=auth_headers)
    assert agent.status_code == 200, agent.text
    body = agent.json()
    assert body["publication_policy"] == "approve"
    assert body["publication_policy_version"] == 1
    assert body["publication_draft"] is False
    assert body["publication_branch_prefix"] is None

    _, publication = _create_publication(client, _publication_payload(deployment["id"]))
    assert publication["status"] == "pending"
    assert publication["open_as_draft"] is False
    approval = _rows(
        "SELECT status, resolved_by, policy_identity FROM curie.approvals WHERE id = :id",
        {"id": uuid.UUID(publication["approval_id"])},
    )[0]
    assert approval == {
        "status": "pending",
        "resolved_by": None,
        "policy_identity": None,
    }


def test_supervised_publication_still_approves_and_denies(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _, approved_row = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="supervised-approve")
    )
    approved = _resolve(client, auth_headers, approved_row["approval_id"])
    assert approved.status_code == 200, approved.text
    assert approved.json()["status"] == "approved"
    issued = client.post(
        f"/v1/internal/publications/{approved_row['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert issued.status_code == 200, issued.text

    _, denied_row = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            dedupe_key="supervised-deny",
            conversation_id="thread-supervised-deny",
        ),
    )
    denied = _resolve(client, auth_headers, denied_row["approval_id"], decision="rejected")
    assert denied.status_code == 200, denied.text
    refused = client.post(
        f"/v1/internal/publications/{denied_row['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert refused.status_code == 409


def test_auto_policy_resolves_without_a_human_and_records_the_platform(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    agent = _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {
            "publication_policy": "auto",
            "publication_draft": True,
            "publication_branch_prefix": "factory/",
        },
    )
    assert agent["publication_policy"] == "auto"
    assert agent["publication_policy_version"] == 2
    payload = _publication_payload(deployment["id"], dedupe_key="auto-once")
    created, publication = _create_publication(client, payload)
    assert created == 201
    assert publication["status"] == "approved"
    assert publication["open_as_draft"] is True
    assert publication["branch_prefix"] == "factory/"
    assert publication["branch"].startswith("factory/publication-")
    approval = _rows(
        "SELECT status, resolved_by, policy_identity, policy_version, resumed_at "
        "FROM curie.approvals WHERE id = :id",
        {"id": uuid.UUID(publication["approval_id"])},
    )[0]
    assert approval["status"] == "approved"
    assert approval["resolved_by"] == "platform:publication-policy"
    assert approval["policy_identity"] == "publication:auto"
    assert approval["policy_version"] == 2
    assert approval["resumed_at"] is not None
    audit = _rows(
        "SELECT actor, principal_kind, authorizer, authorized, decision "
        "FROM curie.approval_audit_entries WHERE approval_id = :id",
        {"id": uuid.UUID(publication["approval_id"])},
    )
    assert audit == [
        {
            "actor": "platform:publication-policy",
            "principal_kind": "platform",
            "authorizer": "publication-policy",
            "authorized": True,
            "decision": "approved",
        }
    ]
    visible_audit = client.get(
        f"/approvals/{publication['approval_id']}/audit",
        headers=auth_headers,
    )
    assert visible_audit.status_code == 200, visible_audit.text
    assert visible_audit.json()[0]["principal_kind"] == "platform"
    card = _rows(
        "SELECT approval_card_reported_at IS NOT NULL AS reported, "
        "patch_bytes IS NOT NULL AS has_patch, lease_expires_at "
        "FROM curie.publications WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )[0]
    assert card == {"reported": True, "has_patch": True, "lease_expires_at": None}

    replay_status, replay = _create_publication(client, payload)
    assert replay_status == 200
    assert replay["id"] == publication["id"]
    audit_after = _rows(
        "SELECT actor FROM curie.approval_audit_entries WHERE approval_id = :id",
        {"id": uuid.UUID(publication["approval_id"])},
    )
    assert audit_after == [{"actor": "platform:publication-policy"}]

    other = _publication_payload(deployment["id"], dedupe_key="auto-second")
    conflict = client.post(
        "/v1/internal/publications",
        json={
            **other,
            "conversation_id": payload["conversation_id"],
        },
        headers=WORKER_HEADERS,
    )
    assert conflict.status_code == 409, conflict.text

    issued = client.post(
        f"/v1/internal/publications/{publication['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert issued.status_code == 200, issued.text
    redemption = _rows(
        "SELECT outcome, detail FROM curie.credential_redemption_audit_entries "
        "WHERE publication_id = :id ORDER BY created_at, id",
        {"id": uuid.UUID(publication["id"])},
    )
    assert redemption[-1]["outcome"] == "issued"
    assert "publication:auto version 2" in redemption[-1]["detail"]
    assert "platform:publication-policy" in redemption[-1]["detail"]
    assert "ghp_publication_operator" not in json.dumps(redemption)


def test_policy_revocation_and_cancellation_block_credential_redemption(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "auto"},
    )
    _, publication = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="auto-revoke")
    )
    revoked = _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "approve"},
    )
    assert revoked["publication_policy_version"] == 3
    refused = client.post(
        f"/v1/internal/publications/{publication['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.policy_revoked"

    deployment = _create_deployment(
        client, auth_headers, name="publisher-cancel", channel="C0EXAMPLE2"
    )
    _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "auto"},
    )
    payload = _publication_payload(deployment["id"], dedupe_key="auto-cancel")
    _, cancelled = _create_publication(client, payload)
    _execute(
        "INSERT INTO curie.work_items "
        "(id, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_kind, code_host_host, repository_project_id, code_host_installation_id, "
        "agent_id, repository_path, conversation_id, cancelled_at) "
        "VALUES (:id, 'github', 'github.com', '1', '2575', 'github', 'github.com', '1', 1, "
        ":agent_id, :repo, :conversation_id, now())",
        {
            "id": uuid.uuid4(),
            "agent_id": uuid.UUID(deployment["agent_id"]),
            "repo": REPO,
            "conversation_id": _workspace_identity(payload),
        },
    )
    blocked = client.post(
        f"/v1/internal/publications/{cancelled['id']}/credential",
        headers=WORKER_HEADERS,
    )
    assert blocked.status_code == 409, blocked.text
    assert blocked.json()["detail"]["code"] == "publication.work_item_cancelled"


def test_auto_policy_refuses_a_branch_outside_the_recorded_prefix(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    first_payload = _publication_payload(deployment["id"], dedupe_key="prefix-first")
    _, first = _create_publication(client, first_payload)
    approved = _resolve(client, auth_headers, first["approval_id"])
    assert approved.status_code == 200, approved.text
    _execute(
        "UPDATE curie.publications SET status = 'succeeded', terminal_at = now(), "
        "patch_bytes = NULL, outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(first["id"])},
    )
    _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "auto", "publication_branch_prefix": "factory/"},
    )
    second = _publication_payload(
        deployment["id"],
        dedupe_key="prefix-second",
        conversation_id=first_payload["conversation_id"],
    )
    # The stored lineage branch still uses the historical prefix. A later auto
    # revision must not publish onto a branch outside the operator prefix.
    response = client.post(
        "/v1/internal/publications",
        json=second,
        headers=WORKER_HEADERS,
    )
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "publication.branch_prefix"


def test_publication_policy_rejects_a_bad_prefix(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    response = client.patch(
        f"/agents/{deployment['agent_id']}",
        json={"publication_branch_prefix": "../factory/"},
        headers=auth_headers,
    )
    assert response.status_code == 422, response.text
    # git check-ref-format rejects a component ending in .lock. The policy
    # boundary must refuse that prefix before a publication branch is named.
    locked = client.patch(
        f"/agents/{deployment['agent_id']}",
        json={"publication_branch_prefix": "factory.lock/"},
        headers=auth_headers,
    )
    assert locked.status_code == 422, locked.text
    dotted = client.patch(
        f"/agents/{deployment['agent_id']}",
        json={"publication_branch_prefix": "factory./"},
        headers=auth_headers,
    )
    assert dotted.status_code == 422, dotted.text
    git_lock = subprocess.run(
        ["git", "check-ref-format", "--branch", "factory.lock/publication-abc"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert git_lock.returncode != 0


def test_clearing_the_prefix_keeps_the_existing_publication_branch(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "auto", "publication_branch_prefix": "factory/"},
    )
    first_payload = _publication_payload(deployment["id"], dedupe_key="keep-branch-first")
    _, first = _create_publication(client, first_payload)
    assert first["branch"].startswith("factory/publication-")
    assert first["branch_prefix"] == "factory/"
    _execute(
        "UPDATE curie.publications SET status = 'succeeded', terminal_at = now(), "
        "patch_bytes = NULL, outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(first["id"])},
    )
    cleared = _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "approve", "publication_branch_prefix": None},
    )
    assert cleared["publication_policy"] == "approve"
    assert cleared["publication_branch_prefix"] is None
    second = _publication_payload(
        deployment["id"],
        dedupe_key="keep-branch-second",
        conversation_id=first_payload["conversation_id"],
    )
    response = client.post(
        "/v1/internal/publications",
        json=second,
        headers=WORKER_HEADERS,
    )
    assert response.status_code == 201, response.text
    body = response.json()
    assert body["status"] == "pending"
    assert body["branch"] == first["branch"]
    assert body["branch_prefix"] == "factory/"


def test_lineage_get_reports_external_head_without_pending_revision_or_overwrite(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    conversation_id = "thread-refresh-stale-lineage"
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )

    def github(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "number": PR_NUMBER,
                "html_url": PR_URL,
                "state": "open",
                "merged": False,
                "base": {"ref": "main", "sha": BASE_SHA},
                "head": {
                    "ref": publication["branch"],
                    "sha": EXTERNAL_REVISION_SHA,
                },
            },
        )

    stale = _get_lineage_with_http(
        client,
        deployment_id=deployment["id"],
        conversation_id=conversation_id,
        handler=github,
    )

    assert stale.status_code == 409
    detail = stale.json()["detail"]
    assert detail["code"] == "publication.lineage_stale"
    assert detail["expected_head_sha"] == FIRST_REVISION_SHA
    assert detail["actual_head_sha"] == EXTERNAL_REVISION_SHA
    assert "credential" not in json.dumps(detail, sort_keys=True).casefold()
    stored = client.get(f"/publications/{publication['id']}", headers=auth_headers)
    assert stored.status_code == 200, stored.text
    assert stored.json()["lineage_head_sha"] == FIRST_REVISION_SHA
    assert stored.json()["lineage_state"] == "open"
    assert _rows("SELECT * FROM curie.credential_redemption_audit_entries") == []


@pytest.mark.parametrize(
    ("operation", "method"),
    [
        ("/v1/internal/publications/lineage", "GET"),
        ("/v1/internal/publications/{publication_id}/lineage", "PATCH"),
    ],
)
def test_publication_lineage_route_operations_are_in_every_http_metric_domain(
    operation: str,
    method: str,
) -> None:
    active = {
        "service.name": "curie-api",
        "operation": operation,
        "role": "server",
        "source": method,
    }
    record_metric("curie.http.server.active", 1, attributes=active)
    complete = {**active, "outcome": "2xx"}
    record_metric("curie.http.server.request", attributes=complete)
    record_metric("curie.http.server.request.duration", 0.001, attributes=complete)


# These API integration tests use the actual disposable Postgres/Valkey stack;
# only GitHub HTTP is fixture-controlled. Provider identity fields are documented
# at https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request and
# https://docs.github.com/en/rest/apps/apps#get-a-repository-installation-for-the-authenticated-app.


def _reserve_review(
    client: TestClient, lineage: dict[str, Any], origin: str, *, version: int | None = None
) -> Any:
    return client.post(
        "/v1/internal/publications/review-reservations",
        headers=WORKER_HEADERS,
        json={
            "repository_id": 9001,
            "pr_number": PR_NUMBER,
            "expected_lineage_version": version or lineage["version"],
            "origin_key": origin,
        },
    )


def test_review_reservation_refuses_legacy_unproved_lineage(
    clean_db: None, publication_stack: tuple[TestClient, str], auth_headers: dict[str, str]
) -> None:
    client, stream = publication_stack
    _, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id="legacy-null-authority",
    )
    response = _reserve_review(client, {"version": 2}, "review:legacy")
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "publication.review_ineligible"
    assert _rows("SELECT count(*) AS n FROM curie.publication_review_reservations")[0]["n"] == 0
    assert (
        _rows(
            "SELECT repository_project_id FROM curie.thread_publication_lineages WHERE id=:id",
            {"id": publication["lineage_id"]},
        )[0]["repository_project_id"]
        is None
    )
    valkey = connect_or_skip(decode_responses=True)
    try:
        assert valkey.xlen(stream) == 0
    finally:
        valkey.close()


def test_review_reservation_requires_worker_identity(
    clean_db: None, publication_stack: tuple[TestClient, str], auth_headers: dict[str, str]
) -> None:
    client, _ = publication_stack
    response = client.post(
        "/v1/internal/publications/review-reservations",
        headers=auth_headers,
        json={
            "repository_id": 9001,
            "pr_number": PR_NUMBER,
            "expected_lineage_version": 1,
            "origin_key": "review:untrusted",
        },
    )
    assert response.status_code == 401, response.text
    assert _rows("SELECT count(*) AS n FROM curie.publication_review_reservations")[0]["n"] == 0


@pytest.fixture
def review_lineage_app(
    clean_db: None, publication_stack: tuple[TestClient, str], monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[TestClient, dict[str, Any], str]]:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    client, stream = publication_stack
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    monkeypatch.setenv("GITHUB_APP_ID", "51")
    monkeypatch.setenv(
        "GITHUB_APP_PRIVATE_KEY",
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode(),
    )
    get_settings.cache_clear()
    truth: dict[str, Any] = {
        "repository_id": 9001,
        "default_branch": "main",
        "installation_id": 41,
        "node_id": "PR_example_123",
        "branch": "pending",
        "head_sha": FIRST_REVISION_SHA,
        "status": 200,
        "state": "open",
        "merged": False,
        "pr_url": PR_URL,
        "title": "Existing publication title",
        "body": "Existing publication body.\n",
        "requests": [],
        "calls": [],
        "authorization": "Bearer fixture-publication-app-token",
    }
    real_client = httpx.Client

    def handle(request: httpx.Request) -> httpx.Response:
        truth["calls"].append((request.method, request.url.path))
        truth["requests"].append(request)
        if request.url.path.endswith("/installation"):
            return httpx.Response(200, json={"id": truth["installation_id"]})
        if request.url.path.endswith("/access_tokens"):
            return httpx.Response(
                201,
                json={
                    "token": "fixture-publication-app-token",
                    "expires_at": "2999-01-01T00:00:00Z",
                },
            )
        # verify_publication_identity uses Bearer; GitHubCodeHost._token uses Basic for REST.
        authorizations = {
            "Bearer fixture-publication-app-token",
            "Basic "
            + base64.b64encode(b"x-access-token:fixture-publication-app-token").decode("ascii"),
        }
        assert truth["authorization"] in authorizations
        assert request.headers["authorization"] in authorizations
        if truth["status"] != 200:
            return httpx.Response(truth["status"], json={"message": "fixture-unavailable"})
        # https://docs.github.com/en/rest/repos/repos#get-a-repository
        repo = {
            "id": truth["repository_id"],
            "full_name": REPO,
            "default_branch": truth["default_branch"],
        }
        if request.url.path.endswith(f"/repos/{REPO}"):
            return httpx.Response(200, json=repo)
        return httpx.Response(
            200,
            json={
                "number": PR_NUMBER,
                "html_url": truth["pr_url"],
                "node_id": truth["node_id"],
                "state": truth["state"],
                "merged": truth["merged"],
                "title": truth["title"],
                "body": truth["body"],
                "head": {"sha": truth["head_sha"], "ref": truth["branch"], "repo": repo},
                "base": {"repo": repo, "ref": "main"},
            },
        )

    monkeypatch.setattr(
        "curie_api.github_app.httpx.Client",
        lambda *a, **kw: real_client(transport=httpx.MockTransport(handle)),
    )
    injected = httpx.AsyncClient(transport=httpx.MockTransport(handle), follow_redirects=True)
    original = client.app.state.http_client
    client.app.state.http_client = injected
    try:
        yield client, truth, stream
    finally:
        client.app.state.http_client = original
        asyncio.run(injected.aclose())
        _RESOLVERS.clear()
        get_settings.cache_clear()


def test_post_capture_publication_binds_route_then_first_advance_binds_github_identity(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
) -> None:
    client, truth, _ = review_lineage_app
    deployment = _create_deployment(client, auth_headers)
    bare_conversation = "1700000000.000100"
    scoped_conversation = channel_protocol.scoped_conversation_id(
        "slack", "C0EXAMPLE1", bare_conversation
    )
    payload = _publication_payload(
        deployment["id"],
        conversation_id=scoped_conversation,
        dedupe_key="review-authority-capture",
    )
    payload["reply_conversation_id"] = bare_conversation

    _, publication = _create_publication(client, payload)

    captured = _rows(
        "SELECT l.binding_id, l.binding_generation, l.reply_conversation_id, "
        "l.conversation_id, c.id AS current_binding_id, c.generation AS current_generation, "
        "l.code_host_kind, l.code_host_host, l.repository_project_id, "
        "l.code_host_installation_id, l.code_host_pr_id, l.base_ref "
        "FROM curie.thread_publication_lineages l "
        "JOIN curie.agent_channels c ON c.id = l.binding_id "
        "WHERE l.id = :id",
        {"id": publication["lineage_id"]},
    )
    assert captured == [
        {
            "binding_id": captured[0]["current_binding_id"],
            "binding_generation": captured[0]["current_generation"],
            "reply_conversation_id": bare_conversation,
            "conversation_id": scoped_conversation,
            "current_binding_id": captured[0]["current_binding_id"],
            "current_generation": captured[0]["current_generation"],
            "code_host_kind": None,
            "code_host_host": None,
            "repository_project_id": None,
            "code_host_installation_id": None,
            "code_host_pr_id": None,
            "base_ref": None,
        }
    ]
    assert truth["calls"] == []

    truth["branch"] = publication["branch"]
    assert _resolve(client, auth_headers, publication["approval_id"]).status_code == 200
    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        pr_url=truth["pr_url"],
    )
    assert advanced.status_code == 200, advanced.text
    assert _rows(
        "SELECT code_host_kind, code_host_host, repository_project_id, "
        "code_host_installation_id, code_host_pr_id, base_ref, "
        "head_sha, version FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": publication["lineage_id"]},
    ) == [
        {
            "code_host_kind": "github",
            "code_host_host": "github.com",
            "repository_project_id": "9001",
            "code_host_installation_id": 41,
            "code_host_pr_id": "PR_example_123",
            "base_ref": "main",
            "head_sha": FIRST_REVISION_SHA,
            "version": 2,
        }
    ]


def _verified_lineage(
    client: TestClient,
    truth: dict[str, Any],
    auth_headers: dict[str, str],
    *,
    conversation: str = "review-original",
    route: Mapping[str, Any] | None = None,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"], conversation_id=conversation)
    payload.update(route or {})
    _, publication = _create_publication(client, payload)
    truth["branch"] = publication["branch"]
    resolved = _resolve(client, auth_headers, publication["approval_id"])
    assert resolved.status_code == 200, resolved.text
    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        pr_url=truth["pr_url"],
    )
    assert advanced.status_code == 200, advanced.text
    _mark_outcome_history_ready(publication["id"])
    return deployment, publication, advanced.json()


@pytest.mark.parametrize(
    "publication_stack",
    [{"api_url": ENTERPRISE_API_URL, "html_base": ENTERPRISE_HTML_BASE}],
    indirect=True,
)
def test_enterprise_publication_advances_and_refreshes_the_same_lineage(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
) -> None:
    # Enterprise REST retains the documented repository and pull request fields:
    # https://docs.github.com/en/enterprise-server@3.17/rest/pulls/pulls#get-a-pull-request
    client, truth, _ = review_lineage_app
    truth["pr_url"] = ENTERPRISE_PR_URL
    conversation = "enterprise-publication-lineage"
    deployment, first, lineage = _verified_lineage(
        client, truth, auth_headers, conversation=conversation
    )
    assert lineage["pr_url"] == ENTERPRISE_PR_URL
    assert _lineage_identity(first["lineage_id"]) == {
        "status": "open",
        "pr_number": PR_NUMBER,
        "pr_url": ENTERPRISE_PR_URL,
        "head_sha": FIRST_REVISION_SHA,
        "version": 2,
        "code_host_kind": "github",
        "code_host_host": "github.example.com",
        "repository_project_id": "9001",
        "code_host_installation_id": 41,
        "code_host_pr_id": "PR_example_123",
        "base_ref": "main",
    }

    truth["authorization"] = (
        "Basic " + base64.b64encode(b"x-access-token:fixture-publication-app-token").decode()
    )

    refreshed = _get_lineage(client, deployment_id=deployment["id"], conversation_id=conversation)
    assert refreshed.status_code == 200, refreshed.text
    assert refreshed.json()["pr_url"] == ENTERPRISE_PR_URL
    assert refreshed.json()["version"] == 2
    assert truth["requests"]
    assert all(
        request.url.host == "github.example.com" and request.url.path.startswith("/forge/api/v3/")
        for request in truth["requests"]
    )
    assert any(
        request.url.path == f"/forge/api/v3/repos/{REPO}/pulls/{PR_NUMBER}"
        for request in truth["requests"]
    )
    assert all(request.method in {"GET", "POST"} for request in truth["requests"])


@pytest.mark.parametrize(
    "publication_stack",
    [{"api_url": ENTERPRISE_API_URL, "html_base": ENTERPRISE_HTML_BASE}],
    indirect=True,
)
@pytest.mark.parametrize(
    "wrong_url", [PR_URL, f"https://other.example.com/{REPO}/pull/{PR_NUMBER}"]
)
def test_enterprise_publication_refuses_wrong_host_outcomes_before_provider_access(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    wrong_url: str,
) -> None:
    client, truth, _ = review_lineage_app
    _, publication = _approved_revision(
        client,
        auth_headers,
        conversation_id="enterprise-refused-outcome",
        dedupe_key="enterprise-refused-outcome",
    )
    truth["branch"] = publication["branch"]
    truth["pr_url"] = ENTERPRISE_PR_URL
    before = _lineage_identity(publication["lineage_id"])

    refused = _advance_lineage(
        client,
        publication["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        pr_url=wrong_url,
    )

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.lineage_stale"
    assert _lineage_identity(publication["lineage_id"]) == before
    assert truth["calls"] == []


@pytest.mark.parametrize(
    "publication_stack",
    [{"api_url": ENTERPRISE_API_URL, "html_base": ENTERPRISE_HTML_BASE}],
    indirect=True,
)
@pytest.mark.parametrize("stage", ["advance", "refresh"])
def test_enterprise_publication_refuses_public_github_provider_truth(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    stage: str,
) -> None:
    client, truth, _ = review_lineage_app
    if stage == "refresh":
        truth["pr_url"] = ENTERPRISE_PR_URL
        deployment, publication, _ = _verified_lineage(
            client, truth, auth_headers, conversation="enterprise-refused-refresh"
        )
        truth["pr_url"] = PR_URL
        truth["authorization"] = (
            "Basic " + base64.b64encode(b"x-access-token:fixture-publication-app-token").decode()
        )
        before = _lineage_identity(publication["lineage_id"])
        refused = _get_lineage(
            client,
            deployment_id=deployment["id"],
            conversation_id="enterprise-refused-refresh",
        )
        assert refused.status_code == 502, refused.text
        assert refused.json()["detail"]["code"] == "publication.github_invalid_response"
    else:
        _, publication = _approved_revision(
            client,
            auth_headers,
            conversation_id="enterprise-refused-provider",
            dedupe_key="enterprise-refused-provider",
        )
        truth["branch"] = publication["branch"]
        before = _lineage_identity(publication["lineage_id"])
        refused = _advance_lineage(
            client,
            publication["id"],
            expected_version=1,
            expected_head_sha=None,
            head_sha=FIRST_REVISION_SHA,
            pr_url=ENTERPRISE_PR_URL,
        )
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["code"] == "publication.lineage_stale"

    assert _lineage_identity(publication["lineage_id"]) == before


def test_review_reservation_captures_verified_identity_and_exact_replay(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, stream = review_lineage_app
    deployment, publication, lineage = _verified_lineage(client, truth, auth_headers)
    before_approvals = _rows("SELECT count(*) AS n FROM curie.approvals")[0]["n"]
    first = _reserve_review(client, lineage, "review:123:71")
    assert first.status_code == 201, first.text
    result = first.json()
    assert first.headers["cache-control"] == "no-store"
    assert (result["repository_id"], result["installation_id"], result["pr_node_id"]) == (
        9001,
        41,
        "PR_example_123",
    )
    assert result["agent_id"] == deployment["agent_id"]
    assert result["reply_conversation_id"] == "review-original"
    assert result["conversation_id"] == channel_protocol.scoped_conversation_id(
        "slack", "C0EXAMPLE1", "review-original"
    )
    assert result["revision_number"] == 2 and result["expected_head_sha"] == FIRST_REVISION_SHA
    replay = _reserve_review(client, lineage, "review:123:71")
    assert replay.status_code == 200 and replay.json() == result
    conflict = _reserve_review(client, lineage, "review:123:72")
    assert (
        conflict.status_code == 409
        and conflict.json()["detail"]["code"] == "publication.revision_conflict"
    )
    assert _rows("SELECT count(*) AS n FROM curie.publication_review_reservations")[0]["n"] == 1
    assert _rows("SELECT count(*) AS n FROM curie.approvals")[0]["n"] == before_approvals
    valkey = connect_or_skip(decode_responses=True)
    try:
        assert valkey.xlen(stream) == 0
    finally:
        valkey.close()


def test_review_reservation_stale_version_and_binding_reassert_are_refused(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    stale = _reserve_review(client, lineage, "review:stale", version=1)
    assert (
        stale.status_code == 409 and stale.json()["detail"]["code"] == "publication.lineage_stale"
    )
    rebind = client.patch(
        f"/agents/{deployment['agent_id']}/channels",
        params={"kind": "slack", "address": "C0EXAMPLE1", "expected_generation": 0},
        json={"kind": "slack", "address": "C0EXAMPLE1"},
        headers=auth_headers,
    )
    assert rebind.status_code == 200, rebind.text
    denied = _reserve_review(client, lineage, "review:rebound")
    assert (
        denied.status_code == 409
        and denied.json()["detail"]["code"] == "publication.review_ineligible"
    )
    assert _rows("SELECT count(*) AS n FROM curie.publication_review_reservations")[0]["n"] == 0


def test_channel_token_rotation_does_not_revoke_approved_lineage_advance(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    """Ingress-token rotation revokes review admission, not an approved PR push."""

    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    rotated = client.post(
        "/channels/token",
        json={"kind": "slack", "address": "C0EXAMPLE1", "ttl_s": 3600},
        headers=auth_headers,
    )
    assert rotated.status_code == 200, rotated.text

    denied_review = _reserve_review(client, lineage, "review:after-token-rotation")
    assert denied_review.status_code == 409, denied_review.text
    assert denied_review.json()["detail"]["code"] == "publication.review_ineligible"

    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id="review-original",
            base_sha=FIRST_REVISION_SHA,
            dedupe_key="approved-after-token-rotation",
        ),
    )
    assert _resolve(client, auth_headers, publication["approval_id"]).status_code == 200
    truth["head_sha"] = SECOND_REVISION_SHA

    advanced = _advance_lineage(
        client,
        publication["id"],
        expected_version=lineage["version"],
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=SECOND_REVISION_SHA,
    )

    assert advanced.status_code == 200, advanced.text
    assert advanced.json()["head_sha"] == SECOND_REVISION_SHA
    assert advanced.json()["latest_revision"] == 2


def test_review_reservation_concurrency_has_one_winner(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    _, _, lineage = _verified_lineage(client, truth, auth_headers)
    with ThreadPoolExecutor(max_workers=4) as pool:
        responses = list(
            pool.map(lambda n: _reserve_review(client, lineage, f"review:concurrent:{n}"), range(4))
        )
    assert sorted(response.status_code for response in responses) == [201, 409, 409, 409]
    assert (
        _rows(
            "SELECT count(*) AS n FROM curie.publication_review_reservations "
            "WHERE status='reserved'"
        )[0]["n"]
        == 1
    )


def test_review_reservation_only_explicit_origin_can_create_fresh_approval(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    reservation = _reserve_review(client, lineage, "review:accepted-origin")
    assert reservation.status_code == 201, reservation.text
    payload = _publication_payload(
        deployment["id"], conversation_id="review-original", base_sha=FIRST_REVISION_SHA
    )
    for origin in (None, "review:other-origin"):
        attempted = dict(payload)
        if origin is not None:
            attempted["review_origin_key"] = origin
        refused = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=attempted)
        assert refused.status_code == 409, refused.text
    payload["review_origin_key"] = "review:accepted-origin"
    created = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert created.status_code == 201, created.text
    assert created.json()["id"] == reservation.json()["revision_id"]
    assert created.json()["status"] == "pending" and created.json()["revision_number"] == 2
    assert created.json()["pr_number"] == PR_NUMBER
    assert (
        _rows("SELECT status FROM curie.publication_review_reservations")[0]["status"] == "consumed"
    )
    # Replaying an ordinary snapshot cannot strip the review origin from an
    # already-created approval, even if all patch and dedupe bytes match.
    payload.pop("review_origin_key")
    changed = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert changed.status_code == 409, changed.text


def test_review_reservation_cancel_is_fenced_and_frees_only_its_own_slot(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    _, _, lineage = _verified_lineage(client, truth, auth_headers)
    reservation = _reserve_review(client, lineage, "review:cancel-me").json()
    path = f"/v1/internal/publications/review-reservations/{reservation['revision_id']}/cancel"
    for origin, version in (("review:other", 1), ("review:cancel-me", 2)):
        refused = client.post(
            path, headers=WORKER_HEADERS, json={"origin_key": origin, "expected_version": version}
        )
        assert refused.status_code == 409, refused.text
    cancelled = client.post(
        path, headers=WORKER_HEADERS, json={"origin_key": "review:cancel-me", "expected_version": 1}
    )
    assert cancelled.status_code == 200 and cancelled.json()["status"] == "cancelled"
    repeated = client.post(
        path, headers=WORKER_HEADERS, json={"origin_key": "review:cancel-me", "expected_version": 1}
    )
    assert repeated.status_code == 409
    next_origin = _reserve_review(client, lineage, "review:after-cancel")
    assert next_origin.status_code == 201 and next_origin.json()["revision_number"] == 2


@pytest.mark.parametrize(
    "mutation", ["repository_id", "installation_id", "node_id", "head_sha", "status"]
)
def test_review_identity_cannot_change_on_existing_pr_advance(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    mutation: str,
) -> None:
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"], conversation_id="review-original", base_sha=FIRST_REVISION_SHA
        ),
    )
    assert _resolve(client, auth_headers, publication["approval_id"]).status_code == 200
    truth["head_sha"] = SECOND_REVISION_SHA
    truth[mutation] = {
        "repository_id": 9002,
        "installation_id": 42,
        "node_id": "PR_other_123",
        "head_sha": EXTERNAL_REVISION_SHA,
        "status": 503,
    }[mutation]
    refused = _advance_lineage(
        client,
        publication["id"],
        expected_version=lineage["version"],
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=SECOND_REVISION_SHA,
    )
    assert refused.status_code == (503 if mutation == "status" else 409), refused.text
    stored = _rows(
        "SELECT code_host_kind, code_host_host, repository_project_id, "
        "code_host_installation_id, code_host_pr_id, "
        "head_sha, version FROM curie.thread_publication_lineages WHERE id=:id",
        {"id": lineage["id"]},
    )[0]
    assert stored == {
        "code_host_kind": "github",
        "code_host_host": "github.com",
        "repository_project_id": "9001",
        "code_host_installation_id": 41,
        "code_host_pr_id": "PR_example_123",
        "head_sha": FIRST_REVISION_SHA,
        "version": lineage["version"],
    }


def test_review_identity_constraints_reject_partial_authority(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    _, _, lineage = _verified_lineage(client, truth, auth_headers)
    for assignment in (
        "code_host_kind=NULL",
        "code_host_host=NULL",
        "repository_project_id=NULL",
        "code_host_installation_id=NULL",
        "code_host_pr_id=NULL",
        "base_ref=NULL",
    ):
        with pytest.raises(IntegrityError):
            _execute(
                "UPDATE curie.thread_publication_lineages SET " + assignment + " WHERE id=:id",
                {"id": lineage["id"]},
            )
    assert (
        _rows(
            "SELECT repository_project_id FROM curie.thread_publication_lineages WHERE id=:id",
            {"id": lineage["id"]},
        )[0]["repository_project_id"]
        == "9001"
    )


@pytest.mark.parametrize(
    "changed_route", [{"reply_channel": "C0EXAMPLE2"}, {"reply_conversation_id": "another-thread"}]
)
def test_scoped_review_consumption_cannot_redirect_the_fresh_approval(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    changed_route: dict[str, str],
) -> None:
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    reservation = _reserve_review(client, lineage, "review:scoped-route")
    assert reservation.status_code == 201, reservation.text
    payload = _publication_payload(
        deployment["id"], conversation_id=lineage["conversation_id"], base_sha=FIRST_REVISION_SHA
    )
    payload.update(reply_conversation_id="review-original", review_origin_key="review:scoped-route")
    payload.update(changed_route)
    refused = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.review_ineligible"
    assert _rows("SELECT count(*) AS n FROM curie.publications WHERE status='pending'")[0]["n"] == 0
    assert (
        _rows("SELECT status FROM curie.publication_review_reservations")[0]["status"] == "reserved"
    )
    payload.update(reply_channel="C0EXAMPLE1", reply_conversation_id="review-original")
    accepted = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["id"] == reservation.json()["revision_id"]
    assert accepted.json()["reply_channel"] == "C0EXAMPLE1"


def _relay_route() -> dict[str, Any]:
    return {
        "reply_placeholder": str(uuid.uuid4()),
        "reply_endpoint": None,
        "reply_adapter": CLUSTER_MESSAGE_ADAPTER,
    }


def test_cluster_message_review_revision_consumes_its_reservation(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    """#2789: the review turn's relay reply may publish its revised pull request."""
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers, route=_relay_route())
    reservation = _reserve_review(client, lineage, "review:relay-origin")
    assert reservation.status_code == 201, reservation.text
    payload = _publication_payload(
        deployment["id"], conversation_id="review-original", base_sha=FIRST_REVISION_SHA
    )
    payload.update(review_origin_key="review:relay-origin", **_relay_route())
    accepted = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert accepted.status_code == 201, accepted.text
    assert accepted.json()["id"] == reservation.json()["revision_id"]
    assert (
        _rows("SELECT status FROM curie.publication_review_reservations")[0]["status"] == "consumed"
    )


def test_cluster_message_review_revision_cannot_take_a_configured_route(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    """#2789 negative: the relay binding still refuses an operator-configured route.

    A Slack route names an identity and never a transport (ADR-0168 decision
    3), so the configured route here is the default identity with an origin
    endpoint, which the relay's route-less binding does not have.
    """
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers, route=_relay_route())
    assert _reserve_review(client, lineage, "review:relay-routed").status_code == 201
    payload = _publication_payload(
        deployment["id"], conversation_id="review-original", base_sha=FIRST_REVISION_SHA
    )
    payload.update(
        review_origin_key="review:relay-routed",
        reply_endpoint="https://adapter.example.com/reply",
        reply_adapter="default",
    )
    refused = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.review_ineligible"


def test_cancelled_review_origin_remains_a_non_executing_tombstone(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    reserved = _reserve_review(client, lineage, "review:never-rearm").json()
    response = client.post(
        f"/v1/internal/publications/review-reservations/{reserved['revision_id']}/cancel",
        headers=WORKER_HEADERS,
        json={"origin_key": "review:never-rearm", "expected_version": 1},
    )
    assert response.status_code == 200
    replay = _reserve_review(client, lineage, "review:never-rearm")
    assert replay.status_code == 200 and replay.json()["status"] == "cancelled"
    payload = _publication_payload(
        deployment["id"], conversation_id="review-original", base_sha=FIRST_REVISION_SHA
    )
    payload["review_origin_key"] = "review:never-rearm"
    rejected = client.post("/v1/internal/publications", headers=WORKER_HEADERS, json=payload)
    assert rejected.status_code == 409
    assert _rows("SELECT count(*) AS n FROM curie.publications WHERE status='pending'")[0]["n"] == 0


def test_verified_github_pr_has_only_one_conversation_owner(
    review_lineage_app: tuple[TestClient, dict[str, Any], str], auth_headers: dict[str, str]
) -> None:
    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    _, other = _create_publication(
        client, _publication_payload(deployment["id"], conversation_id="other-conversation")
    )
    assert _resolve(client, auth_headers, other["approval_id"]).status_code == 200
    truth["branch"] = other["branch"]
    conflict = _advance_lineage(
        client, other["id"], expected_version=1, expected_head_sha=None, head_sha=FIRST_REVISION_SHA
    )
    assert (
        conflict.status_code == 409
        and conflict.json()["detail"]["code"] == "publication.revision_conflict"
    )
    owners = _rows(
        "SELECT id FROM curie.thread_publication_lineages "
        "WHERE repository_project_id='9001' AND pr_number=:number",
        {"number": PR_NUMBER},
    )
    assert owners == [{"id": uuid.UUID(lineage["id"])}]
    assert _rows(
        "SELECT repository_project_id,head_sha FROM curie.thread_publication_lineages WHERE id=:id",
        {"id": other["lineage_id"]},
    ) == [{"repository_project_id": None, "head_sha": None}]


def test_adding_app_after_pat_publication_does_not_backfill_legacy_identity(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, truth, _ = review_lineage_app
    conversation_id = "legacy-pat-thread"
    app_id = get_settings().github_app_id
    monkeypatch.setenv("GITHUB_APP_ID", "")
    get_settings.cache_clear()
    deployment, publication = _open_lineage(
        client,
        auth_headers,
        conversation_id=conversation_id,
    )
    monkeypatch.setenv("GITHUB_APP_ID", app_id)
    get_settings.cache_clear()
    _, later = _create_publication(
        client,
        _publication_payload(
            deployment["id"], conversation_id=conversation_id, base_sha=FIRST_REVISION_SHA
        ),
    )
    assert _resolve(client, auth_headers, later["approval_id"]).status_code == 200
    advanced = _advance_lineage(
        client,
        later["id"],
        expected_version=2,
        expected_head_sha=FIRST_REVISION_SHA,
        head_sha=SECOND_REVISION_SHA,
    )
    assert advanced.status_code == 200, advanced.text
    assert truth["calls"] == []
    assert _rows(
        "SELECT repository_project_id,head_sha FROM curie.thread_publication_lineages WHERE id=:id",
        {"id": publication["lineage_id"]},
    ) == [{"repository_project_id": None, "head_sha": SECOND_REVISION_SHA}]
    assert _reserve_review(client, advanced.json(), "review:legacy-replay").status_code == 409


@pytest.mark.parametrize("mutation", ["binding", "head", "deployment"])
def test_review_reservation_refreshes_authority_already_loaded_by_its_caller(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    mutation: str,
) -> None:
    """A row lock must refresh objects retained during earlier authority reads."""
    from curie_api.models import AgentChannel, Deployment, ThreadPublicationLineage
    from curie_api.schemas.publications import ReviewRevisionReserve
    from sqlalchemy.ext.asyncio import AsyncSession

    client, truth, _ = review_lineage_app
    deployment, _, lineage = _verified_lineage(client, truth, auth_headers)
    later = None
    if mutation == "head":
        _, later = _create_publication(
            client,
            _publication_payload(
                deployment["id"], conversation_id="review-original", base_sha=FIRST_REVISION_SHA
            ),
        )
        assert _resolve(client, auth_headers, later["approval_id"]).status_code == 200

    async def exercise() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with AsyncSession(engine) as session:
                loaded = await session.get(ThreadPublicationLineage, uuid.UUID(lineage["id"]))
                assert loaded is not None
                binding = await session.get(AgentChannel, loaded.binding_id)
                assert binding is not None
                held_deployment = await session.get(Deployment, loaded.deployment_id)
                assert held_deployment is not None
                # Keep both strong references while another real API transaction
                # changes authority. FOR UPDATE alone does not refresh this map.
                if mutation == "binding":
                    response = await asyncio.to_thread(
                        client.patch,
                        f"/agents/{deployment['agent_id']}/channels",
                        params={
                            "kind": "slack",
                            "address": "C0EXAMPLE1",
                            "expected_generation": binding.generation,
                        },
                        json={"kind": "slack", "address": "C0EXAMPLE1"},
                        headers=auth_headers,
                    )
                elif mutation == "deployment":
                    response = await asyncio.to_thread(
                        client.delete, f"/deployments/{deployment['id']}", headers=auth_headers
                    )
                else:
                    assert later is not None
                    truth["head_sha"] = EXTERNAL_REVISION_SHA
                    response = await asyncio.to_thread(
                        _advance_lineage,
                        client,
                        later["id"],
                        expected_version=lineage["version"],
                        expected_head_sha=FIRST_REVISION_SHA,
                        head_sha=EXTERNAL_REVISION_SHA,
                    )
                    await asyncio.to_thread(_mark_outcome_history_ready, later["id"])
                assert response.status_code == (204 if mutation == "deployment" else 200), (
                    response.text
                )
                with pytest.raises(crud_errors.PublicationLineageConflict) as conflict:
                    await crud_lineages.reserve_review_revision(
                        session,
                        ReviewRevisionReserve(
                            repository_id=9001,
                            pr_number=PR_NUMBER,
                            expected_lineage_version=lineage["version"],
                            origin_key=f"review:cached-{mutation}",
                        ),
                    )
                assert conflict.value.code == (
                    "publication.review_ineligible"
                    if mutation != "head"
                    else "publication.lineage_stale"
                )
        finally:
            await engine.dispose()

    asyncio.run(exercise())
    assert _rows("SELECT count(*) AS n FROM curie.publication_review_reservations")[0]["n"] == 0


# --- Canonical worker lineage PATCH integration -------------------------------


def _lineage_identity(lineage_id: str) -> dict[str, Any]:
    return _rows(
        "SELECT status, pr_number, pr_url, head_sha, version, "
        "code_host_kind, code_host_host, repository_project_id, code_host_installation_id, "
        "code_host_pr_id, base_ref "
        "FROM curie.thread_publication_lineages WHERE id = :id",
        {"id": uuid.UUID(lineage_id)},
    )[0]


def _reportable(publication_id: str) -> None:
    _execute(
        "UPDATE curie.publications SET approval_card_reported_at = now() WHERE id = :id",
        {"id": uuid.UUID(publication_id)},
    )


def _approved_revision(
    client: TestClient,
    auth_headers: dict[str, str],
    *,
    conversation_id: str,
    dedupe_key: str,
) -> tuple[dict[str, Any], dict[str, Any]]:
    deployment = _create_deployment(client, auth_headers)
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation_id,
            dedupe_key=dedupe_key,
        ),
    )
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    return deployment, publication


class _TerminalObservationCluster:
    def __init__(self) -> None:
        self.validations = 0
        self.terminal_cleanups = 0

    def observe(self, _job_name: str) -> Any:
        from curie_worker.publication_k8s import PublicationTransport
        from curie_worker.publication_loop import PublicationJobObservation

        # The Job reports only its pushed commit and the transport it was
        # built with; the pull request comes from the API afterwards.
        return PublicationJobObservation(
            phase="succeeded",
            commit_sha=FIRST_REVISION_SHA,
            logs="",
            transport=PublicationTransport(
                origin="https://github.com",
                header_form="authorization_basic",
                ca_bundle_ref=None,
            ),
        )

    def validate_existing(self, _resources: Any) -> None:
        self.validations += 1

    def apply(self, _resources: Any) -> None:
        raise AssertionError("the terminal Job observation must not apply a new Job")

    def cleanup_credentials(self, _names: Any) -> None:
        return None

    def cleanup_terminal(self, _names: Any) -> None:
        self.terminal_cleanups += 1


class _PushedPullCodeHost:
    """The API's answers after the push: the marked commit and its open PR."""

    def __init__(self, branch: str) -> None:
        self.branch = branch
        self.calls: list[str] = []

    def read_branch_head(self, _publication_id: uuid.UUID) -> Any:
        from curie_worker.publication_loop import PublicationBranchHead

        return PublicationBranchHead(head_sha=FIRST_REVISION_SHA, base_branch="main")

    def verify_revision_commit(
        self,
        _publication_id: uuid.UUID,
        commit_sha: str,
        *,
        revision_id: uuid.UUID,
        expected_parent: str,
        expected_second_parent: str | None,
    ) -> Any:
        from curie_worker.publication_loop import PublicationRevisionCommit

        assert expected_second_parent is None
        del revision_id
        self.calls.append("verify_revision_commit")
        return PublicationRevisionCommit(commit_sha=commit_sha, parent_sha=expected_parent)

    def recover_pull_request(
        self, _publication_id: uuid.UUID, *, expected_head_sha: str, adopt_only: bool
    ) -> Any:
        from curie_worker.publication_loop import PublicationPullState

        assert adopt_only is False
        self.calls.append("recover_pull_request")
        return PublicationPullState(
            number=PR_NUMBER,
            url=PR_URL,
            state="open",
            head_sha=expected_head_sha,
            head_ref=self.branch,
        )


class _UnexpectedPublicationCredentials:
    def redeem(self, _publication_id: uuid.UUID) -> Any:
        raise AssertionError("a terminal Job observation must not redeem credentials")


class _PublicationTranscript:
    def __init__(self) -> None:
        self.records: list[tuple[uuid.UUID, str]] = []

    def record_result(
        self,
        _agent_id: uuid.UUID,
        _workspace_conversation_id: str,
        publication_id: uuid.UUID,
        text: str,
    ) -> None:
        self.records.append((publication_id, text))


class _PublicationReplies:
    def __init__(self) -> None:
        self.messages: list[str] = []

    async def emit(self, event: Any, **_kwargs: Any) -> None:
        assert event.event == "reply.update"
        assert event.message is None
        assert event.settled is None
        assert event.text is not None
        self.messages.append(event.text)


async def _reconcile_through_lineage_patch(
    client: TestClient,
    *,
    lease_owner: str,
) -> tuple[Any, _TerminalObservationCluster, _PublicationTranscript, _PublicationReplies]:
    from curie_worker.publication_clients import PublicationLineageClient
    from curie_worker.publication_k8s import PublicationJobSettings
    from curie_worker.publication_loop import PublicationReconciler
    from curie_worker.publication_store import PostgresPublicationStore

    settings = PublicationJobSettings(
        namespace="curie",
        runner_image="ghcr.io/curie-eng/curie-runner:test",
        image_pull_policy="IfNotPresent",
        image_pull_secrets=(),
        priority_class_name="curie-publication",
        service_account_name="curie-publication",
        owner_name="curie-publication",
        git_user_name="Curie Publisher",
        git_user_email="publisher@example.test",
        cpu_request="100m",
        cpu_limit="1",
        memory_request="256Mi",
        memory_limit="1Gi",
        ephemeral_request="1Gi",
        ephemeral_limit="4Gi",
    )
    engine = create_async_engine(get_settings().database_url)
    store = PostgresPublicationStore(engine, schema="curie", lease_owner=lease_owner)
    cluster = _TerminalObservationCluster()
    transcript = _PublicationTranscript()
    replies = _PublicationReplies()
    try:
        work = await store.claim_next()
        assert work is not None
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=client.app),
            base_url="http://api.example.test",
        ) as http:
            reconciler = PublicationReconciler(
                store=store,
                credentials=_UnexpectedPublicationCredentials(),
                cluster=cluster,
                code_host=_PushedPullCodeHost(work.branch),
                lineage=PublicationLineageClient(
                    api_base_url="http://api.example.test",
                    worker_token=WORKER_TOKEN,
                    client=http,
                ),
                replies=replies,
                transcript=transcript,
                job_settings=settings,
            )
            await reconciler.reconcile(work)
        return work, cluster, transcript, replies
    finally:
        await engine.dispose()


def test_worker_lineage_patch_captures_immutable_identity_in_real_postgres(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
) -> None:
    """The reconciler, API PATCH and PostgreSQL settlement execute as one path."""

    client, truth, _ = review_lineage_app
    _, publication = _approved_revision(
        client,
        auth_headers,
        conversation_id="thread-worker-lineage-patch",
        dedupe_key="worker-lineage-patch",
    )
    truth["branch"] = publication["branch"]
    _reportable(publication["id"])

    async def reconcile() -> Any:
        return await _reconcile_through_lineage_patch(
            client,
            lease_owner="lineage-patch-worker",
        )

    with _publication_commit_http(
        client, publication["id"], FIRST_REVISION_SHA, marker_revision=publication["id"]
    ):
        work, cluster, transcript, replies = client.portal.call(reconcile)

    assert truth["calls"]
    assert cluster.validations == 1
    assert cluster.terminal_cleanups == 1
    assert transcript.records == [
        (work.publication_id, f"Published the approved changes: {PR_URL}")
    ]
    assert replies.messages == [f"Published the approved changes: {PR_URL}"]
    assert _lineage_identity(publication["lineage_id"]) == {
        "status": "open",
        "pr_number": PR_NUMBER,
        "pr_url": PR_URL,
        "head_sha": FIRST_REVISION_SHA,
        "version": work.lineage_version + 1,
        "code_host_kind": "github",
        "code_host_host": "github.com",
        "repository_project_id": "9001",
        "code_host_installation_id": 41,
        "code_host_pr_id": "PR_example_123",
        "base_ref": "main",
    }
    assert _rows(
        "SELECT status, lease_owner, patch_bytes IS NULL AS cleared FROM curie.publications "
        "WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    ) == [{"status": "succeeded", "lease_owner": None, "cleared": True}]


@pytest.mark.parametrize("include_timestamp", [True, False])
def test_metadata_only_lineage_advance_settles_status_and_update_time_atomically(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
    include_timestamp: bool,
) -> None:
    client, truth, _ = review_lineage_app
    conversation = f"metadata-lineage-{include_timestamp}"
    deployment, _, lineage = _verified_lineage(
        client, truth, auth_headers, conversation=conversation
    )
    _, publication = _create_publication(
        client,
        _publication_payload(
            deployment["id"],
            conversation_id=conversation,
            dedupe_key=f"metadata-lineage-revision-{include_timestamp}",
            base_sha=FIRST_REVISION_SHA,
        ),
    )
    approved = _resolve(client, auth_headers, publication["approval_id"])
    assert approved.status_code == 200, approved.text
    _execute(
        "UPDATE curie.publications SET patch_bytes = decode('', 'hex'), "
        "changed_paths = '[]'::jsonb WHERE id = :id",
        {"id": uuid.UUID(publication["id"])},
    )
    owner = "metadata-lineage-worker"
    version = _claim_publication_lease(publication["id"], owner)
    snapshot = (
        "SELECT p.status, p.metadata_updated_at, p.version AS publication_version, "
        "p.lease_owner, l.head_sha, l.version AS lineage_version "
        "FROM curie.publications p JOIN curie.thread_publication_lineages l "
        "ON l.id = p.lineage_id WHERE p.id = :id"
    )
    identity = {"id": uuid.UUID(publication["id"])}
    before = _rows(snapshot, identity)
    assert before[0]["status"] == "approved"
    assert before[0]["metadata_updated_at"] is None
    assert before[0]["head_sha"] == FIRST_REVISION_SHA
    marker_time = datetime.fromisoformat("2026-09-25T12:34:56+00:00")

    response = client.patch(
        f"/v1/internal/publications/{publication['id']}/lineage",
        headers=WORKER_HEADERS,
        json={
            "expected_version": lineage["version"],
            "expected_head_sha": FIRST_REVISION_SHA,
            "expected_publication_version": version,
            "lease_owner": owner,
            "state": "open",
            "pr_number": PR_NUMBER,
            "pr_url": PR_URL,
            "head_sha": FIRST_REVISION_SHA,
            **({"metadata_updated_at": marker_time.isoformat()} if include_timestamp else {}),
        },
    )

    if include_timestamp:
        assert response.status_code == 200, response.text
        assert _rows(snapshot, identity) == [
            {
                "status": "succeeded",
                "metadata_updated_at": marker_time,
                "publication_version": version + 1,
                "lease_owner": None,
                "head_sha": FIRST_REVISION_SHA,
                "lineage_version": lineage["version"] + 1,
            }
        ]
    else:
        assert response.status_code == 422, response.text
        assert _rows(snapshot, identity) == before


def test_stale_worker_lease_refuses_before_terminal_provider_and_leaves_rows_unchanged(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
) -> None:
    """A stale worker must not convert provider terminal truth into a lineage write."""

    from curie_worker.publication_clients import PublicationLineageClient
    from curie_worker.publication_loop import PublicationLineageRefused
    from curie_worker.publication_store import PostgresPublicationStore

    client, truth, _ = review_lineage_app
    _, publication = _approved_revision(
        client,
        auth_headers,
        conversation_id="thread-stale-before-provider",
        dedupe_key="stale-before-provider",
    )
    truth["branch"] = publication["branch"]
    truth["state"] = "closed"
    truth["merged"] = True
    _reportable(publication["id"])

    async def claim() -> Any:
        engine = create_async_engine(get_settings().database_url)
        store = PostgresPublicationStore(engine, schema="curie", lease_owner="stale-lineage-worker")
        try:
            work = await store.claim_next()
            assert work is not None
            return work
        finally:
            await engine.dispose()

    work = client.portal.call(claim)
    _claim_publication_lease(publication["id"], "replacement-lineage-worker")
    snapshot = (
        "SELECT p.status, p.version, p.lease_owner, l.status AS lineage_status, "
        "l.pr_number, l.head_sha, l.version AS lineage_version "
        "FROM curie.publications p JOIN curie.thread_publication_lineages l ON l.id = p.lineage_id "
        "WHERE p.id = :id"
    )
    before = _rows(snapshot, {"id": uuid.UUID(publication["id"])})

    async def stale_advance() -> None:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=client.app),
            base_url="http://api.example.test",
        ) as http:
            with pytest.raises(PublicationLineageRefused):
                await PublicationLineageClient(
                    api_base_url="http://api.example.test",
                    worker_token=WORKER_TOKEN,
                    client=http,
                ).advance(
                    work.publication_id,
                    expected_version=work.lineage_version,
                    expected_head_sha=work.expected_remote_head,
                    expected_publication_version=work.version,
                    lease_owner=work.lease_owner,
                    pr_number=PR_NUMBER,
                    pr_url=PR_URL,
                    head_sha=FIRST_REVISION_SHA,
                    metadata_updated_at=None,
                )

    client.portal.call(stale_advance)

    assert truth["calls"] == []
    assert _rows(snapshot, {"id": uuid.UUID(publication["id"])}) == before
    assert _lineage_identity(publication["lineage_id"]) == {
        "status": "open",
        "pr_number": None,
        "pr_url": None,
        "head_sha": None,
        "version": 1,
        "code_host_kind": None,
        "code_host_host": None,
        "repository_project_id": None,
        "code_host_installation_id": None,
        "code_host_pr_id": None,
        "base_ref": None,
    }


def test_terminal_patch_response_maps_to_the_worker_terminal_cas(
    review_lineage_app: tuple[TestClient, dict[str, Any], str],
    auth_headers: dict[str, str],
) -> None:
    """The reconciler maps API terminal truth onto the store's terminal CAS."""

    client, truth, _ = review_lineage_app
    _, publication = _approved_revision(
        client,
        auth_headers,
        conversation_id="thread-terminal-lineage-patch",
        dedupe_key="terminal-lineage-patch",
    )
    truth["branch"] = publication["branch"]
    truth["state"] = "closed"
    truth["merged"] = True
    _reportable(publication["id"])

    async def reconcile() -> Any:
        return await _reconcile_through_lineage_patch(
            client,
            lease_owner="terminal-lineage-worker",
        )

    with _publication_commit_http(
        client, publication["id"], FIRST_REVISION_SHA, marker_revision=publication["id"]
    ):
        work, cluster, transcript, replies = client.portal.call(reconcile)

    assert truth["calls"]
    assert cluster.validations == 1
    assert cluster.terminal_cleanups == 0
    assert transcript.records == []
    assert replies.messages == []
    assert _lineage_identity(publication["lineage_id"]) == {
        "status": "merged",
        "pr_number": PR_NUMBER,
        "pr_url": PR_URL,
        "head_sha": FIRST_REVISION_SHA,
        "version": work.lineage_version + 1,
        "code_host_kind": None,
        "code_host_host": None,
        "repository_project_id": None,
        "code_host_installation_id": None,
        "code_host_pr_id": None,
        "base_ref": None,
    }


@pytest.mark.parametrize("state", ["merged", "closed"])
def test_headless_terminal_store_records_verified_first_parent_and_replay_compares_it(
    clean_db: None,
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    state: str,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore, PublicationStoreError
    from sqlalchemy.ext.asyncio import AsyncSession

    from apps.api.tests.test_workitem_outcomes import _first_parent_proof

    client, _ = publication_stack
    _, publication = _approved_revision(
        client,
        auth_headers,
        conversation_id=f"terminal-moved-{state}",
        dedupe_key=f"terminal-moved-{state}",
    )
    _reportable(publication["id"])
    parent = "3" * 40

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            store = PostgresPublicationStore(
                engine, schema="curie", lease_owner="terminal-parent-worker"
            )
            work = await store.claim_next()
            assert work is not None and str(work.publication_id) == publication["id"]
            async with AsyncSession(engine) as session:
                proof = await _first_parent_proof(
                    session, publication["id"], FIRST_REVISION_SHA, parent_sha=parent
                )
            facts = {
                "publication_id": work.publication_id,
                "expected_publication_version": work.version,
                "lease_owner": work.lease_owner,
                "expected_version": work.lineage_version,
                "expected_stored_head": None,
                "state": state,
                "pr_number": PR_NUMBER,
                "pr_url": PR_URL,
                "head_sha": proof.commit_sha,
                "first_parent_sha": proof.parent_sha,
            }
            await store.mark_lineage_terminal(work.lineage_id, **facts)
            async with engine.connect() as connection:
                before = (
                    (
                        await connection.execute(
                            text(
                                "SELECT base_sha, head_sha, status, version FROM "
                                "curie.thread_publication_lineages "
                                "WHERE id = :id"
                            ),
                            {"id": work.lineage_id},
                        )
                    )
                    .mappings()
                    .one()
                )
            assert dict(before) == {
                "base_sha": parent,
                "head_sha": FIRST_REVISION_SHA,
                "status": state,
                "version": work.lineage_version + 1,
            }
            await store.mark_lineage_terminal(work.lineage_id, **facts)
            with pytest.raises(PublicationStoreError):
                await store.mark_lineage_terminal(
                    work.lineage_id, **{**facts, "first_parent_sha": BASE_SHA}
                )
            async with engine.connect() as connection:
                after = (
                    (
                        await connection.execute(
                            text(
                                "SELECT base_sha, head_sha, status, version FROM "
                                "curie.thread_publication_lineages "
                                "WHERE id = :id"
                            ),
                            {"id": work.lineage_id},
                        )
                    )
                    .mappings()
                    .one()
                )
                original = (
                    await connection.execute(
                        text(
                            "SELECT base_sha, expected_prior_head FROM curie.publications WHERE "
                            "id = :id"
                        ),
                        {"id": work.publication_id},
                    )
                ).one()
            assert dict(after) == dict(before)
            assert original == (BASE_SHA, BASE_SHA)
        finally:
            await engine.dispose()

    client.portal.call(run)


@pytest.mark.parametrize("defect", ["missing-parent", "version", "lease", "lineage-version"])
def test_headless_terminal_store_cannot_write_parent_with_absent_proof_or_stale_authority(
    clean_db: None,
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    defect: str,
) -> None:
    from curie_worker.publication_store import PostgresPublicationStore, PublicationStoreError
    from sqlalchemy.ext.asyncio import AsyncSession

    from apps.api.tests.test_workitem_outcomes import _first_parent_proof

    client, _ = publication_stack
    _, publication = _approved_revision(
        client,
        auth_headers,
        conversation_id=f"terminal-stale-parent-{defect}",
        dedupe_key=f"terminal-stale-parent-{defect}",
    )
    _reportable(publication["id"])

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            store = PostgresPublicationStore(
                engine, schema="curie", lease_owner="terminal-parent-worker"
            )
            work = await store.claim_next()
            assert work is not None and str(work.publication_id) == publication["id"]
            async with AsyncSession(engine) as session:
                proof = await _first_parent_proof(
                    session, publication["id"], FIRST_REVISION_SHA, parent_sha="3" * 40
                )
            async with engine.begin() as connection:
                if defect in {"version", "lease"}:
                    assignment = (
                        "version = version + 1"
                        if defect == "version"
                        else "lease_owner = 'another-worker'"
                    )
                    await connection.execute(
                        text(f"UPDATE curie.publications SET {assignment} WHERE id = :id"),
                        {"id": work.publication_id},
                    )
                elif defect == "lineage-version":
                    await connection.execute(
                        text(
                            "UPDATE curie.thread_publication_lineages SET version = version + 1 "
                            "WHERE id = :id"
                        ),
                        {"id": work.lineage_id},
                    )
                before = (
                    (
                        await connection.execute(
                            text(
                                "SELECT p.status, p.version, p.lease_owner, l.base_sha, "
                                "l.head_sha, l.pr_number, "
                                "l.status AS lineage_status, l.version AS lineage_version "
                                "FROM curie.publications p JOIN curie.thread_publication_lineages "
                                "l "
                                "ON l.id = p.lineage_id WHERE p.id = :id"
                            ),
                            {"id": work.publication_id},
                        )
                    )
                    .mappings()
                    .one()
                )
            with pytest.raises(PublicationStoreError):
                await store.mark_lineage_terminal(
                    work.lineage_id,
                    publication_id=work.publication_id,
                    expected_publication_version=work.version,
                    lease_owner=work.lease_owner,
                    expected_version=work.lineage_version,
                    expected_stored_head=None,
                    state="merged",
                    pr_number=PR_NUMBER,
                    pr_url=PR_URL,
                    head_sha=proof.commit_sha,
                    first_parent_sha=None if defect == "missing-parent" else proof.parent_sha,
                )
            async with engine.connect() as connection:
                after = (
                    (
                        await connection.execute(
                            text(
                                "SELECT p.status, p.version, p.lease_owner, l.base_sha, "
                                "l.head_sha, l.pr_number, "
                                "l.status AS lineage_status, l.version AS lineage_version "
                                "FROM curie.publications p JOIN curie.thread_publication_lineages "
                                "l "
                                "ON l.id = p.lineage_id WHERE p.id = :id"
                            ),
                            {"id": work.publication_id},
                        )
                    )
                    .mappings()
                    .one()
                )
            assert dict(after) == dict(before)
        finally:
            await engine.dispose()

    client.portal.call(run)


def test_a_replay_matches_a_default_identity_a_later_migration_names(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """ADR-0168 decision 3: migration 0070 backfills the default Slack identity
    to 'default', and a caller that names none means the same identity. A
    replay compares the identities, so the two spellings match."""
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"])
    _, first = _create_publication(client, payload)
    _execute(
        "UPDATE curie.approvals SET reply_adapter = 'default' WHERE dedupe_key = :k",
        {"k": payload["dedupe_key"]},
    )
    _execute(
        "UPDATE curie.publications SET reply_adapter = 'default' WHERE id = :id",
        {"id": uuid.UUID(first["id"])},
    )

    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    assert replay.status_code in {200, 201}, replay.text
    assert replay.json()["id"] == first["id"]


def test_a_replay_matches_a_row_an_older_writer_stored_as_null(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """A publication raised from a handle queued before migration 0070 can
    still store NULL for the default Slack identity, while its replay now
    arrives as 'default'. Same identity, same replay."""
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    payload = _publication_payload(deployment["id"])
    _, first = _create_publication(client, payload)
    _execute(
        "UPDATE curie.approvals SET reply_adapter = NULL WHERE dedupe_key = :k",
        {"k": payload["dedupe_key"]},
    )
    _execute(
        "UPDATE curie.publications SET reply_adapter = NULL WHERE id = :id",
        {"id": uuid.UUID(first["id"])},
    )

    replay = client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    assert replay.status_code in {200, 201}, replay.text
    assert replay.json()["id"] == first["id"]


@pytest.fixture
def _factory_publication_case(
    clean_db: None,
    admitted: Any,  # noqa: F811
) -> Iterator[tuple[TestClient, uuid.UUID, dict[str, Any]]]:
    """Build a live factory request and its deployment for publication API tests."""

    client, github, _comments = admitted
    issue_number = 20_000 + int(uuid.uuid4().hex[:6], 16)
    _factory_label(client, github, issue_number)
    request = _factory_request(issue_number)
    request_id = request["id"]
    runtime_epoch = _start_factory_request(client, request_id)
    work_item = _factory_rows(
        "SELECT w.agent_id, w.conversation_id FROM curie.work_items w WHERE w.id = :id",
        {"id": request["work_item_id"]},
    )[0]

    auth_headers = {"X-API-Key": get_settings().api_key}
    agent_id = str(work_item["agent_id"])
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

    payload = {
        "deployment_id": deployment.json()["id"],
        "conversation_id": work_item["conversation_id"],
        "reply_conversation_id": f"issue-{issue_number}",
        "repo_full_name": FACTORY_REPO,
        "author": "github:77:maintainer",
        "summary": "Publish the factory changes",
        "reply_kind": "github",
        "reply_channel": FACTORY_REPO,
        "reply_placeholder": f"issue-comment-{issue_number}",
        "dedupe_key": f"factory-publication-{uuid.uuid4().hex}",
        "base_sha": BASE_SHA,
        "work_item_request_id": str(request_id),
        "work_item_runtime_epoch": runtime_epoch,
        "patch_b64": base64.b64encode(
            b"diff --git a/unitconv/convert.py b/unitconv/convert.py\n"
        ).decode(),
        "changed_paths": ["unitconv/convert.py"],
        "expires_in_seconds": 600,
        "title": "Verify the factory publication route",
        "body": "The change updates the factory verification route.",
    }
    yield client, request_id, payload


CONVERSION_PYTHON_CI_CHECK = "Unit conversion suite"
CONVERSION_PYTHON_CI_POLICY = {
    "key": CONVERSION_PYTHON_CI_CHECK,
    "paths": ["unitconv", "tests"],
    "pending_key_prefix": "Conversion batch ",
}


def _configure_python_ci(
    monkeypatch: pytest.MonkeyPatch,
    key_dir: Path,
    client: TestClient,
    policies: Mapping[str, Any],
) -> None:
    """Bind each repository's required Python check as an operator would (#3617):
    on its forge binding (#4397). The running app gets the new registry too."""

    bindings = [
        github_repository_binding(
            repo=repo,
            repo_id=FACTORY_REPO_ID if repo.lower() == FACTORY_REPO else 9300 + index,
            ci={"required": dict(required)},
        )
        for index, (repo, required) in enumerate(policies.items())
    ]
    document = forges_document(api_url=get_settings().github_api_url, bindings=bindings)
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, key_dir))
    get_settings.cache_clear()
    client.app.state.forges = forges_registry(get_settings())


@pytest.fixture
def _conversion_python_ci(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    admitted: Any,  # noqa: F811
) -> Iterator[None]:
    """Configure the foreign unit conversion repository's own CI layout."""

    client, _github, _comments = admitted
    _configure_python_ci(monkeypatch, tmp_path, client, {FACTORY_REPO: CONVERSION_PYTHON_CI_POLICY})
    yield
    get_settings.cache_clear()


def _record_factory_verification(
    client: TestClient,
    request_id: uuid.UUID,
    *,
    outcome: str = "unavailable",
    check: str = "python",
    command: str = "uv run pytest unitconv/tests -q",
    delegated_to: str | None = None,
    blocked_services: list[str] | None = None,
    missing_binaries: list[str] | None = None,
) -> Any:
    observation: dict[str, Any]
    if outcome == "not_declared":
        observation = {
            "check": None,
            "command": None,
            "outcome": "not_declared",
            "exit_status": None,
            "missing_binaries": [],
            "blocked_services": [],
        }
    else:
        observation = {
            "check": check,
            "command": command,
            "outcome": outcome,
            "exit_status": {"unavailable": None, "passed": 0}.get(outcome, 1),
            "missing_binaries": (
                missing_binaries
                if missing_binaries is not None
                else (["uv"] if outcome == "unavailable" else [])
            ),
            "blocked_services": blocked_services or [],
        }
        if delegated_to is not None:
            observation["delegated_to"] = delegated_to
    token = sandbox_token.mint(
        get_settings().api_key,
        agent=str(request_id),
        scope="work_item.progress",
        exp=int(time.time()) + 3600,
    )
    return client.post(
        f"/v1/work-item-progress/{request_id}/verification",
        headers={"X-API-Key": token},
        json=observation,
    )


def _post_factory_publication(client: TestClient, payload: dict[str, Any]) -> Any:
    selected = client.post(
        f"/v1/internal/workspaces/{payload['deployment_id']}/selection",
        json={
            "conversation_id": payload["conversation_id"],
            "author": payload["author"],
            "repo_full_name": payload["repo_full_name"],
        },
        headers=FACTORY_WORKER_HEADERS,
    )
    assert selected.status_code == 200, selected.text
    return client.post(
        "/v1/internal/publications",
        json=payload,
        headers=FACTORY_WORKER_HEADERS,
    )


def test_factory_publication_adds_unavailable_and_pending_proof_to_python_pr_body(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    publication_id = created.json()["id"]
    body = _factory_rows(
        "SELECT body FROM curie.publications WHERE id = :id",
        {"id": publication_id},
    )[0]["body"]
    assert payload["body"] in body
    assert "In-sandbox verification was unavailable for: python." in body
    assert (
        "Unit conversion suite had not reported when this pull request was opened; "
        "the issue status comment reports its result."
    ) in body
    assert "pending proof" not in body
    assert "No in-sandbox Python verification check was declared." not in body
    assert "verification passed" not in body.casefold()


_NOT_DECLARED_STAMP = "The repository declares no in-sandbox verification check with id `python`."
_PENDING_PROOF_STAMP = (
    "Unit conversion suite had not reported when this pull request was opened; "
    "the issue status comment reports its result."
)


def _factory_issue_marker(request_id: uuid.UUID) -> str:
    """The canonical marker line naming the request's WorkItem issue (#4629)."""

    (row,) = _factory_rows(
        "SELECT w.tracker_kind, w.tracker_host, w.tracker_scope_id, w.tracker_issue_id "
        "FROM curie.work_items w JOIN curie.execution_requests r ON r.work_item_id = w.id "
        "WHERE r.id = :request",
        {"request": request_id},
    )
    return issue_marker(
        TrackerIssueRef(
            row["tracker_kind"],
            row["tracker_host"],
            row["tracker_scope_id"],
            row["tracker_issue_id"],
        )
    )


def _factory_publication_body(publication_id: str) -> str:
    return str(
        _factory_rows(
            "SELECT body FROM curie.publications WHERE id = :id",
            {"id": publication_id},
        )[0]["body"]
    )


def test_factory_python_publication_with_no_declared_check_states_it_was_not_declared(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="not_declared")
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert payload["body"] in body
    assert _NOT_DECLARED_STAMP in body
    assert _PENDING_PROOF_STAMP in body
    assert "In-sandbox verification was unavailable" not in body
    assert "pending proof" not in body
    assert "No in-sandbox Python verification check was declared." not in body
    assert "verification passed" not in body.casefold()


def test_factory_python_publication_with_only_a_rust_check_is_not_declared_for_python(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(
        client,
        request_id,
        outcome="passed",
        check="rust",
        command="cargo test --locked",
    )
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert _NOT_DECLARED_STAMP in body
    assert _PENDING_PROOF_STAMP in body
    assert "In-sandbox verification was unavailable" not in body


def _record_work_item_decision(request_id: uuid.UUID, *, asked_by: str, state: str) -> None:
    """One ADR 0299 decision on the request's WorkItem, asked by this request
    (``asked_by="self"``) or by an earlier one, outstanding or answered once."""

    (item,) = _factory_rows(
        "SELECT w.id, w.agent_id FROM curie.work_items w "
        "JOIN curie.execution_requests r ON r.work_item_id = w.id WHERE r.id = :request",
        {"request": request_id},
    )
    asking = request_id if asked_by == "self" else uuid.uuid4()
    resolved = state == "allowed_once"
    _execute(
        "INSERT INTO curie.factory_work_item_decisions "
        "(id, work_item_id, agent_id, asking_request_id, repo_kind, repo_host, "
        "repo_project_id, repo_path, workflow_id, base_sha, approved_paths, paths_known, "
        "patch_sha256, category, evidence, required_level, offered_always, effective_level, "
        "effective_source, offered_policy_version, state, choice, actor_id, actor_login, "
        "surface, source_id, continuation_request_id, resolved_at) "
        "VALUES (:id, :item, :agent, :asking, 'github', 'github.com', :project, :repo, 7, "
        ":base, CAST('[\"unitconv/convert.py\"]' AS jsonb), true, :digest, 'service_structure', "
        "CAST('[\"unitconv/convert.py: inside service unitconv\"]' AS jsonb), 2, false, 1, "
        "'default', 1, :state, :choice, :actor, :login, :surface, :source, :continuation, "
        ":resolved_at)",
        {
            "id": uuid.uuid4(),
            "item": item["id"],
            "agent": item["agent_id"],
            "asking": asking,
            "project": str(FACTORY_REPO_ID),
            "repo": FACTORY_REPO,
            "base": BASE_SHA,
            "digest": "a" * 64,
            "state": state,
            "choice": "once" if resolved else None,
            "actor": "77" if resolved else None,
            "login": "maintainer" if resolved else None,
            "surface": "console" if resolved else None,
            "source": "console-answer" if resolved else None,
            "continuation": (request_id if asked_by != "self" else uuid.uuid4())
            if resolved
            else None,
            "resolved_at": datetime.now(UTC) if resolved else None,
        },
    )


@pytest.mark.parametrize(
    ("asked_by", "state", "refused"),
    [
        # The asker never publishes, before or after its answer: its continuation does.
        ("self", "outstanding", True),
        ("self", "allowed_once", True),
        # Another request waits while the WorkItem's decision is unanswered.
        ("earlier", "outstanding", True),
        # The continuation of an answered decision publishes.
        ("earlier", "allowed_once", False),
        # A WorkItem that never asked is unaffected.
        (None, None, False),
    ],
)
def test_factory_publication_is_fenced_by_a_work_item_decision(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
    asked_by: str | None,
    state: str | None,
    refused: bool,
) -> None:
    """A scope check whose decision the runner never heard about cannot reach a
    pull request: the publication itself is refused while the decision fences
    the request (ADR 0299)."""

    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="passed")
    assert recorded.status_code == 201, recorded.text
    if asked_by is not None and state is not None:
        _record_work_item_decision(request_id, asked_by=asked_by, state=state)

    created = _post_factory_publication(client, payload)

    if refused:
        assert created.status_code == 409, created.text
        assert created.json()["detail"]["code"] == "publication.decision_outstanding"
        approvals = _factory_rows(
            "SELECT id FROM curie.approvals WHERE dedupe_key = :key",
            {"key": payload["dedupe_key"]},
        )
        assert approvals == []
    else:
        assert created.status_code == 201, created.text


@pytest.mark.parametrize(
    ("asked_by", "state", "refused"),
    [
        ("self", "outstanding", True),
        ("self", "allowed_once", True),
        ("earlier", "outstanding", True),
        ("earlier", "allowed_once", False),
        (None, None, False),
    ],
)
def test_a_resumed_factory_approval_is_fenced_by_its_active_requests_decision(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
    asked_by: str | None,
    state: str | None,
    refused: bool,
) -> None:
    """A resumed approval turn names no request: the publication adopts the
    conversation's running request, and the decision fence holds for that
    request exactly as for one the caller named (ADR 0299)."""

    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="passed")
    assert recorded.status_code == 201, recorded.text
    if asked_by is not None and state is not None:
        _record_work_item_decision(request_id, asked_by=asked_by, state=state)
    resumed = {
        key: value
        for key, value in payload.items()
        if key not in ("work_item_request_id", "work_item_runtime_epoch")
    }

    created = _post_factory_publication(client, resumed)

    if refused:
        assert created.status_code == 409, created.text
        assert created.json()["detail"]["code"] == "publication.decision_outstanding"
        approvals = _factory_rows(
            "SELECT id FROM curie.approvals WHERE dedupe_key = :key",
            {"key": payload["dedupe_key"]},
        )
        assert approvals == []
    else:
        assert created.status_code == 201, created.text
        (publication,) = _factory_rows(
            "SELECT execution_request_id FROM curie.publications WHERE id = :id",
            {"id": created.json()["id"]},
        )
        assert publication["execution_request_id"] == request_id


@pytest.mark.parametrize(
    ("state", "refused"),
    [
        # The asker ended on its question; its decision still fences the WorkItem.
        ("outstanding", True),
        # Liveness: once answered, or with no decision at all, the resumed
        # approval with no active request publishes exactly as before.
        ("allowed_once", False),
        (None, False),
    ],
)
def test_a_resumed_factory_approval_with_no_active_request_is_fenced_by_the_work_items_decision(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
    state: str | None,
    refused: bool,
) -> None:
    """A delayed approval resume that arrives after the asker ended
    ``questions_asked`` finds no active request to fence, yet the WorkItem's
    unanswered decision still refuses the publication (ADR 0299)."""

    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="passed")
    assert recorded.status_code == 201, recorded.text
    if state is not None:
        _record_work_item_decision(request_id, asked_by="self", state=state)
    _execute(
        "UPDATE curie.execution_requests SET status = 'completed', "
        "terminal_cause = 'questions_asked', terminal_at = now() WHERE id = :id",
        {"id": request_id},
    )
    resumed = {
        key: value
        for key, value in payload.items()
        if key not in ("work_item_request_id", "work_item_runtime_epoch")
    }

    created = _post_factory_publication(client, resumed)

    if refused:
        assert created.status_code == 409, created.text
        assert created.json()["detail"]["code"] == "publication.decision_outstanding"
        approvals = _factory_rows(
            "SELECT id FROM curie.approvals WHERE dedupe_key = :key",
            {"key": payload["dedupe_key"]},
        )
        assert approvals == []
    else:
        assert created.status_code == 201, created.text
        (publication,) = _factory_rows(
            "SELECT execution_request_id FROM curie.publications WHERE id = :id",
            {"id": created.json()["id"]},
        )
        assert publication["execution_request_id"] is None


def assert_single_ask_line(body: str, before: str, mention: str = "curie") -> list[str]:
    """The body has exactly one ask line, the current text, one blank line after ``before``.

    ``before`` is everything that must precede it (body text, closing reference,
    marker). Lines after it are platform annotations; returns them, none of
    which may be an ask line, so the previous wording cannot survive.
    """

    lines = body.splitlines()
    asks = [i for i, line in enumerate(lines) if line.startswith("Ask the factory:")]
    assert len(asks) == 1, body
    at = asks[0]
    assert lines[at] == github_ask_line(mention, "pull_request")
    assert "mention @" + mention + " on this pull request" not in body
    assert lines[at - 1] == ""
    assert "\n".join(lines[: at - 1]) == before.rstrip("\n")
    return lines[at + 1 :]


def test_factory_python_publication_with_a_passed_python_check_adds_no_stamp(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="passed")
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    # No stamp: the only additions are the closing reference (#4358 plan D7)
    # and the canonical issue marker (#4629).
    number = payload["reply_conversation_id"].removeprefix("issue-")
    assert created.json()["body"] == (
        f"{payload['body']}\n\nCloses #{number}\n\n{_factory_issue_marker(request_id)}\n\n"
        f"{github_ask_line("curie", "pull_request")}"
    )
    assert not assert_single_ask_line(
        created.json()["body"],
        f"{payload['body']}\n\nCloses #{number}\n\n{_factory_issue_marker(request_id)}",
    )


def test_factory_python_publication_uses_the_python_check_among_several(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    rust = _record_factory_verification(
        client,
        request_id,
        outcome="passed",
        check="rust",
        command="cargo test --locked",
    )
    assert rust.status_code == 201, rust.text
    python = _record_factory_verification(client, request_id)
    assert python.status_code == 201, python.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert "In-sandbox verification was unavailable for: python." in body
    assert _PENDING_PROOF_STAMP in body
    assert _NOT_DECLARED_STAMP not in body


def test_factory_python_publication_refuses_a_failed_python_check_beside_a_passed_one(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    rust = _record_factory_verification(
        client,
        request_id,
        outcome="passed",
        check="rust",
        command="cargo test --locked",
    )
    assert rust.status_code == 201, rust.text
    python = _record_factory_verification(client, request_id, outcome="failed")
    assert python.status_code == 201, python.text

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.verification_preflight_failed"
    assert (
        _factory_rows(
            "SELECT count(*) AS n FROM curie.publications WHERE execution_request_id = :id",
            {"id": request_id},
        )[0]["n"]
        == 0
    )


def test_factory_python_publication_refuses_any_failed_declared_check(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    failed = _record_factory_verification(
        client,
        request_id,
        outcome="failed",
        check="api",
        command="uv run pytest tests -q",
    )
    assert failed.status_code == 201, failed.text

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.verification_preflight_failed"


def test_factory_python_publication_stamps_an_unavailable_check_under_any_id(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(
        client,
        request_id,
        outcome="unavailable",
        check="api",
        command="uv run pytest tests -q",
    )
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert "In-sandbox verification was unavailable for: api." in body
    assert _PENDING_PROOF_STAMP in body
    assert _NOT_DECLARED_STAMP not in body
    assert "pending proof" not in body
    assert "No in-sandbox Python verification check was declared." not in body


def test_factory_python_publication_names_only_the_unavailable_check_with_its_delegate(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    passed = _record_factory_verification(client, request_id, outcome="passed")
    assert passed.status_code == 201, passed.text
    unavailable = _record_factory_verification(
        client,
        request_id,
        outcome="unavailable",
        check="pgstore",
        command="uv run pytest pgstore/tests -q",
        blocked_services=["postgres"],
        missing_binaries=[],
        delegated_to="pgstore (postgres)",
    )
    assert unavailable.status_code == 201, unavailable.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert (
        "In-sandbox verification was unavailable for: pgstore (delegated to pgstore (postgres))."
    ) in body
    assert "In-sandbox verification was unavailable." not in body
    assert "unavailable for: python" not in body
    assert _PENDING_PROOF_STAMP in body
    assert _NOT_DECLARED_STAMP not in body


def test_factory_python_publication_names_every_unavailable_check_in_recorded_order(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    passed = _record_factory_verification(client, request_id, outcome="passed")
    assert passed.status_code == 201, passed.text
    first = _record_factory_verification(
        client,
        request_id,
        outcome="unavailable",
        check="pgstore",
        command="uv run pytest pgstore/tests -q",
        blocked_services=["postgres"],
        missing_binaries=[],
        delegated_to="pgstore (postgres)",
    )
    assert first.status_code == 201, first.text
    second = _record_factory_verification(
        client,
        request_id,
        outcome="unavailable",
        check="api",
        command="uv run pytest tests -q",
    )
    assert second.status_code == 201, second.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert (
        "In-sandbox verification was unavailable for: "
        "pgstore (delegated to pgstore (postgres)), api."
    ) in body
    assert _PENDING_PROOF_STAMP in body


def test_factory_python_publication_refuses_a_missing_preflight_observation(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.verification_preflight_missing"
    assert "preflight" in refused.json()["detail"]["message"].casefold()
    assert (
        _factory_rows(
            "SELECT count(*) AS n FROM curie.publications WHERE execution_request_id = :id",
            {"id": request_id},
        )[0]["n"]
        == 0
    )


def test_factory_python_publication_refuses_a_failed_preflight_observation(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="failed")
    assert recorded.status_code == 201, recorded.text

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.verification_preflight_failed"
    assert "rerun" in refused.json()["detail"]["message"].casefold()
    assert (
        _factory_rows(
            "SELECT count(*) AS n FROM curie.publications WHERE execution_request_id = :id",
            {"id": request_id},
        )[0]["n"]
        == 0
    )


def test_factory_python_publication_refuses_when_ci_does_not_select_the_path(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    payload["changed_paths"] = ["scripts/convert.py"]
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.required_python_ci_unselected"
    assert "scripts/convert.py" in refused.json()["detail"]["message"]


def test_factory_non_python_publication_keeps_its_existing_body_without_python_claims(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    payload["changed_paths"] = ["README.md"]
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    # No python claim is added; only the tracker's closing reference, which the
    # body lacked (#4358 plan D7), and the canonical issue marker (#4629).
    issue_number = int(payload["reply_conversation_id"].removeprefix("issue-"))
    assert created.json()["body"] == (
        f"{payload['body']}\n\nCloses #{issue_number}\n\n{_factory_issue_marker(request_id)}\n\n"
        f"{github_ask_line("curie", "pull_request")}"
    )


def test_github_publication_puts_the_ask_line_immediately_before_requester_preferences(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    from test_requester_instruction_publication import ANNOTATION, DIGEST, _acknowledge, _pin

    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="passed")
    assert recorded.status_code == 201, recorded.text
    _pin(request_id)
    acknowledged = _acknowledge(client, request_id, "applied", sha256=DIGEST)
    assert acknowledged.status_code == 200, acknowledged.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    lines = created.json()["body"].splitlines()
    assert lines[-1] == ANNOTATION
    # Locate the ask line by content; platform annotations may follow it.
    ask_at = lines.index(github_ask_line("curie", "pull_request"))
    trailing = assert_single_ask_line(
        created.json()["body"],
        "\n".join(lines[: ask_at - 1]),
    )
    assert trailing[-1] == ANNOTATION
    assert all(
        line == "" or line.startswith(("Requester preferences:", "Learned rules:"))
        for line in trailing
    )
    assert all(line == "" or not line.startswith("Ask the factory:") for line in trailing)
    assert sum(line.startswith("Requester preferences:") for line in lines) == 1


def test_github_publication_orders_ask_learned_rules_then_requester_preferences(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    import test_memory_rule_publication as learned
    import test_requester_instruction_publication as requester

    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id, outcome="passed")
    assert recorded.status_code == 201, recorded.text
    learned._pin(request_id)
    requester._pin(request_id)
    first = learned._acknowledge(client, request_id, "applied", sha256=learned.DIGEST)
    assert first.status_code == 200, first.text
    second = requester._acknowledge(client, request_id, "applied", sha256=requester.DIGEST)
    assert second.status_code == 200, second.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = created.json()["body"]
    lines = body.splitlines()
    ask = github_ask_line("curie", "pull_request")
    assert lines.count(ask) == 1
    assert [line for line in lines if line.startswith("Learned rules:")] == [learned.LINE]
    assert [line for line in lines if line.startswith("Requester preferences:")] == [
        requester.ANNOTATION
    ]
    ask_at = lines.index(ask)
    assert lines[ask_at - 1] == ""
    assert lines[ask_at + 1 :] == ["", learned.LINE, requester.ANNOTATION]
    assert body.startswith(payload["body"])


def test_factory_publication_replaces_the_previous_ask_wording(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text
    payload["changed_paths"] = ["README.md"]
    old = "Ask the factory: mention @curie on this pull request."
    payload["body"] = f"{payload['body']}\n\n{old}"

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = created.json()["body"]
    assert old not in body
    number = payload["reply_conversation_id"].removeprefix("issue-")
    text = payload["body"].removesuffix(f"\n\n{old}")
    assert not assert_single_ask_line(
        body, f"{text}\n\nCloses #{number}\n\n{_factory_issue_marker(request_id)}"
    )


def test_later_non_python_publication_keeps_prior_python_proof_pending(
    _conversion_python_ci: None,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text
    first = _post_factory_publication(client, payload)
    assert first.status_code == 201, first.text
    _execute(
        "UPDATE curie.publications SET status = 'succeeded', "
        "outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(first.json()["id"])},
    )

    later = payload.copy()
    later["dedupe_key"] = f"factory-publication-{uuid.uuid4().hex}"
    later["changed_paths"] = ["README.md"]
    later["patch_b64"] = base64.b64encode(b"diff --git a/README.md b/README.md\n").decode()
    later["body"] = "Update the documentation after the Python change."
    created = _post_factory_publication(client, later)

    assert created.status_code == 201, created.text
    assert "In-sandbox verification was unavailable for: python." in created.json()["body"]
    assert _PENDING_PROOF_STAMP in created.json()["body"]


# --- per-repository Python CI policy (#3617) ------------------------------------------

_REPOSITORY_PENDING_PROOF = (
    "Repository CI had not reported when this pull request was opened; "
    "the issue status comment reports its result."
)


def test_outside_python_layout_without_a_policy_is_published_with_repository_ci_pending(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    """An outside repository (root package, plain unittest) is not refused by path."""

    client, request_id, payload = _factory_publication_case
    payload["changed_paths"] = ["unitconv/convert.py"]
    recorded = _record_factory_verification(client, request_id, outcome="not_declared")
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert _NOT_DECLARED_STAMP in body
    assert _REPOSITORY_PENDING_PROOF in body
    assert CONVERSION_PYTHON_CI_CHECK not in body
    assert "pending proof" not in body
    assert "No in-sandbox Python verification check was declared." not in body


def test_outside_python_layout_without_a_policy_accepts_any_python_path(
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    payload["changed_paths"] = ["scripts/convert.py"]
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert "In-sandbox verification was unavailable for: python." in body
    assert _REPOSITORY_PENDING_PROOF in body


def test_policy_for_another_repository_does_not_apply(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    _configure_python_ci(
        monkeypatch,
        tmp_path,
        client,
        {"acme-corp/another-repository": CONVERSION_PYTHON_CI_POLICY},
    )
    payload["changed_paths"] = ["unitconv/convert.py"]
    recorded = _record_factory_verification(client, request_id, outcome="not_declared")
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    assert _REPOSITORY_PENDING_PROOF in _factory_publication_body(created.json()["id"])


def test_custom_policy_names_its_check_in_the_pending_proof_stamp(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    _configure_python_ci(
        monkeypatch,
        tmp_path,
        client,
        {FACTORY_REPO.upper(): {"key": "Unit tests", "paths": ["src"]}},
    )
    payload["changed_paths"] = ["src/widget.py"]
    recorded = _record_factory_verification(client, request_id, outcome="not_declared")
    assert recorded.status_code == 201, recorded.text

    created = _post_factory_publication(client, payload)

    assert created.status_code == 201, created.text
    body = _factory_publication_body(created.json()["id"])
    assert (
        "Unit tests had not reported when this pull request was opened; "
        "the issue status comment reports its result."
    ) in body
    assert CONVERSION_PYTHON_CI_CHECK not in body
    assert _REPOSITORY_PENDING_PROOF not in body
    assert "pending proof" not in body
    assert "No in-sandbox Python verification check was declared." not in body


def test_custom_policy_refuses_a_path_outside_its_selection(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    _factory_publication_case: tuple[TestClient, uuid.UUID, dict[str, Any]],
) -> None:
    client, request_id, payload = _factory_publication_case
    _configure_python_ci(
        monkeypatch, tmp_path, client, {FACTORY_REPO: {"key": "Unit tests", "paths": ["src"]}}
    )
    # Selected by the conversion policy, outside this custom policy's layout.
    payload["changed_paths"] = ["unitconv/convert.py"]
    recorded = _record_factory_verification(client, request_id)
    assert recorded.status_code == 201, recorded.text

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.required_python_ci_unselected"
    assert "unitconv/convert.py" in refused.json()["detail"]["message"]


def _arrange_adoptable_revisions(publication_id: str, revisions: Sequence[uuid.UUID]) -> None:
    """Arrange the set the API fixes at creation for a publication recovery (#5429).

    The column is immutable to every writer, so this arrangement alone skips
    the trigger for its own transaction.
    """

    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SET LOCAL session_replication_role = replica"))
                await conn.execute(
                    text(
                        "UPDATE curie.publications "
                        "SET adoptable_revision_ids = CAST(:ids AS uuid[]) WHERE id = :id"
                    ),
                    {
                        "ids": [str(revision) for revision in revisions],
                        "id": uuid.UUID(publication_id),
                    },
                )
        finally:
            await engine.dispose()

    asyncio.run(run())


def test_an_adopted_predecessor_commit_advances_the_lineage_only_from_the_set(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
) -> None:
    """A recovery records a failed predecessor's pushed commit as its own (#5429).

    The commit carries the predecessor revision's marker on the approved base.
    A marker outside the recovery's adoptable set is refused, and an ordinary
    publication never accepts the predecessor's marker; each refusal sits beside
    a control that advances exactly as an ordinary first publication does.
    """

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    predecessor = uuid.uuid4()
    published: dict[str, dict[str, Any]] = {}
    for conversation in ("thread-adopt-recovery", "thread-adopt-ordinary"):
        _, publication = _create_publication(
            client,
            _publication_payload(
                deployment["id"],
                conversation_id=conversation,
                dedupe_key=f"{conversation}-revision-one",
            ),
        )
        approved = _resolve(client, auth_headers, publication["approval_id"])
        assert approved.status_code == 200, approved.text
        published[conversation] = publication
    recovery = published["thread-adopt-recovery"]
    ordinary = published["thread-adopt-ordinary"]
    _arrange_adoptable_revisions(recovery["id"], [predecessor])
    with pytest.raises(DBAPIError, match="publication adoptable revisions are immutable"):
        _execute(
            "UPDATE curie.publications SET adoptable_revision_ids = '{}' WHERE id = :id",
            {"id": uuid.UUID(recovery["id"])},
        )

    def lineage(publication: dict[str, Any]) -> dict[str, Any]:
        (row,) = _rows(
            "SELECT head_sha, pr_number, version, latest_revision "
            "FROM curie.thread_publication_lineages WHERE id = :id",
            {"id": uuid.UUID(publication["lineage_id"])},
        )
        return row

    unrelated = _advance_lineage(
        client,
        recovery["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        marker_revision=str(uuid.uuid4()),
    )
    assert unrelated.status_code == 409, unrelated.text
    assert unrelated.json()["detail"]["code"] == "publication.revision_mismatch"
    assert lineage(recovery)["head_sha"] is None

    adopted = _advance_lineage(
        client,
        recovery["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        marker_revision=str(predecessor),
    )
    assert adopted.status_code == 200, adopted.text

    foreign = _advance_lineage(
        client,
        ordinary["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
        marker_revision=str(predecessor),
    )
    assert foreign.status_code == 409, foreign.text
    assert foreign.json()["detail"]["code"] == "publication.revision_mismatch"
    assert lineage(ordinary)["head_sha"] is None

    own = _advance_lineage(
        client,
        ordinary["id"],
        expected_version=1,
        expected_head_sha=None,
        head_sha=FIRST_REVISION_SHA,
    )
    assert own.status_code == 200, own.text
    # The adopted lineage is indistinguishable from the ordinary one.
    assert lineage(recovery) == lineage(ordinary)
    assert lineage(recovery)["head_sha"] == FIRST_REVISION_SHA
    assert lineage(recovery)["pr_number"] == PR_NUMBER


def test_auto_policy_owes_its_decision_to_a_reply_wire_1_6_route(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """ADR 0309: an approval created already approved owes that decision as the
    first status update; the pause never claims it is pending."""

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "auto", "publication_branch_prefix": "factory/"},
    )

    async def opt_in() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE curie.agent_channels SET reply_wire_version = '1.6' "
                        "WHERE agent_id = :id"
                    ),
                    {"id": uuid.UUID(deployment["agent_id"])},
                )
        finally:
            await engine.dispose()

    asyncio.run(opt_in())
    created, publication = _create_publication(
        client, _publication_payload(deployment["id"], dedupe_key="auto-status")
    )
    assert created == 201
    assert publication["status"] == "approved"
    outbox = _rows(
        "SELECT sequence, status, payload FROM curie.approval_status_outbox "
        "WHERE approval_id = :id",
        {"id": uuid.UUID(publication["approval_id"])},
    )
    assert len(outbox) == 1, outbox
    assert (outbox[0]["sequence"], outbox[0]["status"]) == (2, "pending")
    assert outbox[0]["payload"]["approval_state"] == "approved"
    assert outbox[0]["payload"]["approver_display_name"] is None


def test_concurrent_auto_policy_deliveries_of_one_dedupe_key_are_arbitrated(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    """Two deliveries sharing a dedupe key, for two conversations, on two threads.
    Each passes its opening replay lookup before the other commits, so the
    loser's first colliding write is the automatic decision's outbox flush, which
    sits under the replay arbitration: one 201 and one 409, never a 500."""

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    _set_publication_policy(
        client,
        auth_headers,
        deployment["agent_id"],
        {"publication_policy": "auto", "publication_branch_prefix": "factory/"},
    )
    payloads = [
        _publication_payload(
            deployment["id"],
            conversation_id=f"thread-auto-race-{index}-{uuid.uuid4().hex[:6]}",
            dedupe_key="auto-race",
        )
        for index in range(2)
    ]
    for payload in payloads:
        selected = client.post(
            f"/v1/internal/workspaces/{payload['deployment_id']}/selection",
            json={
                "conversation_id": _workspace_identity(payload),
                "author": payload["author"],
                "repo_full_name": payload["repo_full_name"],
            },
            headers=WORKER_HEADERS,
        )
        assert selected.status_code == 200, selected.text

    def attempt(payload: dict[str, Any]) -> Any:
        return client.post("/v1/internal/publications", json=payload, headers=WORKER_HEADERS)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(attempt, payloads))

    assert sorted(response.status_code for response in responses) == [201, 409], [
        (response.status_code, response.text[:200]) for response in responses
    ]


UNAPPROVED_BODY = f"{UNAPPROVED_DRAFT_LINE}\n\nOpen findings:\n\n> - AC1\n\n---\n\nChange add."


@pytest.mark.parametrize("policy", ["approve", "auto"])
def test_a_body_that_says_review_did_not_approve_opens_a_draft(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
    policy: str,
) -> None:
    """ADR 0321: the declaration alone makes it a draft, whatever the operator set."""

    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    if policy == "auto":
        _set_publication_policy(
            client, auth_headers, deployment["agent_id"], {"publication_policy": "auto"}
        )

    payload = _publication_payload(deployment["id"])
    _, draft = _create_publication(client, {**payload, "body": UNAPPROVED_BODY})
    ordinary = _publication_payload(deployment["id"])
    quoted = f"Change add.\n\n{UNAPPROVED_DRAFT_LINE}"
    _, normal = _create_publication(client, {**ordinary, "body": quoted})

    assert draft["open_as_draft"] is True
    assert draft["status"] == ("approved" if policy == "auto" else "pending")
    assert normal["open_as_draft"] is False


def test_unapproved_work_never_revises_an_open_pull_request(
    publication_stack: tuple[TestClient, str],
    auth_headers: dict[str, str],
    clean_db: None,
) -> None:
    client, _ = publication_stack
    deployment = _create_deployment(client, auth_headers)
    first = _publication_payload(deployment["id"])
    _, opened = _create_publication(client, first)
    _execute(
        "UPDATE curie.publications SET status = 'succeeded', terminal_at = now(), "
        "patch_bytes = NULL, outcome_history_ready_at = now() WHERE id = :id",
        {"id": uuid.UUID(opened["id"])},
    )
    _execute(
        "UPDATE curie.thread_publication_lineages SET pr_number = 7, "
        "pr_url = 'https://github.com/acme-corp/bot/pull/7', head_sha = :head "
        "WHERE id = (SELECT lineage_id FROM curie.publications WHERE id = :id)",
        {"id": uuid.UUID(opened["id"]), "head": "b" * 40},
    )
    revision = _publication_payload(
        deployment["id"], conversation_id=first["conversation_id"], base_sha="b" * 40
    )

    refused = client.post(
        "/v1/internal/publications",
        json={**revision, "body": UNAPPROVED_BODY},
        headers=WORKER_HEADERS,
    )
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.unapproved_revision"

    # The same revision without the declaration is an approved one, and goes through.
    status, revised = _create_publication(client, {**revision, "body": "Change add."})
    assert status == 201
    assert revised["open_as_draft"] is False
