"""Tests for co-worker teams backfill route, reconciliation, and Phase 2 (ADR 0307)."""

from __future__ import annotations

import uuid
from typing import Any

import pytest
from curie_api import coworker_backfill
from curie_api.auth import AdministrativeActor, caller_tenant_id, require_administrator
from curie_api.config import get_settings
from curie_api.coworker_backfill import BackfillBatch
from curie_api.routers import coworker_team_backfill
from curie_internal.sandbox_token import mint
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _unit_app(*, tenant_id: uuid.UUID | None, override_auth: bool = True) -> FastAPI:
    app = FastAPI()
    app.state.sessionmaker = object()
    app.include_router(coworker_team_backfill.router)
    if override_auth:
        app.dependency_overrides[require_administrator] = lambda: AdministrativeActor(
            kind="platform_key", subject=None
        )
        app.dependency_overrides[caller_tenant_id] = lambda: tenant_id
    return app


def test_backfill_route_forwards_tenant_and_batch_size_and_sets_no_store(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[Any, uuid.UUID | None, int]] = []

    async def _fake_batch(
        sessions: Any, *, tenant_id: uuid.UUID | None, batch_size: int
    ) -> BackfillBatch:
        calls.append((sessions, tenant_id, batch_size))
        return BackfillBatch(
            teams_created=1,
            work_types_created=2,
            legacy_policies_reconciled=1,
            work_items_updated=10,
            work_items_untyped=3,
            skipped_no_team=4,
            skipped_deleted_work_type=5,
            remaining=7,
        )

    monkeypatch.setattr(coworker_backfill, "backfill_work_items_batch", _fake_batch)

    tenant_a = uuid.uuid4()
    app_all = _unit_app(tenant_id=None)
    client_all = TestClient(app_all)
    resp_all = client_all.post("/coworker-teams/backfill", json={})
    assert resp_all.status_code == 200, resp_all.text
    assert resp_all.headers.get("cache-control") == "no-store"
    assert resp_all.json() == {
        "teams_created": 1,
        "work_types_created": 2,
        "legacy_policies_reconciled": 1,
        "work_items_updated": 10,
        "work_items_untyped": 3,
        "skipped_no_team": 4,
        "skipped_deleted_work_type": 5,
        "remaining": 7,
    }

    app_tenant = _unit_app(tenant_id=tenant_a)
    client_tenant = TestClient(app_tenant)
    resp_tenant = client_tenant.post("/coworker-teams/backfill", json={"batch_size": 250})
    assert resp_tenant.status_code == 200, resp_tenant.text
    assert resp_tenant.headers.get("cache-control") == "no-store"
    assert calls == [
        (app_all.state.sessionmaker, None, 500),
        (app_tenant.state.sessionmaker, tenant_a, 250),
    ]


@pytest.mark.parametrize(
    "payload",
    [
        {"batch_size": 0},
        {"batch_size": -1},
        {"batch_size": 2001},
        {"batch_size": "250"},
        {"batch_size": 100, "extra_key": True},
    ],
)
def test_backfill_route_rejects_invalid_body(
    monkeypatch: pytest.MonkeyPatch, payload: dict[str, Any]
) -> None:
    called = False

    async def _should_not_run(*_args: Any, **_kwargs: Any) -> BackfillBatch:
        nonlocal called
        called = True
        raise AssertionError("batch runner must not run on invalid payload")

    monkeypatch.setattr(coworker_backfill, "backfill_work_items_batch", _should_not_run)

    client = TestClient(_unit_app(tenant_id=None))
    resp = client.post("/coworker-teams/backfill", json=payload)
    assert resp.status_code == 422, resp.text
    assert not called


def test_backfill_route_rejects_unauthenticated_and_scoped_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called = False

    async def _should_not_run(*_args: Any, **_kwargs: Any) -> BackfillBatch:
        nonlocal called
        called = True
        raise AssertionError("batch runner must not run without admin auth")

    monkeypatch.setattr(coworker_backfill, "backfill_work_items_batch", _should_not_run)

    app = _unit_app(tenant_id=None, override_auth=False)
    client = TestClient(app)

    unauth = client.post("/coworker-teams/backfill", json={})
    assert unauth.status_code == 401, unauth.text

    bad_key = client.post(
        "/coworker-teams/backfill",
        json={},
        headers={"X-API-Key": "wrong-key"},
    )
    assert bad_key.status_code == 401, bad_key.text

    scoped_token = mint(
        get_settings().api_key,
        agent=str(uuid.uuid4()),
        scope="state",
        exp=4102444800,
    )
    scoped = client.post(
        "/coworker-teams/backfill",
        json={},
        headers={"X-API-Key": scoped_token},
    )
    assert scoped.status_code == 401, scoped.text
    assert not called
