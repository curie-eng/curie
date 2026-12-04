"""Unit tests for Wave 4A API observability, sweeper, and resume reconciler optimizations."""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from aci_protocol import QueuedTurn, ReplyHandle
from curie_api import resumereconciler as reconciler_mod
from curie_api import sweeper as sweeper_mod
from curie_api.config import get_settings
from curie_api.crud import agents as crud_agents
from curie_api.crud import approvals as crud_approvals
from curie_api.deps import get_pod_lister, get_pod_log_reader
from curie_api.k8s import KubernetesPodLister, LazyPodLister, PodLogError
from curie_api.models import Agent, Approval, ApprovalStatus
from curie_api.resumequeue import resume_event_id
from curie_api.resumereconciler import ResumeReconciler
from curie_api.routers import observability as observability_router
from curie_telemetry import agent_metric_label
from fastapi import FastAPI
from fastapi.testclient import TestClient

# --------------------------------------------------------------------------- #
# 1. Targeted single-pod runner_logs check and test-double fallback
# --------------------------------------------------------------------------- #


class _SpyReader:
    def __init__(self, *, raises: Exception | None = None) -> None:
        self.calls: list[tuple[str, str, str | None, int | None, bool]] = []
        self._raises = raises

    def read(
        self,
        namespace: str,
        pod: str,
        container: str | None,
        tail_lines: int | None,
        previous: bool,
    ) -> str:
        self.calls.append((namespace, pod, container, tail_lines, previous))
        if self._raises is not None:
            raise self._raises
        return f"logs:{namespace}/{pod}"


def _observability_client(lister: Any, reader: Any) -> TestClient:
    app = FastAPI()
    app.include_router(observability_router.router)
    app.dependency_overrides[get_pod_lister] = lambda: lister
    app.dependency_overrides[get_pod_log_reader] = lambda: reader
    return TestClient(app)


def test_runner_logs_targeted_check_handles_match_wrong_label_404_and_cluster_error() -> None:
    recorded_queries: list[dict[str, Any]] = []
    pods_by_label = {
        ("curie", "app.kubernetes.io/component=runner-sandbox", "runner-good"): ["runner-good"],
        ("curie", "app.kubernetes.io/component=runner-sandbox", "runner-gone"): ["runner-gone"],
    }
    fail_pod = "runner-boom"

    class _FakeCoreV1:
        def list_namespaced_pod(self, **kwargs: Any) -> Any:
            recorded_queries.append(kwargs)
            field_selector = kwargs.get("field_selector", "")
            pod_name = field_selector.removeprefix("metadata.name=")
            if pod_name == fail_pod:
                err = RuntimeError("apiserver unavailable")
                err.status = 500  # type: ignore[attr-defined]
                raise err
            key = (kwargs["namespace"], kwargs["label_selector"], pod_name)
            names = pods_by_label.get(key, [])
            return SimpleNamespace(
                items=[SimpleNamespace(metadata=SimpleNamespace(name=n)) for n in names]
            )

    lister = KubernetesPodLister(_FakeCoreV1())
    headers = {"X-API-Key": get_settings().api_key}

    # Positive match: targeted field_selector + label_selector query, logs served.
    ok_reader = _SpyReader()
    with _observability_client(lister, ok_reader) as client:
        ok = client.get("/observability/runners/curie/runner-good/logs", headers=headers)
    assert ok.status_code == 200
    assert ok.json()["logs"] == "logs:curie/runner-good"
    assert len(ok_reader.calls) == 1
    assert recorded_queries[-1] == {
        "namespace": "curie",
        "label_selector": "app.kubernetes.io/component=runner-sandbox",
        "field_selector": "metadata.name=runner-good",
    }

    # Wrong label or absent pod: empty targeted result refuses with 403 before reading logs.
    denied_reader = _SpyReader()
    with _observability_client(lister, denied_reader) as client:
        denied = client.get("/observability/runners/curie/non-runner-pod/logs", headers=headers)
    assert denied.status_code == 403
    assert denied_reader.calls == []
    assert recorded_queries[-1]["field_selector"] == "metadata.name=non-runner-pod"

    # Missing pod during log read after targeted check -> 404.
    gone_reader = _SpyReader(raises=PodLogError("pod gone", status=404))
    with _observability_client(lister, gone_reader) as client:
        gone = client.get("/observability/runners/curie/runner-gone/logs", headers=headers)
    assert gone.status_code == 404
    assert len(gone_reader.calls) == 1

    # Cluster failure during targeted check -> 502 before reading logs.
    err_reader = _SpyReader()
    with _observability_client(lister, err_reader) as client:
        err_resp = client.get("/observability/runners/curie/runner-boom/logs", headers=headers)
    assert err_resp.status_code == 502
    assert err_reader.calls == []


def test_runner_logs_and_lazy_lister_fall_back_to_list_runner_pods() -> None:
    list_calls: list[tuple[str, str]] = []

    class _LegacyDouble:
        def list_runner_pods(self, namespace: str, label_selector: str) -> list[str]:
            list_calls.append((namespace, label_selector))
            return ["runner-legacy"]

    headers = {"X-API-Key": get_settings().api_key}
    reader = _SpyReader()
    with _observability_client(_LegacyDouble(), reader) as client:
        ok = client.get("/observability/runners/curie/runner-legacy/logs", headers=headers)
        denied = client.get("/observability/runners/curie/other-pod/logs", headers=headers)

    assert ok.status_code == 200
    assert ok.json()["logs"] == "logs:curie/runner-legacy"
    assert denied.status_code == 403
    assert len(list_calls) == 2
    assert len(reader.calls) == 1

    # LazyPodLister.is_runner_pod falls back cleanly when the wrapped lister lacks is_runner_pod.
    lazy = LazyPodLister(_LegacyDouble)
    assert lazy.is_runner_pod("curie", "app=runner", "runner-legacy") is True
    assert lazy.is_runner_pod("curie", "app=runner", "other-pod") is False
    assert len(list_calls) == 4


# --------------------------------------------------------------------------- #
# 2. Batched crud_agents.get_agents_by_ids and sweeper agent lookup
# --------------------------------------------------------------------------- #


def test_get_agents_by_ids_empty_and_deduplicated_single_query() -> None:
    executed_statements: list[Any] = []
    agent_a = Agent(id=uuid.uuid4(), name="acme-alpha")
    agent_b = Agent(id=uuid.uuid4(), name="acme-beta")

    class _FakeSession:
        async def scalars(self, stmt: Any) -> list[Agent]:
            executed_statements.append(stmt)
            return [agent_a, agent_b]

    async def exercise() -> tuple[dict[uuid.UUID, Agent], dict[uuid.UUID, Agent]]:
        empty = await crud_agents.get_agents_by_ids(_FakeSession(), [])  # type: ignore[arg-type]
        found = await crud_agents.get_agents_by_ids(
            _FakeSession(),  # type: ignore[arg-type]
            [agent_a.id, agent_b.id, agent_a.id],
        )
        return empty, found

    empty, found = asyncio.run(exercise())
    assert empty == {}
    assert found == {agent_a.id: agent_a, agent_b.id: agent_b}
    assert len(executed_statements) == 1
    compiled = executed_statements[0].compile()
    assert "agents.id IN" in str(compiled)
    assert list(compiled.params.values()) == [[agent_a.id, agent_b.id]]


def _fake_approval(
    agent_id: uuid.UUID | None,
    *,
    expires_at: datetime,
    purpose: str = "approval",
) -> Approval:
    return Approval(
        id=uuid.uuid4(),
        agent_id=agent_id,
        conversation_id=f"th-{uuid.uuid4().hex[:8]}",
        author="U0EXAMPLE1",
        summary="Approve operation",
        reply_kind="slack",
        reply_channel="C0EXAMPLE1",
        reply_placeholder="p-1",
        dedupe_key=uuid.uuid4().hex,
        status=ApprovalStatus.pending,
        purpose=purpose,
        expires_at=expires_at,
    )


def test_sweeper_batches_agent_lookups_once_per_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 3, 12, 0, 0)
    agent_a = Agent(id=uuid.uuid4(), name="acme-alpha")
    agent_b = Agent(id=uuid.uuid4(), name="acme-beta")
    missing_agent_id = uuid.uuid4()

    records = [
        _fake_approval(agent_a.id, expires_at=now - timedelta(minutes=5)),
        _fake_approval(agent_a.id, expires_at=now - timedelta(minutes=4)),
        _fake_approval(agent_b.id, expires_at=now - timedelta(minutes=3)),
        _fake_approval(None, expires_at=now - timedelta(minutes=2)),
        _fake_approval(missing_agent_id, expires_at=now - timedelta(minutes=1)),
    ]
    by_id = {record.id: record for record in records}

    batch_calls: list[list[uuid.UUID]] = []
    recorded_lifecycle_agents: list[str] = []

    async def fail_single_get(_session: Any, _agent_id: uuid.UUID) -> Any:
        raise AssertionError("sweeper must not call crud_agents.get_agent per approval")

    async def fake_get_agents_by_ids(
        _session: Any, agent_ids: list[uuid.UUID]
    ) -> dict[uuid.UUID, Agent]:
        batch_calls.append(list(agent_ids))
        known = {agent_a.id: agent_a, agent_b.id: agent_b}
        return {aid: known[aid] for aid in agent_ids if aid in known}

    async def fake_list_expired(
        _session: Any, **_kwargs: Any
    ) -> list[Approval]:
        return list(records)

    async def fake_is_selected(_session: Any, _record: Any, **_kwargs: Any) -> bool:
        return False

    async def noop_async(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def fake_expire(_session: Any, approval_id: uuid.UUID) -> Approval:
        return by_id[approval_id]

    def spy_record_metric(
        name: str, *_args: Any, attributes: dict[str, Any], **_kwargs: Any
    ) -> None:
        if name == "curie.approval.lifecycle":
            recorded_lifecycle_agents.append(attributes["agent"])

    class _FakeSession:
        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def get(self, _model: Any, approval_id: uuid.UUID, **_kwargs: Any) -> Approval | None:
            return by_id.get(approval_id)

    class _FakeResumeQueue:
        async def enqueue(self, _turn: Any, **_kwargs: Any) -> str:
            return "1-0"

    monkeypatch.setattr(crud_agents, "get_agent", fail_single_get)
    monkeypatch.setattr(crud_agents, "get_agents_by_ids", fake_get_agents_by_ids)
    monkeypatch.setattr(crud_approvals, "list_expired_pending_approvals", fake_list_expired)
    monkeypatch.setattr(crud_approvals, "expire_approval", fake_expire)
    monkeypatch.setattr(crud_approvals, "append_approval_audit", noop_async)
    monkeypatch.setattr(crud_approvals, "mark_approval_resumed", noop_async)
    monkeypatch.setattr(sweeper_mod, "approval_is_selected", fake_is_selected)
    monkeypatch.setattr(sweeper_mod, "lock_identity_reader", noop_async)
    monkeypatch.setattr(sweeper_mod, "reconcile_remediation_approvals", noop_async)
    monkeypatch.setattr(sweeper_mod, "reconcile_undo_approvals", noop_async)
    monkeypatch.setattr(sweeper_mod, "observe_pending_approvals", noop_async)
    monkeypatch.setattr(sweeper_mod, "record_metric", spy_record_metric)

    flipped = asyncio.run(
        sweeper_mod.sweep_expired_approvals(
            _FakeSession(),  # type: ignore[arg-type]
            _FakeResumeQueue(),  # type: ignore[arg-type]
            now=now,
            limit=100,
        )
    )

    assert flipped == 5
    # Exactly one batched query with deduplicated non-null agent IDs for the entire page.
    assert batch_calls == [[agent_a.id, agent_b.id, missing_agent_id]]
    assert recorded_lifecycle_agents == [
        agent_metric_label("acme-alpha"),
        agent_metric_label("acme-alpha"),
        agent_metric_label("acme-beta"),
        agent_metric_label(None),
        agent_metric_label(None),
    ]


def test_sweeper_reuses_fetched_agents_across_pages_and_stops_at_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 3, 12, 0, 0)
    agent_a = Agent(id=uuid.uuid4(), name="acme-alpha")
    agent_b = Agent(id=uuid.uuid4(), name="acme-beta")

    selected_record = _fake_approval(agent_a.id, expires_at=now - timedelta(minutes=5))
    page1_legacy = _fake_approval(agent_a.id, expires_at=now - timedelta(minutes=4))
    page2_legacy_a = _fake_approval(agent_a.id, expires_at=now - timedelta(minutes=3))
    page2_overflow_b = _fake_approval(agent_b.id, expires_at=now - timedelta(minutes=2))

    pages = [
        [selected_record, page1_legacy],
        [page2_legacy_a, page2_overflow_b],
    ]
    by_id = {r.id: r for p in pages for r in p}
    page_idx = 0
    batch_calls: list[list[uuid.UUID]] = []
    selected_checks: list[uuid.UUID] = []

    async def fake_list_expired(_session: Any, **_kwargs: Any) -> list[Approval]:
        nonlocal page_idx
        out = pages[page_idx] if page_idx < len(pages) else []
        page_idx += 1
        return out

    async def fake_get_agents_by_ids(
        _session: Any, agent_ids: list[uuid.UUID]
    ) -> dict[uuid.UUID, Agent]:
        batch_calls.append(list(agent_ids))
        known = {agent_a.id: agent_a, agent_b.id: agent_b}
        return {aid: known[aid] for aid in agent_ids if aid in known}

    async def fake_is_selected(_session: Any, record: Approval, **_kwargs: Any) -> bool:
        selected_checks.append(record.id)
        return record.id == selected_record.id

    async def noop_async(*_args: Any, **_kwargs: Any) -> None:
        return None

    async def fake_expire(_session: Any, approval_id: uuid.UUID) -> Approval:
        return by_id[approval_id]

    class _FakeSession:
        async def commit(self) -> None:
            return None

        async def rollback(self) -> None:
            return None

        async def get(self, _model: Any, approval_id: uuid.UUID, **_kwargs: Any) -> Approval | None:
            return by_id.get(approval_id)

    class _FakeResumeQueue:
        async def enqueue(self, _turn: Any, **_kwargs: Any) -> str:
            return "1-0"

    monkeypatch.setattr(crud_agents, "get_agents_by_ids", fake_get_agents_by_ids)
    monkeypatch.setattr(crud_approvals, "list_expired_pending_approvals", fake_list_expired)
    monkeypatch.setattr(crud_approvals, "expire_approval", fake_expire)
    monkeypatch.setattr(crud_approvals, "append_approval_audit", noop_async)
    monkeypatch.setattr(crud_approvals, "mark_approval_resumed", noop_async)
    monkeypatch.setattr(sweeper_mod, "approval_is_selected", fake_is_selected)
    monkeypatch.setattr(sweeper_mod, "lock_identity_reader", noop_async)
    monkeypatch.setattr(sweeper_mod, "reconcile_remediation_approvals", noop_async)
    monkeypatch.setattr(sweeper_mod, "reconcile_undo_approvals", noop_async)
    monkeypatch.setattr(sweeper_mod, "observe_pending_approvals", noop_async)

    flipped = asyncio.run(
        sweeper_mod.sweep_expired_approvals(
            _FakeSession(),  # type: ignore[arg-type]
            _FakeResumeQueue(),  # type: ignore[arg-type]
            now=now,
            limit=2,
        )
    )

    assert flipped == 2
    # Page 1 fetches agent_a; page 2 fetches only the newly seen agent_b (never re-fetches agent_a).
    assert batch_calls == [[agent_a.id], [agent_b.id]]
    # Page 2 stops classifying once limit=2 legacy items are collected (never classifies overflow).
    assert page2_overflow_b.id not in selected_checks


# --------------------------------------------------------------------------- #
# 3. ResumeReconciler dead-letter deduplication and batched pre-filter
# --------------------------------------------------------------------------- #


def _dead_letter_fields(approval_id: uuid.UUID, dead_lettered_at: datetime) -> dict[str, str]:
    turn = QueuedTurn(
        event_id=resume_event_id(approval_id),
        conversation_id="th-dl",
        author="system",
        text="approval resolved",
        reply_handle=ReplyHandle(kind="slack", channel="C0EXAMPLE1", placeholder="p-1"),
        received_at=datetime.now(UTC).isoformat(),
    )
    return {
        "payload": turn.model_dump_json(),
        "dl_dead_lettered_at": dead_lettered_at.replace(tzinfo=UTC).isoformat(),
    }


def test_reopen_dead_lettered_resumes_deduplicates_and_prefilters_in_one_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    base = datetime(2026, 12, 3, 12, 0, 0)
    eligible_id = uuid.uuid4()
    stale_id = uuid.uuid4()
    already_open_id = uuid.uuid4()

    entries = [
        # Duplicate graveyard entries for eligible_id: older then newer timestamp.
        ("1-0", _dead_letter_fields(eligible_id, base - timedelta(minutes=10))),
        ("2-0", _dead_letter_fields(eligible_id, base - timedelta(minutes=1))),
        # Stale graveyard entry: approval's resumed_at is newer than dead_lettered_at.
        ("3-0", _dead_letter_fields(stale_id, base - timedelta(minutes=30))),
        # Already reopened (resumed_at IS NULL), so omitted from SELECT result.
        ("4-0", _dead_letter_fields(already_open_id, base - timedelta(minutes=2))),
        # Malformed entry: ignored before touching DB.
        (
            "5-0",
            {"payload": "not-json", "dl_dead_lettered_at": base.replace(tzinfo=UTC).isoformat()},
        ),
    ]

    session_enters = 0
    executed_selects: list[Any] = []
    reopen_calls: list[tuple[uuid.UUID, datetime]] = []

    class _FakeResult:
        def all(self) -> list[tuple[uuid.UUID, datetime]]:
            return [
                (eligible_id, base - timedelta(minutes=5)),
                (stale_id, base - timedelta(minutes=2)),
            ]

    class _FakeSession:
        async def __aenter__(self) -> _FakeSession:
            nonlocal session_enters
            session_enters += 1
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def execute(self, stmt: Any) -> _FakeResult:
            executed_selects.append(stmt)
            return _FakeResult()

    class _FakeQueue:
        async def read_dead_letter(self, *, count: int) -> list[tuple[str, dict[str, str]]]:
            del count
            return entries

    async def fake_reopen(
        _session: Any, approval_id: uuid.UUID, *, dead_lettered_after: datetime
    ) -> bool:
        reopen_calls.append((approval_id, dead_lettered_after))
        return True

    monkeypatch.setattr(reconciler_mod.crud_approvals, "reopen_dead_lettered_resume", fake_reopen)

    reconciler = ResumeReconciler(
        lambda: _FakeSession(),  # type: ignore[arg-type]
        _FakeQueue(),  # type: ignore[arg-type]
        interval_seconds=30,
        grace_seconds=0,
        batch_limit=100,
    )
    reopened = asyncio.run(reconciler.reopen_dead_lettered_resumes())

    assert reopened == 1
    # One session and one batched SELECT across all graveyard entries.
    assert session_enters == 1
    assert len(executed_selects) == 1
    # Only eligible_id triggers an UPDATE, using its latest dead_lettered_at timestamp.
    assert reopen_calls == [(eligible_id, base - timedelta(minutes=1))]


def test_reopen_dead_lettered_resumes_skips_session_when_no_valid_resume_entries() -> None:
    session_enters = 0

    class _FailIfOpenedSession:
        async def __aenter__(self) -> _FailIfOpenedSession:
            nonlocal session_enters
            session_enters += 1
            raise AssertionError("should not open a DB session without valid resume entries")

        async def __aexit__(self, *_args: object) -> None:
            return None

    class _FakeQueue:
        async def read_dead_letter(self, *, count: int) -> list[tuple[str, dict[str, str]]]:
            del count
            return [("1-0", {"payload": "bad"}), ("2-0", {})]

    reconciler = ResumeReconciler(
        lambda: _FailIfOpenedSession(),  # type: ignore[arg-type]
        _FakeQueue(),  # type: ignore[arg-type]
        interval_seconds=30,
        grace_seconds=0,
        batch_limit=100,
    )
    assert asyncio.run(reconciler.reopen_dead_lettered_resumes()) == 0
    assert session_enters == 0
