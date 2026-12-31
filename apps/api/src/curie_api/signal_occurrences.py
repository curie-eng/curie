"""Minimal durable normalized signal occurrences (ADR 0312, #6380).

The occurrence row is written after source and actor authority checks and
before team matching. It records the normalized envelope, source references and
evidence links -- never tracker issue content -- and is deduplicated by the
seven-column event key. Writing it never replaces or suppresses the existing
admission path: callers keep their own request ids, receipts, observations and
WorkItem identity.

The row is durable independently of the admission transaction. ``record_*``
commits the occurrence through its own short transaction when the caller's
session is bound to an async engine, so a later admission deferral or refusal
(including legacy base-label reconciliation and scheduled settlement
rollback) cannot roll the verified occurrence back. This is the commit
boundary for callers that own a longer transaction.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import uuid
import weakref
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .db import create_transient_engine
from .models import SignalOccurrence

logger = logging.getLogger(__name__)

TRACKER_ISSUE_SELECTED = "tracker.issue_selected"
CI_SCHEDULED_TEST_FAILURE = "ci.scheduled_test_failure"
TRACKER_SIGNAL_FAMILY = "tracker"
CI_SIGNAL_FAMILY = "ci"
TRACKER_SCHEMA_VERSION = "1"
CI_SCHEMA_VERSION = "1"
# Non-null sentinel for signals that have no sub-result.
NO_SUB_RESULT = ""


def _segments(*parts: str) -> str:
    return "/".join(quote(part, safe="") for part in parts)


def tracker_issue_logical_work_key(
    issue: Any = None,
    *,
    kind: str | None = None,
    host: str | None = None,
    scope_id: str | None = None,
    issue_id: str | None = None,
) -> str:
    """Stable tracker-qualified issue identity (the existing WorkItem key)."""

    if issue is not None:
        kind, host, scope_id, issue_id = (
            issue.kind,
            issue.host,
            issue.scope_id,
            issue.issue_id,
        )
    if kind is None or host is None or scope_id is None or issue_id is None:
        raise ValueError("tracker issue identity is required")
    return f"tracker-issue:v1:{_segments(str(kind), str(host), str(scope_id), str(issue_id))}"


# A shorter alias used by callers and tests.
logical_work_key = tracker_issue_logical_work_key


def _iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.isoformat() + "Z"
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def tracker_selection_envelope(
    *,
    source_system_kind: str,
    source_host: str,
    resource_native_id: str,
    subject_native_id: str,
    provider_event_id: str,
    occurred_at: datetime | None,
    label: str,
    logical_key: str,
    actor_id: str | None = None,
    actor_login: str | None = None,
    display_key: str | None = None,
    evidence_links: Sequence[str] = (),
) -> dict[str, Any]:
    """The versioned normalized envelope for tracker.issue_selected."""

    actor = (
        {"id": actor_id, "login": actor_login or ""}
        if actor_id is not None
        else None
    )
    links = list(evidence_links)
    return {
        "signal_key": TRACKER_ISSUE_SELECTED,
        "schema_version": TRACKER_SCHEMA_VERSION,
        "state": "selected",
        "source_system_kind": source_system_kind,
        "source_host": source_host,
        "resource_native_id": resource_native_id,
        "subject_native_id": subject_native_id,
        "provider_event_id": provider_event_id,
        "sub_result_key": NO_SUB_RESULT,
        "logical_work_key": logical_key,
        "occurred_at": _iso(occurred_at),
        "actor": actor,
        "label": label,
        "evidence_links": links,
        "source": {
            "system_kind": source_system_kind,
            "host": source_host,
            "resource_native_id": resource_native_id,
            "subject_native_id": subject_native_id,
            "display_key": display_key,
        },
        "occurrence": {
            "provider_event_id": provider_event_id,
            "sub_result_key": NO_SUB_RESULT,
            "occurred_at": _iso(occurred_at),
        },
    }


def scheduled_failure_envelope(
    *,
    source_system_kind: str,
    source_host: str,
    resource_native_id: str,
    subject_native_id: str,
    provider_event_id: str,
    sub_result_key: str,
    occurred_at: datetime | None,
    logical_key: str,
    wrapper_workflow_id: int,
    wrapper_run_id: int,
    wrapper_attempt: int,
    cron: str,
    target_ref: str,
    child_workflow_id: int,
    child_run_id: int,
    child_attempt: int,
    job: str,
    assertion: str,
    head_sha: str,
    evidence_links: Sequence[str] = (),
) -> dict[str, Any]:
    """The versioned normalized envelope for ci.scheduled_test_failure."""

    links = list(evidence_links)
    return {
        "signal_key": CI_SCHEDULED_TEST_FAILURE,
        "schema_version": CI_SCHEMA_VERSION,
        "state": "failed",
        "source_system_kind": source_system_kind,
        "source_host": source_host,
        "resource_native_id": resource_native_id,
        "subject_native_id": subject_native_id,
        "provider_event_id": provider_event_id,
        "sub_result_key": sub_result_key,
        "logical_work_key": logical_key,
        "occurred_at": _iso(occurred_at),
        "wrapper_workflow_id": wrapper_workflow_id,
        "wrapper_run_id": wrapper_run_id,
        "wrapper_attempt": wrapper_attempt,
        "cron": cron,
        "target_ref": target_ref,
        "child_workflow_id": child_workflow_id,
        "child_run_id": child_run_id,
        "child_attempt": child_attempt,
        "job": job,
        "assertion": assertion,
        "head_sha": head_sha,
        "evidence_links": links,
        "source": {
            "system_kind": source_system_kind,
            "host": source_host,
            "resource_native_id": resource_native_id,
            "subject_native_id": subject_native_id,
        },
        "occurrence": {
            "provider_event_id": provider_event_id,
            "sub_result_key": sub_result_key,
            "occurred_at": _iso(occurred_at),
        },
    }


# Bound the number of extra occurrence connections one event loop may hold,
# so a burst of callers never opens an unbounded number of database sessions.
_OCCURRENCE_CONCURRENCY = 8
_OCCURRENCE_LIMITS: weakref.WeakKeyDictionary[
    asyncio.AbstractEventLoop, asyncio.Semaphore
] = weakref.WeakKeyDictionary()


def _async_engine(session: AsyncSession) -> AsyncEngine | None:
    bind = getattr(session, "bind", None)
    if bind is None:
        try:
            bind = session.get_bind()
        except Exception:  # noqa: BLE001 - fall back to the caller's transaction
            return None
    if isinstance(bind, AsyncEngine):
        return bind
    engine = getattr(bind, "engine", None)
    if isinstance(engine, AsyncEngine):
        return engine
    return None


def _occurrence_limit() -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    limit = _OCCURRENCE_LIMITS.get(loop)
    if limit is None:
        limit = asyncio.Semaphore(_OCCURRENCE_CONCURRENCY)
        _OCCURRENCE_LIMITS[loop] = limit
    return limit


async def _commit_independently(
    session: AsyncSession, insert_values: dict[str, Any]
) -> bool:
    """Commit one occurrence through a short-lived independent connection.

    The caller's session may already hold a connection from a small bounded
    pool and admission locks, so checking out a second connection from that
    same pool could starve every caller. This path instead opens one
    short-lived NullPool connection, bounded per event loop, commits, and
    closes it before returning.
    """

    async def _insert(target: AsyncSession) -> bool:
        result = await target.execute(
            insert(SignalOccurrence)
            .values(**insert_values)
            .on_conflict_do_nothing(constraint="signal_occurrences_event_key")
            .returning(SignalOccurrence.id)
        )
        return result.scalar_one_or_none() is not None

    source = _async_engine(session)
    if source is None:
        return await _insert(session)
    async with _occurrence_limit():
        engine = create_transient_engine(source.url)
        try:
            async with async_sessionmaker(engine, expire_on_commit=False)() as durable:
                inserted = await _insert(durable)
                await durable.commit()
                return inserted
        finally:
            await engine.dispose()


async def record_occurrence(
    session: AsyncSession,
    *,
    signal_family: str,
    signal_key: str,
    schema_version: str,
    source_system_kind: str,
    source_host: str,
    resource_native_id: str,
    subject_native_id: str,
    provider_event_id: str,
    sub_result_key: str = NO_SUB_RESULT,
    state: str,
    occurred_at: datetime | None = None,
    logical_work_key: str,
    envelope: Mapping[str, Any] | None = None,
    source_references: Sequence[Mapping[str, Any]] = (),
    evidence_links: Sequence[str] = (),
    connection_provenance: Mapping[str, Any] | None = None,
    commit: bool = True,
) -> bool:
    """Insert one occurrence idempotently; return True when this call inserted it.

    The occurrence is written through its own committed transaction when
    ``commit`` is true and the session exposes an async engine, preserving it
    across a caller rollback. A duplicate event key is a no-op and never
    suppresses the caller's admission path.
    """

    if sub_result_key is None:
        raise ValueError("sub_result_key must be non-null; use NO_SUB_RESULT")
    values: dict[str, Any] = {
        "id": uuid.uuid4(),
        "signal_family": signal_family,
        "signal_key": signal_key,
        "schema_version": schema_version,
        "source_system_kind": source_system_kind,
        "source_host": source_host,
        "resource_native_id": resource_native_id,
        "subject_native_id": subject_native_id,
        "provider_event_id": provider_event_id,
        "sub_result_key": sub_result_key,
        "state": state,
        "occurred_at": occurred_at,
        "logical_work_key": logical_work_key,
        "envelope": dict(envelope or {}),
        "source_references": [dict(item) for item in source_references],
        "evidence_links": list(evidence_links),
        "connection_provenance": dict(connection_provenance or {}),
    }

    if commit:
        return await _commit_independently(session, values)

    async def _insert(target: AsyncSession) -> bool:
        result = await target.execute(
            insert(SignalOccurrence)
            .values(**values)
            .on_conflict_do_nothing(constraint="signal_occurrences_event_key")
            .returning(SignalOccurrence.id)
        )
        return result.scalar_one_or_none() is not None

    return await _insert(session)


async def record_tracker_selection(
    session: AsyncSession,
    *,
    issue: Any = None,
    label: str,
    provider_event_id: str | None = None,
    event_id: str | None = None,
    occurred_at: datetime | None = None,
    actor_id: str | None = None,
    actor_login: str | None = None,
    actor: Any = None,
    issue_url: str | None = None,
    evidence_url: str | None = None,
    display_key: str | None = None,
    connection_provenance: Mapping[str, Any] | None = None,
    source_system_kind: str | None = None,
    source_host: str | None = None,
    resource_native_id: str | None = None,
    subject_native_id: str | None = None,
    commit: bool = True,
) -> bool:
    """Normalize one verified tracker label selection into a durable occurrence."""

    if issue is not None:
        source_system_kind = issue.kind
        source_host = issue.host
        resource_native_id = issue.scope_id
        subject_native_id = issue.issue_id
        if display_key is None:
            display_key = getattr(issue, "display_key", None)
    if (
        source_system_kind is None
        or source_host is None
        or resource_native_id is None
        or subject_native_id is None
    ):
        raise ValueError("tracker issue identity is required")
    resolved_event = provider_event_id if provider_event_id is not None else event_id
    if not resolved_event:
        raise ValueError("a canonical tracker label event id is required")
    if actor is not None:
        actor_id = actor_id if actor_id is not None else getattr(actor, "id", None)
        actor_login = actor_login if actor_login is not None else getattr(actor, "login", None)
    links: list[str] = []
    if issue_url:
        links.append(issue_url)
    if evidence_url and evidence_url not in links:
        links.append(evidence_url)
    key = tracker_issue_logical_work_key(
        kind=source_system_kind,
        host=source_host,
        scope_id=resource_native_id,
        issue_id=subject_native_id,
    )
    source_references = [
        {
            "kind": "tracker_issue",
            "provider_kind": source_system_kind,
            "host": source_host,
            "scope_id": resource_native_id,
            "issue_id": subject_native_id,
            "display_key": display_key,
            "url": issue_url,
        }
    ]
    envelope = tracker_selection_envelope(
        source_system_kind=source_system_kind,
        source_host=source_host,
        resource_native_id=resource_native_id,
        subject_native_id=subject_native_id,
        provider_event_id=str(resolved_event),
        occurred_at=occurred_at,
        label=label,
        logical_key=key,
        actor_id=actor_id,
        actor_login=actor_login,
        display_key=display_key,
        evidence_links=links,
    )
    return await record_occurrence(
        session,
        signal_family=TRACKER_SIGNAL_FAMILY,
        signal_key=TRACKER_ISSUE_SELECTED,
        schema_version=TRACKER_SCHEMA_VERSION,
        source_system_kind=str(source_system_kind),
        source_host=str(source_host),
        resource_native_id=str(resource_native_id),
        subject_native_id=str(subject_native_id),
        provider_event_id=str(resolved_event),
        sub_result_key=NO_SUB_RESULT,
        state="selected",
        occurred_at=occurred_at,
        logical_work_key=key,
        envelope=envelope,
        source_references=source_references,
        evidence_links=links,
        connection_provenance=connection_provenance,
        commit=commit,
    )


def scheduled_sub_result_key(
    admission: Any,
) -> str:
    """A bounded, unambiguous identity for one failed sub-result in a run.

    The raw job and assertion text stay in the normalized envelope. The B-tree
    uniqueness key carries only a SHA-256 digest of their canonical JSON
    serialization, so an arbitrarily long annotation cannot exceed the
    PostgreSQL index entry limit and abort admission.
    """

    child = admission.child
    failing = admission.failing_test
    payload = json.dumps(
        {
            "child_workflow_id": child.workflow_id,
            "child_run_id": child.run_id,
            "child_attempt": child.attempt,
            "job": failing.job,
            "assertion": failing.assertion,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return "sha256:" + hashlib.sha256(payload.encode("utf-8")).hexdigest()


async def record_scheduled_test_failure(
    session: AsyncSession,
    *,
    admission: Any,
    installation_id: int | None = None,
    agent_id: uuid.UUID | None = None,
    binding_id: uuid.UUID | None = None,
    occurred_at: datetime | None = None,
    evidence_links: Sequence[str] | None = None,
    connection_provenance: Mapping[str, Any] | None = None,
    commit: bool = True,
) -> bool:
    """Normalize one eligible scheduled test failure into a durable occurrence.

    The default commits independently of the caller's transaction, so an
    admission or settlement rollback cannot erase a verified occurrence.
    """

    repository = admission.repository
    wrapper = admission.wrapper
    child = admission.child
    failing = admission.failing_test
    if evidence_links is None:
        links: list[str] = []
        if getattr(repository, "path", None):
            base = f"https://{repository.host}/{repository.path}".rstrip("/")
            links.append(f"{base}/actions/runs/{wrapper.run_id}")
            links.append(f"{base}/actions/runs/{child.run_id}")
        evidence_links = links
    provider_event_id = str(wrapper.run_id)
    sub_result_key = scheduled_sub_result_key(admission)
    key = admission.work_item_key
    provenance = dict(connection_provenance or {})
    if installation_id is not None:
        provenance.setdefault("code_host_installation_id", installation_id)
    if agent_id is not None:
        provenance.setdefault("agent_id", str(agent_id))
    if binding_id is not None:
        provenance.setdefault("binding_id", str(binding_id))
    envelope = scheduled_failure_envelope(
        source_system_kind=repository.kind,
        source_host=repository.host,
        resource_native_id=repository.project_id,
        subject_native_id=key,
        provider_event_id=provider_event_id,
        sub_result_key=sub_result_key,
        occurred_at=occurred_at,
        logical_key=key,
        wrapper_workflow_id=wrapper.workflow_id,
        wrapper_run_id=wrapper.run_id,
        wrapper_attempt=wrapper.attempt,
        cron=wrapper.cron,
        target_ref=admission.target_ref,
        child_workflow_id=child.workflow_id,
        child_run_id=child.run_id,
        child_attempt=child.attempt,
        job=failing.job,
        assertion=failing.assertion,
        head_sha=admission.head_sha,
        evidence_links=evidence_links,
    )
    source_references = [
        {
            "kind": "github_scheduled_run",
            "provider_kind": repository.kind,
            "host": repository.host,
            "repository_project_id": repository.project_id,
            "wrapper_workflow_id": wrapper.workflow_id,
            "wrapper_run_id": wrapper.run_id,
            "child_workflow_id": child.workflow_id,
            "child_run_id": child.run_id,
        }
    ]
    return await record_occurrence(
        session,
        signal_family=CI_SIGNAL_FAMILY,
        signal_key=CI_SCHEDULED_TEST_FAILURE,
        schema_version=CI_SCHEMA_VERSION,
        source_system_kind=repository.kind,
        source_host=repository.host,
        resource_native_id=repository.project_id,
        subject_native_id=key,
        provider_event_id=provider_event_id,
        sub_result_key=sub_result_key,
        state="failed",
        occurred_at=occurred_at,
        logical_work_key=key,
        envelope=envelope,
        source_references=source_references,
        evidence_links=evidence_links,
        connection_provenance=provenance,
        commit=commit,
    )


__all__ = [
    "CI_SCHEMA_VERSION",
    "CI_SCHEDULED_TEST_FAILURE",
    "CI_SIGNAL_FAMILY",
    "NO_SUB_RESULT",
    "TRACKER_ISSUE_SELECTED",
    "TRACKER_SCHEMA_VERSION",
    "TRACKER_SIGNAL_FAMILY",
    "SignalOccurrence",
    "logical_work_key",
    "record_occurrence",
    "record_scheduled_test_failure",
    "record_tracker_selection",
    "scheduled_failure_envelope",
    "scheduled_sub_result_key",
    "tracker_issue_logical_work_key",
    "tracker_selection_envelope",
]
