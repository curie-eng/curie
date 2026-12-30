"""List each in-force cron hook and its scheduled and manual histories (#4010).

The ranking matches the worker cron loop: prod outranks dev, then the newest
active deployment. Declarations are read from that version's bundle. ``hook_runs``
supplies the newest slot of each source for a name the bundle still declares.

Pause and resume also accept an explicit webhook wake name (ADR 0274 decision 3
and package 4; ``docs/interfaces/triggers/INTERFACE.md`` "Declared webhook wake
contract (ADR 0274)"). Pause refuses new wake admission under the same lock the
wake route takes. Resuming a wake owes no catch up: a later connector poll wakes
fresh work, so the listing stays cron only.
"""

from __future__ import annotations

import tempfile
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, cast, get_args

from fastapi import APIRouter, Depends, HTTPException, status
from plugin_format import TriggerDeclaration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.concurrency import run_in_threadpool

from curie_api.crud import agents as crud_agents
from curie_api.schemas.schedules import (
    AgentSchedulesOut,
    HookRunReason,
    ScheduleControlOut,
    ScheduleHookOut,
    ScheduleListOut,
    ScheduleOutcome,
)

from .. import bundles
from ..auth import CallerTenantDep, require_administrator
from ..config import get_settings
from ..db import SCHEMA
from ..deps import SessionDep, StoreDep
from ..storage import ObjectStore

_OUTCOMES: dict[str, ScheduleOutcome] = {
    "ran": "ran",
    "deferred": "deferred",
    "skipped": "skipped",
    "blocked": "blocked",
    "reclaimed": "reclaimed",
    "failed": "failed",
}

router = APIRouter(
    prefix="/schedules",
    tags=["schedules"],
    dependencies=[Depends(require_administrator)],
)

_UNREADABLE = "stored bundle could not be read"

_IN_FORCE_SQL = """
SELECT DISTINCT ON (a.id)
       a.id AS agent_id,
       a.name AS agent_name,
       v.bundle_ref AS bundle_ref
FROM {schema}.agents a
JOIN {schema}.deployments d ON d.agent_id = a.id AND d.status = 'active'
JOIN {schema}.agent_versions v ON v.id = d.version_id AND v.agent_id = a.id
{where}
ORDER BY a.id, (d.environment = 'prod') DESC, d.deployed_at DESC, d.id DESC
"""

_LATEST_SQL = """
SELECT DISTINCT ON (name, source)
       name, source, slot_utc, outcome, reason
FROM {schema}.hook_runs
WHERE agent_id = :agent_id
ORDER BY name, source, slot_utc DESC
"""

_PAUSED_SQL = """
SELECT name FROM {schema}.schedule_controls
WHERE agent_id = :agent_id AND paused_at IS NOT NULL
"""

# Match the worker's per agent and hook admission lock. The lock and state
# change share one transaction, so a pause cannot race an admitted fire.
_LOCK_SQL = """
SELECT pg_advisory_xact_lock(hashtextextended(CAST(:agent_id AS text) || ':' || :name, 0))
"""

_PAUSE_SQL = """
INSERT INTO {schema}.schedule_controls (agent_id, name, paused_at, resume_from)
VALUES (:agent_id, :name, now(), NULL)
ON CONFLICT (agent_id, name) DO UPDATE
SET paused_at = COALESCE(schedule_controls.paused_at, now()),
    resume_from = schedule_controls.resume_from,
    generation = schedule_controls.generation
        + CASE WHEN schedule_controls.paused_at IS NULL THEN 1 ELSE 0 END
"""

_RESUME_SQL = """
UPDATE {schema}.schedule_controls
SET resume_from = CASE WHEN paused_at IS NULL THEN resume_from
                       WHEN resume_from IS NULL THEN paused_at
                       ELSE LEAST(resume_from, paused_at) END,
    paused_at = NULL,
    generation = generation + CASE WHEN paused_at IS NOT NULL THEN 1 ELSE 0 END
WHERE agent_id = :agent_id AND name = :name
"""

# A wake has no schedule to catch up on (ADR 0274 decision 3): resuming clears
# the pause and any stale catch up horizon, and bumps the generation only when
# the hook was paused, exactly as the cron resume does.
_WAKE_RESUME_SQL = """
UPDATE {schema}.schedule_controls
SET resume_from = NULL,
    paused_at = NULL,
    generation = generation + CASE WHEN paused_at IS NOT NULL THEN 1 ELSE 0 END
WHERE agent_id = :agent_id AND name = :name
"""


def _cron_hooks(raw: list[Any]) -> list[tuple[str, str, str]]:
    found: list[tuple[str, str, str]] = []
    for item in raw:
        if not isinstance(item, dict) or item.get("type") != "cron":
            continue
        name = item.get("name")
        schedule = item.get("schedule")
        if not isinstance(name, str) or not name.strip():
            continue
        if not isinstance(schedule, str) or not schedule.strip():
            continue
        timezone = item.get("timezone")
        zone = timezone.strip() if isinstance(timezone, str) and timezone.strip() else "UTC"
        found.append((name.strip(), schedule.strip(), zone))
    found.sort(key=lambda row: row[0])
    return found


@contextmanager
def _extracted(data: bytes) -> Iterator[Path]:
    settings = get_settings()
    with tempfile.TemporaryDirectory() as tmp:
        bundles.extract_and_validate(
            data,
            Path(tmp),
            max_uncompressed_bytes=settings.bundle_max_uncompressed_bytes,
            max_compression_ratio=settings.bundle_max_compression_ratio,
            max_members=settings.bundle_max_members,
        )
        yield Path(tmp)


def read_triggers(data: bytes) -> list[Any]:
    with _extracted(data) as root:
        declared = bundles.read_manifest_triggers(root)
    return declared if isinstance(declared, list) else []


def read_wake_triggers(data: bytes) -> dict[str, TriggerDeclaration]:
    """Explicit wake declarations of a stored bundle, keyed by exact name.

    Raises whenever the bundle or its declarations cannot be read: a wake is
    authority, so a malformed bundle never reads as "no wake declared".
    """

    with _extracted(data) as root:
        return bundles.read_manifest_wake_triggers(root)


def _read_named_triggers(data: bytes) -> tuple[list[Any], dict[str, TriggerDeclaration] | None]:
    """Raw triggers and wake declarations from one extraction.

    The wake half is None when it cannot be read, so a cron name keeps its
    controls even when a sibling declaration is malformed.
    """

    with _extracted(data) as root:
        declared = bundles.read_manifest_triggers(root)
        try:
            wakes: dict[str, TriggerDeclaration] | None = bundles.read_manifest_wake_triggers(root)
        except Exception:  # noqa: BLE001 - decided by the caller from the name
            wakes = None
    return (declared if isinstance(declared, list) else []), wakes


async def resolve_agent(
    session: AsyncSession, raw: str, *, tenant_id: uuid.UUID | None
) -> Any:
    parsed: uuid.UUID | None
    try:
        parsed = uuid.UUID(raw)
    except ValueError:
        parsed = None
    agent = (
        await crud_agents.get_agent(session, parsed, tenant_id=tenant_id)
        if parsed is not None
        else None
    )
    if agent is None:
        agent = await crud_agents.get_agent_by_name(session, raw, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")
    return agent


async def _in_force(
    session: AsyncSession,
    agent_id: uuid.UUID | None,
    *,
    tenant_id: uuid.UUID | None,
) -> list[dict[str, Any]]:
    tid = tenant_id
    clauses: list[str] = []
    params: dict[str, Any] = {}
    if tid is not None:
        clauses.append("a.tenant_id = :tenant_id")
        params["tenant_id"] = tid
    if agent_id is not None:
        clauses.append("a.id = :agent_id")
        params["agent_id"] = agent_id
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    statement = text(_IN_FORCE_SQL.format(schema=SCHEMA, where=where))
    rows = (await session.execute(statement, params)).mappings().all()
    return [dict(row) for row in rows]


async def _latest(
    session: AsyncSession, agent_id: uuid.UUID
) -> dict[tuple[str, str], tuple[datetime, str | None, str | None]]:
    statement = text(_LATEST_SQL.format(schema=SCHEMA))
    rows = (await session.execute(statement, {"agent_id": agent_id})).mappings().all()
    latest: dict[tuple[str, str], tuple[datetime, str | None, str | None]] = {}
    for row in rows:
        name = row["name"]
        if isinstance(name, str):
            latest[name, row["source"]] = (row["slot_utc"], row["outcome"], row["reason"])
    return latest


async def _paused(session: AsyncSession, agent_id: uuid.UUID) -> set[str]:
    statement = text(_PAUSED_SQL.format(schema=SCHEMA))
    rows = (await session.execute(statement, {"agent_id": agent_id})).all()
    return {row[0] for row in rows}


async def _hooks_for(
    store: ObjectStore,
    session: AsyncSession,
    agent_id: uuid.UUID,
    bundle_ref: str | None,
) -> tuple[list[ScheduleHookOut], str | None]:
    if bundle_ref is None:
        return [], None
    try:
        data = await store.get(bundle_ref)
        declared = await run_in_threadpool(read_triggers, data)
    except Exception:  # noqa: BLE001 - existing broad catch retained
        return [], _UNREADABLE
    latest = await _latest(session, agent_id)
    paused = await _paused(session, agent_id)
    hooks: list[ScheduleHookOut] = []
    for name, schedule, zone in _cron_hooks(declared):
        slot = latest.get((name, "schedule"))
        last_fire_at = None if slot is None else slot[0]
        last_outcome = None if slot is None else _OUTCOMES.get(slot[1] or "")
        raw_reason = None if slot is None else slot[2]
        if raw_reason is not None and raw_reason not in get_args(HookRunReason):
            raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, "hook run reason is unknown")
        last_reason = cast(HookRunReason | None, raw_reason)
        manual = latest.get((name, "manual"))
        last_manual_fire_at = None if manual is None else manual[0]
        last_manual_outcome = None if manual is None else _OUTCOMES.get(manual[1] or "")
        raw_manual_reason = None if manual is None else manual[2]
        if raw_manual_reason is not None and raw_manual_reason not in get_args(HookRunReason):
            raise HTTPException(status.HTTP_500_INTERNAL_SERVER_ERROR, "hook run reason is unknown")
        last_manual_reason = cast(HookRunReason | None, raw_manual_reason)
        hooks.append(
            ScheduleHookOut(
                name=name,
                trigger="cron",
                schedule=schedule,
                zone=zone,
                last_fire_at=last_fire_at,
                last_outcome=last_outcome,
                last_reason=last_reason,
                last_manual_fire_at=last_manual_fire_at,
                last_manual_outcome=last_manual_outcome,
                last_manual_reason=last_manual_reason,
                paused=name in paused,
            )
        )
    return hooks, None


@router.get("", response_model=ScheduleListOut)
async def list_schedules(
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
    agent: str | None = None,
) -> ScheduleListOut:
    """Cron hooks on each in-force deployment, with separate latest run histories."""

    selected = (
        None if agent is None else await resolve_agent(session, agent, tenant_id=tenant_id)
    )
    rows = await _in_force(
        session, None if selected is None else selected.id, tenant_id=tenant_id
    )
    if selected is not None and not rows:
        return ScheduleListOut(
            schedules=[
                AgentSchedulesOut(
                    agent=selected.name,
                    agent_id=selected.id,
                    bundle_error=None,
                    hooks=[],
                )
            ]
        )
    listed: list[AgentSchedulesOut] = []
    for row in rows:
        hooks, error = await _hooks_for(store, session, row["agent_id"], row["bundle_ref"])
        listed.append(
            AgentSchedulesOut(
                agent=row["agent_name"],
                agent_id=row["agent_id"],
                bundle_error=error,
                hooks=hooks,
            )
        )
    listed.sort(key=lambda item: item.agent)
    return ScheduleListOut(schedules=listed)


async def _named_hook(
    session: AsyncSession,
    store: ObjectStore,
    raw_agent: str,
    name: str,
    *,
    tenant_id: uuid.UUID | None,
) -> tuple[Any, bool]:
    """The agent and whether ``name`` is a wake rather than a cron hook.

    Cron names resolve first, unchanged. Otherwise only an explicit wake
    declaration (ADR 0274) qualifies; an unreadable wake declaration set is the
    same 503 as an unreadable bundle, never a silent 404.
    """
    agent = await resolve_agent(session, raw_agent, tenant_id=tenant_id)
    rows = await _in_force(session, agent.id, tenant_id=tenant_id)
    if not rows or rows[0]["bundle_ref"] is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "schedule not found")
    try:
        data = await store.get(rows[0]["bundle_ref"])
        declared, wakes = await run_in_threadpool(_read_named_triggers, data)
    except Exception as exc:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, _UNREADABLE) from exc
    if name in {hook_name for hook_name, _, _ in _cron_hooks(declared)}:
        return agent, False
    if wakes is None:
        raise HTTPException(status.HTTP_503_SERVICE_UNAVAILABLE, _UNREADABLE)
    if name not in wakes:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "schedule not found")
    return agent, True


async def _change_pause(
    session: AsyncSession,
    store: ObjectStore,
    raw_agent: str,
    name: str,
    *,
    pause: bool,
    tenant_id: uuid.UUID | None,
) -> ScheduleControlOut:
    agent, wake = await _named_hook(session, store, raw_agent, name, tenant_id=tenant_id)
    params = {"agent_id": agent.id, "name": name}
    await session.execute(text(_LOCK_SQL), {"agent_id": str(agent.id), "name": name})
    if pause:
        statement = _PAUSE_SQL
    else:
        statement = _WAKE_RESUME_SQL if wake else _RESUME_SQL
    await session.execute(text(statement.format(schema=SCHEMA)), params)
    await session.commit()
    return ScheduleControlOut(agent=agent.name, name=name, paused=pause)


@router.post("/{agent}/{name}/pause", response_model=ScheduleControlOut)
async def pause_schedule(
    agent: str,
    name: str,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
) -> ScheduleControlOut:
    """Pause a named cron or webhook wake hook without changing its in force bundle."""

    return await _change_pause(session, store, agent, name, pause=True, tenant_id=tenant_id)


@router.post("/{agent}/{name}/resume", response_model=ScheduleControlOut)
async def resume_schedule(
    agent: str,
    name: str,
    session: SessionDep,
    store: StoreDep,
    tenant_id: CallerTenantDep,
) -> ScheduleControlOut:
    """Resume a named hook: a cron hook gets one bounded catch up, a wake none."""

    return await _change_pause(session, store, agent, name, pause=False, tenant_id=tenant_id)
