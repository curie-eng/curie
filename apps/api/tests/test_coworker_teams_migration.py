"""Migrations 0213 and 0214: co-worker teams, work types, triggers, and work-item links (ADR 0307).

Real Postgres, driven through Alembic from revision 0212 through 0214, plus
invalid-index retry recovery, delete-agent lock contention, ORM round-trip
checks, and the full constraint rejection matrix asserting exact constraint
names.
"""

from __future__ import annotations

import asyncio
import threading
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any

import asyncpg
import pytest
from _migration_support import (
    IsolatedMigrationDb,
    alembic_config,
    column_names,
    constraint_exists,
    sql_dicts,
    sql_rows,
    stamped_revision,
)
from alembic import command
from alembic.script import ScriptDirectory
from curie_api.config import get_settings
from curie_api.models import (
    CoworkerTeam,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    CoworkerTeamOwner,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    WorkItem,
)
from curie_api.schema_compat import current_revision
from sqlalchemy import make_url, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

BELOW = "0212"
REV_DDL = "0213"
REV_VALIDATE = "0214"
STAMP = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)
BOUND_SECONDS = 15.0

NEW_TABLES = (
    "coworker_teams",
    "coworker_team_owners",
    "coworker_team_members",
    "coworker_team_scopes",
    "coworker_work_types",
    "coworker_work_type_triggers",
    "coworker_team_backfill_state",
)

NEW_WORK_ITEM_COLUMNS = {
    "team_id",
    "work_type_id",
    "work_type_source",
    "autonomy_level_at_intake",
}

WORK_ITEM_CONSTRAINTS = (
    "work_items_work_type_source_ck",
    "work_items_autonomy_level_at_intake_ck",
    "work_items_work_type_pair_ck",
    "work_items_team_id_fkey",
    "work_items_tenant_team_fkey",
    "work_items_team_work_type_fkey",
)


def _existing_new_tables() -> set[str]:
    rows = sql_rows("SELECT tablename FROM pg_tables WHERE schemaname = 'curie'")
    return {str(row[0]) for row in rows} & set(NEW_TABLES)


def _work_item_constraint_validity() -> dict[str, bool]:
    rows = sql_dicts(
        "SELECT c.conname, c.convalidated "
        "FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = 'curie' AND t.relname = 'work_items' "
        "AND c.conname = ANY(:names)",
        {"names": list(WORK_ITEM_CONSTRAINTS)},
    )
    return {str(row["conname"]): bool(row["convalidated"]) for row in rows}


def _scheduled_item_terminal_ck_valid() -> bool:
    rows = sql_rows(
        "SELECT c.convalidated "
        "FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = 'curie' AND t.relname = 'factory_scheduled_items' "
        "AND c.conname = 'factory_scheduled_items_terminal_ck'"
    )
    assert len(rows) == 1
    return bool(rows[0][0])


def _index_validity(index_name: str) -> bool | None:
    rows = sql_rows(
        "SELECT i.indisvalid "
        "FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'curie' AND c.relname = :name",
        {"name": index_name},
    )
    return bool(rows[0][0]) if rows else None


def _pg_error_detail(exc: IntegrityError) -> tuple[str | None, str | None]:
    orig = exc.orig
    cause = getattr(orig, "__cause__", orig)
    constraint = getattr(cause, "constraint_name", None)
    column = getattr(cause, "column_name", None)
    return (
        str(constraint) if constraint is not None else None,
        str(column) if column is not None else None,
    )


def _assert_rejected(
    action: Callable[[], Any],
    *,
    constraint: str | None = None,
    not_null_column: str | None = None,
) -> None:
    with pytest.raises(IntegrityError) as caught:
        action()
    actual_constraint, actual_column = _pg_error_detail(caught.value)
    if constraint is not None:
        assert actual_constraint == constraint, (
            f"expected constraint {constraint!r}, got {actual_constraint!r} "
            f"(column={actual_column!r}): {caught.value}"
        )
    if not_null_column is not None:
        assert actual_column == not_null_column, (
            f"expected NOT NULL on column {not_null_column!r}, got {actual_column!r} "
            f"(constraint={actual_constraint!r}): {caught.value}"
        )


def _tenant(label: str | None = None) -> uuid.UUID:
    tenant_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.tenants (id, deployment_id, status) VALUES (:id, :dep, 'active')",
        {"id": tenant_id, "dep": label or f"acme-tenant-{tenant_id.hex[:8]}"},
    )
    return tenant_id


def _principal(tenant_id: uuid.UUID, subject: str | None = None) -> uuid.UUID:
    principal_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.principals "
        "(id, tenant_id, idp_issuer, idp_subject, type, status, display_name) "
        "VALUES (:id, :tenant, 'https://idp.example.com', :sub, 'human', 'active', 'Acme Owner')",
        {"id": principal_id, "tenant": tenant_id, "sub": subject or f"sub-{principal_id.hex[:8]}"},
    )
    return principal_id


def _agent(tenant_id: uuid.UUID, name: str | None = None) -> uuid.UUID:
    agent_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, tenant_id, name) VALUES (:id, :tenant, :name)",
        {"id": agent_id, "tenant": tenant_id, "name": name or f"acme-bot-{agent_id.hex[:8]}"},
    )
    return agent_id


def _team(tenant_id: uuid.UUID | None, **overrides: Any) -> uuid.UUID:
    team_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": team_id,
        "tenant_id": tenant_id,
        "slug": f"acme-team-{team_id.hex[:8]}",
        "name": "Acme Delivery",
        "memory_scope_key": f"team:{team_id}",
    } | overrides
    sql_rows(
        f"INSERT INTO curie.coworker_teams ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(team_id))


def _work_type(tenant_id: uuid.UUID, team_id: uuid.UUID, **overrides: Any) -> uuid.UUID:
    work_type_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": work_type_id,
        "team_id": team_id,
        "tenant_id": tenant_id,
        "slug": f"wt-{work_type_id.hex[:8]}",
        "name": "Selected issue",
        "objective": "Implement the requested change.",
        "acceptable_result": "A reviewed pull request with passing checks.",
        "admission_mode": "allow",
        "admission_rule": "Admit issues carrying the trigger label.",
    } | overrides
    sql_rows(
        f"INSERT INTO curie.coworker_work_types ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(work_type_id))


def _trigger(
    tenant_id: uuid.UUID,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    *,
    trigger_kind: str = "label",
    **overrides: Any,
) -> uuid.UUID:
    trigger_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": trigger_id,
        "tenant_id": tenant_id,
        "team_id": team_id,
        "work_type_id": work_type_id,
        "trigger_kind": trigger_kind,
    } | overrides
    sql_rows(
        f"INSERT INTO curie.coworker_work_type_triggers ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(trigger_id))


def _work_item(
    agent_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
    issue_num: int,
    **overrides: Any,
) -> uuid.UUID:
    item_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": item_id,
        "tenant_id": tenant_id,
        "tracker_kind": "github",
        "tracker_host": "github.com",
        "tracker_scope_id": "101",
        "tracker_issue_id": str(issue_num),
        "code_host_kind": "github",
        "code_host_host": "github.com",
        "repository_project_id": "101",
        "code_host_installation_id": 202,
        "agent_id": agent_id,
        "repository_path": "acme-corp/acme-bot",
        "conversation_id": f"conv-{item_id.hex[:8]}",
    } | overrides
    sql_rows(
        f"INSERT INTO curie.work_items ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(item_id))


def _scheduled_item(
    agent_id: uuid.UUID,
    *,
    key: str,
    work_item_id: uuid.UUID | None = None,
    issue_number: int | None = None,
    terminal_reason: str | None = None,
    terminal_at: datetime | None = None,
    settled_at: datetime | None = None,
) -> uuid.UUID:
    item_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.factory_scheduled_items ("
        "id, code_host_kind, code_host_host, repository_project_id, repository_path, "
        "work_item_key, generation, agent_id, binding_id, request_id, "
        "policy_level, policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, "
        "wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, child_attempt, "
        "job, assertion, head_sha, failed_at, failed_head_sha, "
        "issue_number, work_item_id, terminal_reason, terminal_at, settled_at"
        ") VALUES ("
        ":id, 'github', 'github.com', '101', 'acme-corp/acme-bot', "
        ":key, 1, :agent, :binding, :req, "
        "2, 1, 'default', 7, 100, "
        "1, '0 * * * *', 'main', 8, 200, 1, "
        "'test', 'unit', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', :ts, "
        "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', "
        ":issue_number, :work_item_id, :reason, :terminal_at, :settled_at"
        ")",
        {
            "id": item_id,
            "key": key,
            "agent": agent_id,
            "binding": uuid.uuid4(),
            "req": uuid.uuid4(),
            "ts": STAMP,
            "issue_number": issue_number,
            "work_item_id": work_item_id,
            "reason": terminal_reason,
            "terminal_at": terminal_at,
            "settled_at": settled_at,
        },
    )
    return item_id


def _asyncpg_dsn() -> str:
    return (
        make_url(get_settings().database_url)
        .set(drivername="postgresql")
        .render_as_string(hide_password=False)
    )


def test_upgrade_0212_to_0214_validates_constraints_and_downgrades_cleanly(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert _existing_new_tables() == set()
    assert not (column_names("work_items") & NEW_WORK_ITEM_COLUMNS)

    tenant_id = _tenant()
    agent_id = _agent(tenant_id, "acme-survivor")
    pre_existing_null_tenant = _work_item(agent_id, tenant_id=None, issue_num=1)
    pre_existing_tenanted = _work_item(agent_id, tenant_id=tenant_id, issue_num=2)
    pre_existing_scheduled = _scheduled_item(
        agent_id,
        key="legacy-reason-ok",
        terminal_reason="already_fixed",
        terminal_at=STAMP,
        settled_at=STAMP,
    )

    def assert_originals_intact(*, with_new_columns: bool) -> None:
        assert sql_rows("SELECT id, name FROM curie.agents WHERE id = :id", {"id": agent_id}) == [
            (agent_id, "acme-survivor")
        ]
        if with_new_columns:
            assert sql_rows(
                "SELECT id, tenant_id, team_id, work_type_id, work_type_source, "
                "autonomy_level_at_intake FROM curie.work_items ORDER BY tracker_issue_id"
            ) == [
                (pre_existing_null_tenant, None, None, None, None, None),
                (pre_existing_tenanted, tenant_id, None, None, None, None),
            ]
        else:
            assert sql_rows(
                "SELECT id, tenant_id FROM curie.work_items ORDER BY tracker_issue_id"
            ) == [
                (pre_existing_null_tenant, None),
                (pre_existing_tenanted, tenant_id),
            ]
        assert sql_rows(
            "SELECT id, work_item_key, terminal_reason, terminal_at, settled_at "
            "FROM curie.factory_scheduled_items WHERE id = :id",
            {"id": pre_existing_scheduled},
        ) == [(pre_existing_scheduled, "legacy-reason-ok", "already_fixed", STAMP, STAMP)]

    cfg = alembic_config()
    command.upgrade(cfg, REV_DDL)
    assert stamped_revision() == REV_DDL
    assert _existing_new_tables() == set(NEW_TABLES)
    assert NEW_WORK_ITEM_COLUMNS <= column_names("work_items")
    # 0213 adds six work_items constraints NOT VALID and leaves factory_scheduled_items untouched.
    assert _work_item_constraint_validity() == {name: False for name in WORK_ITEM_CONSTRAINTS}
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is None

    command.upgrade(cfg, REV_VALIDATE)
    assert stamped_revision() == REV_VALIDATE
    assert _work_item_constraint_validity() == {name: True for name in WORK_ITEM_CONSTRAINTS}
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is True
    assert_originals_intact(with_new_columns=True)

    # Downgrade 0214 -> 0213 drops the concurrent index and restores the six-value terminal check.
    command.downgrade(cfg, REV_DDL)
    assert stamped_revision() == REV_DDL
    assert _index_validity("ix_work_items_team_work_type") is None
    assert _scheduled_item_terminal_ck_valid() is True
    for rejected_at_0213 in ("policy_off", "admission_denied"):
        _assert_rejected(
            lambda reason=rejected_at_0213: _scheduled_item(
                agent_id,
                key=f"rejected-0213-{reason}",
                terminal_reason=reason,
                terminal_at=STAMP,
                settled_at=STAMP,
            ),
            constraint="factory_scheduled_items_terminal_ck",
        )
    command.upgrade(cfg, REV_VALIDATE)
    assert stamped_revision() == REV_VALIDATE
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is True

    # Full downgrade 0214 -> 0212 succeeds cleanly when no new data is present.
    command.downgrade(cfg, BELOW)
    assert stamped_revision() == BELOW
    assert _existing_new_tables() == set()
    assert not (column_names("work_items") & NEW_WORK_ITEM_COLUMNS)
    assert _index_validity("ix_work_items_team_work_type") is None
    assert _scheduled_item_terminal_ck_valid() is True
    assert_originals_intact(with_new_columns=False)
    for rejected_at_0212 in ("policy_off", "admission_denied"):
        _assert_rejected(
            lambda reason=rejected_at_0212: _scheduled_item(
                agent_id,
                key=f"rejected-0212-{reason}",
                terminal_reason=reason,
                terminal_at=STAMP,
                settled_at=STAMP,
            ),
            constraint="factory_scheduled_items_terminal_ck",
        )

    # Re-upgrading back to head succeeds and preserves all original rows.
    command.upgrade(cfg, "head")
    assert stamped_revision() == ScriptDirectory.from_config(cfg).get_current_head()
    assert _existing_new_tables() == set(NEW_TABLES)
    assert _work_item_constraint_validity() == {name: True for name in WORK_ITEM_CONSTRAINTS}
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is True
    assert_originals_intact(with_new_columns=True)


def test_0214_recovers_from_invalid_leftover_concurrent_index(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    """Retry of 0214 drops an invalid leftover index before rebuilding it."""
    isolated_migration_db.at(REV_DDL)
    assert _index_validity("ix_work_items_team_work_type") is None

    dsn = _asyncpg_dsn()
    in_tx = threading.Event()
    release = threading.Event()

    def hold_open_work_items_tx() -> None:
        async def _hold() -> None:
            conn = await asyncpg.connect(dsn)
            try:
                tx = conn.transaction()
                await tx.start()
                await conn.fetchval("SELECT count(*) FROM curie.work_items")
                in_tx.set()
                await asyncio.to_thread(release.wait, BOUND_SECONDS)
                await tx.rollback()
            finally:
                await conn.close()

        asyncio.run(_hold())

    async def abort_concurrent_index_build() -> None:
        conn = await asyncpg.connect(dsn)
        try:
            await conn.execute("SET statement_timeout = '100ms'")
            with pytest.raises(asyncpg.QueryCanceledError):
                await conn.execute(
                    "CREATE INDEX CONCURRENTLY ix_work_items_team_work_type "
                    "ON curie.work_items (team_id, work_type_id)"
                )
        finally:
            await conn.close()

    with ThreadPoolExecutor(max_workers=1) as pool:
        holder = pool.submit(hold_open_work_items_tx)
        assert in_tx.wait(timeout=BOUND_SECONDS), "holder never opened work_items tx"
        try:
            asyncio.run(abort_concurrent_index_build())
        finally:
            release.set()
        holder.result(timeout=BOUND_SECONDS)

    # Interrupted CONCURRENTLY build leaves an invalid catalog entry at 0213.
    assert stamped_revision() == REV_DDL
    assert _index_validity("ix_work_items_team_work_type") is False

    # Running 0214 must drop the invalid index and build a valid one.
    command.upgrade(alembic_config(), REV_VALIDATE)
    assert stamped_revision() == REV_VALIDATE
    assert _index_validity("ix_work_items_team_work_type") is True


def test_0213_does_not_deadlock_with_concurrent_agent_delete(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    """0213 locks only work_items upfront so concurrent delete_agent never deadlocks."""
    isolated_migration_db.at(BELOW)
    tenant_id = _tenant("acme-lock-tenant")
    agent_id = _agent(tenant_id, "acme-lock-bot")
    work_item_id = _work_item(agent_id, tenant_id=tenant_id, issue_num=77)
    _scheduled_item(
        agent_id,
        key="linked-scheduled-row",
        issue_number=77,
        work_item_id=work_item_id,
    )

    locked = threading.Event()
    proceed = threading.Event()
    deleter_pid: list[int] = []
    url = get_settings().database_url

    def delete_agent_in_flight() -> None:
        async def _delete() -> None:
            engine = create_async_engine(url, poolclass=NullPool)
            try:
                async with engine.begin() as conn:
                    pid = (await conn.execute(text("SELECT pg_backend_pid()"))).scalar_one()
                    deleter_pid.append(int(pid))
                    await conn.execute(
                        text(f"SET LOCAL lock_timeout = '{int(BOUND_SECONDS * 1000)}ms'")
                    )
                    await conn.execute(
                        text("SELECT id FROM curie.agents WHERE id = :agent FOR UPDATE"),
                        {"agent": agent_id},
                    )
                    await conn.execute(
                        text(
                            "SELECT id FROM curie.work_items "
                            "WHERE agent_id = :agent ORDER BY id FOR UPDATE"
                        ),
                        {"agent": agent_id},
                    )
                    locked.set()
                    assert await asyncio.to_thread(proceed.wait, BOUND_SECONDS)
                    # Triggers ON DELETE SET NULL on factory_scheduled_items, then cascades agent.
                    await conn.execute(
                        text("DELETE FROM curie.work_items WHERE agent_id = :agent"),
                        {"agent": agent_id},
                    )
                    await conn.execute(
                        text("DELETE FROM curie.agents WHERE id = :agent"),
                        {"agent": agent_id},
                    )
            finally:
                await engine.dispose()

        asyncio.run(_delete())

    cfg = alembic_config()
    with ThreadPoolExecutor(max_workers=2) as pool:
        deleter = pool.submit(delete_agent_in_flight)
        assert locked.wait(timeout=BOUND_SECONDS), "delete_agent never acquired work_items lock"
        migration = pool.submit(command.upgrade, cfg, REV_DDL)
        deadline = time.monotonic() + BOUND_SECONDS
        while not sql_rows(
            "SELECT 1 FROM pg_locks l "
            "JOIN pg_stat_activity a ON a.pid = l.pid "
            "WHERE l.relation = 'curie.work_items'::regclass "
            "AND NOT l.granted "
            "AND a.wait_event_type = 'Lock' "
            "AND a.datname = current_database() "
            "AND a.pid <> :deleter_pid",
            {"deleter_pid": deleter_pid[0]},
        ):
            if migration.done():
                proceed.set()
                migration.result()
                pytest.fail("0213 finished before contending with delete_agent")
            assert time.monotonic() < deadline, "0213 never parked on work_items lock"
            proceed.wait(0.02)
        proceed.set()
        deleter.result(timeout=BOUND_SECONDS)
        migration.result(timeout=BOUND_SECONDS)

    assert stamped_revision() == REV_DDL
    assert sql_rows("SELECT count(*) FROM curie.agents WHERE id = :id", {"id": agent_id}) == [(0,)]
    assert sql_rows("SELECT count(*) FROM curie.factory_scheduled_items") == [(0,)]


def test_0213_does_not_deadlock_with_concurrent_scheduled_settlement(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    """0213 never locks factory_scheduled_items, so settlement writers never deadlock."""
    isolated_migration_db.at(BELOW)
    tenant_id = _tenant("acme-settle-tenant")
    agent_id = _agent(tenant_id, "acme-settle-bot")
    work_item_id = _work_item(agent_id, tenant_id=tenant_id, issue_num=78)
    sched_id = _scheduled_item(
        agent_id,
        key="settlement-race-row",
        issue_number=78,
        work_item_id=work_item_id,
    )

    dsn = _asyncpg_dsn()
    t0_ready = threading.Event()
    release_t0 = threading.Event()
    t0_pid: list[int] = []
    t1_pid: list[int] = []

    def hold_work_items_reader() -> None:
        async def _read() -> None:
            conn = await asyncpg.connect(dsn)
            try:
                tx = conn.transaction()
                await tx.start()
                pid = await conn.fetchval("SELECT pg_backend_pid()")
                t0_pid.append(int(pid))
                await conn.fetchval("SELECT count(*) FROM curie.work_items")
                t0_ready.set()
                assert await asyncio.to_thread(release_t0.wait, BOUND_SECONDS)
                await tx.commit()
            finally:
                await conn.close()

        asyncio.run(_read())

    def run_settlement_update() -> None:
        async def _update() -> None:
            conn = await asyncpg.connect(dsn)
            try:
                tx = conn.transaction()
                await tx.start()
                pid = await conn.fetchval("SELECT pg_backend_pid()")
                t1_pid.append(int(pid))
                await conn.execute(f"SET LOCAL lock_timeout = '{int(BOUND_SECONDS * 1000)}ms'")
                # Acquires RowExclusive on factory_scheduled_items, then AccessShare on work_items
                # (matching factory_scheduled_intake._record_settlements).
                await conn.execute(
                    "UPDATE curie.factory_scheduled_items s "
                    "SET settled_at = $1 "
                    "WHERE s.id = $2 "
                    "AND EXISTS (SELECT 1 FROM curie.work_items w WHERE w.id = s.work_item_id)",
                    STAMP,
                    sched_id,
                )
                await tx.commit()
            finally:
                await conn.close()

        asyncio.run(_update())

    cfg = alembic_config()
    with ThreadPoolExecutor(max_workers=3) as pool:
        reader = pool.submit(hold_work_items_reader)
        assert t0_ready.wait(timeout=BOUND_SECONDS), "T0 never opened work_items read tx"
        migration = pool.submit(command.upgrade, cfg, REV_DDL)
        deadline = time.monotonic() + BOUND_SECONDS
        while not sql_rows(
            "SELECT 1 FROM pg_locks l "
            "JOIN pg_stat_activity a ON a.pid = l.pid "
            "WHERE l.relation = 'curie.work_items'::regclass "
            "AND NOT l.granted "
            "AND a.wait_event_type = 'Lock' "
            "AND a.datname = current_database() "
            "AND a.pid <> :t0_pid",
            {"t0_pid": t0_pid[0]},
        ):
            if migration.done():
                release_t0.set()
                migration.result()
                pytest.fail("0213 finished before queuing behind T0")
            assert time.monotonic() < deadline, "0213 never queued on work_items"
            release_t0.wait(0.02)

        settler = pool.submit(run_settlement_update)
        deadline = time.monotonic() + BOUND_SECONDS
        while not (
            t1_pid
            and sql_rows(
                "SELECT 1 FROM pg_locks l "
                "JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.relation = 'curie.work_items'::regclass "
                "AND NOT l.granted "
                "AND a.wait_event_type = 'Lock' "
                "AND a.pid = :t1_pid",
                {"t1_pid": t1_pid[0]},
            )
        ):
            if settler.done():
                release_t0.set()
                settler.result()
                pytest.fail("settlement update bypassed 0213 queue on work_items")
            assert time.monotonic() < deadline, "settlement update never queued on work_items"
            release_t0.wait(0.02)

        release_t0.set()
        reader.result(timeout=BOUND_SECONDS)
        migration.result(timeout=BOUND_SECONDS)
        settler.result(timeout=BOUND_SECONDS)

    assert stamped_revision() == REV_DDL
    assert sql_rows(
        "SELECT settled_at FROM curie.factory_scheduled_items WHERE id = :id",
        {"id": sched_id},
    ) == [(STAMP,)]


@pytest.mark.parametrize("reason", ["policy_off", "admission_denied"])
def test_downgrade_0214_refuses_new_scheduled_terminal_reasons_without_dropping_index(
    isolated_migration_db: IsolatedMigrationDb,
    reason: str,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    tenant_id = _tenant()
    agent_id = _agent(tenant_id)
    _scheduled_item(
        agent_id,
        key=f"refuse-0214-{reason}",
        terminal_reason=reason,
        terminal_at=STAMP,
        settled_at=STAMP,
    )

    with pytest.raises(DBAPIError, match="coworker_teams_data_present"):
        command.downgrade(alembic_config(), REV_DDL)
    assert stamped_revision() == REV_VALIDATE
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is True


@pytest.mark.parametrize(
    "case",
    ["team_row", "backfill_state_row", "stamped_work_item"],
)
def test_downgrade_0213_refuses_non_empty_tables_or_stamped_work_items(
    isolated_migration_db: IsolatedMigrationDb,
    case: str,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    tenant_id = _tenant()
    agent_id = _agent(tenant_id)

    if case == "team_row":
        _team(tenant_id)
    elif case == "backfill_state_row":
        sql_rows(
            "INSERT INTO curie.coworker_team_backfill_state (id, phase1_completed_at) "
            "VALUES (1, :ts)",
            {"ts": STAMP},
        )
    else:
        _work_item(agent_id, tenant_id=tenant_id, issue_num=9, autonomy_level_at_intake=2)

    cfg = alembic_config()
    command.downgrade(cfg, REV_DDL)
    assert stamped_revision() == REV_DDL
    with pytest.raises(DBAPIError, match="coworker_teams_data_present"):
        command.downgrade(cfg, BELOW)
    assert stamped_revision() == REV_DDL
    assert _existing_new_tables() == set(NEW_TABLES)
    assert NEW_WORK_ITEM_COLUMNS <= column_names("work_items")


def test_coworker_teams_and_work_types_constraint_rejection_matrix(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    # Require 0214 state so this matrix cannot pass at 0213 alone.
    assert stamped_revision() == REV_VALIDATE
    assert _work_item_constraint_validity() == {name: True for name in WORK_ITEM_CONSTRAINTS}
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is True

    tenant_a = _tenant("acme-tenant-a")
    tenant_b = _tenant("acme-tenant-b")
    principal_a = _principal(tenant_a, "sub-a")
    principal_b = _principal(tenant_b, "sub-b")
    agent_a = _agent(tenant_a, "acme-bot-a")
    agent_b = _agent(tenant_b, "acme-bot-b")

    team_a1 = _team(tenant_a, slug="a")
    team_a2 = _team(tenant_a, slug="a" * 64)
    team_b = _team(tenant_b, slug="acme-team-b")

    # Invalid coworker_teams rows rejected by exact constraint.
    invalid_team_cases: list[tuple[dict[str, Any], str]] = [
        ({"slug": "-leading"}, "coworker_teams_slug_ck"),
        ({"slug": "trailing-"}, "coworker_teams_slug_ck"),
        ({"slug": "-"}, "coworker_teams_slug_ck"),
        ({"slug": "Upper"}, "coworker_teams_slug_ck"),
        ({"slug": "a" * 65}, "coworker_teams_slug_ck"),
        ({"slug": ""}, "coworker_teams_slug_ck"),
        ({"name": "   "}, "coworker_teams_name_ck"),
        ({"name": "n" * 121}, "coworker_teams_name_ck"),
        ({"description": "d" * 1001}, "coworker_teams_description_ck"),
        ({"memory_scope_key": "   "}, "coworker_teams_memory_scope_key_ck"),
        ({"memory_scope_key": f"team:{team_a1}"}, "uq_coworker_teams_memory_scope_key"),
        ({"slug": "a"}, "uq_coworker_teams_tenant_slug"),
        ({"default_autonomy_level": -1}, "coworker_teams_default_autonomy_level_ck"),
        ({"default_autonomy_level": 5}, "coworker_teams_default_autonomy_level_ck"),
        ({"default_question_policy": "q" * 1001}, "coworker_teams_default_question_policy_ck"),
        ({"legacy_policy_version": -1}, "coworker_teams_legacy_policy_version_ck"),
        ({"version": 0}, "coworker_teams_version_ck"),
        ({"policy_version": 0}, "coworker_teams_policy_version_ck"),
        ({"updated_by_id": "principal:1"}, "coworker_teams_updated_ck"),
        (
            {"updated_by_id": " ", "updated_by_login": "owner", "updated_at": STAMP},
            "coworker_teams_updated_ck",
        ),
        (
            {"seeded_selected_work_type_id": uuid.uuid4()},
            "coworker_teams_seeded_selected_work_type_fkey",
        ),
        (
            {"seeded_ci_work_type_id": uuid.uuid4()},
            "coworker_teams_seeded_ci_work_type_fkey",
        ),
    ]
    for overrides, expected_constraint in invalid_team_cases:
        _assert_rejected(
            lambda ov=overrides: _team(tenant_a, **ov),
            constraint=expected_constraint,
        )

    # Team with missing or non-existent tenant rejected.
    _assert_rejected(lambda: _team(None), not_null_column="tenant_id")
    _assert_rejected(lambda: _team(uuid.uuid4()), constraint="coworker_teams_tenant_id_fkey")

    # Global memory_scope_key uniqueness holds even across tenants.
    _assert_rejected(
        lambda: _team(tenant_b, memory_scope_key=f"team:{team_a1}"),
        constraint="uq_coworker_teams_memory_scope_key",
    )

    # coworker_team_owners: valid owner accepted, cross-tenant owner or team rejected.
    sql_rows(
        "INSERT INTO curie.coworker_team_owners (team_id, tenant_id, principal_id) "
        "VALUES (:team, :tenant, :principal)",
        {"team": team_a1, "tenant": tenant_a, "principal": principal_a},
    )
    _assert_rejected(
        lambda: sql_rows(
            "INSERT INTO curie.coworker_team_owners (team_id, tenant_id, principal_id) "
            "VALUES (:team, :tenant, :principal)",
            {"team": team_a1, "tenant": tenant_a, "principal": principal_b},
        ),
        constraint="coworker_team_owners_tenant_principal_fkey",
    )
    _assert_rejected(
        lambda: sql_rows(
            "INSERT INTO curie.coworker_team_owners (team_id, tenant_id, principal_id) "
            "VALUES (:team, :tenant, :principal)",
            {"team": team_a1, "tenant": tenant_b, "principal": principal_b},
        ),
        constraint="coworker_team_owners_tenant_team_fkey",
    )

    # coworker_team_members: duplicate agent, cross-tenant agent, and cross-tenant team rejected.
    sql_rows(
        "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
        "VALUES (:team, :tenant, :agent)",
        {"team": team_a1, "tenant": tenant_a, "agent": agent_a},
    )
    _assert_rejected(
        lambda: sql_rows(
            "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
            "VALUES (:team, :tenant, :agent)",
            {"team": team_a2, "tenant": tenant_a, "agent": agent_a},
        ),
        constraint="uq_coworker_team_members_agent_id",
    )
    _assert_rejected(
        lambda: sql_rows(
            "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
            "VALUES (:team, :tenant, :agent)",
            {"team": team_a1, "tenant": tenant_a, "agent": agent_b},
        ),
        constraint="coworker_team_members_tenant_agent_fkey",
    )
    # Member whose agent tenant matches tenant_b while team_a1 belongs to tenant_a.
    _assert_rejected(
        lambda: sql_rows(
            "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
            "VALUES (:team, :tenant, :agent)",
            {"team": team_a1, "tenant": tenant_b, "agent": agent_b},
        ),
        constraint="coworker_team_members_tenant_team_fkey",
    )

    # coworker_team_scopes: valid scope accepted; invalid kind/blanks/cross-tenant/dupe rejected.
    sql_rows(
        "INSERT INTO curie.coworker_team_scopes "
        "(id, tenant_id, team_id, resource_kind, provider_kind, host, external_id, display_name) "
        "VALUES (:id, :tenant, :team, 'repository', 'github', 'github.com', '101', "
        "'acme-corp/acme-bot')",
        {"id": uuid.uuid4(), "tenant": tenant_a, "team": team_a1},
    )
    scope_cases: list[tuple[dict[str, Any], str]] = [
        (
            {
                "tenant": tenant_b,
                "team": team_a1,
                "rk": "repository",
                "pk": "github",
                "host": "github.com",
                "ext": "202",
                "dn": "acme-corp/other",
            },
            "coworker_team_scopes_tenant_team_fkey",
        ),
        (
            {
                "tenant": tenant_a,
                "team": team_a1,
                "rk": "channel",
                "pk": "slack",
                "host": "",
                "ext": "C0EXAMPLE1",
                "dn": "#acme",
            },
            "coworker_team_scopes_resource_kind_ck",
        ),
        (
            {
                "tenant": tenant_a,
                "team": team_a1,
                "rk": "tracker",
                "pk": " ",
                "host": "github.com",
                "ext": "101",
                "dn": "issues",
            },
            "coworker_team_scopes_provider_kind_ck",
        ),
        (
            {
                "tenant": tenant_a,
                "team": team_a1,
                "rk": "tracker",
                "pk": "github",
                "host": "github.com",
                "ext": "   ",
                "dn": "issues",
            },
            "coworker_team_scopes_external_id_ck",
        ),
        (
            {
                "tenant": tenant_a,
                "team": team_a1,
                "rk": "tracker",
                "pk": "github",
                "host": "github.com",
                "ext": "303",
                "dn": "   ",
            },
            "coworker_team_scopes_display_name_ck",
        ),
        (
            {
                "tenant": tenant_a,
                "team": team_a1,
                "rk": "repository",
                "pk": "github",
                "host": "github.com",
                "ext": "101",
                "dn": "duplicate-identity",
            },
            "uq_coworker_team_scopes_identity",
        ),
    ]
    for scope_row, expected_constraint in scope_cases:
        _assert_rejected(
            lambda row=scope_row: sql_rows(
                "INSERT INTO curie.coworker_team_scopes "
                "(id, tenant_id, team_id, resource_kind, provider_kind, host, "
                "external_id, display_name) "
                "VALUES (:id, :tenant, :team, :rk, :pk, :host, :ext, :dn)",
                {"id": uuid.uuid4(), **row},
            ),
            constraint=expected_constraint,
        )

    # coworker_work_types: valid rows accepted; invalid slugs/blanks/bounds/cross-tenant rejected.
    wt_a1 = _work_type(tenant_a, team_a1, slug="selected-issue")
    wt_a2 = _work_type(tenant_a, team_a1, slug="scheduled-ci-repair", autonomy_override=3)
    wt_a_other_team = _work_type(tenant_a, team_a2, slug="selected-issue")
    wt_cases: list[tuple[dict[str, Any], str]] = [
        ({"slug": "-bad"}, "coworker_work_types_slug_ck"),
        ({"slug": "bad-"}, "coworker_work_types_slug_ck"),
        ({"slug": "a" * 65}, "coworker_work_types_slug_ck"),
        ({"slug": "selected-issue"}, "uq_coworker_work_types_team_slug"),
        ({"name": " "}, "coworker_work_types_name_ck"),
        ({"objective": " "}, "coworker_work_types_objective_ck"),
        ({"acceptable_result": " "}, "coworker_work_types_acceptable_result_ck"),
        ({"admission_mode": "unknown"}, "coworker_work_types_admission_mode_ck"),
        ({"admission_rule": " "}, "coworker_work_types_admission_rule_ck"),
        ({"autonomy_override": -1}, "coworker_work_types_autonomy_override_ck"),
        ({"autonomy_override": 5}, "coworker_work_types_autonomy_override_ck"),
        ({"question_policy": "p" * 1001}, "coworker_work_types_question_policy_ck"),
    ]
    for overrides, expected_constraint in wt_cases:
        _assert_rejected(
            lambda ov=overrides: _work_type(tenant_a, team_a1, **ov),
            constraint=expected_constraint,
        )
    _assert_rejected(
        lambda: _work_type(tenant_b, team_a1, slug="wrong-tenant"),
        constraint="coworker_work_types_tenant_team_fkey",
    )

    # coworker_work_type_triggers: CI/non-CI shape, partial unique indexes, disabled allowance.
    ci_kwargs: dict[str, Any] = {
        "repo_kind": "github",
        "repo_host": "github.com",
        "repo_project_id": "101",
        "repo_path": "acme-corp/acme-bot",
        "workflow_id": 7,
    }
    _trigger(tenant_a, team_a1, wt_a2, trigger_kind="ci_workflow", **ci_kwargs)
    _trigger(tenant_a, team_a1, wt_a1, trigger_kind="label")
    _trigger(tenant_a, team_a1, wt_a1, trigger_kind="slack_kickoff")
    _trigger(tenant_a, team_a1, wt_a1, trigger_kind="manual_api")

    # Disabled triggers do not collide with enabled ones.
    _trigger(tenant_a, team_a1, wt_a2, trigger_kind="ci_workflow", enabled=False, **ci_kwargs)
    _trigger(tenant_a, team_a1, wt_a2, trigger_kind="label", enabled=False)

    # Invalid trigger shapes and partial unique violations: each input collides with nothing else.
    _assert_rejected(
        lambda: _trigger(tenant_a, team_a2, wt_a_other_team, trigger_kind="webhook"),
        constraint="coworker_work_type_triggers_kind_ck",
    )
    # Missing repo_kind (NULL) on ci_workflow must fail shape check (guards against 3VL UNKNOWN).
    _assert_rejected(
        lambda: _trigger(
            tenant_a,
            team_a2,
            wt_a_other_team,
            trigger_kind="ci_workflow",
            repo_host="github.com",
            repo_project_id="101",
            repo_path="acme-corp/acme-bot",
            workflow_id=8,
        ),
        constraint="coworker_work_type_triggers_shape_ck",
    )
    _assert_rejected(
        lambda: _trigger(
            tenant_a,
            team_a2,
            wt_a_other_team,
            trigger_kind="ci_workflow",
            **(ci_kwargs | {"workflow_id": 0}),
        ),
        constraint="coworker_work_type_triggers_shape_ck",
    )
    # Malformed label trigger on clean team_a2 (no existing label trigger) hits shape check only.
    _assert_rejected(
        lambda: _trigger(tenant_a, team_a2, wt_a_other_team, trigger_kind="label", workflow_id=7),
        constraint="coworker_work_type_triggers_shape_ck",
    )
    # Cross-team work_type reference on clean team_a2 (no existing manual_api trigger) hits FK only.
    _assert_rejected(
        lambda: _trigger(tenant_a, team_a2, wt_a1, trigger_kind="manual_api"),
        constraint="coworker_work_type_triggers_work_type_fkey",
    )
    # Second enabled ci_workflow on wt_a2 hits one-ci-per-work-type index.
    _assert_rejected(
        lambda: _trigger(
            tenant_a,
            team_a1,
            wt_a2,
            trigger_kind="ci_workflow",
            **(ci_kwargs | {"workflow_id": 9}),
        ),
        constraint="uq_coworker_triggers_one_ci_per_work_type",
    )
    # Same enabled ci_workflow identity on another work type in team_a1 hits team-identity index.
    _assert_rejected(
        lambda: _trigger(tenant_a, team_a1, wt_a1, trigger_kind="ci_workflow", **ci_kwargs),
        constraint="uq_coworker_triggers_ci_team_identity",
    )
    # Duplicate enabled unfiltered kind on team_a1 hits unfiltered-team-kind index.
    _assert_rejected(
        lambda: _trigger(tenant_a, team_a1, wt_a2, trigger_kind="label"),
        constraint="uq_coworker_triggers_unfiltered_team_kind",
    )

    # coworker_team_backfill_state singleton check.
    sql_rows("INSERT INTO curie.coworker_team_backfill_state (id) VALUES (1)")
    _assert_rejected(
        lambda: sql_rows("INSERT INTO curie.coworker_team_backfill_state (id) VALUES (2)"),
        constraint="coworker_team_backfill_state_singleton_ck",
    )

    # work_items valid writes: tenanted admitted, team-only untyped, and legacy null-tenant.
    referenced_item = _work_item(
        agent_a,
        tenant_id=tenant_a,
        issue_num=10,
        team_id=team_a1,
        work_type_id=wt_a1,
        work_type_source="admitted",
        autonomy_level_at_intake=2,
    )
    _work_item(
        agent_a,
        tenant_id=tenant_a,
        issue_num=11,
        team_id=team_a1,
    )
    _work_item(
        agent_a,
        tenant_id=None,
        issue_num=12,
        team_id=team_a1,
        work_type_id=wt_a1,
        work_type_source="derived_backfill",
    )

    # work_items invalid writes rejected by exact constraint.
    invalid_work_item_cases: list[tuple[uuid.UUID | None, dict[str, Any], str]] = [
        (tenant_a, {"team_id": team_a1, "work_type_id": wt_a1}, "work_items_work_type_pair_ck"),
        (
            tenant_a,
            {"team_id": team_a1, "work_type_source": "admitted"},
            "work_items_work_type_pair_ck",
        ),
        (
            tenant_a,
            {"work_type_id": wt_a1, "work_type_source": "admitted"},
            "work_items_work_type_pair_ck",
        ),
        (
            tenant_a,
            {"team_id": team_a1, "work_type_id": wt_a1, "work_type_source": "inferred"},
            "work_items_work_type_source_ck",
        ),
        (tenant_a, {"autonomy_level_at_intake": -1}, "work_items_autonomy_level_at_intake_ck"),
        (tenant_a, {"autonomy_level_at_intake": 5}, "work_items_autonomy_level_at_intake_ck"),
        (
            tenant_a,
            {"team_id": team_a1, "work_type_id": wt_a_other_team, "work_type_source": "admitted"},
            "work_items_team_work_type_fkey",
        ),
        (tenant_a, {"team_id": team_b}, "work_items_tenant_team_fkey"),
        (None, {"team_id": uuid.uuid4()}, "work_items_team_id_fkey"),
        (
            None,
            {
                "team_id": team_a1,
                "work_type_id": wt_a_other_team,
                "work_type_source": "derived_backfill",
            },
            "work_items_team_work_type_fkey",
        ),
    ]
    for idx, (wi_tenant, wi_overrides, expected_constraint) in enumerate(
        invalid_work_item_cases, start=100
    ):
        _assert_rejected(
            lambda t=wi_tenant, n=idx, ov=wi_overrides: _work_item(
                agent_a, tenant_id=t, issue_num=n, **ov
            ),
            constraint=expected_constraint,
        )

    # Deleting a referenced work type is rejected by work_items_team_work_type_fkey.
    _assert_rejected(
        lambda: sql_rows("DELETE FROM curie.coworker_work_types WHERE id = :id", {"id": wt_a1}),
        constraint="work_items_team_work_type_fkey",
    )

    # Deleting a team with zero work types, referenced only by a team-only work item, is rejected
    # directly by the team FK (isolated from work_items_team_work_type_fkey).
    team_only_null_tenant = _team(tenant_a, slug="team-only-null-tenant")
    _work_item(agent_a, tenant_id=None, issue_num=200, team_id=team_only_null_tenant)
    _assert_rejected(
        lambda: sql_rows(
            "DELETE FROM curie.coworker_teams WHERE id = :id",
            {"id": team_only_null_tenant},
        ),
        constraint="work_items_team_id_fkey",
    )

    team_only_tenanted = _team(tenant_a, slug="team-only-tenanted")
    _work_item(agent_a, tenant_id=tenant_a, issue_num=201, team_id=team_only_tenanted)
    with pytest.raises(IntegrityError) as team_delete_err:
        sql_rows("DELETE FROM curie.coworker_teams WHERE id = :id", {"id": team_only_tenanted})
    assert _pg_error_detail(team_delete_err.value)[0] in {
        "work_items_team_id_fkey",
        "work_items_tenant_team_fkey",
    }

    # Seeded work-type pointers SET NULL on delete when unreferenced by work_items.
    sql_rows(
        "UPDATE curie.coworker_teams SET seeded_ci_work_type_id = :wt WHERE id = :team",
        {"wt": wt_a2, "team": team_a1},
    )
    sql_rows("DELETE FROM curie.coworker_work_types WHERE id = :id", {"id": wt_a2})
    assert sql_rows(
        "SELECT seeded_ci_work_type_id FROM curie.coworker_teams WHERE id = :team",
        {"team": team_a1},
    ) == [(None,)]

    # factory_scheduled_items_terminal_ck accepts policy_off and admission_denied, enforces parity,
    # and rejects unknown reasons.
    for new_reason in ("policy_off", "admission_denied"):
        _scheduled_item(
            agent_id=agent_a,
            key=f"accept-{new_reason}",
            terminal_reason=new_reason,
            terminal_at=STAMP,
            settled_at=STAMP,
        )
    _assert_rejected(
        lambda: _scheduled_item(
            agent_id=agent_a,
            key="reject-unknown",
            terminal_reason="unknown_reason",
            terminal_at=STAMP,
            settled_at=STAMP,
        ),
        constraint="factory_scheduled_items_terminal_ck",
    )
    _assert_rejected(
        lambda: _scheduled_item(
            agent_id=agent_a,
            key="reject-null-parity",
            terminal_reason="policy_off",
            terminal_at=None,
            settled_at=STAMP,
        ),
        constraint="factory_scheduled_items_terminal_ck",
    )

    # Keep referenced_item used and confirm no unintended FK to curie.teams exists.
    assert sql_rows("SELECT id FROM curie.work_items WHERE id = :id", {"id": referenced_item}) == [
        (referenced_item,)
    ]
    assert not constraint_exists("coworker_teams_team_id_fkey")


def test_orm_models_round_trip_against_migrated_schema(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    tenant_id = _tenant("acme-orm-tenant")
    principal_id = _principal(tenant_id, "sub-orm")
    agent_id = _agent(tenant_id, "acme-orm-bot")

    async def exercise() -> None:
        engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
        try:
            async with AsyncSession(engine, expire_on_commit=False) as session:
                team_id = uuid.uuid4()
                work_type_id = uuid.uuid4()
                team = CoworkerTeam(
                    id=team_id,
                    tenant_id=tenant_id,
                    slug="acme-orm-team",
                    name="Acme ORM Team",
                    memory_scope_key=f"team:{team_id}",
                )
                session.add(team)
                await session.flush()

                session.add(
                    CoworkerTeamOwner(
                        team_id=team_id, tenant_id=tenant_id, principal_id=principal_id
                    )
                )
                session.add(
                    CoworkerTeamMember(team_id=team_id, tenant_id=tenant_id, agent_id=agent_id)
                )
                session.add(
                    CoworkerTeamScope(
                        tenant_id=tenant_id,
                        team_id=team_id,
                        resource_kind="repository",
                        provider_kind="github",
                        host="github.com",
                        external_id="101",
                        display_name="acme-corp/acme-bot",
                    )
                )
                work_type = CoworkerWorkType(
                    id=work_type_id,
                    team_id=team_id,
                    tenant_id=tenant_id,
                    slug="selected-issue",
                    name="Selected issue",
                    objective="Deliver the ticket.",
                    acceptable_result="Merged PR.",
                    admission_rule="Label match.",
                )
                session.add(work_type)
                await session.flush()

                team.seeded_selected_work_type_id = work_type_id
                session.add(
                    CoworkerWorkTypeTrigger(
                        tenant_id=tenant_id,
                        team_id=team_id,
                        work_type_id=work_type_id,
                        trigger_kind="label",
                    )
                )
                session.add(CoworkerTeamBackfillState(id=1, phase1_completed_at=STAMP))
                item = WorkItem(
                    tenant_id=tenant_id,
                    tracker_kind="github",
                    tracker_host="github.com",
                    tracker_scope_id="101",
                    tracker_issue_id="42",
                    code_host_kind="github",
                    code_host_host="github.com",
                    repository_project_id="101",
                    code_host_installation_id=202,
                    agent_id=agent_id,
                    repository_path="acme-corp/acme-bot",
                    conversation_id="conv-orm-42",
                    team_id=team_id,
                    work_type_id=work_type_id,
                    work_type_source="admitted",
                    autonomy_level_at_intake=2,
                )
                session.add(item)
                await session.commit()

                loaded_item = (
                    await session.execute(select(WorkItem).where(WorkItem.id == item.id))
                ).scalar_one()
                assert loaded_item.team_id == team_id
                assert loaded_item.work_type_id == work_type_id
                assert loaded_item.work_type_source == "admitted"
                assert loaded_item.autonomy_level_at_intake == 2

                loaded_state = (
                    await session.execute(select(CoworkerTeamBackfillState))
                ).scalar_one()
                assert loaded_state.id == 1
                assert loaded_state.phase1_completed_at == STAMP
        finally:
            await engine.dispose()

    asyncio.run(exercise())


def test_upgrade_0221_to_0222_backfills_compatibility_rules_and_keeps_legacy_triggers(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at("0221")
    tenant_id = _tenant("acme-rule-tenant")
    agent_id = _agent(tenant_id, "acme-rule-bot")
    team_id = _team(tenant_id, slug="acme-rule-team")
    sql_rows(
        "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
        "VALUES (:team, :tenant, :agent)",
        {"team": team_id, "tenant": tenant_id, "agent": agent_id},
    )
    sql_rows(
        "INSERT INTO curie.coworker_team_scopes "
        "(id, tenant_id, team_id, resource_kind, provider_kind, host, external_id, display_name) "
        "VALUES (:id, :tenant, :team, 'tracker', 'github', 'github.com', '4401', 'acme/widgets')",
        {"id": uuid.uuid4(), "tenant": tenant_id, "team": team_id},
    )
    historical_item = _work_item(agent_id, tenant_id=tenant_id, issue_num=42)
    label_wt = _work_type(tenant_id, team_id, slug="selected-issue", name="Selected issue")
    label_trigger = _trigger(tenant_id, team_id, label_wt, trigger_kind="label")
    ci_wt = _work_type(tenant_id, team_id, slug="scheduled-ci-repair", name="Scheduled CI repair")
    ci_trigger = _trigger(
        tenant_id,
        team_id,
        ci_wt,
        trigger_kind="ci_workflow",
        repo_kind="github",
        repo_host="github.com",
        repo_project_id="4401",
        repo_path="acme/widgets",
        workflow_id=4242,
    )

    command.upgrade(alembic_config(), "head")

    assert current_revision() == "0222"
    assert sql_rows(
        "SELECT id, tracker_issue_id FROM curie.work_items WHERE id = :id",
        {"id": historical_item},
    ) == [(historical_item, "42")]
    rules = sql_dicts(
        "SELECT signal_key, provider_kind, source_host, resource_native_id, "
        "pickup_labels, conditions, legacy_trigger_id, enabled, agent_id "
        "FROM curie.coworker_intake_rules ORDER BY signal_key"
    )
    assert len(rules) == 2
    label_rule = next(row for row in rules if row["signal_key"] == "tracker.issue_selected")
    assert label_rule["provider_kind"] == "github"
    assert label_rule["resource_native_id"] == "4401"
    assert label_rule["pickup_labels"] == []
    assert label_rule["legacy_trigger_id"] == label_trigger
    assert label_rule["enabled"] is True
    assert label_rule["agent_id"] == agent_id
    ci_rule = next(row for row in rules if row["signal_key"] == "ci.scheduled_test_failure")
    assert ci_rule["provider_kind"] == "github"
    assert ci_rule["resource_native_id"] == "4401"
    assert ci_rule["conditions"] == [
        {"field": "wrapper_workflow_id", "operator": "eq", "value": 4242}
    ]
    assert ci_rule["legacy_trigger_id"] == ci_trigger
    assert {
        row[0]
        for row in sql_rows(
            "SELECT id FROM curie.coworker_work_type_triggers "
            "WHERE enabled IS TRUE AND trigger_kind IN ('label', 'ci_workflow')"
        )
    } == {label_trigger, ci_trigger}
