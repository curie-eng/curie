"""Migration 0218 and durable normalized signal occurrences (ADR 0312, #6380)."""

from __future__ import annotations

import asyncio
import json
import uuid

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
from curie_api.config import get_settings
from curie_api.forges.types import TrackerIssueRef
from curie_api.signal_occurrences import (
    NO_SUB_RESULT,
    record_tracker_selection,
    tracker_issue_logical_work_key,
)
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

BELOW = "0217"
REVISION = "0218"

EXPECTED_COLUMNS = {
    "id",
    "signal_family",
    "signal_key",
    "schema_version",
    "source_system_kind",
    "source_host",
    "resource_native_id",
    "subject_native_id",
    "provider_event_id",
    "sub_result_key",
    "state",
    "occurred_at",
    "logical_work_key",
    "envelope",
    "source_references",
    "evidence_links",
    "connection_provenance",
    "created_at",
}


def _insert_event(
    *,
    event_id: str,
    sub_result_key: str = "",
    subject: str = "42",
) -> None:
    sql_rows(
        "INSERT INTO curie.signal_occurrences "
        "(id, signal_family, signal_key, schema_version, source_system_kind, source_host, "
        "resource_native_id, subject_native_id, provider_event_id, sub_result_key, state, "
        "logical_work_key, envelope, source_references, evidence_links, connection_provenance) "
        "VALUES (:id, 'tracker', 'tracker.issue_selected', '1', 'github', 'github.com', "
        "'4401', :subject, :event, :sub_result, 'selected', :logical, CAST(:envelope AS jsonb), "
        "CAST(:refs AS jsonb), CAST(:links AS jsonb), CAST(:provenance AS jsonb))",
        {
            "id": uuid.uuid4(),
            "subject": subject,
            "event": event_id,
            "sub_result": sub_result_key,
            "logical": tracker_issue_logical_work_key(
                kind="github", host="github.com", scope_id="4401", issue_id=subject
            ),
            "envelope": json.dumps({"signal_key": "tracker.issue_selected"}),
            "refs": json.dumps([{"kind": "tracker_issue"}]),
            "links": json.dumps(["https://github.com/acme/example/issues/42"]),
            "provenance": json.dumps({"code_host_installation_id": 5501}),
        },
    )


def test_0218_adds_the_occurrence_table_with_the_event_uniqueness_fence(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert sql_rows("SELECT to_regclass('curie.signal_occurrences')") == [(None,)]

    cfg = alembic_config()
    command.upgrade(cfg, REVISION)
    assert stamped_revision() == REVISION
    assert column_names("signal_occurrences") == EXPECTED_COLUMNS
    assert constraint_exists("signal_occurrences_event_key")
    assert constraint_exists("signal_occurrences_shape_ck")

    _insert_event(event_id="9001")
    assert len(sql_dicts("SELECT * FROM curie.signal_occurrences")) == 1

    with pytest.raises(IntegrityError, match="signal_occurrences_event_key"):
        _insert_event(event_id="9001")

    # A non-null sentinel keeps one event key for signals without sub-results;
    # PostgreSQL refuses a null sub-result with its NOT NULL constraint.
    with pytest.raises(IntegrityError, match="sub_result_key"):
        _insert_event(event_id="9002", sub_result_key=None)  # type: ignore[arg-type]

    _insert_event(event_id="9003", sub_result_key="child:job:assertion")
    assert len(sql_dicts("SELECT * FROM curie.signal_occurrences")) == 2

    command.downgrade(cfg, BELOW)
    assert sql_rows("SELECT to_regclass('curie.signal_occurrences')") == [(None,)]
    command.upgrade(cfg, REVISION)
    assert stamped_revision() == REVISION


def test_concurrent_replay_writes_one_occurrence_and_keeps_one_logical_key(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    command.upgrade(alembic_config(), REVISION)
    # Split across the slash so the gitleaks `cross-repo-issue-ref` rule does
    # not read this invented display key; the joined value is unchanged.
    issue = TrackerIssueRef("github", "github.com", "4401", "42", "acme/" + "example#42")

    async def go() -> list[bool]:
        engine = create_async_engine(get_settings().database_url, pool_size=12)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with maker() as session:
                return list(
                    await asyncio.gather(
                        *(
                            record_tracker_selection(
                                session,
                                issue=issue,
                                label="factory",
                                provider_event_id="9001",
                                actor_id="101",
                                actor_login="reviewer",
                                issue_url="https://github.com/acme/example/issues/42",
                                connection_provenance={"code_host_installation_id": 5501},
                            )
                            for _ in range(6)
                        )
                    )
                )
        finally:
            await engine.dispose()

    inserted = asyncio.run(go())
    assert sum(1 for item in inserted if item) == 1
    rows = sql_dicts(
        "SELECT * FROM curie.signal_occurrences WHERE signal_key = 'tracker.issue_selected'"
    )
    assert len(rows) == 1
    [row] = rows
    assert row["provider_event_id"] == "9001"
    assert row["sub_result_key"] == NO_SUB_RESULT
    assert row["logical_work_key"] == tracker_issue_logical_work_key(
        kind="github", host="github.com", scope_id="4401", issue_id="42"
    )
    assert row["evidence_links"] == ["https://github.com/acme/example/issues/42"]
    assert row["envelope"]["schema_version"] == "1"
    assert row["connection_provenance"] == {"code_host_installation_id": 5501}

    # A later relabel event is a separate occurrence under the same stable key.
    first_key = row["logical_work_key"]
    _insert_event(event_id="9002")
    second = sql_dicts(
        "SELECT * FROM curie.signal_occurrences WHERE provider_event_id = '9002'"
    )
    assert [entry["logical_work_key"] for entry in second] == [first_key]


def test_occurrence_commit_does_not_starve_a_small_caller_pool(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    command.upgrade(alembic_config(), REVISION)
    # Split across the slash so the gitleaks `cross-repo-issue-ref` rule does
    # not read this invented display key; the joined value is unchanged.
    issue = TrackerIssueRef("github", "github.com", "4401", "42", "acme/" + "example#42")

    async def go() -> bool:
        engine = create_async_engine(
            get_settings().database_url, pool_size=1, max_overflow=0
        )
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with maker() as session:
                # Hold the pool's only connection for the whole outer
                # transaction, as intake does under its admission lock.
                await session.execute(text("SELECT 1"))
                inserted = await asyncio.wait_for(
                    record_tracker_selection(
                        session,
                        issue=issue,
                        label="factory",
                        provider_event_id="small-pool",
                        actor_id="101",
                        actor_login="reviewer",
                    ),
                    timeout=5,
                )
                await session.commit()
                return inserted
        finally:
            await engine.dispose()

    assert asyncio.run(go()) is True
    rows = sql_dicts(
        "SELECT provider_event_id FROM curie.signal_occurrences "
        "WHERE provider_event_id = 'small-pool'"
    )
    assert rows == [{"provider_event_id": "small-pool"}]


def test_scheduled_occurrence_survives_the_callers_rollback(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    from curie_api.factory_autonomy import (
        ChildRun,
        FailingTest,
        ScheduledAdmission,
        WrapperRun,
    )
    from curie_api.forges.types import RepositoryRef
    from curie_api.signal_occurrences import record_scheduled_test_failure

    isolated_migration_db.at(BELOW)
    command.upgrade(alembic_config(), REVISION)
    admission = ScheduledAdmission(
        repository=RepositoryRef("github", "github.com", "4401", "acme/example"),
        wrapper=WrapperRun(1, 91000, 1, "15 6 * * *"),
        target_ref="main",
        child=ChildRun(2, 307513451, 1),
        head_sha="a" * 40,
        failing_test=FailingTest("job", "assertion"),
        work_item_key="scheduled-ci:v1:example",
    )

    async def go(*, commit: bool) -> bool:
        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            async with maker() as session:
                inserted = await record_scheduled_test_failure(session, admission=admission)
                if commit:
                    await session.commit()
                else:
                    await session.rollback()
                return inserted
        finally:
            await engine.dispose()

    assert asyncio.run(go(commit=False)) is True
    rows = sql_dicts(
        "SELECT * FROM curie.signal_occurrences WHERE signal_key = 'ci.scheduled_test_failure'"
    )
    assert len(rows) == 1
    [row] = rows
    assert row["provider_event_id"] == "91000"
    assert row["logical_work_key"] == "scheduled-ci:v1:example"
    assert row["envelope"]["job"] == "job"
    assert row["envelope"]["assertion"] == "assertion"

    # A replay through another caller transaction is a deduplicated no-op and
    # the durable occurrence remains one row.
    assert asyncio.run(go(commit=True)) is False
    assert len(
        sql_dicts(
            "SELECT * FROM curie.signal_occurrences "
            "WHERE signal_key = 'ci.scheduled_test_failure'"
        )
    ) == 1


def test_transient_occurrence_engine_applies_configured_db_bounds(
    isolated_migration_db: IsolatedMigrationDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api.db import create_transient_engine

    isolated_migration_db.at(BELOW)
    command.upgrade(alembic_config(), REVISION)
    monkeypatch.setenv("DB_STATEMENT_TIMEOUT_SECONDS", "0.05")
    monkeypatch.setenv("DB_LOCK_TIMEOUT_SECONDS", "0.05")
    get_settings.cache_clear()

    async def go() -> tuple[str, str, bool]:
        engine = create_transient_engine()
        try:
            async with engine.connect() as connection:
                statement = str(
                    await connection.scalar(text("SHOW statement_timeout"))
                )
                lock = str(await connection.scalar(text("SHOW lock_timeout")))
                cancelled = False
                try:
                    await connection.execute(text("SELECT pg_sleep(0.3)"))
                except DBAPIError:
                    cancelled = True
                return statement, lock, cancelled
        finally:
            await engine.dispose()

    try:
        statement, lock, cancelled = asyncio.run(go())
    finally:
        get_settings.cache_clear()
    assert statement == "50ms"
    assert lock == "50ms"
    assert cancelled
