"""The shared install's reset write against the live API's own reads.

reset_case stops the worker but leaves the API running, and the API's work
item reconciler keeps reading the factory tables on every pass. The reset's
one TRUNCATE takes ACCESS EXCLUSIVE on every case table, one table at a time
in statement order: work_items, agents, then the rest by name. The GitHub
poll intake reads agent_channels and then work_items in one transaction
(curie_api.factory_poll_intake._poll_locked). A reset that arrives between
those two reads holds work_items and waits for agent_channels, and the poll
then waits for work_items: a lock cycle that Postgres breaks by aborting one
side after deadlock_timeout.

The first test drives that interleaving deterministically on a database
migrated to head. The reset text is the harness's own (reset_sql inside
transaction_sql, the command text write_sql hands psql), sent as one simple
query as psql sends it. The poll side is the product's read helpers, in the
order and the single transaction the poll pass uses.

The harness keeps psql's error text in a private diagnostics database, so a
failed reset reached CI only as an opaque infrastructure error. The last test
pins what such a failure now shows: its SQLSTATE and nothing else.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import secrets
import sqlite3
import subprocess
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from sqlalchemy import make_url, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[2] / "apps/api/tests"))
sys.path.insert(0, str(HERE))

from _migration_support import admin_execute, alembic_config, render_url  # noqa: E402
from alembic import command  # noqa: E402
from c4_admitted_kind import RESET_WITH_BREAKER, AdmittedKind  # noqa: E402
from c4_shared_install import (  # noqa: E402
    RESET_BREAKER_ARMED_NAME,
    TABLE_ROWS_QUERY,
    inventoried_table_rows,
    reset_cycle_breaker_sql,
    reset_sql,
    transaction_sql,
)
from curie_api.config import get_settings  # noqa: E402
from curie_api.factory_label_reconcile import (  # noqa: E402
    bound_repositories,
    open_work_item_repositories,
)
from curie_api.models import Agent, AgentChannel, Tenant  # noqa: E402
from curie_test_support.postgres import pg_connect_or_skip  # noqa: E402

REPOSITORY = "acme-corp/acme-bot"
# The reset blocks within milliseconds of starting; this only bounds a broken run.
BLOCK_DEADLINE_SECONDS = 30
RESET_WAITS_ON = (
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND NOT granted "
    "AND locktype = 'relation' AND relation = $2::regclass)"
)
# psql 16.15 (the chart's pinned image) with -v VERBOSITY=verbose, reporting
# this reset deadlock, then the line kubectl exec adds when its command exits
# 1. Both recorded from the real tools.
DEADLOCK_REPORT = (
    "ERROR:  40P01: deadlock detected\n"
    "DETAIL:  Process 118 waits for AccessExclusiveLock on relation 16499 of database "
    "16384; blocked by process 111.\n"
    "Process 111 waits for AccessShareLock on relation 16784 of database 16384; blocked "
    "by process 118.\n"
    "HINT:  See server log for query details.\n"
    "LOCATION:  DeadLockReport, deadlock.c:1130\n"
    "command terminated with exit code 1\n"
)
# kubectl exec refusing before psql runs, recorded from the real tool.
EXEC_REFUSAL = "error: container nosuch is not valid for pod pg out of: pg\n"


@pytest.fixture
def reset_database(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """A database of this test's own on the ``DATABASE_URL`` server, migrated to head."""

    base = make_url(os.environ.get("DATABASE_URL") or get_settings().database_url)

    async def reachable() -> None:
        probe = create_async_engine(base)
        try:
            await pg_connect_or_skip(probe)
        finally:
            await probe.dispose()

    asyncio.run(reachable())
    name = f"curie_test_{datetime.now(UTC).strftime('%Y%m%d%H%M%S')}_{secrets.token_hex(3)}"
    asyncio.run(admin_execute(base, f'CREATE DATABASE "{name}"'))
    url = render_url(base.set(database=name))
    monkeypatch.setenv("DATABASE_URL", url)
    get_settings.cache_clear()
    try:
        command.upgrade(alembic_config(), "head")
        yield url
    finally:
        get_settings.cache_clear()
        asyncio.run(admin_execute(base, f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))


def connect_args(url: str) -> dict[str, Any]:
    parsed = make_url(url)
    return {
        "user": parsed.username,
        "password": parsed.password,
        "host": parsed.host,
        "port": parsed.port,
        "database": parsed.database,
    }


async def install_state(
    observer: asyncpg.Connection,
) -> tuple[tuple[tuple[str, int], ...], frozenset[str]]:
    rows = inventoried_table_rows(json.loads(await observer.fetchval(TABLE_ROWS_QUERY)))
    tenants = frozenset(
        str(row["id"]) for row in await observer.fetch("SELECT id FROM curie.tenants")
    )
    return rows, tenants


async def reset_waits_on(
    observer: asyncpg.Connection, pid: int, table: str, resetting: asyncio.Task[Any]
) -> None:
    deadline = time.monotonic() + BLOCK_DEADLINE_SECONDS
    while not await observer.fetchval(RESET_WAITS_ON, pid, table):
        if resetting.done():
            resetting.result()
            raise AssertionError(f"the reset finished without waiting on {table}")
        if time.monotonic() > deadline:
            raise AssertionError(f"the reset never waited on {table}")


async def reset_beside_poll(url: str) -> None:
    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    observer = await asyncpg.connect(**connect_args(url))
    psql = await asyncpg.connect(**connect_args(url))
    try:
        baseline_rows, baseline_tenants = await install_state(observer)
        # A case's state: its own tenant and an agent bound to the repository.
        async with sessions() as session:
            tenant = Tenant(deployment_id="acme-case")
            session.add(tenant)
            await session.flush()
            agent = Agent(name="acme-bot", tenant_id=tenant.id)
            session.add(agent)
            await session.flush()
            session.add(
                AgentChannel(
                    agent_id=agent.id,
                    tenant_id=tenant.id,
                    kind="github",
                    address=REPOSITORY,
                    trigger_label="acme-label",
                )
            )
            await session.commit()
        pid = await psql.fetchval("SELECT pg_backend_pid()")
        async with sessions() as poll:
            assert await bound_repositories(poll) == [REPOSITORY]
            resetting = asyncio.create_task(
                psql.execute(transaction_sql(reset_sql(baseline_rows, baseline_tenants)))
            )
            await reset_waits_on(observer, pid, "curie.agent_channels", resetting)
            reset, read = await asyncio.gather(
                resetting, open_work_item_repositories(poll), return_exceptions=True
            )
        assert not isinstance(reset, BaseException), (
            f"the reset was aborted: {type(reset).__name__} "
            f"SQLSTATE {getattr(reset, 'sqlstate', None)}: {reset}"
        )
        # The cycle formed, and Postgres aborted the poll's read, which the
        # reconciler repeats on its next pass.
        assert isinstance(read, DBAPIError), f"the poll read was not aborted: {read!r}"
        assert getattr(read.orig, "sqlstate", None) == "40P01", read
        assert await install_state(observer) == (baseline_rows, baseline_tenants)
    finally:
        await psql.close()
        await observer.close()
        await engine.dispose()


def test_reset_completes_when_the_live_poll_intake_closes_a_lock_cycle(
    reset_database: str,
) -> None:
    asyncio.run(reset_beside_poll(reset_database))


# The live read's own deadlock_timeout, longer than the test. Postgres checks
# a waiting backend for a cycle once, deadlock_timeout into its wait; a live
# read that began waiting before the cycle closed has spent that one check, so
# from then on it never looks again. A timeout the test cannot reach is that
# state without waiting for the check to pass.
LIVE_DEADLOCK_TIMEOUT = "1h"


async def reset_closing_a_checked_cycle(url: str) -> None:
    """The cycle shape #5524 left open: the reset is the last backend to wait.

    A third transaction holds agents, so the reset takes work_items and stalls
    there. The poll then waits on work_items while the reset waits on that
    third holder, so its one deadlock check finds no cycle (modelled by
    LIVE_DEADLOCK_TIMEOUT). When the holder commits, the reset moves on to
    agent_channels, which the poll holds, and closes the cycle. Only the
    reset's own check can find it now, so the reset runs beside the harness's
    cycle breaker, as reset_case runs it.
    """

    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    observer = await asyncpg.connect(**connect_args(url))
    psql = await asyncpg.connect(**connect_args(url))
    holder = await asyncpg.connect(**connect_args(url))
    breaker = await asyncpg.connect(**connect_args(url))
    breaker_pid = await breaker.fetchval("SELECT pg_backend_pid()")
    breaking = asyncio.create_task(breaker.execute(reset_cycle_breaker_sql()))
    try:
        baseline_rows, baseline_tenants = await install_state(observer)
        async with sessions() as session:
            tenant = Tenant(deployment_id="acme-case")
            session.add(tenant)
            await session.flush()
            agent = Agent(name="acme-bot", tenant_id=tenant.id)
            session.add(agent)
            await session.flush()
            session.add(
                AgentChannel(
                    agent_id=agent.id,
                    tenant_id=tenant.id,
                    kind="github",
                    address=REPOSITORY,
                    trigger_label="acme-label",
                )
            )
            await session.commit()
        pid = await psql.fetchval("SELECT pg_backend_pid()")
        async with sessions() as poll:
            await poll.execute(text(f"SET LOCAL deadlock_timeout = '{LIVE_DEADLOCK_TIMEOUT}'"))
            poll_pid = await poll.scalar(text("SELECT pg_backend_pid()"))
            assert await bound_repositories(poll) == [REPOSITORY]
            holding = holder.transaction()
            await holding.start()
            await holder.fetchval("SELECT count(*) FROM curie.agents")
            resetting = asyncio.create_task(
                start_reset(psql, observer, baseline_rows, baseline_tenants)
            )
            await reset_waits_on(observer, pid, "curie.agents", resetting)
            reading = asyncio.create_task(open_work_item_repositories(poll))
            await reset_waits_on(observer, poll_pid, "curie.work_items", reading)
            await holding.commit()
            reset, read = await asyncio.gather(resetting, reading, return_exceptions=True)
        assert not isinstance(reset, BaseException), (
            f"the reset was aborted: {type(reset).__name__} "
            f"SQLSTATE {getattr(reset, 'sqlstate', None)}: {reset}"
        )
        # The breaker cancelled the poll's read, which the reconciler repeats
        # on its next pass like any failed pass.
        assert isinstance(read, DBAPIError), f"the poll read was not cancelled: {read!r}"
        assert getattr(read.orig, "sqlstate", None) == "57014", read
        assert await install_state(observer) == (baseline_rows, baseline_tenants)
    finally:
        try:
            await observer.execute("SELECT pg_cancel_backend($1)", breaker_pid)
            with contextlib.suppress(asyncpg.QueryCanceledError):
                await breaking
        finally:
            await breaker.close()
            await holder.close()
            await psql.close()
            await observer.close()
            await engine.dispose()


async def start_reset(
    psql: asyncpg.Connection,
    observer: asyncpg.Connection,
    table_rows: tuple[tuple[str, int], ...],
    tenants: frozenset[str],
) -> None:
    await psql.execute(transaction_sql(reset_sql(table_rows, tenants)))


def test_reset_completes_when_it_is_the_last_to_wait_in_a_lock_cycle(
    reset_database: str,
) -> None:
    asyncio.run(reset_closing_a_checked_cycle(reset_database))


PSQL_STAND_IN = HERE / "psql_stand_in.py"
# Looks for the breaker's own backend; each autocommit query sees fresh activity.
BREAKER_BACKENDS = (
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() AND query LIKE 'DO $c4_breaker$%'"
)
# The application_name the breaker reports once it has seen the reset's lock.
BREAKER_ARMED = (
    "SELECT count(*) FROM pg_stat_activity "
    "WHERE datname = current_database() "
    f"AND application_name = '{RESET_BREAKER_ARMED_NAME}'"
)
# The reset is waiting on work_items.
RESET_HELD = (
    "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
    "WHERE NOT l.granted AND l.relation = 'curie.work_items'::regclass "
    "AND a.datname = current_database()"
)
# The breaker stops within a few of its polls once the reset has ended.
BREAKER_EXIT_DEADLINE_SECONDS = 5


async def breaker_outlives_killed_shell(url: str) -> None:
    """SIGKILL the reset wrapper's shell; its breaker must still end with the reset."""

    engine = create_async_engine(url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    observer = await asyncpg.connect(**connect_args(url))
    holder = await asyncpg.connect(**connect_args(url))
    shell: subprocess.Popen[bytes] | None = None
    try:
        table_rows, tenants = await install_state(observer)
        # A case's tenant: only a committed reset removes it.
        async with sessions() as session:
            session.add(Tenant(deployment_id="acme-case"))
            await session.commit()
        assert await install_state(observer) != (table_rows, tenants)
        holding = holder.transaction()
        await holding.start()
        await holder.fetchval("SELECT count(*) FROM curie.work_items")
        shell = subprocess.Popen(
            [
                "sh", "-c", RESET_WITH_BREAKER, "c4-reset",
                reset_cycle_breaker_sql(), transaction_sql(reset_sql(table_rows, tenants)),
                sys.executable, str(PSQL_STAND_IN), "-U", "postgres", "-d", "postgres",
                "-At", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose",
            ],
            env={**os.environ, "DATABASE_URL": url},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )  # fmt: skip
        deadline = time.monotonic() + BLOCK_DEADLINE_SECONDS
        # The reset is held on work_items and the breaker has seen its lock.
        while not (await observer.fetchval(RESET_HELD) and await observer.fetchval(BREAKER_ARMED)):
            assert shell.poll() is None, "the reset wrapper exited before the reset blocked"
            assert time.monotonic() < deadline, "the breaker never saw the held reset"
        shell.kill()
        shell.wait()
        # The killed shell takes neither its reset nor its breaker with it.
        assert await observer.fetchval(RESET_HELD), "the reset ended with its shell"
        assert await observer.fetchval(BREAKER_ARMED), "the breaker ended with its shell"
        await holding.commit()
        deadline = time.monotonic() + BREAKER_EXIT_DEADLINE_SECONDS
        while await observer.fetchval(BREAKER_BACKENDS):
            assert time.monotonic() < deadline, (
                "the breaker outlived the reset after its shell was killed"
            )
        # The reset committed: the case's tenant is gone.
        assert await install_state(observer) == (table_rows, tenants)
    finally:
        if shell is not None and shell.poll() is None:
            shell.kill()
            shell.wait()
        try:
            await observer.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND query LIKE 'DO $c4_breaker$%'"
            )
        finally:
            await holder.close()
            await observer.close()
            await engine.dispose()


def test_breaker_ends_with_the_reset_when_its_shell_is_killed(reset_database: str) -> None:
    asyncio.run(breaker_outlives_killed_shell(reset_database))


PSQL_EXEC = ("exec", "statefulset/curie-postgres", "--", "psql", "-c", "SELECT 1")


@pytest.mark.parametrize(
    ("argv", "stderr", "category"),
    [
        pytest.param(PSQL_EXEC, DEADLOCK_REPORT, " with SQLSTATE 40P01", id="database-error"),
        pytest.param(PSQL_EXEC, EXEC_REFUSAL, "", id="exec-refusal"),
        # Only psql's own report is parsed; other tools' text is never quoted.
        pytest.param(("get", "pods"), DEADLOCK_REPORT, "", id="not-psql"),
    ],
)
def test_failed_psql_command_shows_only_its_sqlstate(
    tmp_path: Path, argv: tuple[str, ...], stderr: str, category: str
) -> None:
    report = tmp_path / "stderr.txt"
    report.write_text(stderr)
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(f"#!/bin/sh\ncat '{report}' >&2\nexit 1\n")
    kubectl.chmod(0o755)
    run = AdmittedKind(tmp_path / "install", Path(sys.executable))
    run.root.mkdir()
    with pytest.raises(RuntimeError) as failure:
        run.command(str(kubectl), "--context", "kind-ci-fixture", *argv)
    assert str(failure.value) == (
        f"candidate infrastructure command kubectl --context failed{category}; "
        "redacted details retained in the private fixture diagnostics database"
    )
    with sqlite3.connect(run.diagnostic_path) as diagnostics:
        (detail,) = diagnostics.execute("SELECT detail FROM failures").fetchone()
    assert stderr.splitlines()[0] in detail
