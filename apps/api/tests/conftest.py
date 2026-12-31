"""Shared fixtures: a DISPOSABLE per-run database + a TestClient.

Every suite run provisions its own throwaway database on the compose Postgres
server (curie_test_<utc>_<rand>), migrates it, and drops it at teardown, so the
tests never touch the shared `curie` database. This is the deterministic fix
for the cross-lane failure where one lane's migration stamped the shared DB ahead
of main and reddened another lane's suite. Integration tests still run against a
real Postgres (and real Valkey/Langfuse); nothing here mocks them.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
from curie_api.config import get_settings

# Deferred to first db-touching fixture use (see _lazy_db_imports):
# asyncpg, redis, alembic.command, botocore exceptions, curie_api.main,
# curie_test_support.valkey, fastapi TestClient, sqlalchemy helpers.
# Pure unit tests in this directory never request a db fixture, so a worker
# holding only those tests must not pay this import graph at collection.
asyncpg: Any = None
redis: Any = None
command: Any = None
ConnectionClosedError = ConnectTimeoutError = EndpointConnectionError = ReadTimeoutError = ()  # type: ignore[assignment]
create_app: Any = None
connect_or_skip: Any = None
TestClient: Any = None
make_url: Any = None
URL: Any = None
DBAPIError: Any = None
AsyncEngine: Any = None
create_async_engine: Any = None
NullPool: Any = None
text: Any = None
_db_imports_done = False


def _lazy_db_imports() -> None:
    global _db_imports_done, asyncpg, redis, command, create_app
    global connect_or_skip, TestClient, make_url, URL, DBAPIError, AsyncEngine
    global create_async_engine, NullPool, text
    global ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError, ReadTimeoutError
    if _db_imports_done:
        return
    import asyncpg as _asyncpg
    import redis as _redis
    from alembic import command as _command
    from botocore.exceptions import (
        ConnectionClosedError as _CCE,
    )
    from botocore.exceptions import (
        ConnectTimeoutError as _CTE,
    )
    from botocore.exceptions import (
        EndpointConnectionError as _ECE,
    )
    from botocore.exceptions import (
        ReadTimeoutError as _RTE,
    )
    from curie_api.main import create_app as _create_app
    from curie_test_support.valkey import connect_or_skip as _connect_or_skip
    from fastapi.testclient import TestClient as _TestClient
    from sqlalchemy import make_url as _make_url
    from sqlalchemy.engine import URL as _URL
    from sqlalchemy.exc import DBAPIError as _DBAPIError
    from sqlalchemy.ext.asyncio import AsyncEngine as _AsyncEngine
    from sqlalchemy.ext.asyncio import create_async_engine as _create_engine
    from sqlalchemy.pool import NullPool as _NullPool
    from sqlalchemy.sql import text as _text

    asyncpg, redis, command = _asyncpg, _redis, _command
    ConnectionClosedError, ConnectTimeoutError = _CCE, _CTE
    EndpointConnectionError, ReadTimeoutError = _ECE, _RTE
    create_app, connect_or_skip, TestClient = _create_app, _connect_or_skip, _TestClient
    make_url, URL, DBAPIError, AsyncEngine = _make_url, _URL, _DBAPIError, _AsyncEngine
    create_async_engine, NullPool, text = _create_engine, _NullPool, _text
    _db_imports_done = True

# Test modules import shared helpers from this directory; see _migration_support.
sys.path.insert(0, str(Path(__file__).resolve().parent))
# The shared forge fakes hold fixtures and asserts that lived in test modules;
# keep pytest's assertion detail for them.
pytest.register_assert_rewrite("forge_fakes")

from identity_fence_support import (  # noqa: E402
    fence_key_for_worker,
    installed_fence_key,
)

# Deferred: _migration_support imports asyncpg/alembic/sqlalchemy at module
# level, which pure unit tests here never touch. Bound on first db-fixture use.
_migration_support: Any = None


def _ms() -> Any:
    global _migration_support
    if _migration_support is None:
        import _migration_support as _m

        _migration_support = _m
    return _migration_support


@pytest.fixture(scope="session")
def identity_fence_key(testrun_uid: str, worker_id: str) -> str:
    """@spec IDENTITY-WRITER-LIFETIME-V1-10."""
    return fence_key_for_worker(testrun_uid, worker_id)


@pytest.fixture(autouse=True)
def identity_fence_backend(identity_fence_key: str) -> Iterator[str]:
    """@spec IDENTITY-WRITER-LIFETIME-V1-10."""
    with installed_fence_key(identity_fence_key):
        yield identity_fence_key


# The object-store credential the suite talks to compose's RustFS with. The code
# default in `curie_api.config` is deliberately empty so that omitting these
# variables selects the AWS provider chain instead (the key-free BYO object-store
# path, #1559), which means the test environment has to name the dev credential
# itself rather than leaning on a production default. Declaring it here also makes
# the suite independent of whatever ambient AWS credentials the developer's machine
# happens to carry, which previously decided the result. `setdefault`, so a
# contributor pointing the suite at another store by exporting their own value wins.
os.environ.setdefault("S3_ACCESS_KEY", "rustfs")
os.environ.setdefault("S3_SECRET_KEY", "rustfssecret")
# Production enables the work-item reconciler. Suite create_app() must not:
# a 5s pass races TRUNCATE on the shared engine. Loop tests construct it.
os.environ.setdefault("CURIE_WORK_ITEM_RECONCILER_ENABLED", "false")
# The learned rule settlement sweep has no off switch; its first sweep waits one
# interval, so a suite app's never runs. Its tests drive start_rule_settlement.
os.environ.setdefault("MEMORY_RULE_SETTLEMENT_INTERVAL_S", "86400")
# The deploy notice outbox reconciler likewise: its 5s pass holds pooled
# connections from the TestClient's loop, which a test driving the same app
# from its own loop then receives (#1331). Its tests call reconcile_once.
os.environ.setdefault("CURIE_DEPLOY_NOTICE_RECONCILER_ENABLED", "false")
# The expiry sweeper, dead-letter watcher, UI evidence reconciler and DB pool
# watch are idle background loops whose dedicated tests override their intervals
# or invoke their pass functions directly. Turning them off by default avoids
# starting and cancelling extra tasks (and eager Valkey/pool-watch startup work)
# on every function-scoped TestClient(create_app()) lifespan.
os.environ.setdefault("APPROVAL_SWEEP_INTERVAL_S", "0")
os.environ.setdefault("DEAD_LETTER_WATCH_INTERVAL_S", "0")
os.environ.setdefault("UI_EVIDENCE_RECONCILE_INTERVAL_S", "0")
os.environ.setdefault("DB_POOL_WATCH_INTERVAL_SECONDS", "0")
# The suite's create_app() is one process with no pod template to compare, which
# the personal rollout hold (#5377) treats as held. Its tests turn it back on.
os.environ.setdefault("CURIE_PERSONAL_ROLLOUT_HOLD", "false")
get_settings.cache_clear()
# A dedicated placeholder attester key for authenticated chat approval tests.
# It is intentionally distinct from the platform key: sharing those keys would
# let any platform-key holder forge the Slack identity/channel proof ADR-0106
# requires the dispatcher alone to attest.
os.environ.setdefault(
    "CURIE_APPROVAL_CHAT_ATTESTER_SECRET", "approval-chat-attester-test-secret"
)
# A dedicated placeholder remediation authority key (ADR 0231) for the policy
# bind and arm routes. It is intentionally distinct from the platform key: the
# point of the key is that a holder of the platform key (every worker) cannot
# satisfy it, so a test suite where the two match would prove nothing.
os.environ.setdefault(
    "CURIE_REMEDIATION_AUTHORITY_KEY", "remediation-authority-test-secret"
)

DB_PREFIX = "curie_test_"
TS_FORMAT = "%Y%m%d%H%M%S"


async def _admin_connect(base: URL) -> asyncpg.Connection:
    """Connect to the `postgres` maintenance DB to run CREATE/DROP DATABASE."""

    try:
        return await asyncpg.connect(
            user=base.username,
            password=base.password,
            host=base.host,
            port=base.port,
            database="postgres",
        )
    except OSError as exc:
        exc.add_note(
            f"could not connect to Postgres at {base.host}:{base.port}: start the compose stack"
        )
        raise


def _stale(datname: str, cutoff: datetime) -> bool:
    """A disposable DB is stale if its embedded timestamp is older than cutoff."""

    try:
        stamp = datname[len(DB_PREFIX) :].split("_", 1)[0]
        return datetime.strptime(stamp, TS_FORMAT).replace(tzinfo=UTC) < cutoff
    except ValueError:
        return False


async def _provision(base: URL, run_db: str) -> None:
    conn = await _admin_connect(base)
    try:
        role = await conn.fetchrow(
            "select rolcreatedb, rolsuper from pg_roles where rolname = current_user"
        )
        if not (role and (role["rolcreatedb"] or role["rolsuper"])):
            raise RuntimeError(
                f"Postgres role {base.username!r} lacks CREATEDB; grant it "
                "(ALTER ROLE ... CREATEDB) or run the suite as a superuser role."
            )
        # Self-heal: a suite that died mid-run leaves its database behind; drop
        # any disposable DB older than a day before creating this run's. The
        # LIKE underscores are escaped (they are wildcards otherwise) and a
        # literal startswith guard ensures we only ever drop our own databases.
        cutoff = datetime.now(UTC) - timedelta(days=1)
        like = DB_PREFIX.replace("_", r"\_") + "%"
        for row in await conn.fetch(
            r"select datname from pg_database where datname like $1 escape '\'",
            like,
        ):
            name: str = row["datname"]
            if name.startswith(DB_PREFIX) and _stale(name, cutoff):
                await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{run_db}"')
    finally:
        await conn.close()


async def _drop(base: URL, run_db: str) -> None:
    conn = await _admin_connect(base)
    try:
        await conn.execute(f'DROP DATABASE IF EXISTS "{run_db}" WITH (FORCE)')
    finally:
        await conn.close()


@pytest.fixture(scope="session")
def _disposable_db() -> Any:
    _lazy_db_imports()
    # Not autouse: pure unit tests (no client/db fixtures) still run without a
    # database. Any db-touching fixture (client, migrated, clean_db) pulls this
    # in, which sets DATABASE_URL before the app engine or alembic is created.
    base = make_url(get_settings().database_url)
    run_db = (
        f"{DB_PREFIX}{datetime.now(UTC).strftime(TS_FORMAT)}_{secrets.token_hex(3)}"
    )
    asyncio.run(_provision(base, run_db))

    # Point the app + alembic at the disposable DB for the rest of the session.
    os.environ["DATABASE_URL"] = base.set(database=run_db).render_as_string(
        hide_password=False
    )
    get_settings.cache_clear()
    try:
        # Inside the try so a failed migration still drops the run's database.
        command.upgrade(_ms().alembic_config(), "head")
        truncate_session = _TruncateSession(os.environ["DATABASE_URL"])
        global _ACTIVE_TRUNCATE_SESSION
        _ACTIVE_TRUNCATE_SESSION = truncate_session
        try:
            yield run_db
        finally:
            _ACTIVE_TRUNCATE_SESSION = None
            truncate_session.close()
    finally:
        asyncio.run(_drop(base, run_db))
        os.environ.pop("DATABASE_URL", None)
        get_settings.cache_clear()


@pytest.fixture(scope="session")
def migrated(_disposable_db: Any) -> None:
    """The disposable DB is created and migrated by _disposable_db."""


def _truncate_sql() -> Any:
    _lazy_db_imports()
    return text(
    "TRUNCATE curie.signal_occurrences, curie.execution_requests, curie.work_items, "
    "curie.deploy_notice_outbox, "
    "curie.approvals, curie.deployments, "
    "curie.agent_versions, curie.agents, "
    "curie.console_sessions, curie.github_review_deliveries, "
    "curie.factory_poll_cursors, curie.tenant_identity_providers, "
    "curie.factory_facts_requests, "
    "curie.personal_claude_enrollments, "
    "curie.personal_claude_custody CASCADE"
    )


_TRUNCATE_SQL: Any = None


async def _truncate_once(url: str) -> None:
    _lazy_db_imports()
    engine = create_async_engine(url, poolclass=NullPool)
    try:
        async with engine.begin() as conn:
            await conn.execute(_truncate_sql())
    finally:
        await engine.dispose()


async def _truncate() -> None:
    await _truncate_once(get_settings().database_url)


class _TruncateSession:
    """Worker-scoped event loop and single-connection engine for clean_db.

    Reuses one asyncpg connection across tests in the worker instead of opening
    and tearing down a fresh SQLAlchemy engine and TCP connection on every test.
    Falls back to a disposable NullPool engine if a test temporarily changes
    DATABASE_URL away from the worker's disposable database.
    """

    def __init__(self, url: str) -> None:
        _lazy_db_imports()
        self._url = url
        self._runner = asyncio.Runner()
        self._engine: AsyncEngine = create_async_engine(
            url, pool_size=1, max_overflow=0
        )

    async def _run_truncate(self) -> None:
        try:
            async with self._engine.begin() as conn:
                await conn.execute(_truncate_sql())
        except (DBAPIError, asyncpg.PostgresConnectionError, OSError):
            await self._engine.dispose()
            async with self._engine.begin() as conn:
                await conn.execute(_truncate_sql())

    def truncate(self) -> None:
        current_url = get_settings().database_url
        if current_url != self._url:
            self._runner.run(_truncate_once(current_url))
            return
        self._runner.run(self._run_truncate())

    def close(self) -> None:
        try:
            self._runner.run(self._engine.dispose())
        finally:
            self._runner.close()


_ACTIVE_TRUNCATE_SESSION: _TruncateSession | None = None


@pytest.fixture
def clean_db(migrated: None) -> None:
    _lazy_db_imports()
    if _ACTIVE_TRUNCATE_SESSION is not None:
        _ACTIVE_TRUNCATE_SESSION.truncate()
        return
    asyncio.run(_truncate())


@pytest.fixture
def client(_disposable_db: Any) -> Any:
    _lazy_db_imports()
    # Depends on _disposable_db so the app engine is built against the disposable
    # DB (the app lifespan already requires the compose stack: RustFS, Valkey).
    # Give each fixture instance its own client address so a session request in
    # one test cannot consume another test's Valkey rate limit budget.
    suffix = secrets.token_hex(8)
    address = "2001:db8::" + ":".join(
        suffix[index : index + 4] for index in range(0, 16, 4)
    )
    with _test_client(TestClient(create_app(), client=(address, 5000))) as test_client:
        yield test_client


@contextmanager
def _test_client(client: TestClient) -> Iterator[TestClient]:
    try:
        with client:
            yield client
    except (
        EndpointConnectionError,
        ConnectionClosedError,
        ConnectTimeoutError,
        ReadTimeoutError,
    ) as exc:
        endpoint = urlsplit(get_settings().s3_endpoint_url)
        port = endpoint.port or (443 if endpoint.scheme == "https" else 80)
        exc.add_note(
            f"could not connect to RustFS at {endpoint.hostname}:{port}: start the compose stack"
        )
        raise


# --- hook ingress fixtures (test_hooks.py, test_hook_partition.py) -------------
#
# Shared here rather than imported across test modules: the suite runs under
# ``--import-mode=importlib`` with no ``__init__.py``, so one test module
# cannot reliably import another by name, but pytest discovers conftest
# fixtures regardless of import mode.


@pytest.fixture
def runs_stream() -> Iterator[str]:
    """A per-test runs stream, so enqueued turns never leak between tests."""

    name = f"test:curie:runs:{uuid.uuid4().hex}"
    os.environ["RUNS_STREAM"] = name
    get_settings.cache_clear()
    yield name
    os.environ.pop("RUNS_STREAM", None)
    get_settings.cache_clear()


@pytest.fixture
def valkey(runs_stream: str) -> Iterator[redis.Redis]:
    _lazy_db_imports()
    client = connect_or_skip(decode_responses=True)
    yield client
    client.delete(runs_stream)
    client.close()


@pytest.fixture
def hooks_client(_disposable_db: Any, runs_stream: str) -> Iterator[TestClient]:
    _lazy_db_imports()
    # Built AFTER runs_stream so the app reads the per-test stream name.
    with _test_client(TestClient(create_app())) as test_client:
        yield test_client


@pytest.fixture
def auth_headers() -> dict[str, str]:
    return {"X-API-Key": get_settings().api_key}


@pytest.fixture(scope="session")
def _migration_templates() -> Iterator[Any]:
    _lazy_db_imports()
    templates = _ms().MigrationTemplates(make_url(get_settings().database_url))
    try:
        yield templates
    finally:
        templates.drop_all()


@pytest.fixture
def isolated_migration_db(
    _migration_templates: Any,
) -> Iterator[Any]:
    """A throwaway database ALL to itself, for a test that downgrades/upgrades.

    The session ``_disposable_db`` is shared across every test in the run, so
    running ``alembic downgrade`` against it mid-suite disrupts siblings (the
    approval sweeper tests seed rows and count them). apps/api/CLAUDE.md is
    explicit: migrations are tested against a database of their own, never
    shared state. This provisions one, points DATABASE_URL + alembic at it for
    the test, and drops it after, restoring the session URL so nothing else is
    perturbed. It starts empty; ``.at(revision)`` swaps in a clone of the
    session template at that revision.
    """
    _lazy_db_imports()
    base = make_url(get_settings().database_url)
    run_db = f"curie_test_mig_{secrets.token_hex(4)}"
    saved_url = os.environ.get("DATABASE_URL")
    asyncio.run(_ms().admin_execute(base, f'CREATE DATABASE "{run_db}"'))
    try:
        os.environ["DATABASE_URL"] = _ms().render_url(base.set(database=run_db))
        get_settings.cache_clear()
        yield _ms().IsolatedMigrationDb(base, run_db, _migration_templates)
    finally:
        if saved_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = saved_url
        get_settings.cache_clear()
        asyncio.run(_ms().admin_execute(base, f'DROP DATABASE IF EXISTS "{run_db}" WITH (FORCE)'))
