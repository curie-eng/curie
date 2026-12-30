"""Migration 0204 stores factory autonomy policies and enrolled workflows (ADR 0299).

Real Postgres, driven through Alembic from the revision below it.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from _migration_support import (
    IsolatedMigrationDb,
    alembic_config,
    constraint_exists,
    sql_rows,
    stamped_revision,
)
from alembic import command
from sqlalchemy.exc import DBAPIError, IntegrityError

REVISION = "0204"
BELOW = "0203"
STAMP = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
TABLES = ("factory_autonomy_policies", "factory_autonomy_workflows")


def _tables() -> set[str]:
    rows = sql_rows("SELECT tablename FROM pg_tables WHERE schemaname = 'curie'")
    return {row[0] for row in rows} & set(TABLES)


def _agent() -> uuid.UUID:
    agent_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
        {"id": agent_id, "name": f"m0204-{agent_id.hex[:8]}"},
    )
    return agent_id


def _policy(agent_id: uuid.UUID, **values: Any) -> None:
    row = {"agent_id": agent_id, "default_level": 2, "version": 1} | values
    sql_rows(
        f"INSERT INTO curie.factory_autonomy_policies ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + name for name in row)})",
        row,
    )


def _workflow(agent_id: uuid.UUID, **values: Any) -> None:
    row = {
        "agent_id": agent_id,
        "repo_kind": "github",
        "repo_host": "github.com",
        "repo_project_id": "101",
        "repo_path": "acme-corp/acme-bot",
        "workflow_id": 7,
        "override_level": 3,
        "updated_by_id": "platform-key",
        "updated_by_login": "platform key",
    } | values
    sql_rows(
        f"INSERT INTO curie.factory_autonomy_workflows ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + name for name in row)})",
        row,
    )


def test_upgrade_creates_both_tables_and_downgrade_removes_them(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert _tables() == set()
    config = alembic_config()
    command.upgrade(config, REVISION)
    assert stamped_revision() == REVISION
    assert _tables() == set(TABLES)
    for name in (
        "factory_autonomy_policies_default_level_ck",
        "factory_autonomy_policies_version_ck",
        "factory_autonomy_policies_updated_ck",
        "factory_autonomy_workflows_pkey",
        "factory_autonomy_workflows_override_level_ck",
        "factory_autonomy_workflows_identity_ck",
        "factory_autonomy_workflows_workflow_id_ck",
    ):
        assert constraint_exists(name), name

    command.downgrade(config, BELOW)
    assert stamped_revision() == BELOW
    assert _tables() == set()
    command.upgrade(config, REVISION)
    assert _tables() == set(TABLES)
    assert sql_rows("SELECT count(*) FROM curie.factory_autonomy_policies") == [(0,)]


@pytest.mark.parametrize("enrolled", [False, True], ids=["policy-only", "with-workflow"])
def test_downgrade_refuses_while_a_policy_is_stored(
    isolated_migration_db: IsolatedMigrationDb, enrolled: bool
) -> None:
    isolated_migration_db.at(REVISION)
    agent_id = _agent()
    _policy(agent_id)
    if enrolled:
        _workflow(agent_id)
    before = (
        sql_rows("SELECT * FROM curie.factory_autonomy_policies"),
        sql_rows("SELECT * FROM curie.factory_autonomy_workflows"),
    )
    with pytest.raises(DBAPIError, match="factory_autonomy_policies_present"):
        command.downgrade(alembic_config(), BELOW)
    assert stamped_revision() == REVISION
    assert _tables() == set(TABLES)
    assert (
        sql_rows("SELECT * FROM curie.factory_autonomy_policies"),
        sql_rows("SELECT * FROM curie.factory_autonomy_workflows"),
    ) == before


@pytest.mark.parametrize(
    "values",
    [
        {"default_level": 5},
        {"default_level": -1},
        {"version": 0},
        {"updated_by_id": "principal:x"},  # who without login or when
        {"updated_by_id": " ", "updated_by_login": "x", "updated_at": STAMP},
    ],
)
def test_the_policy_table_refuses_invalid_rows(
    isolated_migration_db: IsolatedMigrationDb, values: dict[str, Any]
) -> None:
    isolated_migration_db.at(REVISION)
    agent_id = _agent()
    with pytest.raises(IntegrityError):
        _policy(agent_id, **values)
    assert sql_rows("SELECT count(*) FROM curie.factory_autonomy_policies") == [(0,)]


@pytest.mark.parametrize(
    "values",
    [
        {"override_level": 5},
        {"workflow_id": 0},
        {"repo_kind": ""},
        {"repo_host": "  "},
        {"repo_project_id": ""},
        {"repo_path": " "},
        {"updated_by_login": ""},
    ],
)
def test_the_workflow_table_refuses_invalid_rows(
    isolated_migration_db: IsolatedMigrationDb, values: dict[str, Any]
) -> None:
    isolated_migration_db.at(REVISION)
    agent_id = _agent()
    _policy(agent_id)
    with pytest.raises(IntegrityError):
        _workflow(agent_id, **values)
    assert sql_rows("SELECT count(*) FROM curie.factory_autonomy_workflows") == [(0,)]


def test_inherit_is_null_and_a_workflow_needs_its_policy_and_cascades(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REVISION)
    orphan = _agent()
    with pytest.raises(IntegrityError):
        _workflow(orphan)
    agent_id = _agent()
    _policy(agent_id)
    _workflow(agent_id, override_level=None)
    with pytest.raises(IntegrityError):
        _workflow(agent_id, repo_path="acme-corp/renamed")  # same identity, other path
    assert sql_rows("SELECT override_level FROM curie.factory_autonomy_workflows") == [(None,)]
    sql_rows("DELETE FROM curie.agents WHERE id = :id", {"id": agent_id})
    assert sql_rows(
        "SELECT (SELECT count(*) FROM curie.factory_autonomy_policies) "
        "+ (SELECT count(*) FROM curie.factory_autonomy_workflows)"
    ) == [(0,)]
