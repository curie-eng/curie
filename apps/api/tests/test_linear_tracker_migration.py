"""Migration 0216: the ``linear`` trigger label surface and text status comment ids.

Every test runs on a private database (``isolated_migration_db``), never the
shared one, per apps/api/CLAUDE.md.
"""

from __future__ import annotations

import uuid

import pytest
from _migration_support import (
    IsolatedMigrationDb,
    alembic_config,
    column_names,
    sql_dicts,
    sql_rows,
    stamped_revision,
)
from alembic import command
from sqlalchemy.exc import IntegrityError

BELOW = "0215"
REVISION = "0216"
LABEL = "factory"


def _agent() -> uuid.UUID:
    agent_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
        {"id": agent_id, "name": f"acme-linear-{agent_id.hex[:8]}"},
    )
    return agent_id


def _bind(kind: str, address: str, label: str | None, adapter: str | None = None) -> uuid.UUID:
    binding_id = uuid.uuid4()
    sql_dicts(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address, adapter, trigger_label) "
        "VALUES (:id, :agent, :kind, :address, :adapter, :label)",
        {
            "id": binding_id,
            "agent": _agent(),
            "kind": kind,
            "address": address,
            "adapter": adapter,
            "label": label,
        },
    )
    return binding_id


def _check(name: str) -> str:
    [row] = sql_rows(
        "SELECT pg_get_constraintdef(c.oid) FROM pg_constraint c "
        "JOIN pg_namespace n ON n.oid = c.connamespace "
        "WHERE n.nspname = 'curie' AND c.conname = :name",
        {"name": name},
    )
    return str(row[0])


def test_0216_admits_a_linear_label_and_refuses_a_downgrade_that_would_drop_it(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    with pytest.raises(IntegrityError, match="agent_channels_trigger_label_ck"):
        _bind("linear", "acme-linear-refused", LABEL)
    assert "comment_ref" not in column_names("factory_terminal_notices")

    cfg = alembic_config()
    command.upgrade(cfg, REVISION)
    assert stamped_revision() == REVISION
    assert "comment_ref" in column_names("factory_terminal_notices")
    assert "comment_ref" in _check("factory_terminal_notices_comment_ck")
    binding = _bind("linear", "acme-linear", LABEL)
    with pytest.raises(IntegrityError, match="agent_channels_trigger_label_ck"):
        _bind("slack", "C0EXAMPLE1", LABEL, adapter="default")

    with pytest.raises(RuntimeError, match="1 linear surface"):
        command.downgrade(cfg, BELOW)
    assert stamped_revision() == REVISION
    assert "comment_ref" in column_names("factory_terminal_notices")

    sql_rows("UPDATE curie.agent_channels SET trigger_label = NULL WHERE id = :id", {"id": binding})
    command.downgrade(cfg, BELOW)
    assert stamped_revision() == BELOW
    assert "comment_ref" not in column_names("factory_terminal_notices")
    assert "comment_ref" not in _check("factory_terminal_notices_comment_ck")
    with pytest.raises(IntegrityError, match="agent_channels_trigger_label_ck"):
        _bind("linear", "acme-linear-again", LABEL)

    command.upgrade(cfg, REVISION)
    assert stamped_revision() == REVISION
