"""Migration 0215 widens the reply wire check to 1.6 and adds the approval status outbox.

Real Postgres, on a database of its own. The upgrade runs from 0214 with a
binding the release below wrote, and the downgrade returns there only while no
1.6 binding and no outbox row would be lost (ADR 0309).
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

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

_SETTLED = datetime(2026, 1, 1, tzinfo=UTC)
REVISION = "0215"
BELOW = "0214"
WIRE_CHECK = "agent_channels_reply_wire_version_ck"


def _outbox_exists() -> bool:
    return bool(sql_rows("SELECT to_regclass('curie.approval_status_outbox') IS NOT NULL")[0][0])


def _binding(wire: str | None) -> tuple[uuid.UUID, uuid.UUID]:
    agent_id, binding_id = uuid.uuid4(), uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
        {"id": agent_id, "name": f"m0215-{agent_id.hex[:8]}"},
    )
    sql_rows(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address, endpoint, adapter, "
        "reply_wire_version) VALUES (:id, :agent, 'email', :address, "
        "'http://adapter.example/reply', 'mail-example', :wire)",
        {"id": binding_id, "agent": agent_id, "address": f"{binding_id.hex[:8]}@example.test",
         "wire": wire},
    )
    return agent_id, binding_id


def _approval(agent_id: uuid.UUID) -> uuid.UUID:
    approval_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.approvals (id, agent_id, conversation_id, author, summary, "
        "dedupe_key, reply_kind, reply_channel, status) VALUES (:id, :agent, 'conv-example', "
        "'requester-example', 'Ship the patch', :dedupe, 'email', 'a@example.test', 'pending')",
        {"id": approval_id, "agent": agent_id, "dedupe": uuid.uuid4().hex},
    )
    return approval_id


def test_upgrade_from_0214_accepts_1_6_and_downgrade_refuses_to_lose_it(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert not _outbox_exists()
    with pytest.raises(IntegrityError):
        _binding("1.6")
    _binding("1.5")

    config = alembic_config()
    command.upgrade(config, REVISION)
    assert stamped_revision() == REVISION
    assert constraint_exists(WIRE_CHECK)
    assert _outbox_exists()
    agent_id, binding_id = _binding("1.6")
    _binding(None)
    with pytest.raises(IntegrityError):
        _binding("1.7")

    # A 1.6 binding would be lost: the downgrade refuses and changes nothing.
    with pytest.raises(DBAPIError, match="reply_wire_1_6_data_present"):
        command.downgrade(config, BELOW)
    assert stamped_revision() == REVISION

    sql_rows(
        "UPDATE curie.agent_channels SET reply_wire_version = '1.5' WHERE id = :id",
        {"id": binding_id},
    )
    approval_id = _approval(agent_id)
    sql_rows(
        "INSERT INTO curie.approval_status_outbox (delivery_id, approval_id, sequence, payload) "
        "VALUES (:id, :approval, 2, '{}'::jsonb)",
        {"id": uuid.uuid4(), "approval": approval_id},
    )
    # An owed or settled status row would be lost too.
    with pytest.raises(DBAPIError, match="reply_wire_1_6_data_present"):
        command.downgrade(config, BELOW)
    assert stamped_revision() == REVISION

    sql_rows("DELETE FROM curie.approval_status_outbox", {})
    command.downgrade(config, BELOW)
    assert stamped_revision() == BELOW
    assert not _outbox_exists()
    with pytest.raises(IntegrityError):
        _binding("1.6")
    command.upgrade(config, REVISION)
    assert stamped_revision() == REVISION


def test_the_outbox_row_shape_refuses_what_the_delivery_loop_cannot_settle(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REVISION)
    agent_id, _ = _binding("1.6")
    approval_id = _approval(agent_id)

    def insert(**overrides: object) -> None:
        values: dict[str, object] = {
            "id": uuid.uuid4(), "approval": approval_id, "sequence": 2, "status": "pending",
            "attempts": 0, "terminal_at": None,
        }
        values.update(overrides)
        sql_rows(
            "INSERT INTO curie.approval_status_outbox (delivery_id, approval_id, sequence, "
            "payload, status, attempts, terminal_at) VALUES (:id, :approval, :sequence, "
            "'{}'::jsonb, :status, :attempts, :terminal_at)",
            values,
        )

    insert()
    for bad in (
        {"sequence": 2},  # one row per approval and sequence
        {"sequence": 1},  # sequence 1 is the pause notice, never an outbox row
        {"sequence": 3, "attempts": 6},
        {"sequence": 4, "status": "sent"},
        {"sequence": 5, "status": "delivered"},  # terminal without terminal_at
        {"sequence": 6, "terminal_at": _SETTLED},  # pending with terminal_at
    ):
        with pytest.raises(IntegrityError):
            insert(**bad)
    insert(sequence=3, status="delivered", attempts=5, terminal_at=_SETTLED)


def test_an_upgrade_that_timed_out_on_the_binding_lock_reruns_cleanly(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    """A deploy whose upgrade lost the binding table lock retries to completion."""

    import asyncio
    import threading

    from curie_api.config import get_settings
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import NullPool

    isolated_migration_db.at(BELOW)
    url = get_settings().database_url
    locked = threading.Event()
    release = threading.Event()

    def hold_binding_lock() -> None:
        async def run() -> None:
            engine = create_async_engine(url, poolclass=NullPool)
            try:
                async with engine.connect() as connection:
                    await connection.execute(
                        text("LOCK TABLE curie.agent_channels IN ACCESS SHARE MODE")
                    )
                    locked.set()
                    await asyncio.to_thread(release.wait, 120)
                    await connection.rollback()
            finally:
                await engine.dispose()

        asyncio.run(run())

    holder = threading.Thread(target=hold_binding_lock)
    holder.start()
    try:
        assert locked.wait(30)
        with pytest.raises(DBAPIError, match="lock timeout"):
            command.upgrade(alembic_config(), REVISION)
        assert stamped_revision() == BELOW
    finally:
        release.set()
        holder.join(60)

    command.upgrade(alembic_config(), REVISION)
    assert stamped_revision() == REVISION
    assert _outbox_exists()
    _binding("1.6")
