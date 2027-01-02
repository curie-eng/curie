"""Migration 0222: the latest status a factory Slack root shows."""

from __future__ import annotations

from _migration_support import (
    IsolatedMigrationDb,
    alembic_config,
    column_names,
    sql_rows,
    stamped_revision,
)
from alembic import command

BELOW = "0221"
REVISION = "0222"
TABLES = ("factory_slack_threads", "factory_slack_public_threads")


def test_0222_adds_a_status_that_an_older_root_does_not_have(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert all("root_status" not in column_names(table) for table in TABLES)

    command.upgrade(alembic_config(), REVISION)
    assert stamped_revision() == REVISION
    # No default: NULL keeps a root of an earlier release as it was posted.
    assert sql_rows(
        "SELECT table_name, column_name, is_nullable, column_default "
        "FROM information_schema.columns WHERE table_schema = 'curie' "
        "AND column_name IN ('root_status', 'root_edit_after') ORDER BY table_name, column_name"
    ) == [
        (table, column, "YES", None)
        for table in sorted(TABLES)
        for column in ("root_edit_after", "root_status")
    ]

    command.downgrade(alembic_config(), BELOW)
    assert all("root_status" not in column_names(table) for table in TABLES)
