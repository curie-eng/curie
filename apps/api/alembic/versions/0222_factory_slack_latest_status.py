"""Remember the latest status each factory Slack root shows.

Expand only: adds two nullable columns to both thread tables. ``root_status`` is
the status the root shows. A root posted by an earlier release keeps NULL, which
means its message never gets a status line. ``root_edit_after`` holds back the next
edit after one that failed.

Revision ID: 0222
Revises: 0221
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0222"
down_revision: str = "0221"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLES = ("factory_slack_threads", "factory_slack_public_threads")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    for table in _TABLES:
        op.execute(
            f"ALTER TABLE curie.{table} ADD COLUMN root_status text, "
            "ADD COLUMN root_edit_after timestamptz"
        )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    for table in _TABLES:
        op.execute(
            f"ALTER TABLE curie.{table} DROP COLUMN root_edit_after, DROP COLUMN root_status"
        )
