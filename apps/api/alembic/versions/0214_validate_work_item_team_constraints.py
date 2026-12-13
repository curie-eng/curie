"""Validate work_items co-worker team constraints and build composite index concurrently (ADR 0307).

Expand only, non-transactional via ``autocommit_block``: each
``VALIDATE CONSTRAINT`` takes ``SHARE UPDATE EXCLUSIVE`` rather than
``ACCESS EXCLUSIVE``, and ``CREATE INDEX CONCURRENTLY`` avoids blocking
writers during the index build. If a prior interrupted attempt left an
invalid ``ix_work_items_team_work_type`` catalog entry, this revision
drops it concurrently before rebuilding so retries never stamp ``0214``
with an unusable index.

Revision ID: 0214
Revises: 0213
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0214"
down_revision: str = "0213"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

INDEX_NAME = "ix_work_items_team_work_type"

WORK_ITEM_CONSTRAINTS = (
    "work_items_work_type_source_ck",
    "work_items_autonomy_level_at_intake_ck",
    "work_items_work_type_pair_ck",
    "work_items_team_id_fkey",
    "work_items_tenant_team_fkey",
    "work_items_team_work_type_fkey",
)

SCHEDULED_ITEM_CONSTRAINTS = ("factory_scheduled_items_terminal_ck",)


def _index_is_invalid() -> bool:
    if op.get_context().as_sql:
        return False
    row = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT i.indisvalid "
                "FROM pg_index i "
                "JOIN pg_class c ON c.oid = i.indexrelid "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = 'curie' AND c.relname = :name"
            ),
            {"name": INDEX_NAME},
        )
        .first()
    )
    return row is not None and not bool(row[0])


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '15000ms'")
        try:
            for constraint in WORK_ITEM_CONSTRAINTS:
                op.execute(f"ALTER TABLE curie.work_items VALIDATE CONSTRAINT {constraint}")
            for constraint in SCHEDULED_ITEM_CONSTRAINTS:
                op.execute(
                    f"ALTER TABLE curie.factory_scheduled_items VALIDATE CONSTRAINT {constraint}"
                )
            if _index_is_invalid():
                op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS curie.{INDEX_NAME}")
            op.execute(
                f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {INDEX_NAME} "
                "ON curie.work_items (team_id, work_type_id)"
            )
        finally:
            op.execute("RESET lock_timeout")


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '15000ms'")
        try:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS curie.{INDEX_NAME}")
        finally:
            op.execute("RESET lock_timeout")
