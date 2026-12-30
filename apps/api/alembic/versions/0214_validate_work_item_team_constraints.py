"""Validate work_items constraints, widen scheduled terminal check, and build index (ADR 0307).

Expand only, non-transactional via ``autocommit_block``: each statement runs in
its own transaction so ``curie.work_items`` and ``curie.factory_scheduled_items``
are never locked together. Validates the six ``work_items`` constraints under
``SHARE UPDATE EXCLUSIVE``, swaps ``factory_scheduled_items_terminal_ck``
``NOT VALID`` to add ``policy_off`` and ``admission_denied`` then validates it,
and builds ``ix_work_items_team_work_type`` concurrently (dropping any invalid
leftover index from an interrupted attempt first).

Downgrade refuses while any ``factory_scheduled_items`` row holds
``policy_off`` or ``admission_denied`` (before touching the index), otherwise
restores the prior six-value ``factory_scheduled_items_terminal_ck`` and drops
``ix_work_items_team_work_type`` concurrently.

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


def _index_is_invalid() -> bool:
    """Return whether ``ix_work_items_team_work_type`` exists with ``indisvalid = false``.

    Offline ``--sql`` mode has no live connection, so it skips this catalog check.
    """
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
            op.execute("""
                ALTER TABLE curie.factory_scheduled_items
                    DROP CONSTRAINT IF EXISTS factory_scheduled_items_terminal_ck,
                    ADD CONSTRAINT factory_scheduled_items_terminal_ck CHECK (
                        (terminal_reason IS NULL OR terminal_reason IN (
                            'binding_changed', 'already_fixed', 'tracker_cancelled',
                            'issue_refused', 'base_not_allowed', 'personal_owner_required',
                            'policy_off', 'admission_denied'
                        ))
                        AND (terminal_reason IS NULL) = (terminal_at IS NULL)
                    ) NOT VALID
            """)
            op.execute(
                "ALTER TABLE curie.factory_scheduled_items "
                "VALIDATE CONSTRAINT factory_scheduled_items_terminal_ck"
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
    # Check and restore factory_scheduled_items_terminal_ck inside the
    # migration transaction before entering autocommit_block, so a refusal
    # leaves both the widened check and ix_work_items_team_work_type intact.
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("LOCK TABLE curie.factory_scheduled_items IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM curie.factory_scheduled_items
                WHERE terminal_reason IN ('policy_off', 'admission_denied')
            ) THEN
                RAISE EXCEPTION 'coworker_teams_data_present';
            END IF;
        END $$
    """)
    op.execute("""
        ALTER TABLE curie.factory_scheduled_items
            DROP CONSTRAINT IF EXISTS factory_scheduled_items_terminal_ck,
            ADD CONSTRAINT factory_scheduled_items_terminal_ck CHECK (
                (terminal_reason IS NULL OR terminal_reason IN (
                    'binding_changed', 'already_fixed', 'tracker_cancelled', 'issue_refused',
                    'base_not_allowed', 'personal_owner_required'
                ))
                AND (terminal_reason IS NULL) = (terminal_at IS NULL)
            )
    """)
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '15000ms'")
        try:
            op.execute(f"DROP INDEX CONCURRENTLY IF EXISTS curie.{INDEX_NAME}")
        finally:
            op.execute("RESET lock_timeout")
