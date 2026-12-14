"""Let a channel binding opt into reply wire 1.6 (ADR 0309).

Expand only: widens ``agent_channels_reply_wire_version_ck`` to allow ``'1.6'``
beside ``NULL`` and ``'1.5'``. The check is replaced ``NOT VALID`` and then
validated, so the swap holds the table lock only briefly.

Downgrade refuses while any binding stores ``'1.6'``, otherwise restores the
1.5-only check.

Revision ID: 0215
Revises: 0214
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0215"
down_revision: str = "0214"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("""
        ALTER TABLE curie.agent_channels
            DROP CONSTRAINT IF EXISTS agent_channels_reply_wire_version_ck,
            ADD CONSTRAINT agent_channels_reply_wire_version_ck CHECK (
                reply_wire_version IS NULL OR reply_wire_version IN ('1.5', '1.6')
            ) NOT VALID
    """)
    op.execute(
        "ALTER TABLE curie.agent_channels VALIDATE CONSTRAINT agent_channels_reply_wire_version_ck"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("LOCK TABLE curie.agent_channels IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM curie.agent_channels WHERE reply_wire_version = '1.6'
            ) THEN
                RAISE EXCEPTION 'reply_wire_1_6_bindings_present';
            END IF;
        END $$
    """)
    op.execute("""
        ALTER TABLE curie.agent_channels
            DROP CONSTRAINT IF EXISTS agent_channels_reply_wire_version_ck,
            ADD CONSTRAINT agent_channels_reply_wire_version_ck CHECK (
                reply_wire_version IS NULL OR reply_wire_version = '1.5'
            )
    """)
