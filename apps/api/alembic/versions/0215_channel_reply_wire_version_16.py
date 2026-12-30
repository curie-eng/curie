"""Let a channel binding opt into reply wire 1.6 and add its status outbox (ADR 0309).

Expand only. Widens ``agent_channels_reply_wire_version_ck`` to allow ``'1.6'``
beside ``NULL`` and ``'1.5'`` (replaced ``NOT VALID`` and validated in
separate autocommitted transactions, so the swap's table lock is held only for
the swap and the validation scan never blocks binding reads), and creates
``approval_status_outbox``: one row per approval status transition owed to a
reply wire 1.6 binding, written in the transaction that commits the transition
and delivered by the worker.

Downgrade refuses while any binding stores ``'1.6'`` or any outbox row exists,
otherwise drops the outbox and restores the 1.5-only check.

Revision ID: 0215
Revises: 0214
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0215"
down_revision: str = "0214"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # The check swap and its validation run first, each committing on its own
    # (both are idempotent, so a rerun after a lock timeout repeats them
    # safely). The ACCESS EXCLUSIVE swap is released before the validation scan,
    # which holds only SHARE UPDATE EXCLUSIVE and never blocks binding reads.
    with op.get_context().autocommit_block():
        op.execute("SET lock_timeout = '15000ms'")
        try:
            op.execute("""
                ALTER TABLE curie.agent_channels
                    DROP CONSTRAINT IF EXISTS agent_channels_reply_wire_version_ck,
                    ADD CONSTRAINT agent_channels_reply_wire_version_ck CHECK (
                        reply_wire_version IS NULL OR reply_wire_version IN ('1.5', '1.6')
                    ) NOT VALID
            """)
            op.execute(
                "ALTER TABLE curie.agent_channels "
                "VALIDATE CONSTRAINT agent_channels_reply_wire_version_ck"
            )
        finally:
            op.execute("RESET lock_timeout")
    # The outbox and the version stamp then commit together, so a failure
    # before that point leaves no table behind for a rerun to collide with.
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.create_table(
        "approval_status_outbox",
        sa.Column("delivery_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "approval_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("curie.approvals.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("sequence", sa.Integer(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False, server_default="pending"),
        sa.Column("attempts", sa.SmallInteger(), nullable=False, server_default="0"),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("lease_owner", sa.Text(), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("terminal_reason", sa.Text(), nullable=True),
        sa.Column("terminal_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint(
            "approval_id", "sequence", name="approval_status_outbox_sequence_key"
        ),
        sa.CheckConstraint("sequence >= 2", name="approval_status_outbox_sequence_ck"),
        sa.CheckConstraint(
            "status IN ('pending', 'delivered', 'failed', 'dropped')",
            name="approval_status_outbox_status_ck",
        ),
        sa.CheckConstraint(
            "attempts >= 0 AND attempts <= 5", name="approval_status_outbox_attempts_ck"
        ),
        sa.CheckConstraint(
            "(status = 'pending') = (terminal_at IS NULL)",
            name="approval_status_outbox_terminal_ck",
        ),
        schema="curie",
    )
    op.create_index(
        "ix_approval_status_outbox_due",
        "approval_status_outbox",
        ["next_attempt_at"],
        schema="curie",
        postgresql_where=sa.text("status = 'pending'"),
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("LOCK TABLE curie.agent_channels IN ACCESS EXCLUSIVE MODE")
    op.execute("LOCK TABLE curie.approval_status_outbox IN ACCESS EXCLUSIVE MODE")
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM curie.agent_channels WHERE reply_wire_version = '1.6'
            ) OR EXISTS (SELECT 1 FROM curie.approval_status_outbox) THEN
                RAISE EXCEPTION 'reply_wire_1_6_data_present';
            END IF;
        END $$
    """)
    op.drop_index(
        "ix_approval_status_outbox_due", table_name="approval_status_outbox", schema="curie"
    )
    op.drop_table("approval_status_outbox", schema="curie")
    op.execute("""
        ALTER TABLE curie.agent_channels
            DROP CONSTRAINT IF EXISTS agent_channels_reply_wire_version_ck,
            ADD CONSTRAINT agent_channels_reply_wire_version_ck CHECK (
                reply_wire_version IS NULL OR reply_wire_version = '1.5'
            )
    """)
