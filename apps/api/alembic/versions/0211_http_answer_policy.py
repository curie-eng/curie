"""Separate HTTP approval and invocation admission (ADR 0306)."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision: str = "0211"
down_revision: str = "0210"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _lock_bindings_and_approvals() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    # Match migration_fence and writers that delete bindings before cascading to approvals.
    op.execute("LOCK TABLE curie.agent_channels, curie.approvals IN ACCESS EXCLUSIVE MODE")


def upgrade() -> None:
    _lock_bindings_and_approvals()
    op.add_column("approvals", sa.Column(
        "answer_policy_version", sa.SmallInteger(), nullable=False, server_default="1",
    ), schema="curie")
    op.add_column("approvals", sa.Column(
        "note_admitted", sa.Boolean(), nullable=False, server_default=sa.false(),
    ), schema="curie")
    op.create_check_constraint(
        "approvals_answer_version_ck", "approvals", "answer_policy_version IN (1, 2)",
        schema="curie",
    )
    op.add_column("agent_channels", sa.Column("allowed_approvers", JSONB()), schema="curie")
    op.create_check_constraint(
        "agent_channels_allowed_approvers_ck", "agent_channels",
        "allowed_approvers IS NULL OR jsonb_typeof(allowed_approvers) = 'array'", schema="curie",
    )
    op.execute("""
        CREATE TABLE curie.approver_policy_history (
            id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            binding_id uuid NOT NULL,
            changed_at timestamptz NOT NULL DEFAULT now(),
            action text NOT NULL, actor_kind text, actor_subject text,
            previous jsonb, restriction jsonb
        )
    """)
    op.execute("""
        UPDATE curie.agent_channels SET allowed_approvers = allowed_callers
        WHERE allowed_callers IS NOT NULL
    """)
    op.execute("""
        INSERT INTO curie.approver_policy_history (binding_id, action, restriction)
        SELECT id, 'migration', allowed_approvers FROM curie.agent_channels
    """)
    op.execute("""
        CREATE TABLE curie.http_answer_policy (
            version smallint PRIMARY KEY CHECK (version = 2)
        )
    """)
    op.execute("INSERT INTO curie.http_answer_policy VALUES (2)")


def downgrade() -> None:
    _lock_bindings_and_approvals()
    op.drop_table("http_answer_policy", schema="curie")
    op.drop_table("approver_policy_history", schema="curie")
    op.drop_column("agent_channels", "allowed_approvers", schema="curie")
    op.drop_column("approvals", "note_admitted", schema="curie")
    op.drop_column("approvals", "answer_policy_version", schema="curie")
