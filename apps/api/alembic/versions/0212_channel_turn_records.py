"""Publish one operator-readable record per ordinary channel turn.

Expand only: existing releases ignore this table. The id is the value a
hosted connector receives as ``X-Curie-Turn-Id``. Token columns are counts,
never prices.

Revision ID: 0212
Revises: 0211
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0212"
down_revision: str = "0211"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

S = "curie"
TABLE = "channel_turns"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.create_table(
        TABLE,
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("agent_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("surface", sa.Text(), nullable=False),
        sa.Column("event_id", sa.Text(), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("replied_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("ended_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("outcome", sa.Text(), nullable=True),
        sa.Column("model_id", sa.Text(), nullable=True),
        sa.Column("input_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("output_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("cached_input_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("cache_write_tokens", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column(
            "segments",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
        sa.CheckConstraint("surface IN ('slack', 'email')", name="channel_turns_surface_ck"),
        sa.CheckConstraint(
            "outcome IS NULL OR char_length(outcome) BETWEEN 1 AND 64",
            name="channel_turns_outcome_ck",
        ),
        sa.CheckConstraint(
            "model_id IS NULL OR char_length(model_id) BETWEEN 1 AND 256",
            name="channel_turns_model_ck",
        ),
        sa.CheckConstraint(
            "char_length(event_id) BETWEEN 1 AND 512", name="channel_turns_event_ck"
        ),
        sa.CheckConstraint("input_tokens >= 0", name="channel_turns_input_tokens_ck"),
        sa.CheckConstraint("output_tokens >= 0", name="channel_turns_output_tokens_ck"),
        sa.CheckConstraint(
            "cached_input_tokens >= 0", name="channel_turns_cached_input_tokens_ck"
        ),
        sa.CheckConstraint("cache_write_tokens >= 0", name="channel_turns_cache_write_tokens_ck"),
        sa.ForeignKeyConstraint(
            ["agent_id"], [f"{S}.agents.id"], ondelete="CASCADE", name="channel_turns_agent_id_fkey"
        ),
        sa.PrimaryKeyConstraint("id", name="channel_turns_pkey"),
        sa.UniqueConstraint("agent_id", "event_id", name="uq_channel_turns_agent_event"),
        schema=S,
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.drop_table(TABLE, schema=S)
