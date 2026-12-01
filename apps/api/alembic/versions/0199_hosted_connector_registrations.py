"""Persist immutable hosted connector registrations for ADR 0297 workload proof.

Expand only: existing releases ignore this table. Each hosted connector
registration allocates one immutable UUID whose audience URN is
``urn:curie:connector:<tenant_id>:<id>``.

Revision ID: 0199
Revises: 0188
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0199"
down_revision: str = "0188"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

S = "curie"
TABLE = "hosted_connector_registrations"
LOCK_TIMEOUT_MS = 15000


def upgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.create_table(
        TABLE,
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("tenant_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("agent_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("connector", sa.Text(), nullable=False),
        sa.Column("proof_required", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("proxy_key_generation", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("proxy_public_key", sa.Text(), nullable=True),
        sa.Column("admitted_agents", postgresql.JSONB(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.PrimaryKeyConstraint("id", name=f"{TABLE}_pkey"),
        sa.ForeignKeyConstraint(
            ["tenant_id", "agent_id"],
            [f"{S}.agents.tenant_id", f"{S}.agents.id"],
            name=f"{TABLE}_tenant_agent_fkey",
            ondelete="CASCADE",
        ),
        sa.UniqueConstraint("agent_id", "connector", name=f"{TABLE}_agent_connector_key"),
        sa.CheckConstraint(
            "char_length(connector) BETWEEN 1 AND 63",
            name=f"{TABLE}_connector_ck",
        ),
        sa.CheckConstraint(
            "proxy_key_generation >= 1",
            name=f"{TABLE}_proxy_key_generation_ck",
        ),
        sa.CheckConstraint(
            "admitted_agents IS NULL OR jsonb_typeof(admitted_agents) = 'array'",
            name=f"{TABLE}_admitted_agents_ck",
        ),
        schema=S,
    )
    op.create_index(
        f"ix_{TABLE}_tenant_id",
        TABLE,
        ["tenant_id"],
        schema=S,
    )


def downgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.drop_index(f"ix_{TABLE}_tenant_id", table_name=TABLE, schema=S)
    op.drop_table(TABLE, schema=S)
