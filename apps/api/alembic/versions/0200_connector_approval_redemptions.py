"""Persist ADR 0297 approval assertion redemptions.

Expand only: existing releases ignore this table. One row per approved,
proof-required approval. The worker registers the single execution grant of
the approved resume; the caller proxy later redeems it once, and the same
transaction stores the signed approval assertion, its nonce and its expiry.

Revision ID: 0200
Revises: 0199
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0200"
down_revision: str = "0199"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

S = "curie"
TABLE = "connector_approval_redemptions"
LOCK_TIMEOUT_MS = 15000


def upgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.create_table(
        TABLE,
        sa.Column("approval_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("grant_jti", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("grant_exp", sa.BigInteger(), nullable=False),
        sa.Column(
            "registered_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.Column("destination_audience", sa.Text(), nullable=True),
        sa.Column("redeemed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("assertion", sa.Text(), nullable=True),
        sa.Column("nonce", postgresql.UUID(as_uuid=True), nullable=True),
        sa.Column("expires_at", sa.BigInteger(), nullable=True),
        sa.PrimaryKeyConstraint("approval_id", name=f"{TABLE}_pkey"),
        sa.ForeignKeyConstraint(
            ["approval_id"],
            [f"{S}.approvals.id"],
            name=f"{TABLE}_approval_id_fkey",
            ondelete="CASCADE",
        ),
        sa.UniqueConstraint("grant_jti", name=f"{TABLE}_grant_jti_key"),
        sa.UniqueConstraint("nonce", name=f"{TABLE}_nonce_key"),
        sa.CheckConstraint(
            "(redeemed_at IS NULL AND assertion IS NULL AND nonce IS NULL "
            "AND expires_at IS NULL AND destination_audience IS NULL) OR "
            "(redeemed_at IS NOT NULL AND assertion IS NOT NULL AND nonce IS NOT NULL "
            "AND expires_at IS NOT NULL AND destination_audience IS NOT NULL)",
            name=f"{TABLE}_redeemed_ck",
        ),
        schema=S,
    )


def downgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.drop_table(TABLE, schema=S)
