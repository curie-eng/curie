"""Let a channel binding opt into reply wire 1.5.

Revision ID: 0210
Revises: 0209
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0210"
down_revision: str = "0209"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.add_column(
        "agent_channels",
        sa.Column("reply_wire_version", sa.String(length=8), nullable=True),
        schema="curie",
    )
    op.create_check_constraint(
        "agent_channels_reply_wire_version_ck",
        "agent_channels",
        "reply_wire_version IS NULL OR reply_wire_version = '1.5'",
        schema="curie",
    )


def downgrade() -> None:
    op.drop_constraint(
        "agent_channels_reply_wire_version_ck",
        "agent_channels",
        schema="curie",
        type_="check",
    )
    op.drop_column("agent_channels", "reply_wire_version", schema="curie")
