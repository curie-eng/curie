"""Record the passing scope verdict for a scheduled publication (ADR 0299).

Revision ID: 0207
Revises: 0206
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "0207"
down_revision = "0206"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.add_column(
        "execution_requests",
        sa.Column("publication_scope_verdict", JSONB(), nullable=True),
        schema="curie",
    )


def downgrade() -> None:
    op.drop_column("execution_requests", "publication_scope_verdict", schema="curie")
