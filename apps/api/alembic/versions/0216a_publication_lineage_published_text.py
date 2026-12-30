"""Remember the pull request title and body the code host last confirmed (#6529).

Expand only: adds two nullable SHA-256 columns to ``thread_publication_lineages``
for the title and body the code host last confirmed. Historical rows stay NULL.

Revision ID: 0216a
Revises: 0215
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0216a"
down_revision: str = "0215"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "thread_publication_lineages",
        sa.Column("published_title_sha256", sa.String(), nullable=True),
        schema="curie",
    )
    op.add_column(
        "thread_publication_lineages",
        sa.Column("published_body_sha256", sa.String(), nullable=True),
        schema="curie",
    )


def downgrade() -> None:
    op.drop_column("thread_publication_lineages", "published_body_sha256", schema="curie")
    op.drop_column("thread_publication_lineages", "published_title_sha256", schema="curie")
