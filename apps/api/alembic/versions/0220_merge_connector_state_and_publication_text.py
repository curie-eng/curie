"""Join the feature tracker chain and the stable publication text chain.

0216 and 0217 add the Linear tracker surface, text status comment ids and
hosted connector state token generations on next. 0219, released in v0.18.9,
adds the pull request title and body digests to publication lineages. The two
chains touch disjoint tables, so either upgrade order is safe.

Revision ID: 0220
Revises: 0217, 0219
"""

from collections.abc import Sequence

revision: str = "0220"
down_revision: tuple[str, str] = ("0217", "0219")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
