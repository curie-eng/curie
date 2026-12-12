"""Join the stable connector proof chain and the feature factory chain.

0189 through 0197 add factory run handoff, maintenance, public Slack posting,
the steering ledger, voice drafts and refused maintenance settlement on next.
0198 through 0202, released in v0.17.6, add connector decision facts, hosted
connector registrations, approval redemptions, peer configuration and approval
source provenance. Both chains add distinct constraints to curie.agents and
otherwise touch disjoint objects, so either upgrade order is safe.

Revision ID: 0203
Revises: 0197, 0202
"""

from collections.abc import Sequence

revision: str = "0203"
down_revision: tuple[str, str] = ("0197", "0202")
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
