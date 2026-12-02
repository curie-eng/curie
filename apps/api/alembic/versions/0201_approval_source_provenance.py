"""Snapshot ADR 0297 source provenance on approvals.

Expand only: existing releases ignore the new column. A row created from a
verified ``cat2`` preparation ticket stores its signed provenance; a flagged
row cannot be approved unless the stored acknowledgement names the exact
snapshotted revision, and a ticket nonce is single use per agent.

Revision ID: 0201
Revises: 0200
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0201"
down_revision: str = "0200"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# Frozen copy of ``models.APPROVAL_SOURCE_ACK_CHECK``.
_SOURCE_ACK_CHECK = (
    "(source_provenance IS NULL OR status <> 'approved' "
    "OR (source_provenance ->> 'ai_transcribed') = 'false' "
    "OR (proof_source_ack ->> 'source_revision') = (source_provenance ->> 'source_revision')"
    ") IS TRUE"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15s'")
    op.execute(
        "ALTER TABLE curie.approvals ADD COLUMN source_provenance jsonb, "
        "ADD CONSTRAINT approvals_source_ack_required_ck CHECK " + f"({_SOURCE_ACK_CHECK})"
    )
    op.execute(
        "CREATE UNIQUE INDEX approvals_source_nonce_key ON curie.approvals "
        "(agent_id, (source_provenance ->> 'nonce')) WHERE source_provenance IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15s'")
    op.execute("DROP INDEX curie.approvals_source_nonce_key")
    op.execute(
        "ALTER TABLE curie.approvals DROP CONSTRAINT approvals_source_ack_required_ck, "
        "DROP COLUMN source_provenance"
    )
