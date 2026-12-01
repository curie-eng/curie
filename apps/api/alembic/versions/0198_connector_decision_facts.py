"""Store the verified request and winning decision for connector approvals.

Revision ID: 0198
Revises: 0188
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0198"
down_revision: str = "0188"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15s'")
    op.execute(
        "ALTER TABLE curie.approvals ADD COLUMN proof_request jsonb, "
        "ADD COLUMN proof_approver jsonb, ADD COLUMN proof_source_ack jsonb, "
        "ADD COLUMN proof_destination_audience text, "
        "ADD CONSTRAINT approvals_connector_decision_required_ck CHECK ("
        "proof_request IS NULL OR status <> 'approved' OR proof_approver IS NOT NULL)"
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15s'")
    op.execute(
        "ALTER TABLE curie.approvals DROP CONSTRAINT approvals_connector_decision_required_ck, "
        "DROP COLUMN proof_destination_audience, "
        "DROP COLUMN proof_source_ack, DROP COLUMN proof_approver, DROP COLUMN proof_request"
    )
