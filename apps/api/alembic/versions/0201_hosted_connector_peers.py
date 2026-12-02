"""Persist ADR 0297 hosted peer call configuration on connector registrations.

Expand only: existing releases ignore these nullable columns. A receiving
connector lists the registrations admitted to call it as a peer
(``peer_callers``), its rendered caller-proxy MCP URL (``peer_mcp_url``) and an
operator-configured upload URL (``peer_upload_url``). A calling connector's
peer-exchange bearer credential is never stored: only the SHA-256 of its bytes
(``peer_credential_sha256``), unique across registrations.

Revision ID: 0201
Revises: 0200
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0201"
down_revision: str = "0200"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

S = "curie"
TABLE = "hosted_connector_registrations"
LOCK_TIMEOUT_MS = 15000


def upgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.add_column(TABLE, sa.Column("peer_callers", postgresql.JSONB(), nullable=True), schema=S)
    op.add_column(TABLE, sa.Column("peer_mcp_url", sa.Text(), nullable=True), schema=S)
    op.add_column(TABLE, sa.Column("peer_upload_url", sa.Text(), nullable=True), schema=S)
    op.add_column(TABLE, sa.Column("peer_credential_sha256", sa.Text(), nullable=True), schema=S)
    op.create_check_constraint(
        f"{TABLE}_peer_callers_ck",
        TABLE,
        "peer_callers IS NULL OR jsonb_typeof(peer_callers) = 'array'",
        schema=S,
    )
    op.create_check_constraint(
        f"{TABLE}_peer_credential_sha256_ck",
        TABLE,
        "peer_credential_sha256 IS NULL OR peer_credential_sha256 ~ '^[0-9a-f]{64}$'",
        schema=S,
    )
    op.create_index(
        f"ux_{TABLE}_peer_credential_sha256",
        TABLE,
        ["peer_credential_sha256"],
        unique=True,
        schema=S,
        postgresql_where=sa.text("peer_credential_sha256 IS NOT NULL"),
    )


def downgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.drop_index(f"ux_{TABLE}_peer_credential_sha256", table_name=TABLE, schema=S)
    op.drop_constraint(f"{TABLE}_peer_credential_sha256_ck", TABLE, schema=S)
    op.drop_constraint(f"{TABLE}_peer_callers_ck", TABLE, schema=S)
    for column in ("peer_credential_sha256", "peer_upload_url", "peer_mcp_url", "peer_callers"):
        op.drop_column(TABLE, column, schema=S)
