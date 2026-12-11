"""Record the address chosen for a factory question round (ADR 0304).

Revision ID: 0209
Revises: 0208
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0209"
down_revision: str = "0208"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

S = "curie"
_ROUNDS = "factory_question_rounds"
_ORIGIN_KINDS = (
    "'root','phase','pull_request','terminal','card','needs_person','ready','maintenance',"
    "'steering_applied','steering_refused','decision','decision_resolved'"
)
_PUBLIC_KINDS = _ORIGIN_KINDS + ",'steering_queued'"
_POST_TABLES = (
    ("factory_slack_posts", _ORIGIN_KINDS),
    ("factory_slack_public_posts", _PUBLIC_KINDS),
)


def _kind_check(table: str, kinds: str) -> None:
    op.drop_constraint(f"{table}_kind_ck", table, schema=S, type_="check")
    op.create_check_constraint(f"{table}_kind_ck", table, f"kind IN ({kinds})", schema=S)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.add_column(_ROUNDS, sa.Column("addressed_login", sa.Text(), nullable=True), schema=S)
    op.add_column(_ROUNDS, sa.Column("addressed_surface", sa.Text(), nullable=True), schema=S)
    for table, kinds in _POST_TABLES:
        _kind_check(table, kinds + ",'needs_answer'")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    for table, kinds in _POST_TABLES:
        op.execute(f"LOCK TABLE {S}.{table} IN ACCESS EXCLUSIVE MODE")
        op.execute(f"DELETE FROM {S}.{table} WHERE kind = 'needs_answer'")
        _kind_check(table, kinds)
    op.drop_column(_ROUNDS, "addressed_surface", schema=S)
    op.drop_column(_ROUNDS, "addressed_login", schema=S)
