"""Linear joins the tracker surfaces, and a status comment id may be text (#6111).

Expand only. Two changes:

1. ``agent_channels_trigger_label_ck`` admits a trigger label on a ``linear``
   surface as on ``github``, ``gitlab`` and ``jira``.
2. ``factory_terminal_notices`` gains a nullable ``comment_ref`` (``Text``):
   the posted status comment's id on a tracker whose comment ids are not
   integers (Linear's are UUIDs). ``factory_terminal_notices_comment_ck``
   widens from ``(comment_id IS NULL) = (posted_at IS NULL)`` to: a posted row
   has exactly one of ``comment_id`` and ``comment_ref``. A row the previous
   application writes (``comment_id`` with ``posted_at``) still passes.

Both tables are small, operator-sized ones; each check is swapped in one
statement under a lock timeout, so a busy table fails the upgrade instead of
queueing every reader behind it.

Downgrade refuses while a ``linear`` surface carries a trigger label or a
status row carries a ``comment_ref``, naming which, since the narrower checks
cannot hold them. Otherwise it restores both checks and drops the column.

Revision ID: 0215
Revises: 0214
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0215"
down_revision: str = "0214"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMA = "curie"
CHANNELS = "agent_channels"
NOTICES = "factory_terminal_notices"
LABEL_CHECK = "agent_channels_trigger_label_ck"
COMMENT_CHECK = "factory_terminal_notices_comment_ck"
# Frozen copies of models.TRIGGER_LABEL_CHECK and FACTORY_STATUS_COMMENT_CHECK.
LABEL_RULE = "trigger_label IS NULL OR kind IN ('github', 'gitlab', 'jira', 'linear')"
COMMENT_RULE = (
    "((comment_id IS NULL AND comment_ref IS NULL) = (posted_at IS NULL)) "
    "AND (comment_id IS NULL OR comment_ref IS NULL)"
)
PRIOR_LABEL_RULE = "trigger_label IS NULL OR kind IN ('github', 'gitlab', 'jira')"
PRIOR_COMMENT_RULE = "(comment_id IS NULL) = (posted_at IS NULL)"


def _swap(table: str, name: str, rule: str) -> None:
    op.execute(
        f"ALTER TABLE {SCHEMA}.{table} DROP CONSTRAINT IF EXISTS {name}, "
        f"ADD CONSTRAINT {name} CHECK ({rule})"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.add_column(NOTICES, sa.Column("comment_ref", sa.Text(), nullable=True), schema=SCHEMA)
    _swap(NOTICES, COMMENT_CHECK, COMMENT_RULE)
    _swap(CHANNELS, LABEL_CHECK, LABEL_RULE)


def downgrade() -> None:
    conn = op.get_bind()
    labelled = conn.execute(
        sa.text(
            f"SELECT count(*) FROM {SCHEMA}.{CHANNELS} "
            "WHERE kind = 'linear' AND trigger_label IS NOT NULL"
        )
    ).scalar_one()
    referenced = conn.execute(
        sa.text(f"SELECT count(*) FROM {SCHEMA}.{NOTICES} WHERE comment_ref IS NOT NULL")
    ).scalar_one()
    if labelled or referenced:
        raise RuntimeError(
            "cannot downgrade below 0215: "
            f"{labelled} linear surface(s) carry a trigger label and {referenced} factory"
            " status comment(s) are recorded by a text id, which the pre-0215 checks cannot"
            " hold. Remove the linear bindings and their status rows first. Nothing was"
            " changed."
        )
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    _swap(CHANNELS, LABEL_CHECK, PRIOR_LABEL_RULE)
    _swap(NOTICES, COMMENT_CHECK, PRIOR_COMMENT_RULE)
    op.drop_column(NOTICES, "comment_ref", schema=SCHEMA)
