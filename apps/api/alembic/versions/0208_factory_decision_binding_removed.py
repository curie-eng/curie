"""Record closure of scheduled repair questions after their binding is removed."""

from alembic import op

revision = "0208"
down_revision = "0207"
branch_labels = None
depends_on = None

_TABLE = "factory_work_item_decisions"
_OPEN_FIELDS = (
    "choice IS NULL AND actor_id IS NULL AND actor_login IS NULL AND surface IS NULL "
    "AND source_id IS NULL AND policy_version IS NULL AND continuation_request_id IS NULL"
)
_ANSWERED = (
    "(state = 'allowed_once' AND choice = 'once' AND policy_version IS NULL "
    "AND actor_id IS NOT NULL AND actor_login IS NOT NULL AND surface IS NOT NULL "
    "AND source_id IS NOT NULL AND continuation_request_id IS NOT NULL "
    "AND resolved_at IS NOT NULL) "
    "OR (state = 'always_allowed' AND choice = 'always' AND offered_always "
    "AND policy_version IS NOT NULL AND actor_id IS NOT NULL AND actor_login IS NOT NULL "
    "AND surface IS NOT NULL AND source_id IS NOT NULL AND continuation_request_id IS NOT NULL "
    "AND resolved_at IS NOT NULL)"
)


def _replace_checks(states: str, unanswered: str) -> None:
    op.drop_constraint(f"{_TABLE}_state_ck", _TABLE, schema="curie", type_="check")
    op.create_check_constraint(f"{_TABLE}_state_ck", _TABLE, f"state IN ({states})", schema="curie")
    op.drop_constraint(f"{_TABLE}_outcome_ck", _TABLE, schema="curie", type_="check")
    op.create_check_constraint(
        f"{_TABLE}_outcome_ck",
        _TABLE,
        f"({unanswered} AND {_OPEN_FIELDS}) OR {_ANSWERED}",
        schema="curie",
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    _replace_checks(
        "'outstanding', 'allowed_once', 'always_allowed', 'binding_removed'",
        "state IN ('outstanding', 'binding_removed') "
        "AND (resolved_at IS NULL) = (state = 'outstanding')",
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("DELETE FROM curie.factory_work_item_decisions WHERE state = 'binding_removed'")
    _replace_checks(
        "'outstanding', 'allowed_once', 'always_allowed'",
        "state = 'outstanding' AND resolved_at IS NULL",
    )
