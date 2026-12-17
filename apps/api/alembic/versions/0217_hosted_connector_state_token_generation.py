"""Add state_token_generation and withdrawal trigger on hosted connector registrations (ADR 0311).

Expand only. Adds a monotonic ``state_token_generation`` column (default 1, >= 1)
to ``curie.hosted_connector_registrations`` so connector state tokens can be
bulk-revoked atomically in Postgres, and installs a BEFORE UPDATE row trigger
that normalizes JSON ``null`` in ``admitted_agents`` to SQL ``NULL`` and bumps
``state_token_generation`` whenever hosted admission is withdrawn (including by
N-1 API replicas running during a rolling upgrade or rollback).

Revision ID: 0217
Revises: 0216
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0217"
down_revision: str = "0216"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SCHEMA = "curie"
TABLE = "hosted_connector_registrations"
COLUMN = "state_token_generation"
CHECK = "hosted_connector_registrations_state_token_generation_ck"
TRIGGER_FN = "hosted_connector_registrations_admitted_withdrawal_bump"
TRIGGER = "trg_hosted_connector_registrations_admitted_withdrawal"
LOCK_TIMEOUT_MS = 15000


def upgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.add_column(
        TABLE,
        sa.Column(COLUMN, sa.Integer(), nullable=False, server_default="1"),
        schema=SCHEMA,
    )
    op.create_check_constraint(
        CHECK,
        TABLE,
        f"{COLUMN} >= 1",
        schema=SCHEMA,
    )
    op.execute(
        sa.text(
            f"""
            CREATE FUNCTION {SCHEMA}.{TRIGGER_FN}()
            RETURNS TRIGGER
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF NEW.admitted_agents IS NOT NULL
                   AND jsonb_typeof(NEW.admitted_agents) = 'null' THEN
                    NEW.admitted_agents := NULL;
                END IF;
                IF OLD.admitted_agents IS NOT NULL
                   AND jsonb_typeof(OLD.admitted_agents) <> 'null'
                   AND NEW.admitted_agents IS NULL THEN
                    NEW.{COLUMN} := OLD.{COLUMN} + 1;
                END IF;
                RETURN NEW;
            END;
            $$;
            """
        )
    )
    op.execute(
        sa.text(
            f"""
            CREATE TRIGGER {TRIGGER}
            BEFORE UPDATE ON {SCHEMA}.{TABLE}
            FOR EACH ROW
            EXECUTE FUNCTION {SCHEMA}.{TRIGGER_FN}();
            """
        )
    )


def downgrade() -> None:
    op.execute(sa.text(f"SET LOCAL lock_timeout = '{LOCK_TIMEOUT_MS}ms'"))
    op.execute(sa.text(f"DROP TRIGGER IF EXISTS {TRIGGER} ON {SCHEMA}.{TABLE}"))
    op.execute(sa.text(f"DROP FUNCTION IF EXISTS {SCHEMA}.{TRIGGER_FN}()"))
    op.drop_constraint(CHECK, TABLE, schema=SCHEMA)
    op.drop_column(TABLE, COLUMN, schema=SCHEMA)
