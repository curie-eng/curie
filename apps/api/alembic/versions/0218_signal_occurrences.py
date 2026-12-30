"""Add durable normalized signal occurrences (ADR 0312, #6380).

Expand only: creates ``curie.signal_occurrences`` with the seven-column event
uniqueness fence and a logical-work index. Existing admission, scheduled
receipt, observation and WorkItem tables are unchanged, so an older replica
keeps serving while the new table is introduced.

Revision ID: 0218
Revises: 0217
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0218"
down_revision: str = "0217"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(
        """
        CREATE TABLE curie.signal_occurrences (
            id uuid PRIMARY KEY,
            signal_family text NOT NULL,
            signal_key text NOT NULL,
            schema_version text NOT NULL,
            source_system_kind text NOT NULL,
            source_host text NOT NULL,
            resource_native_id text NOT NULL,
            subject_native_id text NOT NULL,
            provider_event_id text NOT NULL,
            sub_result_key text NOT NULL,
            state text NOT NULL,
            occurred_at timestamptz,
            logical_work_key text NOT NULL,
            envelope jsonb NOT NULL DEFAULT '{}'::jsonb,
            source_references jsonb NOT NULL DEFAULT '[]'::jsonb,
            evidence_links jsonb NOT NULL DEFAULT '[]'::jsonb,
            connection_provenance jsonb NOT NULL DEFAULT '{}'::jsonb,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT signal_occurrences_event_key UNIQUE (
                source_system_kind,
                source_host,
                resource_native_id,
                subject_native_id,
                signal_key,
                provider_event_id,
                sub_result_key
            ),
            CONSTRAINT signal_occurrences_shape_ck CHECK (
                length(btrim(source_system_kind)) > 0
                AND length(btrim(source_host)) > 0
                AND length(btrim(resource_native_id)) > 0
                AND length(btrim(subject_native_id)) > 0
                AND length(btrim(signal_family)) > 0
                AND length(btrim(signal_key)) > 0
                AND length(btrim(schema_version)) > 0
                AND length(btrim(state)) > 0
                AND length(btrim(logical_work_key)) > 0
                AND length(btrim(provider_event_id)) > 0
                AND sub_result_key IS NOT NULL
            )
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_signal_occurrences_logical_work_key
            ON curie.signal_occurrences (logical_work_key)
        """
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("DROP TABLE curie.signal_occurrences")
