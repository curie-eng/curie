"""Persist typed team intake rules (ADR 0312, #6381).

Expand only: creates ``curie.coworker_intake_rules`` and backfills a
compatibility rule for every existing enabled legacy ``label`` or
``ci_workflow`` trigger. Legacy trigger rows and all historical WorkItem keys
stay untouched so an older replica keeps serving while the table is
introduced; the evaluator treats a rule row for a work type and signal as the
explicit replacement for that work type's legacy trigger.

Revision ID: 0222
Revises: 0221
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0222"
down_revision: str = "0221"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(
        """
        CREATE TABLE curie.coworker_intake_rules (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL,
            team_id uuid NOT NULL,
            work_type_id uuid NOT NULL,
            agent_id uuid,
            signal_key text NOT NULL,
            provider_kind text NOT NULL,
            source_host text NOT NULL DEFAULT '',
            connection_name text NOT NULL DEFAULT '',
            binding_name text NOT NULL DEFAULT '',
            resource_kind text NOT NULL DEFAULT 'repository',
            resource_native_id text NOT NULL,
            resource_display_name text NOT NULL DEFAULT '',
            pickup_labels jsonb NOT NULL DEFAULT '[]'::jsonb,
            conditions jsonb NOT NULL DEFAULT '[]'::jsonb,
            notes text NOT NULL DEFAULT '',
            enabled boolean NOT NULL DEFAULT true,
            legacy_trigger_id uuid,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_by_id text,
            updated_by_login text,
            updated_at timestamptz,
            CONSTRAINT coworker_intake_rules_tenant_team_fkey
                FOREIGN KEY (tenant_id, team_id)
                REFERENCES curie.coworker_teams (tenant_id, id) ON DELETE CASCADE,
            CONSTRAINT coworker_intake_rules_work_type_fkey
                FOREIGN KEY (tenant_id, team_id, work_type_id)
                REFERENCES curie.coworker_work_types (tenant_id, team_id, id)
                ON DELETE CASCADE,
            CONSTRAINT coworker_intake_rules_identity_ck CHECK (
                length(btrim(signal_key)) > 0
                AND length(btrim(provider_kind)) > 0
                AND length(btrim(resource_native_id)) > 0
            ),
            CONSTRAINT coworker_intake_rules_shape_ck CHECK (
                jsonb_typeof(pickup_labels) = 'array'
                AND jsonb_typeof(conditions) = 'array'
            )
        )
        """
    )
    op.execute(
        """
        CREATE INDEX ix_coworker_intake_rules_signal_resource
            ON curie.coworker_intake_rules
                (signal_key, provider_kind, source_host, resource_native_id)
        """
    )
    # Backfill compatibility rules for legacy label triggers. A team with a
    # repository/tracker scope gets one rule for that resource; a team without
    # one keeps a wildcard legacy rule so its old admission behavior survives.
    op.execute(
        """
        INSERT INTO curie.coworker_intake_rules (
            id, tenant_id, team_id, work_type_id, agent_id, signal_key,
            provider_kind, source_host, connection_name, binding_name,
            resource_kind, resource_native_id, resource_display_name,
            pickup_labels, conditions, notes, enabled, legacy_trigger_id,
            created_at, updated_by_login, updated_at
        )
        SELECT
            gen_random_uuid(), tr.tenant_id, tr.team_id, tr.work_type_id,
            (SELECT m.agent_id FROM curie.coworker_team_members m
              WHERE m.team_id = tr.team_id
              ORDER BY m.assigned_at, m.agent_id LIMIT 1),
            'tracker.issue_selected',
            COALESCE(sc.provider_kind, 'legacy'),
            COALESCE(sc.host, ''),
            '', '',
            COALESCE(sc.resource_kind, 'tracker'),
            COALESCE(sc.external_id, 'legacy'),
            COALESCE(sc.display_name, 'Legacy label trigger'),
            '[]'::jsonb, '[]'::jsonb,
            'Compatibility rule migrated from an existing label trigger.',
            tr.enabled, tr.id, now(), NULL, NULL
        FROM curie.coworker_work_type_triggers tr
        LEFT JOIN LATERAL (
            SELECT s.provider_kind, s.host, s.resource_kind, s.external_id, s.display_name
            FROM curie.coworker_team_scopes s
            WHERE s.team_id = tr.team_id
              AND s.resource_kind IN ('repository', 'tracker')
            ORDER BY s.id
            LIMIT 1
        ) sc ON true
        WHERE tr.trigger_kind = 'label'
          AND EXISTS (
              SELECT 1 FROM curie.coworker_team_members m
              WHERE m.team_id = tr.team_id
          )
        """
    )
    # Backfill compatibility rules for legacy scheduled CI workflow triggers.
    op.execute(
        """
        INSERT INTO curie.coworker_intake_rules (
            id, tenant_id, team_id, work_type_id, agent_id, signal_key,
            provider_kind, source_host, connection_name, binding_name,
            resource_kind, resource_native_id, resource_display_name,
            pickup_labels, conditions, notes, enabled, legacy_trigger_id,
            created_at, updated_by_login, updated_at
        )
        SELECT
            gen_random_uuid(), tr.tenant_id, tr.team_id, tr.work_type_id,
            (SELECT m.agent_id FROM curie.coworker_team_members m
              WHERE m.team_id = tr.team_id
              ORDER BY m.assigned_at, m.agent_id LIMIT 1),
            'ci.scheduled_test_failure',
            tr.repo_kind, tr.repo_host, '', '',
            'repository', tr.repo_project_id, tr.repo_path,
            '[]'::jsonb,
            jsonb_build_array(jsonb_build_object(
                'field', 'wrapper_workflow_id',
                'operator', 'eq',
                'value', tr.workflow_id
            )),
            'Compatibility rule migrated from an existing ci_workflow trigger.',
            tr.enabled, tr.id, now(), NULL, NULL
        FROM curie.coworker_work_type_triggers tr
        WHERE tr.trigger_kind = 'ci_workflow'
          AND EXISTS (
              SELECT 1 FROM curie.coworker_team_members m
              WHERE m.team_id = tr.team_id
          )
        """
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("DROP TABLE curie.coworker_intake_rules")
