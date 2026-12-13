"""Add co-worker teams, work types, triggers, backfill state, and work-item links (ADR 0307).

Expand only: creates seven new tables, widens
``factory_scheduled_items_terminal_ck`` (``NOT VALID``) with ``policy_off`` and
``admission_denied``, and adds four nullable columns with ``NOT VALID`` check
constraints and foreign keys to ``curie.work_items``. Locks ``work_items`` and
``factory_scheduled_items`` upfront in cascade order under a 15-second
``lock_timeout`` so concurrent agent deletion cannot deadlock with this
revision. Revision 0214 validates all ``NOT VALID`` constraints and builds the
composite index concurrently outside a transaction so no table scan runs under
an ``ACCESS EXCLUSIVE`` lock.

Downgrade refuses while any new table holds a row, any ``work_items`` row
carries a non-null team, work-type, work-type source, or intake autonomy
column, or any ``factory_scheduled_items`` row holds ``policy_off`` or
``admission_denied``. Otherwise it restores the prior six-value
``factory_scheduled_items_terminal_ck`` and drops all added columns and tables.

Revision ID: 0213
Revises: 0212
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0213"
down_revision: str = "0212"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

SLUG_REGEX = r"^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    # Acquire ACCESS EXCLUSIVE in delete-cascade order (work_items before
    # factory_scheduled_items, and before CREATE TABLE takes SHARE ROW
    # EXCLUSIVE on curie.agents) so concurrent delete_agent never deadlocks.
    op.execute(
        "LOCK TABLE curie.work_items, curie.factory_scheduled_items IN ACCESS EXCLUSIVE MODE"
    )
    op.execute(f"""
        CREATE TABLE curie.coworker_teams (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL
                CONSTRAINT coworker_teams_tenant_id_fkey
                REFERENCES curie.tenants (id),
            slug text NOT NULL,
            name text NOT NULL,
            description text NOT NULL DEFAULT '',
            memory_scope_key text NOT NULL,
            default_autonomy_level smallint NOT NULL DEFAULT 2,
            default_question_policy text NOT NULL DEFAULT '',
            seeded_selected_work_type_id uuid,
            seeded_ci_work_type_id uuid,
            legacy_policy_version integer,
            version integer NOT NULL DEFAULT 1,
            policy_version integer NOT NULL DEFAULT 1,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_by_id text,
            updated_by_login text,
            updated_at timestamptz,
            CONSTRAINT coworker_teams_tenant_id_id_key UNIQUE (tenant_id, id),
            CONSTRAINT uq_coworker_teams_tenant_slug UNIQUE (tenant_id, slug),
            CONSTRAINT uq_coworker_teams_memory_scope_key UNIQUE (memory_scope_key),
            CONSTRAINT coworker_teams_slug_ck CHECK (slug ~ '{SLUG_REGEX}'),
            CONSTRAINT coworker_teams_name_ck CHECK (length(btrim(name)) BETWEEN 1 AND 120),
            CONSTRAINT coworker_teams_description_ck CHECK (length(description) <= 1000),
            CONSTRAINT coworker_teams_memory_scope_key_ck
                CHECK (length(btrim(memory_scope_key)) > 0),
            CONSTRAINT coworker_teams_default_autonomy_level_ck
                CHECK (default_autonomy_level BETWEEN 0 AND 4),
            CONSTRAINT coworker_teams_default_question_policy_ck
                CHECK (length(default_question_policy) <= 1000),
            CONSTRAINT coworker_teams_legacy_policy_version_ck
                CHECK (legacy_policy_version IS NULL OR legacy_policy_version >= 0),
            CONSTRAINT coworker_teams_version_ck CHECK (version >= 1),
            CONSTRAINT coworker_teams_policy_version_ck CHECK (policy_version >= 1),
            CONSTRAINT coworker_teams_updated_ck CHECK (
                (updated_by_id IS NULL) = (updated_by_login IS NULL)
                AND (updated_by_id IS NULL) = (updated_at IS NULL)
                AND (updated_by_id IS NULL OR length(btrim(updated_by_id)) > 0)
                AND (updated_by_login IS NULL OR length(btrim(updated_by_login)) > 0)
            )
        )
    """)
    op.execute("""
        CREATE TABLE curie.coworker_team_owners (
            team_id uuid NOT NULL,
            tenant_id uuid NOT NULL,
            principal_id uuid NOT NULL,
            added_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT coworker_team_owners_pkey PRIMARY KEY (team_id, principal_id),
            CONSTRAINT coworker_team_owners_tenant_team_fkey
                FOREIGN KEY (tenant_id, team_id)
                REFERENCES curie.coworker_teams (tenant_id, id) ON DELETE CASCADE,
            CONSTRAINT coworker_team_owners_tenant_principal_fkey
                FOREIGN KEY (tenant_id, principal_id)
                REFERENCES curie.principals (tenant_id, id) ON DELETE CASCADE
        )
    """)
    op.execute("""
        CREATE TABLE curie.coworker_team_members (
            team_id uuid NOT NULL,
            tenant_id uuid NOT NULL,
            agent_id uuid NOT NULL,
            assigned_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT coworker_team_members_pkey PRIMARY KEY (team_id, agent_id),
            CONSTRAINT uq_coworker_team_members_agent_id UNIQUE (agent_id),
            CONSTRAINT coworker_team_members_tenant_team_fkey
                FOREIGN KEY (tenant_id, team_id)
                REFERENCES curie.coworker_teams (tenant_id, id) ON DELETE CASCADE,
            CONSTRAINT coworker_team_members_tenant_agent_fkey
                FOREIGN KEY (tenant_id, agent_id)
                REFERENCES curie.agents (tenant_id, id) ON DELETE CASCADE
        )
    """)
    op.execute("""
        CREATE TABLE curie.coworker_team_scopes (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL,
            team_id uuid NOT NULL,
            resource_kind text NOT NULL,
            provider_kind text NOT NULL,
            host text NOT NULL DEFAULT '',
            external_id text NOT NULL,
            display_name text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT coworker_team_scopes_tenant_team_fkey
                FOREIGN KEY (tenant_id, team_id)
                REFERENCES curie.coworker_teams (tenant_id, id) ON DELETE CASCADE,
            CONSTRAINT uq_coworker_team_scopes_identity
                UNIQUE (team_id, resource_kind, provider_kind, host, external_id),
            CONSTRAINT coworker_team_scopes_resource_kind_ck
                CHECK (resource_kind IN ('repository', 'tracker', 'connection')),
            CONSTRAINT coworker_team_scopes_provider_kind_ck
                CHECK (length(btrim(provider_kind)) > 0),
            CONSTRAINT coworker_team_scopes_external_id_ck
                CHECK (length(btrim(external_id)) > 0),
            CONSTRAINT coworker_team_scopes_display_name_ck
                CHECK (length(btrim(display_name)) > 0)
        )
    """)
    op.execute(f"""
        CREATE TABLE curie.coworker_work_types (
            id uuid PRIMARY KEY,
            team_id uuid NOT NULL,
            tenant_id uuid NOT NULL,
            slug text NOT NULL,
            name text NOT NULL,
            objective text NOT NULL,
            acceptable_result text NOT NULL,
            admission_mode text NOT NULL DEFAULT 'allow',
            admission_rule text NOT NULL,
            autonomy_override smallint,
            question_policy text,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_by_id text,
            updated_by_login text,
            updated_at timestamptz,
            CONSTRAINT uq_coworker_work_types_team_slug UNIQUE (team_id, slug),
            CONSTRAINT coworker_work_types_team_id_id_key UNIQUE (team_id, id),
            CONSTRAINT coworker_work_types_tenant_team_id_key UNIQUE (tenant_id, team_id, id),
            CONSTRAINT coworker_work_types_tenant_team_fkey
                FOREIGN KEY (tenant_id, team_id)
                REFERENCES curie.coworker_teams (tenant_id, id) ON DELETE CASCADE,
            CONSTRAINT coworker_work_types_slug_ck CHECK (slug ~ '{SLUG_REGEX}'),
            CONSTRAINT coworker_work_types_name_ck CHECK (length(btrim(name)) BETWEEN 1 AND 120),
            CONSTRAINT coworker_work_types_objective_ck
                CHECK (length(btrim(objective)) BETWEEN 1 AND 1000),
            CONSTRAINT coworker_work_types_acceptable_result_ck
                CHECK (length(btrim(acceptable_result)) BETWEEN 1 AND 1000),
            CONSTRAINT coworker_work_types_admission_mode_ck
                CHECK (admission_mode IN ('allow', 'deny')),
            CONSTRAINT coworker_work_types_admission_rule_ck
                CHECK (length(btrim(admission_rule)) BETWEEN 1 AND 1000),
            CONSTRAINT coworker_work_types_autonomy_override_ck
                CHECK (autonomy_override IS NULL OR autonomy_override BETWEEN 0 AND 4),
            CONSTRAINT coworker_work_types_question_policy_ck
                CHECK (question_policy IS NULL OR length(question_policy) <= 1000)
        )
    """)
    op.execute("""
        ALTER TABLE curie.coworker_teams
            ADD CONSTRAINT coworker_teams_seeded_selected_work_type_fkey
                FOREIGN KEY (seeded_selected_work_type_id)
                REFERENCES curie.coworker_work_types (id) ON DELETE SET NULL,
            ADD CONSTRAINT coworker_teams_seeded_ci_work_type_fkey
                FOREIGN KEY (seeded_ci_work_type_id)
                REFERENCES curie.coworker_work_types (id) ON DELETE SET NULL
    """)
    op.execute("""
        CREATE TABLE curie.coworker_work_type_triggers (
            id uuid PRIMARY KEY,
            tenant_id uuid NOT NULL,
            team_id uuid NOT NULL,
            work_type_id uuid NOT NULL,
            trigger_kind text NOT NULL,
            repo_kind text,
            repo_host text,
            repo_project_id text,
            repo_path text,
            workflow_id bigint,
            enabled boolean NOT NULL DEFAULT true,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT coworker_work_type_triggers_work_type_fkey
                FOREIGN KEY (tenant_id, team_id, work_type_id)
                REFERENCES curie.coworker_work_types (tenant_id, team_id, id) ON DELETE CASCADE,
            CONSTRAINT coworker_work_type_triggers_kind_ck
                CHECK (trigger_kind IN ('label', 'ci_workflow', 'slack_kickoff', 'manual_api')),
            CONSTRAINT coworker_work_type_triggers_shape_ck CHECK (
                (
                    (
                        trigger_kind = 'ci_workflow'
                        AND repo_kind IS NOT NULL AND length(btrim(repo_kind)) > 0
                        AND repo_host IS NOT NULL AND length(btrim(repo_host)) > 0
                        AND repo_project_id IS NOT NULL AND length(btrim(repo_project_id)) > 0
                        AND repo_path IS NOT NULL AND length(btrim(repo_path)) > 0
                        AND workflow_id IS NOT NULL AND workflow_id > 0
                    )
                    OR (
                        trigger_kind <> 'ci_workflow'
                        AND repo_kind IS NULL
                        AND repo_host IS NULL
                        AND repo_project_id IS NULL
                        AND repo_path IS NULL
                        AND workflow_id IS NULL
                    )
                ) IS TRUE
            )
        )
    """)
    op.execute("""
        CREATE UNIQUE INDEX uq_coworker_triggers_one_ci_per_work_type
            ON curie.coworker_work_type_triggers (work_type_id)
            WHERE trigger_kind = 'ci_workflow' AND enabled
    """)
    op.execute("""
        CREATE UNIQUE INDEX uq_coworker_triggers_ci_team_identity
            ON curie.coworker_work_type_triggers
                (team_id, repo_kind, repo_host, repo_project_id, workflow_id)
            WHERE trigger_kind = 'ci_workflow' AND enabled
    """)
    op.execute("""
        CREATE UNIQUE INDEX uq_coworker_triggers_unfiltered_team_kind
            ON curie.coworker_work_type_triggers (team_id, trigger_kind)
            WHERE trigger_kind IN ('label', 'slack_kickoff', 'manual_api') AND enabled
    """)
    op.execute("""
        CREATE TABLE curie.coworker_team_backfill_state (
            id smallint PRIMARY KEY,
            phase1_completed_at timestamptz,
            legacy_reconciled_at timestamptz,
            CONSTRAINT coworker_team_backfill_state_singleton_ck CHECK (id = 1)
        )
    """)
    op.execute("""
        ALTER TABLE curie.work_items
            ADD COLUMN team_id uuid,
            ADD COLUMN work_type_id uuid,
            ADD COLUMN work_type_source text,
            ADD COLUMN autonomy_level_at_intake smallint,
            ADD CONSTRAINT work_items_work_type_source_ck
                CHECK (
                    work_type_source IS NULL
                    OR work_type_source IN ('admitted', 'derived_backfill')
                ) NOT VALID,
            ADD CONSTRAINT work_items_autonomy_level_at_intake_ck
                CHECK (
                    autonomy_level_at_intake IS NULL
                    OR autonomy_level_at_intake BETWEEN 0 AND 4
                ) NOT VALID,
            ADD CONSTRAINT work_items_work_type_pair_ck
                CHECK (
                    (
                        (work_type_id IS NULL AND work_type_source IS NULL)
                        OR (
                            work_type_id IS NOT NULL
                            AND work_type_source IS NOT NULL
                            AND team_id IS NOT NULL
                        )
                    ) IS TRUE
                ) NOT VALID,
            ADD CONSTRAINT work_items_team_id_fkey
                FOREIGN KEY (team_id)
                REFERENCES curie.coworker_teams (id) ON DELETE RESTRICT NOT VALID,
            ADD CONSTRAINT work_items_tenant_team_fkey
                FOREIGN KEY (tenant_id, team_id)
                REFERENCES curie.coworker_teams (tenant_id, id)
                MATCH SIMPLE ON DELETE RESTRICT NOT VALID,
            ADD CONSTRAINT work_items_team_work_type_fkey
                FOREIGN KEY (team_id, work_type_id)
                REFERENCES curie.coworker_work_types (team_id, id)
                MATCH SIMPLE ON DELETE RESTRICT NOT VALID
    """)
    op.execute("""
        ALTER TABLE curie.factory_scheduled_items
            DROP CONSTRAINT factory_scheduled_items_terminal_ck,
            ADD CONSTRAINT factory_scheduled_items_terminal_ck CHECK (
                (terminal_reason IS NULL OR terminal_reason IN (
                    'binding_changed', 'already_fixed', 'tracker_cancelled', 'issue_refused',
                    'base_not_allowed', 'personal_owner_required',
                    'policy_off', 'admission_denied'
                ))
                AND (terminal_reason IS NULL) = (terminal_at IS NULL)
            ) NOT VALID
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(
        "LOCK TABLE curie.work_items, "
        "curie.factory_scheduled_items, "
        "curie.coworker_teams, "
        "curie.coworker_team_owners, "
        "curie.coworker_team_members, "
        "curie.coworker_team_scopes, "
        "curie.coworker_work_types, "
        "curie.coworker_work_type_triggers, "
        "curie.coworker_team_backfill_state "
        "IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM curie.coworker_teams)
               OR EXISTS (SELECT 1 FROM curie.coworker_team_owners)
               OR EXISTS (SELECT 1 FROM curie.coworker_team_members)
               OR EXISTS (SELECT 1 FROM curie.coworker_team_scopes)
               OR EXISTS (SELECT 1 FROM curie.coworker_work_types)
               OR EXISTS (SELECT 1 FROM curie.coworker_work_type_triggers)
               OR EXISTS (SELECT 1 FROM curie.coworker_team_backfill_state)
               OR EXISTS (
                   SELECT 1 FROM curie.factory_scheduled_items
                   WHERE terminal_reason IN ('policy_off', 'admission_denied')
               )
               OR EXISTS (
                   SELECT 1 FROM curie.work_items
                   WHERE team_id IS NOT NULL
                      OR work_type_id IS NOT NULL
                      OR work_type_source IS NOT NULL
                      OR autonomy_level_at_intake IS NOT NULL
               ) THEN
                RAISE EXCEPTION 'coworker_teams_data_present';
            END IF;
        END $$
    """)
    op.execute("""
        ALTER TABLE curie.work_items
            DROP CONSTRAINT IF EXISTS work_items_team_work_type_fkey,
            DROP CONSTRAINT IF EXISTS work_items_tenant_team_fkey,
            DROP CONSTRAINT IF EXISTS work_items_team_id_fkey,
            DROP CONSTRAINT IF EXISTS work_items_work_type_pair_ck,
            DROP CONSTRAINT IF EXISTS work_items_autonomy_level_at_intake_ck,
            DROP CONSTRAINT IF EXISTS work_items_work_type_source_ck,
            DROP COLUMN IF EXISTS autonomy_level_at_intake,
            DROP COLUMN IF EXISTS work_type_source,
            DROP COLUMN IF EXISTS work_type_id,
            DROP COLUMN IF EXISTS team_id
    """)
    op.execute("""
        ALTER TABLE curie.factory_scheduled_items
            DROP CONSTRAINT IF EXISTS factory_scheduled_items_terminal_ck,
            ADD CONSTRAINT factory_scheduled_items_terminal_ck CHECK (
                (terminal_reason IS NULL OR terminal_reason IN (
                    'binding_changed', 'already_fixed', 'tracker_cancelled', 'issue_refused',
                    'base_not_allowed', 'personal_owner_required'
                ))
                AND (terminal_reason IS NULL) = (terminal_at IS NULL)
            )
    """)
    op.execute("""
        ALTER TABLE curie.coworker_teams
            DROP CONSTRAINT IF EXISTS coworker_teams_seeded_ci_work_type_fkey,
            DROP CONSTRAINT IF EXISTS coworker_teams_seeded_selected_work_type_fkey
    """)
    op.drop_table("coworker_team_backfill_state", schema="curie")
    op.drop_table("coworker_work_type_triggers", schema="curie")
    op.drop_table("coworker_work_types", schema="curie")
    op.drop_table("coworker_team_scopes", schema="curie")
    op.drop_table("coworker_team_members", schema="curie")
    op.drop_table("coworker_team_owners", schema="curie")
    op.drop_table("coworker_teams", schema="curie")
