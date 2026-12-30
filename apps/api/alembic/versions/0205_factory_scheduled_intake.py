"""Scheduled CI intake: wrapper run observations, logical items and signal receipts.

ADR 0299 decision 2 (#6065). Expand only: three new tables, no change to an
existing table.

Revision ID: 0205
Revises: 0204
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0205"
down_revision: str = "0204"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_OUTCOMES = (
    "'admitted', 'refused', 'not_scheduled', 'wrapper_rerun', 'cron_not_selected', "
    "'wrong_branch', 'no_child', 'job_not_failed', 'failed_before_tests', 'no_assertion', "
    "'too_many_failures', 'already_fixed', 'unresolved'"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(f"""
        CREATE TABLE curie.factory_scheduled_observations (
            id uuid PRIMARY KEY,
            code_host_kind text NOT NULL,
            code_host_host text NOT NULL,
            repository_project_id text NOT NULL,
            wrapper_workflow_id bigint NOT NULL,
            wrapper_run_id bigint NOT NULL,
            cron text NOT NULL,
            outcome text,
            reason text,
            first_seen_at timestamptz NOT NULL DEFAULT now(),
            settled_at timestamptz,
            CONSTRAINT factory_scheduled_observations_run_key UNIQUE (
                code_host_kind, code_host_host, repository_project_id, wrapper_run_id
            ),
            CONSTRAINT factory_scheduled_observations_outcome_ck CHECK (
                outcome IS NULL OR outcome IN ({_OUTCOMES})
            ),
            CONSTRAINT factory_scheduled_observations_settled_ck CHECK (
                (outcome IS NULL) = (settled_at IS NULL)
            ),
            CONSTRAINT factory_scheduled_observations_reason_ck CHECK (
                (outcome = 'refused') = (reason IS NOT NULL)
            ),
            CONSTRAINT factory_scheduled_observations_ids_ck CHECK (
                wrapper_run_id > 0 AND wrapper_workflow_id > 0
            )
        )
    """)
    op.execute("""
        CREATE TABLE curie.factory_scheduled_items (
            id uuid PRIMARY KEY,
            code_host_kind text NOT NULL,
            code_host_host text NOT NULL,
            repository_project_id text NOT NULL,
            repository_path text NOT NULL,
            work_item_key text NOT NULL,
            generation integer NOT NULL,
            agent_id uuid NOT NULL REFERENCES curie.agents (id) ON DELETE CASCADE,
            binding_id uuid NOT NULL,
            request_id uuid NOT NULL,
            policy_level integer NOT NULL,
            policy_version bigint NOT NULL,
            policy_source text NOT NULL,
            wrapper_workflow_id bigint NOT NULL,
            wrapper_run_id bigint NOT NULL,
            wrapper_attempt integer NOT NULL,
            cron text NOT NULL,
            target_ref text NOT NULL,
            child_workflow_id bigint NOT NULL,
            child_run_id bigint NOT NULL,
            child_attempt integer NOT NULL,
            job text NOT NULL,
            assertion text NOT NULL,
            head_sha text NOT NULL,
            failed_at timestamptz NOT NULL,
            failed_head_sha text NOT NULL,
            fixed_at timestamptz,
            issue_post_started_at timestamptz,
            issue_post_ambiguous_at timestamptz,
            issue_number bigint,
            work_item_id uuid REFERENCES curie.work_items (id) ON DELETE SET NULL,
            memory_rules_state text,
            memory_rules_sha256 varchar(64),
            terminal_reason text,
            terminal_at timestamptz,
            settled_at timestamptz,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT factory_scheduled_items_key UNIQUE (
                code_host_kind, code_host_host, repository_project_id, work_item_key, generation
            ),
            CONSTRAINT factory_scheduled_items_generation_ck CHECK (generation >= 1),
            CONSTRAINT factory_scheduled_items_settled_ck CHECK (
                terminal_reason IS NULL OR settled_at IS NOT NULL
            ),
            CONSTRAINT factory_scheduled_items_request_key UNIQUE (request_id),
            CONSTRAINT factory_scheduled_items_work_item_key UNIQUE (work_item_id),
            CONSTRAINT factory_scheduled_items_policy_ck CHECK (
                policy_source IN ('default', 'override') AND policy_level BETWEEN 0 AND 4
                AND policy_version >= 0
            ),
            CONSTRAINT factory_scheduled_items_issue_ck CHECK (
                issue_number IS NULL OR issue_number > 0
            ),
            CONSTRAINT factory_scheduled_items_order_ck CHECK (
                work_item_id IS NULL OR issue_number IS NOT NULL
            ),
            CONSTRAINT factory_scheduled_items_terminal_ck CHECK (
                (terminal_reason IS NULL OR terminal_reason IN (
                    'binding_changed', 'already_fixed', 'tracker_cancelled', 'issue_refused',
                    'base_not_allowed', 'personal_owner_required'
                ))
                AND (terminal_reason IS NULL) = (terminal_at IS NULL)
            ),
            CONSTRAINT factory_scheduled_items_text_ck CHECK (
                length(work_item_key) > 0 AND length(assertion) > 0 AND length(head_sha) > 0
                AND length(failed_head_sha) > 0
            )
        )
    """)
    # At most one unsettled generation per logical key.
    op.execute("""
        CREATE UNIQUE INDEX factory_scheduled_items_unsettled_key
        ON curie.factory_scheduled_items (
            code_host_kind, code_host_host, repository_project_id, work_item_key
        )
        WHERE settled_at IS NULL
    """)
    op.execute("""
        CREATE INDEX factory_scheduled_items_incomplete_idx
        ON curie.factory_scheduled_items (code_host_kind, code_host_host, repository_project_id)
        WHERE terminal_reason IS NULL
    """)
    op.execute("""
        CREATE TABLE curie.factory_scheduled_signals (
            item_id uuid NOT NULL
                REFERENCES curie.factory_scheduled_items (id) ON DELETE CASCADE,
            wrapper_run_id bigint NOT NULL,
            wrapper_workflow_id bigint NOT NULL,
            wrapper_attempt integer NOT NULL,
            cron text NOT NULL,
            child_workflow_id bigint NOT NULL,
            child_run_id bigint NOT NULL,
            child_attempt integer NOT NULL,
            job text NOT NULL,
            assertion text NOT NULL,
            head_sha text NOT NULL,
            observed_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (item_id, wrapper_run_id)
        )
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("""
        LOCK TABLE curie.factory_scheduled_signals, curie.factory_scheduled_items,
            curie.factory_scheduled_observations IN ACCESS EXCLUSIVE MODE
    """)
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT FROM curie.factory_scheduled_items)
                OR EXISTS (SELECT FROM curie.factory_scheduled_observations) THEN
                RAISE EXCEPTION 'factory_scheduled_intake_present';
            END IF;
        END $$
    """)
    op.drop_table("factory_scheduled_signals", schema="curie")
    op.drop_table("factory_scheduled_items", schema="curie")
    op.drop_table("factory_scheduled_observations", schema="curie")
