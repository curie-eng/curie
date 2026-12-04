"""Store each factory's autonomy policy and its enrolled CI workflows (ADR 0299).

Expand only: two new tables nothing older reads. ``factory_autonomy_policies``
holds one row per factory agent: the factory default level and the one policy
version every default change, workflow override change and enrollment bumps.
A factory with no row reads the initial default at version 0. The default's
who and when stay null until a person sets the default itself, since an
enrollment creates the row without choosing a default.

``factory_autonomy_workflows`` holds one row per enrolled CI workflow, keyed by
the repository's immutable identity (kind, host, project id) and the workflow
id. ``repo_path`` is display only. A NULL ``override_level`` inherits the
factory default.

Downgrade refuses while either table holds a row
(``factory_autonomy_policies_present``), so no stored policy is lost; with
both empty it drops them.

Revision ID: 0204
Revises: 0203
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0204"
down_revision: str = "0203"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute("""
        CREATE TABLE curie.factory_autonomy_policies (
            agent_id uuid PRIMARY KEY
                CONSTRAINT factory_autonomy_policies_agent_id_fkey
                REFERENCES curie.agents (id) ON DELETE CASCADE,
            default_level smallint NOT NULL,
            version integer NOT NULL,
            updated_by_id text,
            updated_by_login text,
            updated_at timestamptz,
            CONSTRAINT factory_autonomy_policies_default_level_ck
                CHECK (default_level BETWEEN 0 AND 4),
            CONSTRAINT factory_autonomy_policies_version_ck CHECK (version >= 1),
            CONSTRAINT factory_autonomy_policies_updated_ck CHECK (
                (updated_by_id IS NULL) = (updated_by_login IS NULL)
                AND (updated_by_id IS NULL) = (updated_at IS NULL)
                AND (updated_by_id IS NULL OR length(btrim(updated_by_id)) > 0)
                AND (updated_by_login IS NULL OR length(btrim(updated_by_login)) > 0)
            )
        )
    """)
    op.execute("""
        CREATE TABLE curie.factory_autonomy_workflows (
            agent_id uuid NOT NULL
                CONSTRAINT factory_autonomy_workflows_agent_id_fkey
                REFERENCES curie.factory_autonomy_policies (agent_id) ON DELETE CASCADE,
            repo_kind text NOT NULL,
            repo_host text NOT NULL,
            repo_project_id text NOT NULL,
            repo_path text NOT NULL,
            workflow_id bigint NOT NULL,
            override_level smallint,
            enrolled_at timestamptz NOT NULL DEFAULT now(),
            updated_by_id text NOT NULL,
            updated_by_login text NOT NULL,
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT factory_autonomy_workflows_pkey PRIMARY KEY
                (agent_id, repo_kind, repo_host, repo_project_id, workflow_id),
            CONSTRAINT factory_autonomy_workflows_workflow_id_ck CHECK (workflow_id > 0),
            CONSTRAINT factory_autonomy_workflows_override_level_ck
                CHECK (override_level IS NULL OR override_level BETWEEN 0 AND 4),
            CONSTRAINT factory_autonomy_workflows_identity_ck CHECK (
                length(btrim(repo_kind)) > 0
                AND length(btrim(repo_host)) > 0
                AND length(btrim(repo_project_id)) > 0
                AND length(btrim(repo_path)) > 0
                AND length(btrim(updated_by_id)) > 0
                AND length(btrim(updated_by_login)) > 0
            )
        )
    """)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(
        "LOCK TABLE curie.factory_autonomy_policies, curie.factory_autonomy_workflows "
        "IN ACCESS EXCLUSIVE MODE"
    )
    op.execute("""
        DO $$
        BEGIN
            IF EXISTS (SELECT FROM curie.factory_autonomy_policies)
               OR EXISTS (SELECT FROM curie.factory_autonomy_workflows) THEN
                RAISE EXCEPTION 'factory_autonomy_policies_present';
            END IF;
        END $$
    """)
    op.drop_table("factory_autonomy_workflows", schema="curie")
    op.drop_table("factory_autonomy_policies", schema="curie")
