"""Store factory work-item decisions and their receipts (ADR 0299).

Expand only: a release without this revision never reads the new tables and
never writes the new Slack post kinds.

1. ``factory_work_item_decisions``: one row per decision a factory work item
   asks a person for when a proposed repair scope is above the workflow's
   effective autonomy level or unknown. It records the offer (category,
   evidence, required level with null for unknown, whether "always allow" was
   offered, the effective policy and the policy version shown), the approved
   scope (base commit, sorted changed paths, the patch digest, and whether the
   paths could be established), the question version, the state and the
   outcome columns, which are set together once. At most one decision per
   work item is outstanding, and a request asks at most one.
   ``github_attempted_at`` is when its GitHub comment delivery last deferred,
   so delivery that keeps failing waits its turn behind the rest.
2. ``factory_work_item_decision_receipts``: one receipt per (decision,
   surface, source) answer that reached a final result, so a redelivered
   reply returns its recorded result.
3. The kind checks of ``factory_slack_posts`` and
   ``factory_slack_public_posts`` also accept ``decision`` and
   ``decision_resolved``.

The downgrade deletes Slack posts of the new kinds, restores both kind checks
and drops the two tables.

Revision ID: 0206
Revises: 0205
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0206"
# The down revision follows the preceding migration in the chain.
down_revision: str = "0205"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

S = "curie"
_HEX64 = "'^[0-9a-f]{64}$'"
_ORIGIN_KINDS = (
    "'root','phase','pull_request','terminal','card','needs_person','ready','maintenance',"
    "'steering_applied','steering_refused'"
)
_PUBLIC_KINDS = (
    "'root','card','ready','needs_person','steering_queued','steering_applied',"
    "'steering_refused','maintenance','phase','pull_request','terminal'"
)
_NEW_KINDS = "'decision','decision_resolved'"


def _kind_check(table: str, kinds: str) -> None:
    op.drop_constraint(f"{table}_kind_ck", table, schema=S, type_="check")
    op.create_check_constraint(f"{table}_kind_ck", table, f"kind IN ({kinds})", schema=S)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(f"""
        CREATE TABLE curie.factory_work_item_decisions (
            id uuid PRIMARY KEY,
            work_item_id uuid NOT NULL REFERENCES curie.work_items (id) ON DELETE CASCADE,
            agent_id uuid NOT NULL REFERENCES curie.agents (id) ON DELETE CASCADE,
            asking_request_id uuid NOT NULL,
            repo_kind text NOT NULL,
            repo_host text NOT NULL,
            repo_project_id text NOT NULL,
            repo_path text NOT NULL,
            workflow_id bigint NOT NULL,
            base_sha text NOT NULL,
            approved_paths jsonb NOT NULL,
            paths_known boolean NOT NULL,
            patch_sha256 text NOT NULL,
            category text NOT NULL,
            evidence jsonb NOT NULL,
            required_level smallint,
            offered_always boolean NOT NULL,
            effective_level smallint NOT NULL,
            effective_source text NOT NULL,
            offered_policy_version integer NOT NULL,
            question_version integer NOT NULL DEFAULT 1,
            state text NOT NULL DEFAULT 'outstanding',
            choice text,
            actor_id text,
            actor_login text,
            surface text,
            source_id text,
            policy_version integer,
            continuation_request_id uuid,
            resolved_at timestamptz,
            github_comment_id text,
            github_comment_state text NOT NULL DEFAULT 'pending',
            github_body_sha256 text,
            github_attempted_at timestamptz,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT factory_work_item_decisions_asking_request_key
                UNIQUE (work_item_id, asking_request_id),
            CONSTRAINT factory_work_item_decisions_state_ck
                CHECK (state IN ('outstanding', 'allowed_once', 'always_allowed')),
            CONSTRAINT factory_work_item_decisions_question_version_ck
                CHECK (question_version >= 1),
            CONSTRAINT factory_work_item_decisions_offer_ck CHECK (
                (required_level IS NULL OR required_level BETWEEN 0 AND 4)
                AND effective_level BETWEEN 0 AND 4
                AND effective_source IN ('default', 'override')
                AND offered_policy_version >= 0
                AND (NOT offered_always OR required_level IS NOT NULL)
            ),
            CONSTRAINT factory_work_item_decisions_scope_ck CHECK (
                length(btrim(category)) > 0 AND length(btrim(base_sha)) > 0
                AND length(btrim(repo_kind)) > 0 AND length(btrim(repo_host)) > 0
                AND length(btrim(repo_project_id)) > 0 AND workflow_id > 0
                AND jsonb_typeof(evidence) = 'array'
                AND jsonb_typeof(approved_paths) = 'array'
                AND (paths_known OR approved_paths = '[]'::jsonb)
                AND patch_sha256 ~ {_HEX64}
            ),
            CONSTRAINT factory_work_item_decisions_outcome_ck CHECK (
                (state = 'outstanding' AND choice IS NULL AND actor_id IS NULL
                    AND actor_login IS NULL AND surface IS NULL AND source_id IS NULL
                    AND policy_version IS NULL AND continuation_request_id IS NULL
                    AND resolved_at IS NULL)
                OR (state = 'allowed_once' AND choice = 'once' AND policy_version IS NULL
                    AND actor_id IS NOT NULL AND actor_login IS NOT NULL
                    AND surface IS NOT NULL AND source_id IS NOT NULL
                    AND continuation_request_id IS NOT NULL AND resolved_at IS NOT NULL)
                OR (state = 'always_allowed' AND choice = 'always' AND offered_always
                    AND policy_version IS NOT NULL
                    AND actor_id IS NOT NULL AND actor_login IS NOT NULL
                    AND surface IS NOT NULL AND source_id IS NOT NULL
                    AND continuation_request_id IS NOT NULL AND resolved_at IS NOT NULL)
            ),
            CONSTRAINT factory_work_item_decisions_surface_ck
                CHECK (surface IS NULL OR surface IN ('github', 'slack', 'console')),
            CONSTRAINT factory_work_item_decisions_github_ck CHECK (
                github_comment_state IN ('pending', 'posted')
                AND (github_comment_state = 'posted') = (github_body_sha256 IS NOT NULL)
                AND (github_comment_state = 'pending' OR github_comment_id IS NOT NULL)
                AND (github_body_sha256 IS NULL OR github_body_sha256 ~ {_HEX64})
            )
        )
    """)
    op.execute(
        "CREATE UNIQUE INDEX factory_work_item_decisions_one_outstanding "
        "ON curie.factory_work_item_decisions (work_item_id) WHERE state = 'outstanding'"
    )
    op.execute(
        "CREATE INDEX factory_work_item_decisions_repository_idx "
        "ON curie.factory_work_item_decisions (repo_kind, repo_host, repo_project_id, created_at)"
    )
    op.execute("""
        CREATE TABLE curie.factory_work_item_decision_receipts (
            decision_id uuid NOT NULL
                REFERENCES curie.factory_work_item_decisions (id) ON DELETE CASCADE,
            surface text NOT NULL,
            source_id text NOT NULL,
            outcome text NOT NULL,
            question_version integer NOT NULL,
            required_level smallint,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT factory_work_item_decision_receipts_pkey
                PRIMARY KEY (decision_id, surface, source_id),
            CONSTRAINT factory_work_item_decision_receipts_outcome_ck CHECK (
                outcome IN (
                    'allowed_once', 'always_allowed', 'superseded', 'stale', 'choice_not_offered'
                )
            ),
            CONSTRAINT factory_work_item_decision_receipts_source_ck CHECK (
                surface IN ('github', 'slack', 'console')
                AND length(btrim(source_id)) > 0 AND question_version >= 1
                AND (required_level IS NULL OR required_level BETWEEN 0 AND 4)
            )
        )
    """)
    _kind_check("factory_slack_posts", f"{_ORIGIN_KINDS},{_NEW_KINDS}")
    _kind_check("factory_slack_public_posts", f"{_PUBLIC_KINDS},{_NEW_KINDS}")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '15000ms'")
    op.execute(
        "LOCK TABLE curie.factory_slack_posts, curie.factory_slack_public_posts "
        "IN ACCESS EXCLUSIVE MODE"
    )
    for table in ("factory_slack_posts", "factory_slack_public_posts"):
        op.execute(f"DELETE FROM curie.{table} WHERE kind IN ({_NEW_KINDS})")
    _kind_check("factory_slack_posts", _ORIGIN_KINDS)
    _kind_check("factory_slack_public_posts", _PUBLIC_KINDS)
    op.drop_table("factory_work_item_decision_receipts", schema=S)
    op.drop_table("factory_work_item_decisions", schema=S)
