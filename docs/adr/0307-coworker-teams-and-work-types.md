# 307. Co-worker teams and work types

Date: 2026-12-13

Status: Accepted

**Amends [ADR 0299](0299-factory-autonomy-governs-work-item-decisions.md)** in
Decision clauses 1 (factory default and workflow overrides), 2 (configured
signal admission), and 3 (always-allow policy updates), so that a co-worker
team and its work types are the sole authority for factory autonomy policy,
admission, and always-allow updates. All other clauses of ADR 0299 and the
addressing amendment in
[ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md) remain unchanged.

Accepted on 2026-12-13 with explicit maintainer approval from Brian for release
v0.18.2 under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) as amended
by [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md).
The realizing code path is:

1. Schema and models: `apps/api/alembic/versions/0213_coworker_teams_and_work_types.py`,
   `apps/api/src/curie_api/models.py`, `apps/api/src/curie_api/revision_kinds.json`,
   and schema-window compatibility metadata (`apps/api/src/curie_api/schema_compat.json`,
   `charts/curie/files/schema-compat.json`, `cli/src/application_schema_windows.json`,
   `packages/protected-hooks/src/curie_protected_hooks/schema_serving.json`).
2. Team store, single policy engine, and backfill:
   `apps/api/src/curie_api/coworker_team_store.py`,
   `apps/api/src/curie_api/coworker_policy.py`,
   `apps/api/src/curie_api/coworker_backfill.py`, and
   `apps/api/src/curie_api/schema_compat.py` (invoked by
   `charts/curie/templates/schema-migrate.yaml`).
3. API surface and read model:
   `apps/api/src/curie_api/main.py`,
   `apps/api/src/curie_api/routers/coworker_teams.py`,
   `apps/api/src/curie_api/schemas/coworker_teams.py`,
   `apps/api/src/curie_api/schemas/workitems.py`,
   `apps/api/src/curie_api/workitem_outcomes.py`, and
   `apps/api/src/curie_api/routers/work_item_outcomes.py`.
4. Unified cutover, admission, and question policy:
   `apps/api/src/curie_api/factory_autonomy_store.py`,
   `apps/api/src/curie_api/routers/factory_autonomy.py`,
   `apps/api/src/curie_api/schemas/factory_autonomy.py`,
   `apps/api/src/curie_api/factory_decisions.py`,
   `apps/api/src/curie_api/factory_questions.py`,
   `apps/api/src/curie_api/workitem_dispatch.py`,
   `apps/api/src/curie_api/workitems/lifecycle.py`,
   `apps/api/src/curie_api/factory_scheduled_intake.py`,
   `apps/api/src/curie_api/github_factory.py`,
   `apps/api/src/curie_api/factory_tracker_intake.py`,
   `apps/api/src/curie_api/factory_slack_kickoff.py`, and
   `apps/api/src/curie_api/routers/work_items.py`.
5. CLI and console: `cli/src/args/`, `cli/src/dispatch/`,
   `cli/src/commands/coworker_teams.rs`, `apps/ui/src/api/client.ts`,
   `apps/ui/src/views/wired/WiredTeamSetup.tsx`,
   `apps/ui/src/views/wired/WiredTeamWorkSetup.tsx`, and
   `apps/ui/src/views/wired/WiredWork.tsx`.

## Context

Today Curie models factory work around individual agents and flat repository
bindings. A single agent carries an autonomy default and at most one enrolled
CI workflow override (ADR 0299), while every admitted `WorkItem` runs the same
generic implementation path with no durable work type, no explicit admission
rule per signal kind, and no operational container grouping owners, trackers,
repositories, connections, co-workers, and shared memory.

The existing `Team` model (`curie.teams`, `GET /teams`, ADR 0220) serves a
different purpose: it is an identity-directory projection of IdP groups and
their sync snapshots for principal membership and access control. It holds
neither operational scope nor co-worker policy.

Administrators need one domain-neutral operational container that works for
software delivery today and extends to future domains such as site reliability
or operations without forcing every team into software-factory concepts. They
also need to distinguish triggers (what signal arrived and whether to admit it)
from work types (what objective, acceptable result, autonomy level, and
question policy govern the resulting work item).

## Decision

### 1. Co-worker team entity

Curie adds a tenant-scoped operational entity named `CoworkerTeam` stored in
`curie.coworker_teams` and exposed under `/coworker-teams`. None of its table,
model, route, or schema names collide with `curie.teams` (`Team`, `/teams`,
`TeamSyncOut`).

1. **Relationship to `curie.teams`.** `curie.teams` remains the IdP-group
   directory projection for principal membership and sync monitoring
   (ADR 0220). A `CoworkerTeam` may reference one optional
   `owner_directory_team_id` via a tenant-scoped composite foreign key
   `(tenant_id, owner_directory_team_id) -> curie.teams(tenant_id, id)` with
   `ON DELETE RESTRICT` (matching `agents.owning_team_id`), and may also name
   individual human owner principals in `curie.coworker_team_owners` via
   tenant-scoped foreign keys to both `curie.coworker_teams` and
   `curie.principals`. Linking a directory team records operational ownership
   only; it never alters directory sync semantics and never replaces existing
   forge-binding or ADR 0220 / ADR 0299 execution and decision authority.
2. **Scope.** Each `CoworkerTeam` owns normalized scope entries in
   `curie.coworker_team_scopes` covering `repository`, `tracker`, and
   `connection` resources, linked by a tenant-scoped composite foreign key
   `(tenant_id, team_id) -> curie.coworker_teams(tenant_id, id)`. Each entry
   stores an immutable provider identity
   `(resource_kind, provider_kind, host, external_id)` unique within the team,
   separate from its mutable `display_name`.
3. **Assigned co-workers.** `curie.coworker_team_members` assigns agents to a
   co-worker team with tenant-scoped composite foreign keys to both
   `curie.coworker_teams` and `curie.agents`. A team may have multiple
   co-workers, and `UNIQUE (agent_id)` ensures an agent belongs to at most one
   co-worker team at a time so policy, admission, and memory scope are always
   unambiguous.
4. **Shared memory scope.** Each `CoworkerTeam` carries an immutable, globally
   unique `memory_scope_key` formatted as `team:<team_id>`. Team memory is
   scoped to this key so co-workers on the team can reuse shared findings while
   keeping bundle-packaged agent instructions, per-work-item notes, and per-run
   traces distinct with their own provenance.
5. **Versioning and defaults.** `curie.coworker_teams` holds
   `default_autonomy_level` (integer `0..4`, initial value `2` Guided, using
   the single canonical level set in `factory_autonomy_levels.py`),
   `default_question_policy`, server-derived actor attribution
   (`updated_by_id`, `updated_by_login`, `updated_at`), and two monotonic
   integer counters (`>= 1`):
   1. `version`: bumped on every mutating write to the team, its owners,
      scopes, members, defaults, or work types; used as `expected_version` for
      all `/coworker-teams` compare-and-set writes.
   2. `policy_version`: bumped only when `default_autonomy_level`, a work
      type's `autonomy_override`, or a `ci_workflow` trigger changes; used by
      `FactoryWorkItemDecision.offered_policy_version` and
      `/agents/{agent_id}/factory-autonomy` so non-policy team edits (such as
      renaming a team or adding a scope entry) never spuriously stale an
      outstanding autonomy decision offer.

### 2. Work types per team and reconciliation with factory autonomy

Each `CoworkerTeam` owns zero or more work types in `curie.coworker_work_types`,
keyed by unique `(team_id, slug)` and exposing unique `(tenant_id, team_id, id)`
and `(team_id, id)` targets for relational integrity.

1. **Work-type contract.** Every work type defines:
   1. `name` (1 to 120 chars) and `slug` (`[a-z0-9-]`, 1 to 64 chars).
   2. `objective` (non-blank, up to 1,000 chars), stating what the co-worker
      aims to accomplish.
   3. `acceptable_result` (non-blank, up to 1,000 chars), stating what counts
      as a delivered result.
   4. `triggers` in `curie.coworker_work_type_triggers`, linked by a single
      composite foreign key `(tenant_id, team_id, work_type_id) -> curie.coworker_work_types(tenant_id, team_id, id) ON DELETE CASCADE`.
      Each trigger names an enabled or disabled signal of `trigger_kind` in
      `('label', 'ci_workflow', 'slack_kickoff', 'manual_api')` with a strict
      discriminated `source_filter`:
      1. `ci_workflow`: `{repo_kind, repo_host, repo_project_id, repo_path, workflow_id}`
         where identity is `(repo_kind, repo_host, repo_project_id, workflow_id)`
         and `repo_path` is display only. Requires a repository listed by a
         binding in the deployment's forges config, preserving ADR 0299's
         enrollment fence.
      2. `label`: `{tracker_kind?, label?}` (`label` up to
         `MAX_TRIGGER_LABEL_LENGTH`, null is wildcard).
      3. `slack_kickoff`: `{channel?}` (Slack channel id, null is wildcard).
      4. `manual_api`: `{}` (empty object).
      Two enabled triggers on the same team with the same `trigger_kind` and
      canonical match key conflict and are rejected on write with
      `409 trigger_conflict`. At resolution time, specificity order is
      deterministic: exact matches beat partial or wildcard matches, and
      `ci_workflow` matches exact 4-tuples only.
   5. `admission_mode` (`'allow'` or `'deny'`), plain-language `admission_rule`
      text (non-blank, up to 1,000 chars), and strict `admission_constraints`
      supporting optional `allowed_repositories` (list of immutable repository
      identities) and optional `max_open_items` (1 to 1,000 non-terminal items
      for this work type).
   6. `autonomy_override` (`NULL` to inherit `coworker_teams.default_autonomy_level`,
      or an explicit level `0..4`). Effective autonomy is `autonomy_override`
      when non-null, otherwise `coworker_teams.default_autonomy_level`, with
      `source` recorded as `'override'` or `'default'`.
   7. `question_policy` (`NULL` to inherit `coworker_teams.default_question_policy`,
      or an explicit object `{blocking: true, addressing_mode, surfaces}`).
      `addressing_mode` is one of `default` (ADR 0304 rule: requester for
      selected work, code owner for CI signals), `requester`, `code_owner`,
      `team_owners` (fall back to the team's first active owner principal when
      requester and code-owner resolution find nobody), or `unaddressed`.
      `surfaces` is a non-empty subset of `github`, `slack`, `console` always
      retaining the tracker record surface. `factory_questions.py` consumes
      the effective `question_policy` when addressing asks while preserving
      ADR 0304's rule that addressing confers no authority and
      `factory_autonomy_levels.ALWAYS_ASK` unconditionally.
2. **Admission rule at autonomy Off.** When a work type's effective autonomy
   level is `0` (`Off`), or when `admission_mode` is `'deny'`, or when an
   admission constraint fails, or when no enabled trigger matches the incoming
   signal, intake refuses admission. No `WorkItem` and no `ExecutionRequest`
   are created.
3. **Single governing policy with no dual code path.** Co-worker teams and
   their work types replace `curie.factory_autonomy_policies` and
   `curie.factory_autonomy_workflows` as the single source of truth for
   autonomy and admission. No production read or write consults the legacy
   tables once cut over.
   1. **Migration from legacy policy rows.** Phase 1 backfill copies each
      existing factory agent's `factory_autonomy_policies.default_level` into
      `coworker_teams.default_autonomy_level` and converts any enrolled
      `factory_autonomy_workflows` row into an enabled `ci_workflow` trigger
      (preserving `repo_path` in `source_filter`) and `autonomy_override` on
      that team's `scheduled-ci-repair` work type.
   2. **Enforcement point in dispatch.** New work-item admission runs one
      shared resolver (`resolve_admission_in`) inside
      `workitem_dispatch._admit_new`, after the `request_id` replay check and
      only when no `WorkItem` exists yet for the tracker issue. Scheduled CI
      polling (`factory_scheduled_intake._observe_runs`) also pre-checks
      `resolve_admission` before polling Actions runs or opening a tracking
      issue so `Off` or unenrolled workflows create no orphan tracker issues.
      Replays (existing `request_id`), revisions (`admit_revision` across
      review feedback, Slack steering, tracker mentions, and base
      reconciliation), and readmits (`readmit` on an existing `WorkItem`)
      never re-evaluate new-item admission rules and never mutate the item's
      recorded team, work type, source, or intake autonomy. If an agent has no
      assigned team yet, new-item admission fails closed (`no_team_assigned`)
      rather than reading legacy tables.
   3. **Legacy `/agents/{agent_id}/factory-autonomy` projection.**
      `factory_autonomy_store.py` delegates directly to `coworker_team_store.py`.
      An agent with no team yet reads the initial default (`Guided`) at
      `version = 0` with `workflows = ()`; its first write (`PUT .../default`
      at `expected_version = 0` or `POST .../workflows`) atomically creates
      its default `CoworkerTeam` at `version = 1, policy_version = 1` (with
      `ON CONFLICT DO NOTHING` conflict handling identical to today's first
      insert). An agent with a team projects `version = team.policy_version`,
      `default = team.default_autonomy_level`, and `workflows[]` from all
      enabled `ci_workflow` triggers on that team. Writes bump both
      `policy_version` and `version`. `POST .../workflows` preserves
      `409 pilot_workflow_already_enrolled` if a different `ci_workflow`
      trigger is already enabled on the team, whereas `/coworker-teams`
      allows multiple workflows. `PUT .../workflow` returns
      `404 workflow_not_enrolled` if no matching enabled `ci_workflow` trigger
      exists, updates the owning work type's `autonomy_override` when that
      work type owns only that trigger, and refuses with
      `409 work_type_shared_across_workflows` if multiple enabled
      `ci_workflow` triggers share that work type.
   4. **Decisions and `origin_workflow_id`.** `factory_decisions.py` resolves
      the governing work type from `work_item.work_type_id` when present (for
      both `'admitted'` and `'derived_backfill'` items) and falls back for a
      pre-cutover scheduled item whose `work_type_id` is still null to
      matching the decision's `(repo_kind, repo_host, repo_project_id, workflow_id)`
      against the agent's team's enabled `ci_workflow` triggers. An `"always"`
      decision compares `team.policy_version` against `offered_policy_version`
      and updates the work type's `autonomy_override` atomically under the
      team row lock, bumping both `policy_version` and `version`.
      `workitem_outcomes._views` projects `origin_workflow_id` from enabled
      `ci_workflow` triggers in `coworker_work_type_triggers` rather than
      joining `factory_autonomy_workflows`.
   5. **Shared level definitions.** `factory_autonomy_levels.py` remains the
      single copy of level names, descriptions, and `ALWAYS_ASK`.
   6. **Legacy table retention.** `curie.factory_autonomy_policies` and
      `curie.factory_autonomy_workflows` stay untouched in schema `0213` only
      so the migration remains expand-only; a later contract migration drops
      them.

### 3. Work-item linkage and provenance

Every newly admitted `WorkItem` records its team, work type, provenance, and
effective autonomy at admission while preserving all existing work-item facts.

1. `curie.work_items` gains four nullable columns: `team_id`, `work_type_id`,
   `work_type_source` (`'admitted'` or `'derived_backfill'`), and
   `autonomy_level_at_intake` (smallint `0..4`).
2. Relational integrity is enforced in Postgres:
   1. Foreign key `(team_id) -> curie.coworker_teams(id) ON DELETE RESTRICT`
      plus `MATCH SIMPLE` composite foreign key
      `(tenant_id, team_id) -> curie.coworker_teams(tenant_id, id) ON DELETE RESTRICT`,
      preventing cross-tenant stamps on every row with non-null `tenant_id`
      while allowing legacy pre-tenant rows to backfill.
   2. Composite foreign key
      `(team_id, work_type_id) -> curie.coworker_work_types(team_id, id) ON DELETE RESTRICT`,
      guaranteeing a work item's work type always belongs to its own team.
   3. Check constraint
      `((work_type_id IS NULL AND work_type_source IS NULL) OR (work_type_id IS NOT NULL AND work_type_source IS NOT NULL AND team_id IS NOT NULL))`.
   4. Index `ix_work_items_team_work_type (team_id, work_type_id)`.
3. Existing `WorkItemOutcomeOut` fields (`origin`, `origin_workflow_id`,
   `tracker` linking to the source tracker record, `repository`, `state`,
   `actionable_cause`, `decision`, `waiting_on_people`, and execution history)
   remain intact. `WorkItemOutcomeOut` adds `team_id`, `work_type` (`id`,
   `slug`, `name`, `source`), and `autonomy_level_at_intake`.
4. `team_id`, `work_type_id`, `work_type_source`, and
   `autonomy_level_at_intake` are written on insert only (in
   `workitems/lifecycle.py:create_or_get_work_item`) and are immutable once
   stamped; changing team policy never rewrites historical records.
   `ON DELETE RESTRICT` prevents deleting a team or work type referenced by
   historical items; operators disable unused work types via
   `autonomy_override = 0` or `admission_mode = 'deny'`.

### 4. Migration, automated Phase 1 cutover, and one-shot Phase 2 backfill

1. **Expand-only migration `0213`.** Alembic revision `0213`
   (`down_revision = "0212"`, prerequisite: PR #6259's `0212_channel_turn_records.py`,
   classified `"expand"`) is DDL-only. It creates the six co-worker team tables
   and adds the four nullable columns to `curie.work_items`. To avoid holding
   an `ACCESS EXCLUSIVE` lock during validation scans on large `work_items`
   tables, all new check constraints and foreign keys on `curie.work_items`
   are added `NOT VALID` and validated with `VALIDATE CONSTRAINT` (which takes
   `SHARE UPDATE EXCLUSIVE`). Downgrade refuses if any new table holds a row
   or any `work_items` row has non-null team or work-type columns.
2. **Why bulk `work_items` backfill does not run in migration `0213`.** Every
   Alembic migration runs under a 15-second `lock_timeout` inside one
   transaction. Updating every row of `curie.work_items` in that transaction
   risks lock timeouts, deployment-hook failures, WAL spikes, and unresumable
   rollbacks on installations with large work-item histories.
3. **Two-phase idempotent backfill and automated upgrade order.**
   1. **Phase 1 (existing co-worker agents, automated in the pre-upgrade hook).**
      After `alembic upgrade head` completes `0213`,
      `curie_api.schema_compat upgrade` (executed by
      `charts/curie/templates/schema-migrate.yaml` at Helm hook weight `-5`,
      after worker drain at `-10` and before new API pods start) runs
      `coworker_backfill.backfill_agents_phase1()` in its own post-DDL
      transaction. Because Phase 1 touches only existing agents (bounded and
      small) and is idempotent (`ON CONFLICT DO NOTHING`), every existing
      factory agent is guaranteed to hold its `CoworkerTeam` and migrated
      autonomy policy before cutover pods begin serving traffic.
      Phase 1 selects every agent not yet in `coworker_team_members` that
      satisfies at least one of: holds an `agent_channels` row with
      `kind IN ('github', 'jira', 'gitlab')`, is referenced by at least one
      `curie.work_items` row, or has a `curie.factory_autonomy_policies` row.
      Chat-only agents with none of those are untouched. For each selected
      agent, Phase 1 creates a default `CoworkerTeam`, seeds
      `coworker_team_scopes` from enrolled workflow repositories and the
      agent's channels, copies `default_autonomy_level`, and creates two work
      types: `selected-issue` (`label`, `slack_kickoff`, `manual_api` triggers,
      inheriting default) and `scheduled-ci-repair` (attaching any enrolled
      `factory_autonomy_workflows` row as an enabled `ci_workflow` trigger with
      its `override_level`). Re-running skips already-assigned agents and never
      overwrites operator edits.
   2. **Phase 2 (existing `work_items`, batched one-shot command).** Runs via
      `curie <local|cluster> coworker-teams backfill` (calling
      `POST /coworker-teams/backfill` in a loop until `remaining == 0`). Each
      call updates at most `batch_size` (default 500) rows where
      `team_id IS NULL OR (work_type_id IS NULL AND ...)` in keyset PK order
      and commits per batch. Every `work_items` row's agent is guaranteed a
      team from Phase 1. Rows linked from `factory_scheduled_items` receive
      `scheduled-ci-repair` with `work_type_source = 'derived_backfill'`; rows
      with non-null `trigger_label` receive `selected-issue` with
      `work_type_source = 'derived_backfill'`; rows with neither (unknown
      trigger origin) receive `team_id` only with `work_type_id = NULL` and
      `work_type_source = NULL` so Curie never fabricates a type. Backfilled
      rows leave `autonomy_level_at_intake = NULL`. Until Phase 2 finishes,
      unbackfilled items safely render as untyped in the Work view.

### 5. API surface, authorization, and concurrency

1. **Routes.** `/coworker-teams` provides `GET` (list, optional `agent_id`
   filter; unknown or cross-tenant `agent_id` returns `404`), `POST` (create),
   `GET /{team_id}`, `PATCH /{team_id}`, `DELETE /{team_id}`,
   `POST /{team_id}/work-types`, `PUT /{team_id}/work-types/{work_type_id}`,
   `DELETE /{team_id}/work-types/{work_type_id}`, and `POST /backfill`.
   `GET /work-items` gains optional `team_id` and `work_type_id` filters
   (unknown or cross-tenant ids return `404 not_found`, matching `agent_id`).
2. **Authorization.** Every `/coworker-teams` route uses
   `require_administrator` (platform key or live console session; scoped
   credentials are rejected), matching `/agents/{agent_id}/factory-autonomy`.
   Principal console sessions see and modify only teams in their own tenant;
   another tenant's team returns `404 coworker_team_not_found`. Actor
   attribution comes solely from the credential. Console writes rely on
   `ExpectedPrincipalMiddleware` for `X-Curie-Expected-Principal` enforcement.
   Every response sets `Cache-Control: no-store`.
3. **Compare-and-set, equal-value no-op, and global lock order.**
   1. Every mutating `/coworker-teams` call (`PATCH`, `DELETE`, work-type
      `POST`/`PUT`/`DELETE`) requires `expected_version`. A stale version
      writes nothing and returns `409 team_version_conflict` carrying
      `current_version` and the current `CoworkerTeamOut` readback taken under
      the lock. An equal-value write at the matching version writes nothing
      and leaves `version` and `policy_version` unchanged.
   2. One global lock order governs every path touching agents, work items,
      decisions, and teams:
      `1. agents` (`FOR UPDATE` in `delete_agent`; `FOR KEY SHARE` in team
      member edits, decision application, and new-item admission, sorted by
      `agent_id` when locking multiple agents)
      `-> 2. work_items` (`FOR UPDATE`, sorted by `id`)
      `-> 3. execution_requests / factory_work_item_decisions` (`FOR UPDATE`)
      `-> 4. coworker_teams` (`FOR UPDATE` on team/policy mutations and delete
      checks; `FOR SHARE` during new-item admission before inserting the
      `WorkItem`).
   3. Because new-item admission holds `coworker_teams FOR SHARE` until the
      `WorkItem` insert commits while `DELETE` holds `coworker_teams FOR UPDATE`
      before checking `EXISTS (SELECT 1 FROM work_items ...)`, stamped policy
      values cannot go stale mid-admission and delete checks cannot race
      concurrent admissions.

### 6. Console surfaces

1. **Team setup.** Placed under top-level navigation item `team` ("Team setup")
   alongside `work` ("Work"), leaving the existing Coworker page and its lanes
   board untouched. Team setup renders the real `CoworkerTeam` entity across
   three sections: Scope (human owners, optional directory team link,
   repositories, trackers, connections, and read-only shared memory scope key),
   Work setup (team default autonomy dial and question policy, plus work types
   with objectives, acceptable results, triggers, admission rules, autonomy
   overrides showing that `Off` stops admission, and question policy), and
   Co-workers (assigned agents with read-only bundle and deployment-managed
   sandbox inspection). All writes send `expected_version` and show the 409
   conflict banner with refreshed state.
2. **Work view.** Cards and work detail display the item's `work_type` (noting
   derived backfill provenance when present), `autonomy_level_at_intake`, and
   source `tracker.url`. The breakdown groups typed items by work type. The
   fallback breakdown by trigger and by status is rendered only for items
   without a work type (`work_type == null`) and is hidden when all items carry
   a type.

## Consequences

1. Curie gains a domain-neutral operational container for co-workers and a
   first-class work-type catalog with explicit admission and autonomy rules.
2. Admission and autonomy decisions run through one store, one resolver, and
   one global lock order across all intake surfaces, console views, and CLI
   verbs.
3. Schema upgrades stay expand-only and fast (`NOT VALID` plus `VALIDATE
   CONSTRAINT`), Phase 1 backfill runs automatically before new API pods roll,
   and Phase 2 backfills historical `work_items` safely in resumable batches.
4. `curie.factory_autonomy_policies` and `curie.factory_autonomy_workflows`
   remain in the database as unused historical tables until a later contract
   migration drops them.
5. Multi-team shared-tracker deduplication (when two teams declare overlapping
   tracker scopes) will require an explicit cross-team ownership rule before
   two teams watch the same repository or tracker.

## Deliberately out of scope

1. **Analytics pages and derived outcome metrics** (acceptance rates, reverts,
   human and wait minutes, cycle-time charts), which require event-history
   tables and agreed acceptance semantics.
2. **Evals tab and eval run creation** under Team setup, which belong to
   deployed agent versions and model comparison rather than team work policy.
3. **Communication administration pages and external identity editing**, which
   remain in existing channel and connector administration flows.
4. **Runner access to team-scoped memory** (extending `MemoryRule.scope_kind`
   and scoped sandbox `state` tokens to read and write `memory_scope_key`),
   which builds on this ADR's frozen `memory_scope_key` in a later change.
5. **Editing deployment-managed sandbox configuration or agent models** from
   Team setup.
6. **Dropping `factory_autonomy_policies` and `factory_autonomy_workflows`**,
   deferred to a future contract migration.

## Alternatives considered

1. **Extend `curie.teams` and `/teams` with operational scope and work types.**
   Rejected because `curie.teams` is an IdP-group directory projection governed
   by ADR 0220 sync epochs and platform-key-only routes; merging operational
   policy into it couples work admission to directory sync failures and
   collides with existing routes and schemas.
2. **Keep `factory_autonomy_policies` and `factory_autonomy_workflows` active
   alongside a separate team work-type policy engine.** Rejected because two
   policy stores create split-brain precedence, conflicting versions, and a
   dual code path. Migrating existing rows in Phase 1 and delegating legacy
   routes to the team store keeps one authority.
3. **Run the `work_items` backfill inside Alembic migration `0213`.** Rejected
   because a single-transaction bulk update risks the 15-second `lock_timeout`,
   upgrade hook timeouts, and table lock contention on installs with many work
   items.
4. **Infer historical work types dynamically at read time instead of storing
   `work_type_source`.** Rejected because later trigger or policy changes would
   retroactively alter historical items and hide whether a type was genuinely
   admitted or derived from legacy trigger data.
5. **Use a single `version` counter for both team metadata edits and pending
   autonomy decision offers.** Rejected because renaming a team or editing its
   scope would spuriously stale an outstanding engineering autonomy decision;
   separating `policy_version` keeps decision staleness scoped to autonomy
   changes while `version` governs all team CAS writes.
6. **Allow one agent to belong to multiple co-worker teams.** Rejected because
   intake and default autonomy for that agent's bindings would have no single
   governing team. Enforcing at most one team per agent keeps resolution
   deterministic while supporting multiple co-workers per team.
