# 307. Co-worker teams and work types

Date: 2026-12-13

Status: Accepted

**Partially amended by [ADR 0312](0312-code-defined-signals-and-team-scoped-work-intents.md)** for Decision 2.1's fixed trigger matches and one-enabled-match constraints. Typed team intake rules replace those matches while the tracker-qualified one WorkItem per issue key remains in force.

**Partially amended by [ADR 0308](0308-admission-outcomes-are-visible-without-exposing-operator-details.md)** for decisions 1.4 and 2 where environment readiness follows policy. A measured environment failure is a visible hold; unreadable evidence is unknown.

**Partially amended by [ADR 0313](0313-console-actions-belong-to-the-selected-co-worker.md)** for decision 6.1. Team setup, Co-workers and Autonomy are separate destinations, and a co-worker's details may edit, deploy, roll back and delete it.

**Amends [ADR 0299](0299-factory-autonomy-governs-work-item-decisions.md)** in
Decision clauses 1 (factory default and workflow overrides), 2 (configured
signal admission), and 3 (always-allow policy updates), so that a co-worker
team and its work types are the sole authority for factory autonomy policy,
admission, publication scope verification, and always-allow updates. All other
clauses of ADR 0299 and the addressing amendment in
[ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md) remain unchanged.

Accepted on 2026-12-13 with explicit maintainer approval from Brian for release
v0.18.2 under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) as amended
by [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md),
tracked by [#6271](https://github.com/curie-eng/curie/issues/6271). The
realizing code path is:

1. Schema and models:
   `apps/api/alembic/versions/0213_coworker_teams_and_work_types.py`,
   `apps/api/alembic/versions/0214_validate_work_item_team_constraints.py`,
   `apps/api/src/curie_api/models.py`,
   `apps/api/src/curie_api/revision_kinds.json`, and schema-window
   compatibility metadata (`apps/api/src/curie_api/schema_compat.json`,
   `charts/curie/files/schema-compat.json`,
   `cli/src/application_schema_windows.json`,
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
   `apps/api/src/curie_api/schemas/workitems.py`, and
   `apps/api/src/curie_api/workitem_outcomes.py`.
4. Unified cutover, publication scope, binding creation, and intake:
   `apps/api/src/curie_api/factory_autonomy_store.py`,
   `apps/api/src/curie_api/routers/factory_autonomy.py`,
   `apps/api/src/curie_api/factory_decisions.py`,
   `apps/api/src/curie_api/factory_publication_scope.py`,
   `apps/api/src/curie_api/crud/channels.py`,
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

1. **Relationship to `curie.teams` and human owners.** `curie.teams` remains
   an independent IdP-group directory projection for principal membership and
   sync monitoring (ADR 0220). `curie.coworker_teams` holds no foreign key to
   `curie.teams` and does not alter directory sync or access control. Human
   owners of a `CoworkerTeam` are principals stored in
   `curie.coworker_team_owners` via tenant-scoped composite foreign keys to
   both `curie.coworker_teams` and `curie.principals`. Team ownership records
   operational responsibility only; it does not replace existing forge-binding
   or ADR 0220 / ADR 0299 execution and decision authority.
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
   unique `memory_scope_key` formatted as `team:<team_id>`. Release v0.18.2
   persists and exposes `memory_scope_key` on the team record and in Team setup
   while deferring runtime memory reuse (`MemoryRule.scope_kind` and sandbox
   `state` tokens) to a follow-up change. Team memory remains distinct from
   bundle-packaged agent instructions, per-work-item notes, and per-run traces.
5. **Versioning, slug bounds, and defaults.** `curie.coworker_teams` enforces
   slug format `^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$` (1 to 64 lowercase
   alphanumeric characters with internal hyphens only, no leading or trailing
   hyphen), `default_autonomy_level` (integer `0..4`, initial value `2` Guided,
   using the single canonical level set in `factory_autonomy_levels.py`),
   `default_question_policy` (text up to 1,000 chars), server-derived actor
   attribution (`updated_by_id`, `updated_by_login`, `updated_at`), pinned
   Phase 1 seed work-type pointers (`seeded_selected_work_type_id`,
   `seeded_ci_work_type_id`, nullable FKs to `coworker_work_types(id) ON DELETE SET NULL`),
   a rollout watermark (`legacy_policy_version`), and two monotonic integer
   counters (`>= 1`):
   1. `version`: bumped on every mutating write to the team, its owners,
      scopes, members, defaults, or work types; used as `expected_version` for
      all `/coworker-teams` compare-and-set writes.
   2. `policy_version`: bumped only when `default_autonomy_level`, a work
      type's `autonomy_override`, or a `ci_workflow` trigger changes; used by
      `FactoryWorkItemDecision.offered_policy_version`,
      `ExecutionRequest.publication_scope_verdict`, and
      `/agents/{agent_id}/factory-autonomy` so non-policy team edits never
      spuriously stale an outstanding autonomy decision or publication verdict.

### 2. Work types per team and reconciliation with factory autonomy

Each `CoworkerTeam` owns zero or more work types in `curie.coworker_work_types`,
keyed by unique `(team_id, slug)` (same slug format
`^[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?$`) and exposing unique
`(tenant_id, team_id, id)` and `(team_id, id)` targets for relational integrity.

1. **Work-type contract.** Every work type defines:
   1. `name` (1 to 120 chars) and `slug` (1 to 64 chars, no leading or trailing
      hyphen).
   2. `objective` (non-blank, up to 1,000 chars) and `acceptable_result`
      (non-blank, up to 1,000 chars). In v0.18.2, both fields are stored
      configuration metadata edited and displayed in Team setup; they are not
      injected into runner prompts or execution contracts yet.
   3. `triggers` in `curie.coworker_work_type_triggers`, linked by a single
      composite foreign key `(tenant_id, team_id, work_type_id) -> curie.coworker_work_types(tenant_id, team_id, id) ON DELETE CASCADE`.
      Triggers keep the four kinds `('label', 'ci_workflow', 'slack_kickoff', 'manual_api')`,
      matched by existing ingress semantics:
      1. `ci_workflow`: carries explicit non-null columns `repo_kind`,
         `repo_host`, `repo_project_id`, `repo_path` (display only), and
         `workflow_id` (positive integer). Requires a repository listed by a
         binding in the deployment's forges config, preserving ADR 0299's
         enrollment fence. Partial unique indexes enforce **at most one enabled
         `ci_workflow` trigger per work type** and **at most one enabled
         `ci_workflow` trigger per `(team_id, repo_kind, repo_host, repo_project_id, workflow_id)`**.
      2. `label`: matches the agent's existing factory trigger label on bound
         trackers (unfiltered; no user-configurable label filter patterns).
      3. `slack_kickoff`: matches Slack kickoff mentions (unfiltered).
      4. `manual_api`: matches direct `POST /work-items/admissions` calls
         (unfiltered).
      A partial unique index `UNIQUE (team_id, trigger_kind) WHERE trigger_kind IN ('label', 'slack_kickoff', 'manual_api') AND enabled`
      ensures deterministic single-work-type matching per unfiltered kind on a
      team without wildcard precedence. Attempting to enable a duplicate
      `ci_workflow` identity or duplicate unfiltered trigger kind on the same
      team returns `409 trigger_conflict`.
   4. `admission_mode` (`'allow'` or `'deny'`) and plain-language
      `admission_rule` text (non-blank, up to 1,000 chars). Admission is
      governed solely by `admission_mode` and effective autonomy; there are no
      extra structured constraint rules in v0.18.2.
   5. `autonomy_override` (`NULL` to inherit `coworker_teams.default_autonomy_level`,
      or an explicit level `0..4`). Effective autonomy is `autonomy_override`
      when non-null, otherwise `coworker_teams.default_autonomy_level`, with
      `source` recorded as `'override'` or `'default'`.
   6. `question_policy` (`NULL` to inherit `coworker_teams.default_question_policy`,
      or text up to 1,000 chars). In v0.18.2, per-team and per-work-type
      question policy is stored and shown in Team setup, while runtime
      execution enforces only the existing ADR 0299 / ADR 0304 addressing rules,
      existing answer surfaces (`github`, `slack`, `console`), always-blocking
      questions (no `blocking` toggle because it cannot vary), and
      `factory_autonomy_levels.ALWAYS_ASK`.
2. **Admission rule at autonomy Off.** When a work type's effective autonomy
   level is `0` (`Off`), or when `admission_mode` is `'deny'`, or when no
   enabled trigger matches the incoming signal, intake refuses admission. No
   `WorkItem` and no `ExecutionRequest` are created.
   1. On scheduled CI intake (`factory_scheduled_intake.py`), `Off`, `deny`,
      and unmatched triggers are checked before polling runs in `_observe_runs`
      AND again before tracker issue allocation in `_drive_items` (covering
      both fresh items and resumed items after restart or deferral), as well as
      inside `workitem_dispatch._admit_new`.
   2. If a scheduled item is refused while `issue_number IS NULL` (including
      after an in-flight or ambiguous tracker `POST`), `_drive_items` settles
      it with `_end(run, item.id, reason)` (`policy_off` or
      `admission_denied`), which promotes any in-flight `issue_post_started_at`
      to `issue_post_ambiguous_at`, closes any open marker issue already
      created on the tracker, records `terminal_reason` and `settled_at`, and
      keeps the row in the 24-hour duplicate sweep (`_sweep_ended`) so late
      issues are closed too. If an issue was already linked before refusal at
      `_admit_work_item`, it settles with `_end_with_comment` and closes the
      unstarted tracking issue without creating a `WorkItem`.
3. **Single governing policy with no permanent dual code path.** Co-worker
   teams and their work types replace `curie.factory_autonomy_policies` and
   `curie.factory_autonomy_workflows` as the single runtime authority for
   autonomy, admission, decisions, and publication scope. No runtime read or
   write path consults the legacy tables once cut over.
   1. **Default team provisioning (`ensure_default_team_in`).** One shared
      transactional helper creates an agent's default `CoworkerTeam` and both
      seeded work types (`selected-issue` with enabled `label`, `slack_kickoff`,
      and `manual_api` triggers inheriting team default `Guided`, and
      `scheduled-ci-repair` inheriting team default with no `ci_workflow`
      trigger yet) using `ON CONFLICT DO NOTHING` on
      `coworker_team_members.agent_id`. It runs in three places: when an agent
      gains a `github`, `jira`, or `gitlab` binding (`crud/channels.py`),
      lazily on first new-item admission inside `workitem_dispatch._admit_new`,
      and on a legacy first write in `factory_autonomy_store.py`. An agent
      bound after the upgrade therefore admits at `Guided` just as today.
   2. **Enforcement point in dispatch.** New work-item admission runs
      `ensure_default_team_in` (when the agent has no team) and
      `resolve_admission_in` inside `workitem_dispatch._admit_new`, after the
      `request_id` replay check and only when no `WorkItem` exists yet for the
      tracker issue. Replays (existing `request_id`), revisions
      (`admit_revision` across review feedback, Slack steering, tracker
      mentions, and base reconciliation), and readmits (`readmit` on an
      existing `WorkItem`) never re-evaluate new-item admission rules and never
      mutate the item's recorded team, work type, source, or intake autonomy.
   3. **Legacy `/agents/{agent_id}/factory-autonomy` projection.**
      `factory_autonomy_store.py` delegates directly to `coworker_team_store.py`.
      An agent with no team yet reads the initial default (`Guided`) at
      `version = 0` with `workflows = ()`; its first write (`PUT .../default`
      at `expected_version = 0` or `POST .../workflows`) calls
      `ensure_default_team_in` atomically (returning `PolicyConflict` if a
      concurrent first write won the `ON CONFLICT DO NOTHING` race). An agent
      with a team projects `version = team.policy_version`,
      `default = team.default_autonomy_level`, and `workflows[]` from all
      enabled `ci_workflow` triggers on that team. Writes bump both
      `policy_version` and `version`. `POST .../workflows` preserves
      `409 pilot_workflow_already_enrolled` if a different `ci_workflow`
      trigger is already enabled on the team, whereas `/coworker-teams` allows
      multiple workflows (one per work type). Because each work type holds at
      most one enabled `ci_workflow` trigger, `PUT .../workflow` maps 1-to-1 to
      that work type's `autonomy_override` (returning `404 workflow_not_enrolled`
      when no matching enabled trigger exists).
   4. **Decisions and repository-scoped `"always"` authority.**
      `factory_decisions.py` resolves the governing work type from
      `work_item.work_type_id` when present (for both `'admitted'` and
      `'derived_backfill'` items) and falls back for a pre-cutover scheduled
      item whose `work_type_id` is still null to matching the decision's
      `(repo_kind, repo_host, repo_project_id, workflow_id)` against the
      agent's team's enabled `ci_workflow` triggers. An `"always"` answer may
      only raise autonomy within the answering person's repository authority:
      when the governing work type has only its single `ci_workflow` trigger,
      it governs only `item.repository` and `"always"` is offered under the
      existing `decision_authority` check; when the work type also carries any
      other enabled trigger (`label`, `slack_kickoff`, or `manual_api`) and the
      team's assigned agents or scopes span any repository other than
      `item.repository`, decisions offer `"once"` only (`offered_always = false`)
      and refuse `"always"` with `choice_not_offered`. An accepted `"always"`
      compares `team.policy_version` against `offered_policy_version` and
      updates `coworker_work_types.autonomy_override` atomically under the team
      row lock, bumping both `policy_version` and `version`.
   5. **Publication scope verification.** `factory_publication_scope.py`
      (`record_scope_verdict` producer and `require_scope_verdict` verifier,
      covering both normal and recovered publication) resolves autonomy and
      `policy_version` from the work item's `work_type_id` (with the same
      pre-cutover workflow-trigger fallback when null) and locks
      `coworker_teams` `FOR SHARE` to verify `coworker_teams.policy_version`
      matches `verdict["policy_version"]`, invalidating stale verdicts after
      any team policy change.
   6. **Historical `origin_workflow_id` and shared level definitions.**
      `workitem_outcomes._views` preserves historical `origin_workflow_id`
      directly from `FactoryScheduledItem` independently of whether a
      `ci_workflow` trigger is currently enabled. `factory_autonomy_levels.py`
      remains the single copy of level names, descriptions, and `ALWAYS_ASK`.
   7. **Legacy table retention.** `curie.factory_autonomy_policies` and
      `curie.factory_autonomy_workflows` stay untouched in schema `0213`/`0214`
      only so migrations stay expand-only; a later contract migration drops
      them.

### 3. Work-item linkage, provenance, and tenant visibility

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
      while allowing legacy null-tenant rows to backfill.
   2. Composite foreign key
      `(team_id, work_type_id) -> curie.coworker_work_types(team_id, id) ON DELETE RESTRICT`,
      guaranteeing a work item's work type always belongs to its own team.
   3. Check constraint
      `((work_type_id IS NULL AND work_type_source IS NULL) OR (work_type_id IS NOT NULL AND work_type_source IS NOT NULL AND team_id IS NOT NULL))`.
   4. Concurrent index `ix_work_items_team_work_type (team_id, work_type_id)`.
3. Existing `WorkItemOutcomeOut` fields (`origin`, `origin_workflow_id`,
   `tracker` linking to the source tracker record, `repository`, `state`,
   `actionable_cause`, `decision`, `waiting_on_people`, and execution history)
   remain intact. `WorkItemOutcomeOut` adds `team_id`, `work_type` (`id`,
   `slug`, `name`, `source`), and `autonomy_level_at_intake`.
4. **Tenant visibility on `GET /work-items` (list and detail).** The
   prerequisite tenant-scoping fix for `GET /work-items` (list and detail)
   lands before implementation packages; the new `team_id`, `work_type`, and
   `autonomy_level_at_intake` fields inherit that tenant scoping (including
   null-tenant legacy rows governed by their owning `Agent.tenant_id`), so a
   principal console session never sees another tenant's team or work-type
   metadata.
5. `team_id`, `work_type_id`, `work_type_source`, and
   `autonomy_level_at_intake` are written on insert only (in
   `workitems/lifecycle.py:create_or_get_work_item`) and are immutable once
   stamped; changing team policy never rewrites historical records.
   `ON DELETE RESTRICT` prevents deleting a team or work type referenced by
   historical items; operators disable unused work types via
   `autonomy_override = 0` or `admission_mode = 'deny'`.

### 4. Migrations `0213`/`0214`, one-shot Phase 1 and rollout handoff, and Phase 2 backfill

1. **Two expand-only migrations (`0213` and `0214`), zero scan under `ACCESS EXCLUSIVE`.**
   Because `apps/api/alembic/env.py` configures `transaction_per_migration=True`,
   running `VALIDATE CONSTRAINT` or `CREATE INDEX` in the same revision as
   `ALTER TABLE curie.work_items ADD COLUMN` would hold the `ADD COLUMN`
   `ACCESS EXCLUSIVE` lock across a full table scan. The schema change
   therefore splits across two expand-only revisions (prerequisite: PR #6259's
   `0212_channel_turn_records.py`):
   1. **Revision `0213_coworker_teams_and_work_types.py`** (`down_revision = "0212"`,
      `"expand"`, transactional): creates `coworker_teams`,
      `coworker_team_owners`, `coworker_team_members`, `coworker_team_scopes`,
      `coworker_work_types`, `coworker_work_type_triggers`, and
      `coworker_team_backfill_state` (`id smallint PRIMARY KEY CHECK (id = 1)`,
      `phase1_completed_at`, `legacy_reconciled_at`), and adds the four
      nullable columns plus `NOT VALID` check constraints and foreign keys on
      `curie.work_items` (metadata-only, milliseconds). Downgrade refuses if
      any new table holds a row or any `work_items` row has non-null team or
      work-type columns.
   2. **Revision `0214_validate_work_item_team_constraints.py`** (`down_revision = "0213"`,
      `"expand"`, non-transactional via `op.get_context().autocommit_block()`):
      runs `ALTER TABLE curie.work_items VALIDATE CONSTRAINT ...` (taking only
      `SHARE UPDATE EXCLUSIVE`) for each `NOT VALID` constraint from `0213`,
      then runs `CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_work_items_team_work_type ON curie.work_items (team_id, work_type_id)`.
      Downgrade runs `DROP INDEX CONCURRENTLY IF EXISTS`.
2. **Why bulk `work_items` backfill does not run in migrations.** Every Alembic
   migration runs under a 15-second `lock_timeout` inside one transaction.
   Updating every row of `curie.work_items` there risks lock timeouts,
   upgrade-hook failures, and WAL spikes on large installations.
3. **One-shot Phase 1 (runs exactly once) and rollout handoff.**
   1. After `alembic upgrade head` applies `0213`/`0214`,
      `curie_api.schema_compat upgrade` (executed by
      `charts/curie/templates/schema-migrate.yaml` at Helm hook weight `-5`)
      calls `coworker_backfill.backfill_agents_phase1()` in its own post-DDL
      transaction. It checks `coworker_team_backfill_state.phase1_completed_at`:
      if already set, it returns immediately as a no-op so it never runs twice
      and never re-creates a team for an agent an operator later removed.
   2. Phase 1 selects every agent not yet in `coworker_team_members` that holds
      an `agent_channels` row with `kind IN ('github', 'jira', 'gitlab')`, is
      referenced by any `curie.work_items` row, or has a
      `curie.factory_autonomy_policies` row (leaving chat-only agents
      untouched). For each agent, it creates the default `CoworkerTeam`, seeds
      `coworker_team_scopes`, copies `default_autonomy_level`, carries
      `policy_version = max(1, legacy.version)` and records
      `legacy_policy_version = legacy.version` (or `0` when no legacy row
      existed) so pre-upgrade offers and publication verdicts stay stale,
      creates both seeded work types (`selected-issue` and
      `scheduled-ci-repair`, attaching any enrolled `factory_autonomy_workflows`
      row with its override), pins `seeded_selected_work_type_id` and
      `seeded_ci_work_type_id` on the team, and stamps `phase1_completed_at`.
   3. **One-shot post-rollout legacy-write reconciliation.** While old pods
      drain during a rolling deployment after Phase 1, an old pod could still
      commit a legacy write advancing `factory_autonomy_policies.version` above
      `coworker_teams.legacy_policy_version`. Once the rollout finishes (no old
      pods remain), the first `curie <local|cluster> coworker-teams backfill`
      call (guarded once by `coworker_team_backfill_state.legacy_reconciled_at IS NULL`)
      re-copies any legacy row whose `version > team.legacy_policy_version`
      when no new-pod policy write occurred (`team.policy_version == team.legacy_policy_version`),
      or bumps `team.policy_version = max(team.policy_version, legacy.version) + 1`
      keeping the new-pod write when both wrote, then stamps
      `legacy_reconciled_at = now()` so legacy tables are never read again.
4. **One-shot Phase 2 (`work_items` backfill, tenant-scoped and guaranteed to terminate).**
   Runs via `curie <local|cluster> coworker-teams backfill` looping
   `POST /coworker-teams/backfill` (default `batch_size = 500`, `1..2000`)
   until `remaining == 0`.
   1. **Tenant scoping.** Platform-key and non-principal console calls process
      all tenants. A principal console session scopes every query, update, and
      count strictly to `Agent.tenant_id == principal_tenant_id` (including
      null-tenant legacy rows belonging to that tenant's agents).
   2. **Trigger provenance derivation.** For each eligible row, Phase 2 maps:
      1. Linked from `curie.factory_scheduled_items` ->
         `team.seeded_ci_work_type_id`, `work_type_source = 'derived_backfill'`.
      2. Else `work_items.trigger_label IS NOT NULL` ->
         `team.seeded_selected_work_type_id`, `work_type_source = 'derived_backfill'`.
      3. Else linked from `curie.factory_slack_threads` with
         `origin = 'kickoff'` -> `team.seeded_selected_work_type_id`,
         `work_type_source = 'derived_backfill'`.
      4. Else (unknown trigger origin) -> `team_id = team.id` only, with
         `work_type_id = NULL` and `work_type_source = NULL`.
      All backfilled rows leave `autonomy_level_at_intake = NULL`.
   3. **Eligibility and completion predicate.** A row is eligible (and counted
      in `remaining`) if and only if its agent currently has a
      `coworker_team_members` row pointing to `team` AND either
      `work_items.team_id IS NULL` OR (`work_items.work_type_id IS NULL` AND
      the row has one of the three known triggers above AND the team's
      corresponding pinned `seeded_ci_work_type_id` /
      `seeded_selected_work_type_id` is `NOT NULL`). Rows whose agent has no
      team are reported in `skipped_no_team`, and rows whose target pinned work
      type was deleted are reported in `skipped_deleted_work_type` (after
      stamping `team_id` if null); neither is counted in `remaining`, so every
      batch strictly decreases `remaining` and the CLI loop always terminates.

### 5. API surface, authorization, and concurrency

1. **Routes.** `/coworker-teams` provides `GET` (list, optional `agent_id`
   filter; unknown or cross-tenant `agent_id` returns `404`), `POST` (create),
   `GET /{team_id}`, `PATCH /{team_id}`, `DELETE /{team_id}`,
   `POST /{team_id}/work-types`, `PUT /{team_id}/work-types/{work_type_id}`,
   `DELETE /{team_id}/work-types/{work_type_id}`, and `POST /backfill`.
   `GET /work-items` adds no new query filters.
2. **Authorization.** Every `/coworker-teams` route uses
   `require_administrator` (platform key or live console session; scoped
   credentials are rejected), matching `/agents/{agent_id}/factory-autonomy`.
   Principal console sessions see and modify only teams in their own tenant;
   another tenant's team returns `404 coworker_team_not_found`. Actor
   attribution comes solely from the credential. Console writes rely on
   `ExpectedPrincipalMiddleware` for `X-Curie-Expected-Principal` enforcement.
   Every response sets `Cache-Control: no-store`.
3. **Compare-and-set, CAS exceptions, and global lock order.**
   1. Every mutating write against an existing team (`PATCH /{team_id}`,
      `DELETE /{team_id}`, and work-type `POST`/`PUT`/`DELETE`) requires
      `expected_version`. A stale version writes nothing and returns
      `409 team_version_conflict` carrying `current_version` and the current
      `CoworkerTeamOut` readback taken under the lock. An equal-value write at
      the matching version writes nothing and leaves `version` and
      `policy_version` unchanged. The two intentional CAS exceptions are
      `POST /coworker-teams` (creates a new team at `version = 1`) and
      `POST /coworker-teams/backfill` (idempotent one-shot administrative batch
      operation).
   2. One global lock order governs every path touching agents, bindings, work
      items, decisions, publication scope, and teams:
      `1. agents` (`FOR UPDATE` in `delete_agent`; `FOR KEY SHARE` in team
      member edits, `factory_scheduled_intake._admit_work_item` before locking
      bindings, decision application, publication scope, and `_admit_new`,
      sorted by `agent_id` when locking multiple agents)
      `-> 2. factory_scheduled_items (FOR UPDATE) -> agent_channels (FOR KEY SHARE) -> binding pair lock`
      `-> 3. work_items (FOR UPDATE, sorted by id)`
      `-> 4. execution_requests / factory_work_item_decisions (FOR UPDATE)`
      `-> 5. coworker_teams` (`FOR UPDATE` on team/policy mutations and delete
      checks; `FOR SHARE` on new-item admission and publication scope
      verification).
   3. Holding `agents FOR KEY SHARE` before binding locks prevents deadlocks
      between `factory_scheduled_intake._admit_work_item` and `delete_agent`.
      Holding `coworker_teams FOR SHARE` through `WorkItem` insert prevents
      stale intake stamps and check-then-delete races with `DELETE`.

### 6. Console surfaces

1. **Team setup.** Placed under top-level navigation item `team` ("Team setup")
   alongside `work` ("Work"), leaving the existing Coworker page and its lanes
   board untouched. Team setup renders the real `CoworkerTeam` entity across
   three sections: Scope (human owner principals, repositories, trackers,
   connections, and read-only `memory_scope_key`), Work setup (team default
   autonomy dial and question-policy guidance, plus work types with objective,
   acceptable result, triggers with at most one CI workflow per work type,
   admission mode and rule text, autonomy override showing that `Off` stops
   admission, and question-policy guidance), and Co-workers (assigned agents
   with read-only bundle and deployment-managed sandbox inspection). All writes
   send `expected_version` and show the 409 conflict banner with refreshed
   state.
2. **Work view.** Cards and work detail display the item's `work_type` (noting
   derived backfill provenance when present), `autonomy_level_at_intake`, and
   source `tracker.url`. The breakdown groups typed items by work type. The
   fallback breakdown by trigger and by status is rendered only for items
   without a work type (`work_type == null`) and is hidden when all items carry
   a type.

## Consequences

1. Curie gains a domain-neutral operational container for co-workers and a
   first-class work-type catalog with explicit admission and autonomy rules.
2. Admission, decisions, and publication scope verification run through one
   store, one resolver, and one global lock order across all intake surfaces,
   console views, and CLI verbs.
3. Migrations `0213` and `0214` avoid table scans and index builds under
   `ACCESS EXCLUSIVE`, Phase 1 runs once automatically before new pods roll,
   one-shot post-rollout reconciliation preserves any N-1 legacy policy write,
   and Phase 2 backfills historical `work_items` in resumable tenant-scoped
   batches that are guaranteed to terminate.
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
   deferred to a follow-up change.
5. **Custom question-policy addressing or surface restrictions, structured
   admission constraints, user-configurable non-CI trigger filters, and feeding
   `objective`/`acceptable_result` into runner prompts**, deferred past v0.18.2.
6. **Editing deployment-managed sandbox configuration or agent models** from
   Team setup, and **dropping `factory_autonomy_policies` /
   `factory_autonomy_workflows`** (deferred to a future contract migration).

## Alternatives considered

1. **Extend `curie.teams` and `/teams` with operational scope and work types,
   or link `coworker_teams` to `curie.teams` via foreign key.** Rejected
   because `curie.teams` is an IdP-group directory projection governed by
   ADR 0220 sync epochs and platform-key-only routes; keeping human owners as
   principals in `coworker_team_owners` avoids coupling operational teams to IdP
   group lifecycle.
2. **Keep `factory_autonomy_policies` and `factory_autonomy_workflows` active
   alongside a separate team work-type policy engine.** Rejected because two
   policy stores create split-brain precedence, conflicting versions, and a
   permanent dual code path. Migrating in Phase 1, reconciling once after
   rollout, and delegating legacy routes keeps one runtime authority.
3. **Run `VALIDATE CONSTRAINT`, `CREATE INDEX`, or `work_items` backfill inside
   migration `0213`.** Rejected because `env.py` runs each revision in one
   transaction (`transaction_per_migration=True`) under a 15-second
   `lock_timeout`, so table scans or index builds would hold `ACCESS EXCLUSIVE`
   from `ADD COLUMN` and risk upgrade-hook timeouts on large tables.
4. **Allow multiple `ci_workflow` triggers on one work type or custom wildcard
   filters on `label` / `slack_kickoff`.** Rejected for v0.18.2 because one
   `ci_workflow` per work type preserves 1-to-1 legacy workflow override
   semantics and eliminates shared-workflow conflicts and wildcard ambiguity.
5. **Require per-repository forge API fan-out on `"always"` decisions for
   multi-repository work types.** Rejected in favor of offering `"once"` only
   when a work type can span repositories outside `item.repository`, keeping
   decision resolution fast and strictly within the person's verified
   repository authority.
6. **Infer historical work types dynamically at read time instead of storing
   `work_type_source`.** Rejected because later trigger or policy changes would
   retroactively alter historical items and hide whether a type was genuinely
   admitted or derived from legacy trigger data.
7. **Allow one agent to belong to multiple co-worker teams.** Rejected because
   intake and default autonomy for that agent's bindings would have no single
   governing team.
