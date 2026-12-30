# 313. Console actions belong to the selected co-worker

Date: 2026-12-22

Status: Accepted

**Partially amends [ADR 0307](0307-coworker-teams-and-work-types.md)** for
Decision clause 6.1 (Team setup). Clause 6.2 (Work view) and every other clause
of ADR 0307 remain unchanged.

Accepted on 2026-12-22 with explicit maintainer approval from Brian under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) as amended
by [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md).
The realizing code path merged in
[#6336](https://github.com/curie-eng/curie/pull/6336), tracked by
[#6327](https://github.com/curie-eng/curie/issues/6327):

1. `apps/ui/src/App.tsx` routes the sidebar destinations.
2. `apps/ui/src/views/wired/WiredTeamSetup.tsx` renders Team setup, Autonomy,
   and the Co-workers list.
3. `apps/ui/src/views/wired/CoWorkerDetails.tsx` renders one co-worker's
   details and actions.

## Context

ADR 0307 clause 6.1 placed Team setup beside the existing Coworker page and
left that page untouched. It gave Team setup three sections and limited its
Co-workers section to read-only bundle and sandbox inspection.

The console that followed is organized around the selected team. An operator who
finds a problem with a co-worker needs to act on that co-worker where they found
it, and a separate page for the same agents made it unclear which page to use.

## Decision

1. **The team is the organizing entity.** The sidebar leads with Overview, Work,
   Approvals, Autonomy, Co-workers, Team setup, Connections, Memory, and
   Settings, and a selector changes the active team. The former Coworker page has
   no sidebar entry. Its older views stay reachable from saved links.
2. **Team setup holds team configuration.** Its sections are Scope, Work types,
   Triggers, and Policies. Autonomy is its own destination over the same team
   record. Writes to the team keep the `expected_version` check and the 409
   conflict banner from ADR 0307.
3. **Co-workers is its own destination.** It lists the selected team's members
   and, separately, co-workers assigned to no team.
4. **Actions on an agent live on that co-worker.** Its details may offer skill
   editing, deployment, rollback, and deletion. The read-only limit in clause
   6.1 no longer applies to the bundle. Deployment-managed sandbox configuration
   stays read-only in the console.
5. **The API is the authority for every action.** The console calls the existing
   agent and deployment routes, which require an administrator and are scoped to
   the caller's tenant. The API refuses to delete an agent that has an active
   deployment. Deletion requires confirmation in the console, but the
   confirmation is not a safeguard the API relies on.

## Consequences

1. An operator can inspect and change a co-worker in one place.
2. The console can now make destructive changes from the co-worker view, so any
   new action there needs its check in the API before it appears in the console.
3. Agent actions do not use the team's `expected_version`, because they change
   the agent and not the team record.

## Alternatives considered

1. **Restore read-only inspection and the Coworker page.** This matches ADR 0307
   as written, but splits one co-worker's configuration and actions across two
   pages without adding protection, since the API already enforces access.
2. **Put agent actions in Team setup.** This mixes changes to one agent with
   configuration that applies to the whole team.
