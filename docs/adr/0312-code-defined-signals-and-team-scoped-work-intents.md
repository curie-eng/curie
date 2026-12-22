# 312. Code-defined signals create team-scoped work intents

Date: 2026-12-22

Status: Draft

**Partially amends [ADR 0307](0307-coworker-teams-and-work-types.md)**:
Decision 2.1's fixed trigger match model and its one-enabled-match constraints
give way to team intake rules over code-defined signals; Consequence 5's
cross-team ownership prerequisite gives way to fan-out and work-intent
deduplication. The co-worker team, work-type objective, autonomy, policy,
ownership, and historical snapshot decisions remain in force.

**Partially amends [ADR 0162](0162-work-items-own-durable-execution-identity.md),
[ADR 0197](0197-the-factory-reaches-code-hosts-and-trackers-through-two-ports.md),
and [ADR 0161](0161-signed-github-issue-events-admit-one-work-item.md)** only
where they make the tracker issue the unique WorkItem key, derive one initial
request from that key, or address cancellation through one issue-wide
WorkItem. Their source authentication, immutable tracker identifiers, durable
execution lifecycle, and authority fences remain in force. The GitHub label
and mention path remains supported.

Tracked by [#6334](https://github.com/curie-eng/curie/issues/6334), with
catalog normalization in [#6380](https://github.com/curie-eng/curie/issues/6380)
and persisted intake rules and work-item migration in
[#6381](https://github.com/curie-eng/curie/issues/6381).

## Context

ADR 0307 gave each co-worker team work types and four fixed trigger kinds:
`label`, `ci_workflow`, `slack_kickoff`, and `manual_api`. Trigger uniqueness
within a team makes the current matching deterministic. It does not let an
administrator match documented fields from a tracker or code-host event and
route different kinds of work to different co-workers. It also leaves
overlapping tracker scopes pending an exclusive cross-team ownership rule.

The existing WorkItem unique key is the tracker-qualified issue identity from
ADR 0197. This couples three separate things: the source issue, the event
observed on it, and the work a co-worker undertakes. Two teams cannot perform
different tasks on the same issue under that key, even when their policies and
co-workers are independent. Conversely, a redelivered source event must not
silently create a second copy of the same task.

The console needs a catalog that explains which signals a source system can
emit and what fields each signal contains. A team then needs rules that match
those fields on a connected source and turn a match into a work type and a
co-worker route. Source-system connection setup is a separate lifecycle;
listing a source in team scope does not prove that an external app is installed
or healthy.

## Decision

### 1. Signals are platform-defined observations

Platform code owns source-system support, signal families, versioned signal
definitions, field schemas, and each provider's detection or normalization
implementation. The read-only catalog reports only implemented
provider/signal pairs and explains each emitted JSON field. Administrators
configure neither arbitrary signal names nor signal-detection code in Team
setup. A signal depends on one source-system connection; correlation across
different source systems does not occur inside the signal implementation.

Every normalized occurrence has a stable source-system and connection identity,
resource and subject identity, signal definition and schema version,
occurrence identity, logical-work key, state, and evidence. The provider
implementation establishes these fields after source authentication and
authority checks. An occurrence is recorded once independently of teams;
delivery to several teams does not mint several source occurrences. The
definition documents how its logical-work key survives duplicate delivery and
which new observation represents new work.

### 2. Teams select work with typed intake rules

An enabled intake rule belongs to one co-worker team. It refers to a supported
signal, an eligible configured connection and resource, a structured match over
fields in that signal's published schema, a team work type, and a co-worker
assigned to that team. The rule's match description is derived from its stored
fields. Unsupported provider/signal pairs, unknown fields or operators, and
resources outside the team's scope are rejected when the rule is written.

The work type defines the objective and acceptable result of the resulting
work. It remains distinct from the signal that observed a condition and from
the route to a co-worker. An enabled match is only a candidate: the effective
team and work-type autonomy and admission policy still govern whether it may
start. A disabled rule, no match, `Off`, or `deny` creates no work. The
environment-readiness hold and unknown outcomes of ADR 0308 remain downstream
of a policy-allowed candidate.

Tracker label selection and scheduled CI are normalized first under #6380.
Existing Slack kickoff and manual API admission retain their current behavior
during this migration; they are not falsely advertised as tracker or code-host
catalog signals. Direct mentions remain implicit communication with a
co-worker, rather than administrator-authored autonomous intake rules.

### 3. One occurrence may fan out to multiple teams and intents

More than one co-worker team may have an eligible connection to the same
tracker, repository, or issue. Each team independently evaluates its rules and
policy. A matching signal may create more than one WorkItem if those items
represent distinct intended work, whether in different teams or in one team.
For example, one issue observation can start a triage work type in one team
and a remediation work type in another. Neither team owns the issue
exclusively, and no issue-wide execution lock serializes those tasks.

WorkItem identity becomes a stable **work-intent key** within a tenant. It
includes the team, the work type or explicitly distinguished purpose, and the
signal's logical-work key. A tracker issue remains a source reference and
provenance field, not the unique WorkItem key. A source occurrence and every
team's match, refusal, conflict, or admission decision remain inspectable.

Repeat delivery or equivalent rules for the same work-intent key resolve to
the existing item. If equivalent matches disagree on the co-worker route or
other admission settings, intake reports a deterministic rule conflict rather
than choosing one by query order. Different work-intent keys may proceed
concurrently on the same issue. A team may explicitly distinguish purposes
within one work type when the same source condition calls for separate tasks;
an incidental rule ID or a changed rule version must not turn a replay into
new work.

### 4. Admission and lifecycle use the same work-intent boundary

Intake verifies source authority and normalizes the occurrence, finds eligible
team connections and resources, evaluates enabled rules, groups equivalent
matches by work intent, applies team/work-type policy, and atomically creates
or finds each permitted WorkItem before dispatch. Preview uses the same
matching, grouping, policy, and conflict rules as runtime. It may present a
sample outcome without admitting work.

The uniqueness and transaction fence for creation apply to each work-intent
key. An issue-level transaction lock may still coordinate a current-state
re-read with admission or source cancellation; it is not a claim that only one
team can own the issue and is not held through co-worker execution.

Retry, readmission, progress, status comments, cancellation, and publication
lineage address a specific WorkItem. A source event that invalidates selection
may affect all linked active items according to their own admission state;
cancelling one team's item does not cancel the others. Concurrent work against
the same issue or repository remains visible. Curie does not silently merge
competing edits or treat one team's publication as another team's outcome.

### 5. Migration keeps current admitted work stable

#6380 introduces the catalog and normalized label and scheduled-CI signals
without changing existing single-team admission, refusal, cancellation,
retry, or WorkItem identity. #6381 then replaces issue-global uniqueness and
single-item lookups with work-intent identity and team-scoped rule evaluation.
The migration preserves historical WorkItem IDs, references, publication
lineages, and effective single-team replay behavior. Existing `label`,
`ci_workflow`, `slack_kickoff`, and `manual_api` routes retain their behavior
until their explicit replacement or compatibility path is verified. Schema
changes obey the repository's rolling-upgrade compatibility window.

## Consequences

- Team scope and connection authority bound which occurrences a team may
  consider; a signal is not owned by a team. Overlapping source scopes are
  supported without an exclusive owner.
- The Work board can show distinct tasks that refer to the same tracker issue,
  each with its own work type, co-worker, policy snapshot, progress, and PR.
- Rule conflicts, duplicate deliveries, and source cancellation require
  explicit multi-item tests. Issue-wide lookups must no longer assume a single
  WorkItem after #6381.
- Existing source verification, tenant isolation, policy refusal, environment
  readiness, and publication authority remain separate gates. A catalog
  definition or team scope reference does not establish a live connection.
- This Draft records an intended architecture. Under ADR 0085, implementation
  of its changed invariants requires explicit maintainer acceptance.

## Alternatives considered

1. **Give one team exclusive ownership of a tracker or repository.** Rejected
   because teams can carry out different work on the same issue concurrently.
2. **Keep one WorkItem per issue and put every task into its requests.**
   Rejected because a request inherits one item's team, policy, cancellation,
   and publication lineage; distinct purposes need distinct durable lifecycles.
3. **Create a WorkItem for every matching rule or redelivery.** Rejected
   because harmless rule overlap or webhook retry would duplicate the same
   intended task.
4. **Let administrators write signal-detection code in Team setup.** Rejected
   for this cut because source authentication, normalization, and field
   semantics need versioned provider code and testable contracts. Typed
   matching rules supply the intended administrator control.
5. **Lock an issue for the lifetime of a run.** Rejected because it would
   prevent independent teams from making progress; short admission and
   cancellation transactions retain the consistency fence they need.

## Realizing work

The amendment and catalog normalization are tracked by #6334 and #6380.
#6381 owns the persisted rule model, work-item identity migration, fan-out,
preview, and unified Team setup UI. #6330 separately owns provider
installation and connection configuration in the console.
