# 312. Code-defined signals feed team intake rules

Date: 2026-12-22

Status: Accepted

Accepted at the repository owner's direction after review of
[#6404](https://github.com/curie-eng/curie/pull/6404). The review approved the
Draft subject to four resolutions. This revision narrows the first delivery to
the existing WorkItem identity.

**Partially amends [ADR 0307](0307-coworker-teams-and-work-types.md)**:
Decision 2.1's fixed trigger match model and one-enabled-match constraints give way to typed team intake rules
over code-defined signals. Its team, work-type objective, autonomy, policy,
ownership, memory scope, and historical snapshot decisions remain in force.
This decision does not amend the one WorkItem per tracker issue identity of
[ADR 0162](0162-work-items-own-durable-execution-identity.md),
[ADR 0197](0197-the-factory-reaches-code-hosts-and-trackers-through-two-ports.md),
or [ADR 0161](0161-signed-github-issue-events-admit-one-work-item.md).

Tracked by [#6334](https://github.com/curie-eng/curie/issues/6334), with
catalog normalization in [#6380](https://github.com/curie-eng/curie/issues/6380)
and persisted intake rules and the first console cut in
[#6381](https://github.com/curie-eng/curie/issues/6381). Multiple WorkItems for
one tracker issue require a separate ADR and are tracked in
[#6407](https://github.com/curie-eng/curie/issues/6407).

## Context

ADR 0307 gave each co-worker team work types and four fixed trigger kinds:
`label`, `ci_workflow`, `slack_kickoff`, and `manual_api`. The fixed matches do
not let an administrator combine a pickup signal with an existing issue label,
inspect fields emitted by a source system, or route different work types to
different co-workers.

The WorkItem key is the tracker-qualified issue identity from ADR 0197. That
key permits one durable WorkItem for an issue. Changing it also changes label
state, hold comments, answers, decisions, scheduled items, cancellation, and
publication lineage. Signal normalization and configurable routing do not
require that migration, so they can ship first under the existing key.

The console needs a catalog of implemented signals, their fields, and their
source systems. A team needs rules that turn an eligible signal into a work
type and co-worker route. Connection setup remains a separate lifecycle; a
resource in team scope does not prove an external app is installed or healthy.

## Decision

### 1. Signals are platform-defined observations

Platform code owns source-system support, signal families, versioned signal
definitions, field schemas, and each provider's detection or normalization
implementation. The read-only catalog reports implemented provider and signal
pairs and explains emitted JSON fields. Administrators configure neither
arbitrary signal names nor signal-detection code in Team setup. A signal
depends on one source-system connection; its implementation does not correlate
events from different systems.

A normalized occurrence has stable source-system and connection identity,
resource and subject identity, signal definition and schema version, occurrence
identity, logical-work key, state, and evidence. A repeated delivery of one
source event does not create another occurrence. The signal definition states
how its logical-work key survives redelivery and when an observation is new
work. Normalization does not change WorkItem identity in this delivery.

### 2. Teams select work with typed intake rules

An enabled rule belongs to one co-worker team. It refers to an implemented
signal, an eligible configured connection and resource, typed conditions over
the signal's published fields, a team work type, and a co-worker assigned to
that team. Conditions support conjunction, including a pickup condition AND
an existing classification label such as `bug`. The match description is
derived from stored fields. Unknown fields or operators, unsupported provider
and signal pairs, and resources outside team scope are rejected on write.

The work type defines the objective and acceptable result; the signal records
the observed condition. Matching alone does not grant admission. Effective
team and work-type autonomy and admission policy still apply. A disabled rule,
no match, `Off`, or `deny` creates no work. Environment-readiness holds and
unknown outcomes under [ADR 0308](0308-admission-outcomes-are-visible-without-exposing-operator-details.md)
remain downstream of a policy-allowed candidate.

Tracker label selection and scheduled GitHub CI normalize first under #6380.
The first console cut under #6381 shows those paths, editable intake rules,
and accurate current or proposed support. GitLab and Jira tracker adapters
and the Linear adapter already on `next` are distinct from new normalized
signal support; the catalog must not advertise a proposed detector as
implemented. Slack kickoff and Manual API remain visible with their current
behavior. Direct mentions remain implicit communication with a co-worker,
not administrator-authored autonomous intake rules. The team default autonomy
remains Guided (2), and Scope retains its read-only `memory_scope_key`.

### 3. Admission retains the issue-wide WorkItem key

Several teams may have an eligible connection to the same tracker or
repository, and each may evaluate the same occurrence. Scope is not an
exclusive claim. In this delivery, the existing tracker-qualified issue key
still permits only one WorkItem for that issue. Repeat delivery or equivalent
rules for an already admitted issue find that item; they do not mint a new one.

When eligible matches choose different work types or incompatible team or
co-worker routes for the same issue, intake records a conflict and asks a
person to resolve it. It does not choose by query order or silently start
parallel items. The visible conflict disposition identifies the competing
matches and how to correct labels or rules and resubmit the issue. No WorkItem
is created merely to carry that refusal. Preview reports the same conflict
without admitting work. Existing single-item retry, cancellation, questions,
status, and publication semantics remain in force.

A later decision may permit distinct team-owned tasks on one issue. It must
amend ADR 0197 and the label routing of
[ADR 0215](0215-each-tracker-surface-starts-factory-work-under-its-own-trigger-label.md),
and specify unnamespaced `curie-factory:*` state labels, ADR 0308 hold
comments, mentions and answers,
[ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md) decisions,
`FactoryScheduledItem`, cancellation, and publication lineage. Neither #6380
nor the first #6381 cut depends on that later migration.

### 4. Authority precedes matching and prevents loops

The source must authenticate and pass the provider binding and resource
allowlist of ADR 0197 before any team rule is evaluated. Team scope narrows
eligible resources; it cannot expand the connection's authority. Existing
tracker actor checks remain in force. For GitHub labels,
[ADR 0279](0279-a-person-acting-through-a-github-app-can-select-factory-work.md)
requires a permitted human actor, refuses Bot actors and the factory's own
App even when a person acts through it, and preserves refusal notice and
retry dispositions. Jira retains binding allowlist or group authority under
ADR 0197. A rule cannot override these checks.

There is no general automation-actor exception in the first cut. A future
Jira Automation signal, for example, may admit work without a human label
actor only after a separate, explicit source-identity and allowlist contract
is implemented and qualified. Until then it remains proposed in the catalog.

Curie-originated labels, comments, and provider updates are identified at the
source boundary and cannot qualify as fresh pickup events in another team.
The own-App and bot refusals of ADR 0279 apply regardless of which team would
receive the signal. Redelivery retains the source occurrence identity, so
another team's matching rule cannot turn Curie's status update into new work.
Provider normalization and rule evaluation must test this loop fence.

### 5. Migration preserves admitted work

#6380 introduces the catalog and normalized label and scheduled-CI signals
while preserving current authority, admission, refusal, cancellation, retry,
and WorkItem identity. #6381 persists typed rules, adds conjunction and
conflict reporting, and presents Signals and Work intake in the console on
that same identity. The migration preserves historical WorkItem IDs,
references, publication lineages, and replay behavior. Existing `label`,
`ci_workflow`, `slack_kickoff`, and `manual_api` routes retain their behavior
until an explicit replacement or compatibility path is verified. Schema
changes obey the rolling-upgrade compatibility window.

## Consequences

- A platform signal may be evaluated by more than one team, but only one
  WorkItem for a tracker issue can be admitted in this delivery.
- An issue with conflicting work-type or route matches needs a person to
  correct or choose the intake path before work starts.
- The catalog distinguishes an existing source adapter from a signal detector
  that has not been implemented or qualified.
- Source authentication, actor authority, tenant isolation, policy refusal,
  environment readiness, and publication authority remain separate gates.
- Multiple WorkItems per issue remain a separately reviewed architecture
  change, with no implicit schema or lifecycle migration in #6381.

## Alternatives considered

1. **Give one team exclusive ownership of a tracker or repository.** Rejected
   because scope can overlap without granting exclusive issue ownership. The
   current WorkItem key, not team ownership, limits concurrent issue work.
2. **Migrate to multiple WorkItems per issue with the first catalog and UI
   cut.** Rejected because issue-wide labels, comments, answers, decisions,
   scheduled items, and publication lineage need their own reviewed contract.
3. **Choose one of several matching work types by rule order.** Rejected
   because rule order is not an authority decision and could silently select
   the wrong objective. A conflict asks a person.
4. **Create a WorkItem for every rule match or redelivery.** Rejected because
   overlap and webhook retries would duplicate intended work.
5. **Let administrators write signal-detection code in Team setup.** Rejected
   for this cut because authentication, normalization, and field semantics
   need versioned provider code and testable contracts. Typed matching rules
   provide administrator control over admitted signals.

## Realizing work

#6334 records the contract. #6380 owns code-defined signals and normalization
of current paths. #6381 owns persisted intake rules, conjunction, conflict
preview and disposition, and the first unified Team setup UI while retaining
one WorkItem per tracker issue. #6330 separately owns provider installation
and connection configuration in the console. Multiple WorkItems for one issue
require a separate ADR under #6407 before that behavior ships.
