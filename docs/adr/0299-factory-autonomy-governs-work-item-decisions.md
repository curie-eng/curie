# 299. Factory autonomy governs work-item decisions

Date: 2026-12-03

Status: Accepted

**Amended by [ADR-0304](0304-a-factory-ask-is-addressed-to-a-person.md)** in
Decision clause 3, for addressing a work-item decision.

**Amended by [ADR-0307](0307-coworker-teams-and-work-types.md)** in
Decision clauses 1, 2, and 3, so co-worker teams and work types are the sole
authority for autonomy policy, admission, publication scope verification, and
always-allow updates.

The maintainer explicitly approved this decision as written on 2026-12-03 and
authorized publishing it as Accepted before any implementation, under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) as amended
by [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md).
This ADR is published ahead of implementation, which follows in later pull
requests tracked by [#6065](https://github.com/curie-eng/curie/issues/6065).

Builds on [ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md),
which has connectors verify the caller and the human decision, and on
[ADR 0291](0291-a-public-slack-thread-for-each-factory-run.md), which gives
each factory run a public Slack thread.

## Context

The existing factory takes in selected work, can ask questions on a ticket,
and watches CI after publication. A recurring external check needs its own
trusted source of work. A person should be able to set which engineering
decisions a factory may make and answer an outstanding question on an
existing connected surface.

## Decision

1. The factory has one effective default for engineering decisions. An
   explicit workflow override takes precedence for that workflow. Curie UI owns
   the settings view. A work item records the effective version and source.
   Approved repository memory informs work and confers no authority.
2. A configured signal from a bound repository may admit work without a human
   label. Admission retains the source identity and rejects duplicate work.
   Scope is evaluated when the required change is understood and checked
   against the actual patch before publication. Unknown scope or a decision
   above the effective level produces an answerable work-item decision.
3. GitHub, a mapped Slack thread and the console each act on the same
   decision. Surface adapters verify identity and apply the existing
   repository binding's current factory permission. Show the pending decision
   without assigning or mentioning a person. The first eligible response
   resolves it. Allow once applies to this repair. Always allow updates the
   workflow to the displayed level and resolves this repair. Persist the actor,
   scope and outcome and respect each audience's existing visibility rules.
4. Engineering autonomy decisions preserve existing tool approval routes,
   protected paths, branch protections, publication restrictions and normal PR
   review. An existing mandatory platform approval still uses its own
   authority. Validation against the trusted base applies before normal and
   recovered publication.

## Consequences

This adds a work-item admission source, a versioned setting, and a resumable
business decision.

The first realization uses factory repository polling and CI intake, the
work-item question lifecycle, the worker's publication validator, existing
Slack and tracker identity adapters, and the wired work-item console. The
dedicated pilot configuration ships known Curie boundaries. This ADR records
the authorization and admission contract; the workflow rules and future
rollout live in the bundle and operator documentation.

## Alternatives considered

1. A console-only approval flow. Rejected: it forces an engineer away from the
   issue or Slack thread.
2. A learned-rule implementation. Rejected: it would turn repository guidance
   into permission.
3. An agent-only instruction. Rejected: it could misclassify a shared
   interface.

Reusing the public run thread, the tracker question model and the trusted
publication checks keeps each of those concerns in its existing component.
