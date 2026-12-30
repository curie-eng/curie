# 304. A factory ask is addressed to a person

Date: 2026-12-11

Status: Accepted

**Amends [ADR-0299](0299-factory-autonomy-governs-work-item-decisions.md)** by
replacing one sentence of Decision clause 3: "Show the pending decision without
assigning or mentioning a person." All other clauses remain unchanged.

The maintainer explicitly approved this decision as written on 2026-12-11 and
authorized publishing it as Accepted alongside its implementation, under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) as amended
by [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md).
The realizing code path is the factory's question round and decision delivery
in the API and the worker's Slack progress adapter.

## Context

A factory run asks a person in two ways: a question round on the ticket
([ADR 0286](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md))
and a work-item decision (ADR 0299). Both are posted without naming anyone. In
practice nobody is notified, and work waits for hours until someone happens to
look. The factory should reach the person most likely to answer, in the place
they already work, once.

## Decision

1. An ask, meaning an outstanding question round or a pending work-item
   decision, is addressed to at most one person. For work a
   person selected, that is the verified person who selected it. For work
   admitted from a configured signal, it is a code owner of the paths the
   ask concerns, taken from the repository's code owner file on the
   trusted base. When neither resolves to one person, the ask is posted
   unaddressed, as before.
2. The person is notified on the first surface that applies: a mention in the
   run's mapped Slack thread; otherwise a Slack direct message, when an active
   identity link maps that person to a Slack user in the connected workspace;
   otherwise a mention on the tracker issue. The ask is always also
   posted on the tracker issue, which stays the record.
3. A direct message carries the question and a link to where it is answered.
   Answers are still given on the tracker issue, in the mapped Slack thread or
   in the console.
4. Addressing confers no authority. Who may answer is unchanged: any eligible
   person may respond and the first eligible response resolves the ask.
   An addressed person without the factory permission is still notified, and
   their answer is refused as it is today.
5. An ask is addressed once. Addressed once means one notification on one
   chosen surface; a retry after an unconfirmed send may repeat that message,
   as in ADR 0291. Reminders and escalation are out of scope for this ADR.

## Consequences

Decision delivery gains a recipient resolver and a direct-message notification
path. A person may be mentioned by the factory on a surface where they did not
start the conversation. Code owner resolution reads the trusted base, so a
patch cannot redirect its own decision.

## Alternatives considered

1. Keep decisions unaddressed. Rejected: work waits unnoticed.
2. Notify the whole channel. Rejected: it interrupts everyone for one
   person's call.
3. Assign the issue to the person. Rejected: assignment changes ownership in
   the tracker, which is more than a notification.
4. Let a direct message carry the answer. Rejected for now: it needs its own
   reply mapping and stale-offer handling; a link is enough to start.
