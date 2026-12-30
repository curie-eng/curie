# 320. An unanswered factory ask can continue with the recommended choice

Date: 2026-12-29

Status: Draft

This Draft authorizes no implementation. It is the design [#6216](https://github.com/curie-eng/curie/issues/6216) asks for. It builds on [ADR 0299](0299-factory-autonomy-governs-work-item-decisions.md) and on the pending design in [ADR 0319](0319-a-factory-ask-carries-a-recommendation-and-takes-one-tap.md) (Draft, [#6215](https://github.com/curie-eng/curie/issues/6215)), which gives an ask a stored recommendation. ADR 0319 has to be accepted and built first.

If accepted, it would partly amend four records: ADR 0299 clause 3 (the first eligible response resolves an ask), [ADR 0286](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md) clauses 3, 5 and 9 (no timer, only people answer, and what an answer costs), [ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md) clauses 4 and 5 (the same rule about the first response, and one more message after the timeout), and [ADR 0307](0307-coworker-teams-and-work-types.md) clause 2.1.6 (questions always block).

## Context

Work that waits for an answer waits until a person comes, sometimes for hours. Often the factory already knows what it would do. An admin should be able to say: after a set time, continue with the recommendation, and tell us.

What exists in the code on `next` at 72207c2f4:

1. No ask has a deadline. A question round stores when its comment was posted on the ticket. A work-item decision doesn't.
2. Every answer to a work-item decision goes through one operation. It locks the rows in a fixed order and lets exactly one answer win.
3. A stored answer needs a code host account and one of three places: GitHub, Slack or the console. There is no way to record "nobody answered".
4. ADR 0307 made the co-worker team and its work types the only home of autonomy settings.

[ADR 0273](0273-approval-routes-own-expiry-and-reminders.md) also has deadlines, but for something else. It covers approvals of a tool call. When such an approval expires, the call does **not** happen. Here, when the time is up, the work **does** continue. An approval is a safety stop, so silence must mean no. The two share no setting, no record and no timer.

With the setting on, an ask gets one more line:

```text
Without an answer by 3:40 PM PT, the factory continues with the recommendation.
```

After that time, this message appears where the ask is:

```text
@sam No answer arrived within 60 minutes, so the factory continues with the recommendation: return the first result.
Please comment on the ticket or, once it is open, on the pull request to change this:
https://github.com/example/shop/issues/42
```

## Decision

1. **The setting is off by default.** A co-worker team can turn it on with a time in minutes, 30 at the least. A work type can have its own time or stay off. The setting is stored beside the autonomy policy in its own row with its own version, not in the columns that hold the level. "Factory-wide" in the ticket means the co-worker team here, because ADR 0307 leaves no setting above it.
2. **Only an ask with a stored recommendation can continue by itself.** `always allow` is never chosen automatically. Architectural and unknown scope always wait for a person. A question round continues only when every question in it has a recommendation. A question has no recorded scope today, so the run also has to name the kind of change the recommended choice leads to. If that is missing, unknown or architectural, the question waits. Tool approvals, protected paths, pull request review and merging stay exactly as they are. If the proposed level 5 ([#6422](https://github.com/curie-eng/curie/issues/6422)) is accepted, it decides before an ask exists; an ask that still appears follows this clause.
3. **The deadline is fixed when the ask is first delivered.** Delivered means the ticket accepted the comment, because every ask is posted there. The deadline and the version of the setting are stored on the ask. A later change of the time doesn't move it. Turning the setting off cancels all pending deadlines, and turning it on again doesn't bring them back. When the ask itself is refreshed, the new version gets its own deadline from its own delivery. An ask that was never delivered has no deadline.
4. **There is one winner.** The timer uses the same operation and the same row locks, in the same order, as a person's answer. Whichever commits first settles the ask, and the other changes nothing. A person who answers a work-item decision too late reads that it is already decided. Right before it continues, the timer checks again that the setting is on, the ask is still open and unchanged (including the ticket comment, by its digest), the ticket is still open, its work isn't cancelled, and a ticket that was started by a label still has it. It also looks on the ticket for a valid answer that hasn't been processed yet. If there is one, or if the ticket can't be read, the timer waits. A comment that can't be an answer doesn't stop it.
5. **The record says that nobody answered.** The actor is `automatic`, and the admin who turned the setting on is stored as the person who allowed it. So only a signed-in person can turn it on; the shared platform key can only turn it off. The timer gives nobody more rights: when the time is up, that admin must still be an admin and must still be allowed to answer this ask, by the same check as for a typed reply. If not, the ask waits for a person. Before the next attempt starts, the platform writes the automatic answer on the ticket, because the attempt reads its answer there. It also posts one message where the ask lives, addressed to the same person as the ask. The message says what was chosen and how to ask for a change; in a public thread, the words and links follow ADR 0319 clause 3. After a question round, a comment on the ticket asks for a change while the new attempt runs, and a pull request comment does so later. After a work-item decision, only a pull request comment does, so that message names only the pull request. Until a pull request exists, a person can cancel the work. All of these follow today's rules for comments, with their limits and mentions.

## Proposed refinements

These go beyond the ticket. The maintainer can take or leave each one.

1. **Only what is easy to undo.** The team's working rule since 2026-12-28 is that the factory decides by itself what is easy to undo and asks about the rest, because a person always merges the pull request. The timer would follow the same line: it applies only when the recommendation is easy to undo, meaning that reverting the pull request puts everything back. For a work-item decision, the platform decides this from the scope: a change inside one service is easy to undo, a shared contract isn't. For a question, the run has to mark the choice as easy to undo. Without that mark, the ask waits.
2. **The pull request says it first.** The platform puts this at the top of the pull request, from the stored record and not from the model's text:

   ```text
   Chosen without an answer: a repeated request returns the first result.
   Please comment on this pull request to change it. The question:
   https://github.com/example/shop/issues/42
   ```

3. **One automatic answer in a row.** After one automatic answer, the next ask on the same ticket waits for a person. ADR 0286 clause 9 lets an answer start a new attempt without using up a retry, because an answer is a person's decision. An automatic answer isn't, so it needs its own limit.

## Open choice: how long to wait

The ticket proposes 30 minutes as the minimum and the setting off by default. A later suggestion is about one hour. This Draft writes down the ticket's minimum in clause 1 and leaves the choice open:

1. Minimum 30 minutes, and the admin types a time.
2. Minimum 30 minutes, and the field starts at 60 when an admin turns the setting on.
3. Minimum 60 minutes.

## Consequences

Work no longer stands still overnight for a question with a clear recommendation. In return, a run can spend model budget on a choice that a person later changes. In an installation with personal plans, that budget is the ticket owner's.

With refinement 1, the timer has less to do for questions: a factory that follows the working rule rarely asks about things that are easy to undo. It mostly helps teams on a low autonomy level, where the level makes the factory ask about small changes too.

Turning the setting on is close to raising the autonomy level after a delay. The settings page has to say that in plain words.

## Alternatives considered

One or more for each clause, in the same order.

1. For clause 1:
   1. On by default. Rejected: silence would become consent for teams that never chose it.
   2. One setting for the whole installation. Rejected: ADR 0307 keeps these settings per team and work type, and a second place would compete with it.
   3. A new number in the autonomy level. Rejected: the level says what the factory may decide, the time says how long it waits for the rest.
2. For clause 2: continue with any ask, and let the run pick when there is no recommendation. Rejected: nobody would have seen the choice before it was made.
3. For clause 3:
   1. Start the time when the run asks. Rejected: if delivery is late, the person loses that time.
   2. Move pending deadlines when the setting changes. Rejected: the time shown in the message would then be wrong.
4. For clause 4:
   1. A separate timer that writes the answer itself. Rejected: two writers with different locks could both win.
   2. Refuse a late answer as "stale", the ticket's word. Changed: in the code, "stale" means that the offer changed and the person should answer again. "Already decided" is what happened. A comment on a question round while the new attempt runs isn't refused at all; the next attempt reads it, as ADR 0286 clause 7 says.
5. For clause 5:
   1. Record the admin as the person who answered. Rejected: the admin didn't see this ask, and the record would be false.
   2. Let any admin credential turn the setting on. Rejected: the shared platform key names no person who allowed it.
   3. Let the admin role alone be enough. Rejected: ADR 0299 ties an answer to the right to start work on that repository, and an admin of the team may not have it.
   4. Let a reply undo every automatic answer, as the ticket proposes. Changed: a settled work-item decision can't be reopened in the code, so a reply there would do nothing.
