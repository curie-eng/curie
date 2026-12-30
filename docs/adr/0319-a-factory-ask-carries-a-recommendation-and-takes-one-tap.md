# 319. A factory ask carries a recommendation and takes one tap

Date: 2026-12-29

Status: Draft

This Draft authorizes no implementation. It is the design [#6215](https://github.com/curie-eng/curie/issues/6215) asks for. It builds on [ADR 0299](0299-factory-autonomy-governs-work-item-decisions.md) (work-item decisions) and [ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md) (an ask is addressed to one person). An "ask" means the same two things as there: a question round on the ticket, or a pending work-item decision.

If accepted, it would partly amend three records: ADR 0299 clause 3 (how an answer is given), [ADR 0286](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md) clauses 2, 4 and 5 (questions can carry choices, the chosen number is stored, and a tap counts as an answer), and [ADR 0291](0291-a-public-slack-thread-for-each-factory-run.md) clause 2 (a public thread can show a question from a public ticket).

## Context

Today a person answers an ask by typing. A work-item decision needs an exact line such as `allow once D-1a2b3c4dv1 level 3`. A question round needs a comment on the ticket. Neither says what the factory would do itself.

What exists in the code on `next` at 72207c2f4:

1. A work-item decision stores what is offered, but no recommendation. It offers only `once` and, sometimes, `always`. There is no "no" choice.
2. A question round is free text without choices. The platform stores the comment's id and a digest, never the text.
3. Asks have no answer buttons in Slack. Tool approvals do: the button carries the approval's id, and the API decides whether that person may answer.
4. Who may answer is already one rule: a person who could start the ticket. In Slack and in the console, the person also needs exactly one linked GitHub account.
5. The console can already answer a work-item decision. It can't answer a question round.
6. The next attempt reads the answer to a question from the ticket, so an answer that isn't on the ticket doesn't reach it.

A person would see this in Slack:

```text
@sam A factory run is waiting for an answer: should a repeated request return the first result or an error?
Recommended: return the first result, because both existing callers retry.
Please choose below, or answer in a comment on the ticket:
https://github.com/example/shop/issues/42
[Return the first result (recommended)]  [Return an error]
```

## Decision

1. **An ask names a recommendation.** When the factory asks, it marks one offered choice as its recommendation, with a reason of one sentence. The recommendation is stored with the ask and comes first wherever the ask is shown. For a work-item decision, the platform marks `allow once` and writes the reason from the recorded scope. Unknown and architectural scope get no recommendation. For a question round, each question may carry two to four short choices with one marked. The platform stores the number of the marked choice; the words stay in the ticket comment. Before it shows those words elsewhere or records a tap, it compares the comment with the stored digest. If someone edited the comment, taps are refused and only a typed answer counts. A question without choices stays free text and has no recommendation.
2. **A recommendation is never a standing permission.** `always allow` can't be recommended. The platform refuses to store it.
3. **In Slack the choices are buttons.** A press counts for the Slack user who pressed and for the version of the ask on that message. The API runs the same identity and permission checks as for a typed reply. A press on an older version changes nothing and shows: "This question has changed. Please answer the newest message." One question gets one button per choice. A round with several questions gets one button, "Use all recommended answers", and only when every question has a recommendation. For a question round, the platform writes the answer and the person's name on the ticket before the next attempt starts. In a public thread, a question's words and buttons appear only when the ticket itself is verified as public. A public repository can have a private ticket, for example in Jira. The words are read back from the ticket when the message is sent, never kept in the outbox. Otherwise the message has no buttons and asks the person to answer on the ticket, because nobody should press a choice they can't read. A work-item decision has fixed wording, so its buttons can appear in every mapped thread.
4. **On GitHub each choice is a link to a console page.** The page needs a signed-in console session, shows the ask and the choice, and records the answer as that person after they confirm. Link and page carry the version of the ask, as a button does, so an old link is refused the same way. Opening the link changes nothing. A round with several questions gets one link to a page with all of them, and the person confirms all answers together. The typed reply keeps working. When the installation has no public console address, the comment has no links.
5. **"Stop asking about this" is today's `always allow`.** It appears under that plain label, only where `always allow` is offered today, and Slack asks for a confirmation. Its scope doesn't widen. Since [ADR 0307](0307-coworker-teams-and-work-types.md) it sets the level of the whole work type, so the message says so next to the button, for example: "This sets Scheduled CI repairs to Trusted."
6. **The typed reply stays valid on every surface** where it works today, with the same wording.

## Proposed refinements

These go beyond the ticket. The maintainer can take or leave each one.

1. **An answer in one place shows up in the others.** After an answer, every message of that ask loses its buttons and says what was chosen and where, for example: "Answered on GitHub: return the first result. The factory continues." The same visibility rule as in clause 3 applies to the words.
2. **Buttons in a direct message.** A mapped Slack thread already works on a phone. A direct message would also cover runs without a thread, and private tickets, because only the addressed person reads it. ADR 0304 clause 3 and its alternative 4 rule out answers there for now. To allow them:
   1. ADR 0304 clause 3 has to change: a button in the direct message is an answer. A typed direct message still isn't.
   2. The direct message for asks has to be built. ADR 0304 describes it, but the code picks only a Slack thread or the ticket today.
   3. The platform has to store which direct message belongs to which ask. Today's Slack answer is accepted only from the run's mapped thread.
   4. The two gaps ADR 0304 names get smaller: a button carries the ask and its version, so there is no reply to match, and an old button is refused as in clause 3.

## Consequences

A person can agree with one tap in Slack, or with one link and one confirmation from GitHub. The person still needs a linked GitHub account; without one, the press is refused with the way to link it.

Work-item decisions gain a stored recommendation. Question rounds gain optional choices, and the console gains an answer page for them. The question tool's input changes, so that contract needs its own review.

A work-item decision still has no "no" button. A person who disagrees leaves it open or cancels the work, as today.

[ADR 0320](0320-an-unanswered-factory-ask-can-continue-with-the-recommended-choice.md) (Draft) uses the stored recommendation. This ADR doesn't depend on it.

## Alternatives considered

One or more for each clause, in the same order.

1. For clause 1:
   1. Every ask must have a recommendation. Rejected: for unknown or architectural scope there is no safe choice to suggest, and a free question may have no list of answers.
   2. Store the question, the choices and the reason in the database. Rejected: ADR 0286 clause 4 keeps ticket text on the tracker. A number and the existing digest are enough.
2. For clause 2: let the factory recommend `always allow` after several equal answers. Rejected: one quick tap would then change the rules for all later work.
3. For clause 3:
   1. Trust anyone in the channel who presses. Rejected: ADR 0291 says channel membership gives no repository access.
   2. Show a private ticket's question in the public thread. Rejected here: ADR 0291 clause 2 forbids it. ADR 0315 (on `main` only) opened just the first message of a run, for the repository, issue number and link, not for text a model wrote.
   3. Show buttons without the words. Rejected: a person would approve something they can't read.
4. For clause 4: a link that records the answer when it is opened. Rejected: link previews and mail scanners open links too, and the link would work for anyone who has it.
5. For clause 5:
   1. Say "for this workflow", as the ticket does. Changed: since ADR 0307 the level belongs to the work type, so that sentence would promise less than the button does.
   2. A new permission for just this kind of question. Rejected: it adds a second set of rules beside the work type's level, and the ticket asks for no new scope.
6. For clause 6: accept buttons and links only. Rejected: people without a console session or a linked Slack account could no longer answer on the ticket.
