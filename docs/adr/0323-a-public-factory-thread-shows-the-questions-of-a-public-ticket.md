# 323. A public factory thread shows the questions of a public ticket

Date: 2026-12-30

Status: Accepted

Accepted on 2026-12-30 with explicit maintainer approval from yichenzhang-curietech in [PR #6539](https://github.com/curie-eng/curie/pull/6539#issuecomment-8231523355).

This partially supersedes [ADR 0291](0291-a-public-slack-thread-for-each-factory-run.md) decision 2, which keeps source text out of public messages, for one message only: the reply that asks a person to answer a run's questions, on a repository verified as publicly readable. It follows the method of [ADR 0316](0316-a-public-factory-run-root-shows-the-title-of-a-public-issue.md). Everything else in both stays.

The implementation is in the same pull request ([ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md)). The realizing code paths are `curie_api.factory_slack_public.public_questions`, `curie_worker.factory_slack_progress.FactorySlackProgressLoop.show_questions` and `curie_worker.factory_slack_card.question_text`.

## Context

When a run asks questions on its ticket, the run's public Slack thread says that there is a question and links the ticket. A person can already answer in that thread ([ADR 0304](0304-a-factory-ask-is-addressed-to-a-person.md) decision 3), but the thread doesn't show what is asked. On a phone, the person has to open the ticket, read it, go back and answer.

On a public ticket anyone can read the questions, so leaving them out of the thread protects nothing. On a private ticket the questions are private text, and the channel can have readers who can't open the ticket.

[ADR 0286](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md) decision 4 stores a digest of the question comment and never its text.

## Decision

1. Post the reply exactly as today. Then edit the questions into the same message, once the API has verified that the repository is publicly readable. The posted sentences don't change.
2. The API verifies visibility through the recorded installation at that moment, reads the run's own question comment from the ticket, and verifies again after the read. For a private or restricted repository, a repository that can't be verified, or a ticket that isn't a GitHub issue of that same repository, the comment isn't read and the reply stays as posted.
3. The questions come from the ticket, because Curie stores no copy. They are shown only when the comment still matches the stored digest. An edited comment can hold words that neither the run nor the platform wrote, so then the reply stays as posted. The message is edited once: a change on the ticket after that doesn't change it, and the link leads to the current text.
4. Right before the edit, the worker reads the question round again. Questions that were answered, withdrawn with the run or replaced by a newer round are not shown. The reply itself already follows this rule.
5. The check and the edit run in a lane of their own, so a slow or failed check holds back no message. A check that fails is repeated a small, fixed number of times. Nothing is stored about the edit, and the outbox payload stays empty. A worker that stops between the post and the edit leaves the reply as posted.
6. The questions are untrusted text. They get the treatment ADR 0316 decision 5 gives a title: no live mention, link or markup link, and no hidden or direction-changing characters. Bold text and inline code can stay, because they change how a question looks and not what it does. The message shows at most three questions of at most 500 characters each and says how many more are on the ticket. A longer question has its longest lines cut first, so that the choices and the recommendation still show.
7. A question's choices and the recommended one are shown as the run wrote them. This decision adds no field for them, no button and no timeout. Those are the subject of the Drafts [ADR 0319](https://github.com/curie-eng/curie/blob/next/docs/adr/0319-a-factory-ask-carries-a-recommendation-and-takes-one-tap.md) and [ADR 0320](https://github.com/curie-eng/curie/blob/next/docs/adr/0320-an-unanswered-factory-ask-can-continue-with-the-recommended-choice.md).

## What stays private

1. For a private, restricted or unverified repository: every question, its choices, the recommendation and the number of questions. The message is the same as today and gives no hint of them.
2. For every repository: the summary of the investigation that comes with the questions, the answers, and all other ticket text. An answer given in Slack is still confirmed without repeating it.
3. The progress card, the notices and the refusals still show no question. The card is what people see when the person who started the run has no linked Slack account, because that thread gets no reply that asks. It still says only that there is a question on the ticket.

## Consequences

A person can read and answer a public ticket's questions in one place, also on a phone. The questions appear a moment after the message, and a Slack notification shows only the first text, because an edit notifies no one.

Each question round costs a few more provider reads: two visibility checks and the listing of the ticket's comments for a public repository, and one visibility check for a private one.

Questions that were shown stay in the channel after they are answered, and after the repository becomes private. A repository can also become private, or a question can be answered, between the last check and Slack accepting the edit, which takes longer when Slack asks the app to slow down. ADR 0291 already records this for links.

Text that holds a file name, a link or a mention gets invisible characters, so text copied from Slack can differ from the ticket.

## Alternatives considered

1. Check before posting and send the questions in the first message. Rejected because a slow provider would hold back every message behind it. The notification would then show the question, which is the one advantage lost.
2. Store the questions with the round. Rejected because ADR 0286 keeps ticket text on the tracker, and a stored copy can hold words that were removed before the repository became public.
3. Show an edited comment as it is now. Rejected because the platform can't tell the run's words from someone else's, and it would post them under the app's name.
4. Show the questions on the progress card. Rejected because the card is rendered again and again, so it would need a stored copy or repeated provider reads while the question waits.
5. Record the edit as a delivery in the outbox. Rejected for the reason ADR 0316 gives: a new kind of delivery and a migration, for a detail the thread works without.
6. Follow later edits of the ticket. Rejected because it needs repeated provider reads, and the link already leads to the current text.
7. Show the questions for private repositories too, because an administrator chose the channel. Rejected because the code host decides who can read the ticket, and the text in Slack would bypass that.
