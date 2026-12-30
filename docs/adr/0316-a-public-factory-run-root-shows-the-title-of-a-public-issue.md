# 316. A public factory run root shows the title of a public issue

Date: 2026-12-29

Status: Accepted

This partially supersedes two decisions, for the new-run root of a verified public repository only: [ADR 0315](0315-public-factory-run-root-names-a-private-issue.md), which keeps issue titles out of every public message, and [ADR 0291](0291-a-public-slack-thread-for-each-factory-run.md) decision 2, which keeps source text out of them. Everything else in both stays.

Accepted on 2026-12-29 with explicit maintainer approval from yichenzhang-curietech in [PR #6513](https://github.com/curie-eng/curie/pull/6513#issuecomment-8205616361). The realizing code paths are `curie_api.factory_slack_public.public_issue_title`, `curie_worker.factory_slack_progress.FactorySlackProgressLoop.title_roots` and `curie_worker.factory_slack_card.inert_title`.

## Context

A public run thread starts with the repository, the issue number and the issue link. People who follow the channel cannot tell what a run is about without opening each link. ADR 0315 keeps the title out for every repository, because the root is formatted without asking the code host whether the repository is public.

For a repository that anyone can read, the title is already public, so hiding it protects nothing. For a private repository the title is private text, and the channel may have readers who cannot open the issue.

ADR 0315 also gives the root a property worth keeping: it reads no provider data, so a provider outage cannot delay the message or remove its link.

## Decision

1. Post the root exactly as ADR 0315 defines it, with no provider read. Then edit the issue title into the same message, after the issue number, once the API has verified that the repository is publicly readable.
2. The API verifies visibility through the recorded installation at that moment, and only then reads the title from the tracker. It verifies again after the read, because the title is read by repository path and a private repository can take a name that was just freed. It never uses a stored title, because a stored copy can hold words that were removed before the repository became public. For a private or restricted repository, or an identity ADR 0315 does not accept, the title is not read and the root stays as posted.
3. The worker checks and edits in a lane of its own, beside the one that posts. A slow or failed check holds back no message of any run. A check that fails is repeated from the start a small, fixed number of times, and then the root stays as posted.
4. The title is not an owed delivery. Curie stores nothing about it, and the public outbox payload stays empty. A worker that stops between the post and the edit leaves the root as posted.
5. The title is untrusted text. Show it as one line of bounded length, with Slack's control characters escaped, with invisible and direction-changing characters removed, and with the text that Slack links or mentions by itself broken up. It cannot mention a person, a group or the channel, and it cannot create a link.
6. The title is set once and shows what the issue was called when the title was added, normally moments after the announcement. A later title change, or a later change of the repository's visibility, does not edit the message. The link leads to the current issue. Retries and revisions reuse the root and do not check again.
7. A thread that starts with a person's own message gets no title, because Curie never edits a message it did not write. The card, the notices and the refusals still carry no title.

## Consequences

People in the channel can see what each run on a public repository is about. The title appears a moment after the message, and a Slack notification for the new message shows only the number, because an edit notifies no one.

Announcing a run costs a few more provider reads: two visibility checks and one issue read for a public repository, and one visibility check for a private one. When the code host does not answer, a public repository's root can stay without a title. That is the same message people get today.

A repository can become private between the check and Slack accepting the edit, as ADR 0291 already records for links. A title that was shown stays in the channel after its repository becomes private.

A title that contains a file name, a link or a mention holds invisible characters, so text copied from Slack can differ from the issue's own title.

## Alternatives considered

1. Check visibility before posting the root, with a short time limit. Rejected because every root would wait for the provider, and an outage would delay every announcement by the limit.
2. Show the title on the progress card. Rejected because the card is a reply. The channel shows only the root, which is where people need the title.
3. Post the title as a separate reply. Rejected for the same reason, and because it adds a message that notifies people.
4. Record the title edit as a delivery in the outbox. Rejected because it needs a new kind of delivery and a migration, and an earlier worker would have to ignore it, all to protect a detail the thread works without.
5. Use the visibility and title in the event that started the run, or the title stored for the status comment. Rejected because neither is verified when the message is shown, and the stored title can be a pull request's.
6. Show the title for private repositories too, because an administrator chose the channel. Rejected because ADR 0315 relies on GitHub to decide who can read the issue, and a title in the message bypasses that.
7. Follow later title changes. Rejected because it needs a stored copy or repeated provider reads for the life of the thread, and the link already leads to the current title.
