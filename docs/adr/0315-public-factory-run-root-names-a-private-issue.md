# 315. A public factory run root names the issue of a private repository

Date: 2026-12-29

Status: Accepted

**Partially superseded by [ADR 0316](0316-a-public-factory-run-root-shows-the-title-of-a-public-issue.md)**
(back link added under [ADR 0045](0045-the-status-line-is-the-mutable-part-of-an-immutable-adr.md)):
only the rule that keeps the issue title out of the new-run public root, and only
for a repository verified as publicly readable.

**Partially supersedes [ADR 0291](0291-a-public-slack-thread-for-each-factory-run.md) decision 2, for the new-run root only.**

Accepted on 2026-12-29 with explicit maintainer approval from jw3329 in [PR #6418](https://github.com/curie-eng/curie/pull/6418#issuecomment-8170686481); updated decision 2 of [#6341](https://github.com/curie-eng/curie/issues/6341) records this root-only exception. The realizing code paths are `curie_api.factory_slack_public.public_issue_reference` and `curie_worker.factory_slack_progress.PostgresFactorySlackStore.post_text`.

## Context

ADR 0291 decision 2 required a public run thread to omit a restricted repository's name and URLs. That left the new-run announcement without the issue reference a person needs to open the ticket, even though the admin already chose the channel's audience and GitHub controls who may open the issue URL. The maintainer updated the decision for this one message.

## Decision

For a new GitHub factory run's public Slack root, show the repository path, issue number and issue URL for a private repository exactly as for a public one. Build the URL from the stored repository and tracker issue identity using the configured factory code host's web origin. Do not perform a GitHub visibility lookup or require a public repository on this path.

Use the generic `Factory run` root only when the stored tracker identity is missing, invalid or mismatched with the work item's repository, or when the configured code host cannot make the link. Keep the existing public-root delivery identity and gateway claim format.

All other public-rendering restrictions in ADR 0291 decision 2 remain. The card, ready notice, pull request and CI links keep their shareability checks. Source text, transcripts, free-form reports, issue titles and steering text remain absent from public messages and outbox payloads.

## Consequences

A person in the configured Slack channel can open the issue for a private repository's run, while GitHub's own access controls decide who can read it. A provider visibility outage cannot remove the link because root formatting reads no provider data. An invalid or mismatched stored identity still degrades to the generic root, and no other public message gains private repository or pull request details.

## Alternatives considered

1. Keep the visibility lookup and omit the link for private repositories. Rejected because it hides the issue reference from the intended channel audience and lets a provider outage suppress a stored fact.
2. Derive the link from the execution objective or ticket text. Rejected because the objective is untrusted input and the stored identity is the authoritative reference.
3. Use the WorkItem UUID as the announcement reference. Rejected because it does not let a person open the issue.
