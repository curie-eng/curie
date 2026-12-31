# 321. Unapproved work may open a draft pull request that is never a completed run

Date: 2026-12-29

Status: Accepted

Accepted on 2026-12-29 with explicit maintainer approval from yichenzhang-curietech in [PR #6525](https://github.com/curie-eng/curie/pull/6525#issuecomment-8212404636). The code paths are listed under "Realizing code path".

**Partially amends:**

1. [ADR 0147](0147-publication-approval-is-a-per-agent-operator-policy.md), "Every other guardrail is unchanged, and the gate still runs": a draft is no longer only an operator setting. A publication can ask for one itself.
2. [ADR 0286](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md), "Decision": a run that opened a pull request can also end needing a person, before any CI verdict.

## Context

A coworker's bundle reviews its own change and publishes only what its review approved. A bundle caps those reviews. When the cap is reached, today's only ending publishes nothing, and the finished change is deleted with the sandbox. On December 28 and 29, 2026, eight factory runs in this repository ended without a pull request while their notices listed open review findings. The code of each was gone, so the next run started from nothing.

The platform can already open a draft, but only when an operator turns on `publication_draft` for every publication of an agent. It has no way to tell "this is ready" from "this is unfinished". So a bundle that published unfinished work would get a ready pull request, a wait for CI, automatic fix rounds and a "ready for review" notice.

How many reviews a bundle runs, and when it gives up, stays its own policy ([ADR 0222](0222-coworker-bundles-own-workflow-policy-and-curie-enforces-execution.md)). This record covers only what the platform does with the result.

## Decision

1. A publication can declare that review did not approve it. The declaration is the first line of its body, a fixed sentence that a person also reads: `curie_internal.factory_draft.UNAPPROVED_DRAFT_LINE`. No new wire field carries it.
2. The declaration can only lower what is published. The API opens such a publication as a draft under either publication policy. Every other rule still applies: the publication approval, patch validation, protected paths and the size limit.
3. Only the first publication of a pull request can carry it. The API refuses it on a revision (`publication.unapproved_revision`), because the open pull request may already be ready to merge.
4. The run ends as soon as the draft is open. The request is `failed` with the cause `review_not_approved`, and the ticket gets the needs-human label. The run does not wait for CI, starts no fix round, and gets no automatic retry or maintenance repair. Green checks do not change that ending.
5. The ticket, the Console and Slack say that a draft is open, that review did not approve it, where the findings are and what a person can do. None of them calls it ready.
6. A comment on the draft starts a revision, as on any factory pull request. An approved revision is an ordinary one: it waits for CI and completes. Only a person marks the pull request ready for review, and the completed run's notice asks for that.
7. The issue read tells the run whether this is available: `draft_publication` is true when the API knows the declaration and the ticket has no pull request yet. A bundle must not publish unapproved work without it, because an older API would open a normal pull request.
8. The platform never merges, so it never merges a draft. The code host refuses the merge of a draft until a person marks it ready.

A push cannot be taken back. A bundle that uses this must first make sure that the content is safe to show, for example that it holds no credential.

## Consequences

1. A person gets a finished change with its open findings, instead of a message that nothing was published.
2. Some draft pull requests will be closed unused. Their number shows how often review does not converge.
3. The repository's CI runs on the draft like on any pull request, but the run does not use the result. The Console still shows the live checks.
4. A code host plan without draft pull requests refuses to open one. The run then ends as `publication_failed`, and the branch stays.
5. If the API is rolled back between the issue read and the publication, the older API opens a normal pull request. Its first line still says that review did not approve it. Hold factory runs during an upgrade, as the upgrade procedure already does.
6. A revision does not rewrite the description, so the notice stays at the top after an approved revision. It is worded so that it stays true.

## Alternatives considered

1. **A field on the publication request.** Rejected for now. It must pass the runner, the snapshot, the worker and the API, and a component that does not know it drops it silently and opens a normal pull request. A line in the body reaches the reader in any case.
2. **Open a normal pull request with a warning.** Rejected. A ready pull request can be merged by a person who reads only the title, or by a merge queue.
3. **Mark the draft ready after an approved revision.** Rejected for now. It needs a new operation on every code host adapter, and a person has to look at this pull request anyway.
4. **Wait for CI on the draft.** Rejected. Green checks do not approve the change, and a failing one would start new reviews after the cap.
5. **Keep the change as a private candidate** ([ADR 0269](0269-factory-failure-retries-share-a-bounded-fresh-request-allowance.md)). Rejected. A person cannot read, fix or discuss it.

## Realizing code path

1. `curie_api.crud.publications.create_publication` opens the draft and refuses a revision.
2. `curie_api.factory_ci.gate` ends the run.
3. `curie_api.routers.work_item_issue.read_work_item_issue` tells the run that it may ask.
4. `curie_internal.factory_cause` and `curie_api.factory_notices` hold the notices, and `curie_worker.factory_slack_progress` holds back the ready message.

The dark factory's use of it, including who decides that a patch is safe to show, is described in [its README](../../examples/dark-factory/README.md#review-loops).
