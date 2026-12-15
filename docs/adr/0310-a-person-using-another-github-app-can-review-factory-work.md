# 310. A person using another GitHub App can review factory work

Date: 2026-12-14

Status: Draft

Proposes to partially amend [ADR 0279](0279-a-person-acting-through-a-github-app-can-select-factory-work.md) decision 4 and required evidence item 7. Its label admission and refusal-notice rules remain unchanged. This proposal applies the same person-versus-carrier distinction to review feedback on a factory-owned GitHub pull request. It also refines the authorized-human feedback rule of [ADR 0234](0234-factory-owned-pull-requests-accept-authorized-feedback-without-a-mention.md) for this one provenance case.

Tracked by [#6318](https://github.com/curie-eng/curie/issues/6318). A Draft does not authorize implementation. If accepted, #6318 realizes this decision in the GitHub feedback webhook and polling paths.

## Context

A factory-owned pull request is the place where a reviewer examines its diff and asks for another revision. ADR 0234 makes the pull request itself sufficient address for an authorized reviewer's feedback, without a separate mention. ADR 0279 later allowed a person to select work by applying a GitHub trigger label through another GitHub App, but explicitly kept App-mediated pull request comments and reviews ignored. That preserved the older loop guard without deciding whether the same person could review through a coding tool.

GitHub can attribute an action to a `User` while reporting the GitHub App through which it was performed. The current review parser rejects every feedback object with non-null `performed_via_github_app` as `app_authored`; the poll paths skip it. A writer using a connected tool can therefore see their comment on the factory's pull request under their own login while the factory creates no revision. [#6318](https://github.com/curie-eng/curie/issues/6318) records a current example and requires the exact provider provenance and delivery outcome to be checked. The rejection rule predates that example and is an intentional policy boundary, not evidence of a new parser regression.

The threat that led to the exclusion is still real. The factory writes status comments and may operate through its own GitHub App. Treating those outputs as new instructions could make it respond to itself and spend unbounded work. A carrier App must also not gain the authority of a human reviewer merely by being installed.

## Decision

**An authorized person may ask for a revision of an open factory-owned GitHub pull request directly or through a GitHub App other than the factory's own App. The person, not the App or a mention, supplies authority.** All existing pull request ownership, current-head, installation, review-batch, deduplication and revision-limit rules continue to apply.

1. The feedback event's author and sender must identify the same `User` by immutable GitHub id. The factory re-reads the comment or submitted review from GitHub and verifies that identity, text, currency and App provenance against the event before admission. A webhook signature is a delivery check, not reviewer authority. Missing, malformed or contradictory actor or provenance data refuses the revision; no login string or body text fills the gap.
2. A nullable `performed_via_github_app.id` on the feedback record is a carrier identity. Null means direct feedback. A non-null id is eligible only when it differs from the factory's own configured GitHub App id for that installation. The carrier App's permissions, slug and installation id do not authorize the revision. Feedback performed through the factory's own App remains refused even if GitHub attributes it to a `User`; a Bot or installation actor remains refused.
3. The person must currently hold effective write, maintain or admin permission on the repository. An unreadable permission or an unverified factory App id fails closed and is retried only under the existing transient-delivery rules; it is never treated as a direct human action. Read and triage permission do not admit.
4. Apply the same actor rule to pull request conversation comments, inline review comments and submitted reviews, whether observed by signed webhook or polling. A submitted review still starts at most one revision containing its eligible body and inline comments. An approval with no actionable factory mention, an edited or stale piece, an unbound or closed lineage, or feedback on a non-factory pull request keeps its existing disposition. A mention never bypasses this rule.
5. Accepted feedback starts a revision of the same factory WorkItem and answers on the pull request, as ADR 0234 specifies; it does not create a WorkItem from an arbitrary pull request. Repeated webhook delivery and polling observation of one feedback item cannot start a second request. An ignored or refused App-mediated item has a bounded, non-sensitive operator diagnostic code. The factory does not post a reply to its own feedback, avoiding a reply loop.

## Consequences

People can review a factory PR from a connected coding tool using the same repository permission they have in GitHub. The factory still cannot authorize its own output or accept an installation token as a person. Admission must read provider provenance and current permission on both webhook and poll paths, so an unavailable read delays or refuses feedback rather than guessing.

The implementation in #6318 must prove direct-human, human-through-other-App and factory-own-App cases across all three feedback surfaces. It must preserve one request per submitted review, the ten plain-comment revision cap, exact lineage and head checks, and PR reply routing. The current observed comments are diagnostic examples, not acceptance proof until their provider and delivery records are inspected.

## Alternatives considered

1. **Keep excluding every App-mediated PR comment and require the GitHub UI or tracker issue.** Rejected: a writer sees apparently valid feedback on the factory PR but gets no revision, and the work moves away from the diff under review.
2. **Trust any installed App or an explicit factory mention.** Rejected: installation and text do not establish a human's current repository authority, and the factory could trigger itself.
3. **Maintain an allowlist of carrier Apps.** Rejected: it binds reviewer authority to a tool rather than the person, adds configuration for every coding tool and does not replace the permission check.
4. **Accept a human-looking webhook actor without a fresh provider read.** Rejected: delivery claims and edited feedback cannot prove the current author, provenance, content and PR head.
