# 306. HTTP approvers need no invocation access

Date: 2026-12-12

Status: Accepted

## Context

A binding's `allowed_callers` controls who may start work. ADR 0175
excludes approval buttons from new invocations, and ADR 0220 sections 9
and 10 separate invocation from approval. Resolution still queues a resume
turn under the requester's authority. Today the API also checks the person
answering a receiver-proved HTTP approval against the origin binding's caller
list. To let an independent reviewer answer, an operator may have to grant
that reviewer the last permission needed to start work. This undermines
separation of duties.

Both decisions can carry instructions into that turn. Slack passes the
answer note through `ApprovalAnswer`. The mail adapter's `_parse_decision`
takes the remaining new text after the decision line as the note. A reviewer
could reply "REJECT" followed by "Close the release PR instead." Passing
that text to the model would let someone barred from invoking the agent
redirect the requester's work.

## Decision

For receiver-proved Slack HTTP and HTTP email answers under answer policy
version 2, the approver role alone supplies role authority for both approve
and reject. Resolve the answering person afresh for purpose `approval`.
Neither invocation role membership nor the origin binding's caller list
is required of that person. Being a caller grants no answer rights.

Keep receiver proof, sender authentication, identity continuity, provider
failure handling, retained team restrictions and explicit route restrictions.
The role is a ceiling. ADR 0271's per-request selection and separation of
duties still apply, including requester exclusion where required. Operator
principals remain ineligible on dynamic or requester-excluding routes.

For either decision, freshly revalidate the original requester for invocation,
including current binding admission, before changing the pending row and
again at resume. Before publishing an approved resume and at every worker
authority check, also revalidate the approver against the preserved identity
and current approval restrictions. A rejection keeps the existing resume
turn. It reports the outcome, asks the model to acknowledge the rejection
and stop, and carries no execution grant. Tool availability is unchanged.
Failed authority checks prevent the corresponding mutation or resume.

For both version 2 decisions, retain the note in the audit record and on
the card. Include it in the model's resume turn only if the approver also
passes invocation admission for the origin binding at answer and at resume.
If that separate permission is absent or cannot be established, omit the
note and still report the decision. This check governs note delivery alone.

This decision supersedes in part the binding narrowing in
[HTTP-APPROVAL-CONTINUITY-8](../superpowers/specs/2026-10-26-http-approval-continuity-v1.md)
only for the answering actor under version 2. It supersedes in part ADR 0228's
post-verification caller admission for HTTP email answers only. ADR 0267
section 3 describes a migrated approver role without route restrictions as
sufficient, while the shared check still imposes caller admission. Version 2
resolves that conflict in favor of the role, subject to the explicit
restrictions above and below. Legacy non-HTTP email retains ADR 0177 A2,
including caller admission.

## Upgrade and pending approvals

ADR 0246 section 3 requires existing restrictions to "continue to narrow
access until an explicit, versioned migration changes the applicable
restriction." This upgrade is that migration.

1. Version the answer rule separately from identity policy revisions. Mark
   existing requests version 1, including pending requests and approved work
   awaiting execution. Persist the version at creation and carry it through
   resume. Version 1 keeps the live caller intersection for the actor wherever
   actor authority is checked, even if an operator later removes the copied
   approver restriction for version 2.
   It never freezes membership at creation. To use version 2 for a pending
   request, cancel it and issue a new request after migration.
2. Before activating version 2 for new requests, atomically copy each existing
   restricted binding's caller list into an explicit, binding-scoped approver
   restriction stored in a new `AgentChannel.allowed_approvers` field.
   Operators edit it through a dedicated `PUT /agents/{agent_id}/channels/approvers`
   using the same kind, address and optional adapter as the callers endpoint.
   Neither the agent role filter nor route approvers change. Intersect the
   field with all existing approval constraints. Preserve
   native identifier comparison, including email normalization, and scope it
   to the same source and binding. An open list adds no restriction. An empty
   list admits nobody. Never union lists across bindings or replace the role.
   Record migration completion once so retries cannot overwrite later edits.
3. Show operators the version, binding, copied restriction and affected
   pending count in the upgrade report and effective policy view. Explain
   that subsequent caller edits affect invocation independently, and that
   removing the copied restriction explicitly widens answer eligibility.
   Require an audited operator policy change to relax it. Apply current
   restrictions at each check, including for outstanding version 2 requests.
   Flag restricted email bindings with a fixed Slack card as still
   unanswerable. The copied email addresses cannot match the answering
   Slack ID. Warn that clearing the restriction would widen access to fix
   a delivery mismatch. Operators should correct the card destination.
   Fresh installations start at version 2 without a copied restriction.
4. Block activation if equivalent restrictions cannot be represented or old
   readers could process version 2. Refuse unknown or missing versions after
   backfill. Never infer unrestricted access from incomplete migration.

## Consequences

Suppose only a dispatcher can invoke an agent and a separate reviewer belongs
to its approver team. On a new installation, or after explicit removal of the
copied restriction, the reviewer can now authorize the dispatcher's action
or block it by rejecting. Previously both answers failed. The reviewer still
cannot invoke the agent. Operators must remove answer access through approval
policy. Removing someone from the caller list alone no longer revokes that
person's version 2 answer rights.

## Alternatives rejected

1. Keep and document the intersection. Documentation cannot let an independent
   reviewer answer without also admitting that person as a caller.
2. Remove caller admission only for rejection. That gives the same reviewer
   different authority on the same card and still requires invocation access
   to approve.
3. Add a switch per route. That repeats the decision on every route when an
   explicit approver restriction already expresses the narrower set.
4. Forward every note as attributed text. Quoting identifies the author
   but cannot prevent the model from following instructions in the note.
5. Omit all notes from resume turns. That would discard useful guidance
   from reviewers who already have permission to direct the agent.

## Implementation and verification after acceptance

In `apps/api/src/curie_api/identity/http_approval_answer.py`,
`_Composition.verify` calls `source_permission` in `http_invocation.py`.
Today that function calls `admission.admit(binding, [capture.sender.native_id])`
in `apps/api/src/curie_api/admission.py` before evaluating the role. Select
the admission check there by subject and stored answer version. Preserve
invocation checks and apply the explicit approver restriction to version 2
actors. Both answers share verification before mutation. Cover both the
preserved actor check and the combined requester and actor check at approved
resume. Changing only the click handler could record approval for work that
can never execute.

In `apps/api/src/curie_api/resumequeue.py`, `build_resume_turn` currently
appends `_framed_note` for both outcomes. Apply the note delivery decision
before building the queued text, leaving the stored resolution note intact.

The implementation issue must prove these outcomes through the real paths.

1. On both HTTP channels, a noncaller approver can approve through exactly
   one execution and can reject through notification with zero executions.
   Starting a turn still fails. A caller outside the role cannot resolve
   either way and the row stays pending.
2. Revoke requester authority before each answer and separately before each
   resume. Observe refusal at each boundary. Revoke approver authority after
   approval and prove execution stops. Exercise route denial, request-specific
   exclusion, self-approval refusal, both operator exclusions and legacy
   email caller denial.
3. Upgrade with open, empty and distinct restricted bindings. Prove copied
   restrictions survive retries and caller edits, explicit removal changes
   version 2 eligibility, and pending version 1 answers and approved resumes
   still enforce live caller admission. Verify the operator report and
   refusal on incomplete migration or unknown versions. Seed the empty list
   directly in the database because `validate_allowed_callers` rejects
   `[]` on write. Verify the fixed Slack card warning and continued denial.
4. For Slack and email, inspect the actual queued turn after both approve
   and reject. A noncaller approver's distinctive note must be absent while
   the decision remains and the audit record and card retain the note.
   A caller-approver's note must appear for both outcomes. Revoke only the
   approver's invocation access before resume and verify the note disappears
   without suppressing the decision.
