# 306. HTTP approvers need no invocation access

Date: 2026-12-12

Status: Draft

## Context

A binding's `allowed_callers` controls who may start work. ADR 0175 excludes
approval buttons because they start no turn. ADR 0220 sections 9 and 10
separate invocation from approval. Yet today the API also checks the person
answering a receiver-proved HTTP approval against the origin binding's caller
list. To let an independent reviewer answer, an operator may have to grant
that reviewer the last permission needed to start work. This undermines
separation of duties.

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
and current approval restrictions. A rejection resumes only to report the
outcome. It confers no execution grant. Failed authority checks prevent the
corresponding mutation or resume.

This amends the binding narrowing in
[HTTP-APPROVAL-CONTINUITY-8](../superpowers/specs/2026-10-26-http-approval-continuity-v1.md)
only for the answering actor under version 2. It also amends ADR 0228's
post-verification caller admission for HTTP email answers only. ADR 0267
section 3 describes a migrated approver role without route restrictions as
sufficient, while the shared check still imposes caller admission. Version 2
resolves that conflict in favor of the role, subject to the explicit
restrictions above and below. Legacy non-HTTP email retains ADR 0177 A2,
including caller admission.

## Upgrade and pending approvals

1. Version the answer rule separately from identity policy revisions. Mark
   existing requests version 1, including pending requests and approved work
   awaiting execution. Persist the version at creation and carry it through
   resume. Version 1 keeps the live caller intersection for the actor wherever
   actor authority is checked, even after an operator opts out for new work.
   It never freezes membership at creation. To use version 2 for a pending
   request, cancel it and issue a new request after migration.
2. Before activating version 2 for new requests, atomically copy each existing
   restricted binding's caller list into an explicit, binding-scoped approver
   restriction. Intersect it with all existing approval constraints. Preserve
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
   refusal on incomplete migration or unknown versions.
