# 303. Hosted connectors can cancel their own pending approvals

Date: 2026-12-09

Status: Draft

Draft for maintainer review under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) and
[ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md). This
Draft does not authorize implementation until a maintainer explicitly accepts
it.

Relates to [#6123](https://github.com/curie-eng/curie/issues/6123), which adds a
connector-scoped pull read for approval terminal state (`POST
/v1/connector-proofs/approval-status`) and already reserves `cancelled` in its
status vocabulary.

Extends [ADR 0010](0010-approval-gates-and-human-in-the-loop.md) (`ApprovalStatus`
lifecycle) and
[ADR 0271](0271-per-request-approver-sets-and-separation-of-duties.md) (dynamic
approver-ticket approvals identified by `selection_nonce`). Preserves
[ADR 0106](0106-an-approver-is-an-authenticated-principal.md): connector
cancellation never enters `POST /approvals/{id}/resolve`, never impersonates an
approver principal, and leaves `resolved_by` empty. Partially amends
[ADR 0179](0179-a-settled-approval-card-is-a-record-and-the-thread-reads-in-order.md)
decision 1 to add `Cancelled` as a fourth settled-card outcome beside
`Approved`, `Rejected`, and `Expired`; every other clause of ADR 0179 stands.
Composes with
[ADR 0272](0272-approver-dm-delivery-uses-one-selected-recipient.md) (approver DM
card settlement and late-registration race handling),
[ADR 0273](0273-approval-routes-own-expiry-and-reminders.md) (stopping pending
reminders and applying bounded terminal card-reference retention), and
[ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md) (reusing
the authenticated caller-proxy identity on the connector-proof router with no
new credential).

Source inspection: `origin/main` at
`40277f89aa6a18df42778e145d9f05337823f4ba`, fetched on 2026-12-09. This is
source evidence, not runtime qualification.

## Context

When a requester withdraws a pending request inside a hosted connector (for
example, an access-grant connector maintaining its own durable request ledger),
the connector marks the request withdrawn in its ledger, but the approval card
Curie already posted stays live in Slack (including in a selected approver's DM
under ADR 0272). The card keeps active Approve and Reject buttons, route
reminders under ADR 0273 continue firing, and the parked session stays suspended
until an approver clicks the stale card or the route deadline lapses.

Today no platform surface lets a hosted connector cancel a pending approval it
created:

1. `ApprovalStatus` in `apps/api/src/curie_api/models.py` defines only
   `pending`, `approved`, `rejected`, and `expired`.
2. `ApprovalResolve.decision` in `apps/api/src/curie_api/schemas/approvals.py`
   accepts only `approved` and `rejected`, and `POST /approvals/{id}/resolve`
   (`apps/api/src/curie_api/routers/approvals.py`) requires an authenticated
   approver principal (ADR 0106) and, on dynamic HTTP-selected routes, a
   receiver-signed answer proof from the selected approver.
3. `apps/api/src/curie_api/routers/connector_proofs.py` exposes only
   `/v1/connector-proofs/exchange`, `/v1/connector-proofs/peer-exchange`, and
   `/v1/connector-proofs/approval-redemption` (plus internal
   `/v1/internal/connector-proofs/approval-grants`). Issue #6123 adds a read-only
   status query on that router, not cancellation.
4. ADR 0179 limits settled approval card headers to `Approved`, `Rejected`, and
   `Expired` (`_SETTLED_CARD_HEADERS` in
   `packages/channel-gateway/src/curie_channel_gateway/slack/approval_actions.py`),
   and the worker settlement path (`_finalize_settled_card`,
   `_settled_outcome`, and `_settle_if_decided_before_registration` in
   `apps/worker/src/curie_worker/kernel/approval.py`) settles only approved,
   rejected, or expired records.

## Decision

### 1. Authenticated connector cancellation by selection nonce

`@spec CONNECTOR-APPROVAL-CANCEL-1`

The hosted connector that signed a dynamic approval's selection ticket may
cancel that approval while it is still pending, through a dedicated endpoint on
the connector-proof router and never through `POST /approvals/{id}/resolve`:

1. Add `POST /v1/connector-proofs/approval-cancel` in
   `apps/api/src/curie_api/routers/connector_proofs.py`, protected by the
   existing `_authenticate_connector_proxy` dependency (`ProxyAuthDep`): HTTPS
   only (403 `https_required` on cleartext), one `X-Curie-Connector-Proxy-Auth`
   header verified against `HostedConnectorRegistration.proxy_public_key` (401
   `invalid_proxy_auth` before body parsing, never accepting `X-API-Key`). This
   endpoint requires a registered `HostedConnectorRegistration` with a proxy
   public key; it does not require `proof_required`, because a connector using
   ADR 0271 dynamic selection tickets may run without ADR 0297 receiver proofs.
2. Because the connector implementation never holds the caller proxy's private
   key, the caller proxy (`apps/worker/src/curie_connector_proxy/server.py`)
   exposes a loopback-only route `POST /_curie/approval-cancel` on its main
   listener (mirroring #6123's `POST /_curie/approval-status`). It accepts only
   loopback peers, normalizes the path so no alternate spelling forwards to the
   implementation (while preserving any bundle-declared route that already owns
   that exact path), signs the upstream HTTPS request to
   `/v1/connector-proofs/approval-cancel` with its existing proxy identity, and
   returns only the closed API outcome. No new connector credential is
   introduced.
3. The request body is strict JSON `{"nonce": "<selection_nonce>"}`. Reject
   unknown or malformed fields with HTTP 422. Carrying the nonce in the JSON
   body keeps it out of URLs and access logs.
4. Scope every lookup strictly to the authenticated
   `HostedConnectorRegistration`: `approvals.agent_id == registration.agent_id`,
   `approvals.selection_mode == "dynamic"`, `approvals.purpose == "session"`,
   `approvals.selection_connector == registration.connector`, and
   `approvals.selection_nonce == body.nonce` (using the existing unique partial
   index `approvals_selection_nonce_key`). Any miss, including an unknown nonce,
   an ordinary row, another agent's row, or another connector's row on the same
   agent, returns the same HTTP 404 `approval_not_found` with
   `Cache-Control: no-store`, so the endpoint is not an existence oracle.
5. Perform the state transition under `SELECT ... FOR UPDATE` on the approval
   row and, for sealed HTTP-selected rows, inside `identity_fence.mutation`
   (matching `expire_http_approval` in
   `apps/api/src/curie_api/identity/http_approval.py`):
   1. When `status == "pending"` and `expires_at` is null or in the future:
      verify the stored `identity_context` capsule (`verified_capsule`), set
      `status = ApprovalStatus.cancelled`, `resolved_at = now` (UTC),
      `next_remind_at = None` (stopping ADR 0273 reminders), leave
      `resolved_by = None`, `resolution_note = None`, and `resumed_at = None`,
      reseal `identity_context` (`ApprovalContextV1`) with `status = "cancelled"`,
      no actor fields, and the recomputed `approval_record_digest(row)`, and
      append an `ApprovalAuditEntry` with `action = "cancelled"`,
      `actor = f"connector:{registration.connector}"`, `actor_channel = None`,
      `principal_kind = None`, `authenticated = True`, `decision = "cancelled"`,
      `authorizer = "ConnectorApprovalCancel"`, `authorized = True`, and
      structured `evidence` recording `connector_id`, `connector`, and
      `selection_nonce`. After commit, enqueue the resume wake through
      `ResumeQueue.enqueue_approval` and mark `resumed_at` only after enqueue
      succeeds, so the resume reconciler recovers any lost wake. Return HTTP 200
      with `Cache-Control: no-store` and closed JSON
      `{"status": "cancelled", "terminal": true, "resolved_at": "<ISO 8601 UTC>"}`.
   2. When `status == "cancelled"`: treat the request as an idempotent retry.
      Write nothing, emit no second audit entry, enqueue no second wake, and
      return HTTP 200 with the same closed JSON and `Cache-Control: no-store`.
   3. When `status == "pending"` and `expires_at <= now`: do not overwrite an
      elapsed deadline with cancellation. Let the sealing expiry owner establish
      `expired` (or report the lapsed deadline as `expired`) and return HTTP 409
      with `Cache-Control: no-store` and closed JSON
      `{"status": "expired", "terminal": true, "resolved_at": "<ISO 8601 UTC or null>"}`.
   4. When `status` is already `approved`, `rejected`, or `expired`: do not
      overwrite the committed decision. Return HTTP 409 with
      `Cache-Control: no-store` and closed JSON
      `{"status": "<status>", "terminal": true, "resolved_at": "<ISO 8601 UTC or null>"}`.

   Every response omits approver identity, requester identity, notes, approval
   id, and conversation metadata.

### 2. New terminal status `cancelled`

`@spec CONNECTOR-APPROVAL-CANCEL-2`

Add `cancelled = "cancelled"` to `ApprovalStatus` in
`apps/api/src/curie_api/models.py` as a terminal state distinct from `rejected`
(an authenticated approver's negative decision) and `expired` (an unanswered
route deadline).

1. No Postgres migration is required: `approvals.status` is an indexed string
   column with no enum check constraint, and
   `approvals_connector_decision_required_ck` constrains only `status = 'approved'`.
2. A `cancelled` approval never mints an execution grant
   (`apps/worker/src/curie_worker/binding.py`) and never redeems a connector
   approval proof (`apps/api/src/curie_api/crud/approvals.py::get_connector_decision`,
   `apps/api/src/curie_api/identity/http_resume.py::_grant_matches`).
3. Extend the internal continuity models in
   `packages/curie-internal/src/curie_internal/identity_approval.py`: allow
   `"cancelled"` in `ApprovalContinuityV1.status` (grouped with
   `{"pending", "expired", "cancelled"}` in `coherent_associations` so actor
   fields remain forbidden), `ResumeContextV1.status`,
   `ApprovalCreationResponseV1.status`, `ApprovalCreationResponseV2.status`, and
   `ApprovalCardRegistrationResponseV1.status`.
4. Include `ApprovalStatus.cancelled` in `_RESUMABLE_STATUSES`
   (`apps/api/src/curie_api/crud/approvals.py`) and `_RESUMABLE`
   (`apps/api/src/curie_api/identity/http_resume_publication.py`). Like
   `rejected` and `expired`, a cancelled HTTP-selected resume checks fresh
   original-invoker authority only (`HttpResumeOwner._caller` and
   `http_resume.py::_check_resume`) and carries no grant.
5. Include `"cancelled"` in `apps/worker/src/curie_worker/binding.py::_approval_decision_from_row`,
   in approval listing and console filtering (`apps/ui/src/views/obs/RealApprovals.tsx`,
   regenerated OpenAPI and UI types), and in #6123's
   `POST /v1/connector-proofs/approval-status` response (`status: "cancelled"`,
   `terminal: true`, `resolved_at`).
6. When an approver clicks a live card or calls `POST /approvals/{id}/resolve`
   after cancellation, refuse with HTTP 409 and a cancellation-specific detail
   (for example, `"This request was cancelled by the requester and can no longer
   be resolved."`) with no resolver named. Do not fall into the existing
   `"already resolved by {resolved_by}"` template (which would format `None`)
   and do not return HTTP 410 (which existing dispatchers map to expiry text).
   Returning 409 preserves button removal on stale-card refresh.

### 3. Amend ADR 0179: settled card reads `Cancelled`

`@spec CONNECTOR-APPROVAL-CANCEL-3`

Partially amend ADR 0179 decision 1 so a settled approval card's outcome header
is `Approved`, `Rejected`, `Expired`, or `Cancelled`.

1. Add `"cancelled": "Cancelled"` to `_SETTLED_CARD_HEADERS` in
   `packages/channel-gateway/src/curie_channel_gateway/slack/approval_actions.py`.
2. Add `cancelled_approval_card` in
   `packages/channel-gateway/src/curie_channel_gateway/slack/blocks.py`,
   delegating to `settled_approval_card`. The settled card keeps the stored
   summary section and the `Requested by` context line when known, removes the
   Approve and Reject actions block, names no approver, and shows a cancelled
   context line stating that the request was cancelled by the requester (with
   the cancellation time rendered via Slack's date token from the existing
   `Decided` field when readable, omitting the ` on ...` clause when absent,
   matching ADR 0179's time rule).
3. Reuse the existing card-settlement wire and store with no new field on
   `SettledOutcome` (`packages/channel-protocol/src/channel_protocol/reply.py`),
   preserving strict wire compatibility for out-of-process adapters. The worker
   emits `ReplyUpdate` targeting the stored card reference in `ApprovalCardStore`
   with `SettledOutcome(requested_by=ref.requested_by, decision="cancelled",
   resolver=None, note=None)` and the `Decided` field in
   `OutboundMessage.fields`.
4. Extend both worker settlement entry points in
   `apps/worker/src/curie_worker/kernel/approval.py`: `_finalize_settled_card`
   (including `_settled_outcome`, which currently accepts only `approved` and
   `rejected`) when the cancelled resume turn runs, and
   `_settle_if_decided_before_registration` when cancellation races card posting
   or ADR 0272 DM channel registration. `ApprovalCardStore.settle` starts the
   existing bounded 14-day terminal retention (ADR 0273 decision 4) before
   delivery and consumes the exact ref after confirmed edit.
5. Route `settled.decision == "cancelled"` in
   `packages/channel-gateway/src/curie_channel_gateway/slack/slack_sink.py` to
   `cancelled_approval_card`. `packages/channel-gateway/src/curie_channel_gateway/mail/adapter.py::settle_approval_card`
   already renders `"This request was cancelled."` when `decision="cancelled"`
   and `resolver=None`. Add an explicit `decision == "cancelled"` branch in
   `adapters/discord/src/curie_discord_adapter/egress.py` so it renders
   `"Cancelled by the requester."` instead of falling back to
   `"an authorized operator"`.
6. When a stale Slack click races card settlement and receives HTTP 409 for a
   cancelled approval, the dispatcher's refresh path
   (`packages/channel-gateway/src/curie_channel_gateway/slack/approval_actions.py`)
   strips the actions block and stamps the `Cancelled` outcome without naming an
   approver.

### 4. Wake the parked session and refuse automatic re-raise

`@spec CONNECTOR-APPROVAL-CANCEL-4`

Cancelling a pending approval wakes the suspended session with a distinct
platform-authored turn and blocks the woken agent from automatically re-raising
the same withdrawn request.

1. Add `build_cancelled_resume_turn(approval: Approval) -> QueuedTurn` in
   `apps/api/src/curie_api/resumequeue.py` and register
   `ApprovalStatus.cancelled` in `resume_turn_for`.
2. Reuse the frozen deterministic `resume_event_id(approval.id)`
   (`approval-<id>-resolved`) so worker done-marker dedupe,
   `_is_approval_resume`, `_approval_id_from_resume_event`, dead-letter
   reopening, and the re-raise chain walk work without forking the key.
3. Set `author = "system"` (matching `build_expiry_resume_turn`) and keep
   `Approval.resolved_by` empty (`None`) and `Approval.resolution_note` empty
   (`None`). On HTTP-selected rows, `HttpResumeOwner._publication` sets
   `author_principal` from the verified original invoker, never from
   `resolved_by` or `"system"`.
4. Start the platform-authored turn text with a new prefix
   `[approval cancelled]`, separate from `[approval resolved]` and
   `[approval expired]`. The text states that the requester withdrew the
   request `"<summary>"`, that it was cancelled, and that the gated action must
   not be performed, and instructs the agent to acknowledge the withdrawal and
   stop without performing the gated action. Never interpolate connector-supplied
   or requester-supplied free text into this message.
5. Extend `apps/api/src/curie_api/crud/approvals.py::approval_display_requester`
   to treat `ApprovalStatus.cancelled` alongside `ApprovalStatus.expired` as
   carrying `expected_actor = "system"`.
6. Extend the re-raise guard in
   `apps/api/src/curie_api/crud/approvals.py::find_rejected_reraise` (invoked by
   both `apps/api/src/curie_api/routers/approvals.py::create_approval` and
   `apps/api/src/curie_api/identity/http_approval.py::create_http_approval`) so
   the backward walk over `parse_resume_event_id(dedupe_key)` matches
   `prior.status in (ApprovalStatus.rejected, ApprovalStatus.cancelled)` when
   `_same_approval(prior, data)` holds:
   1. An automatic re-raise of the same withdrawn request during the
      `[approval cancelled]` resume turn (or a chain of platform-authored resume
      turns with no human turn in between) is refused with HTTP 409 and audited
      on the cancelled record with `action = "reraise_refused"` and a
      cancellation-specific reason and message (never stating that an approver
      rejected it).
   2. A new person-started turn carries a non-resume `event_id`, so
      `parse_resume_event_id` returns `None` immediately and the person-started
      turn may raise approval for the same action again with a fresh ticket.

## Realizing code paths and required evidence

The proposed realizing owners are:

1. `apps/api/src/curie_api/models.py` (`ApprovalStatus.cancelled`),
   `apps/api/src/curie_api/schemas/connectors.py` (strict cancel request and
   closed status response), `apps/api/src/curie_api/routers/connector_proofs.py`
   (`POST /v1/connector-proofs/approval-cancel`), and a sealing cancel helper in
   `apps/api/src/curie_api/identity/http_approval.py`.
2. `apps/api/src/curie_api/resumequeue.py` (`build_cancelled_resume_turn`,
   `resume_turn_for`), `apps/api/src/curie_api/crud/approvals.py`
   (`_RESUMABLE_STATUSES`, `approval_display_requester`, re-raise guard),
   `apps/api/src/curie_api/identity/http_resume_publication.py` (`_RESUMABLE`),
   `apps/api/src/curie_api/identity/http_approval.py` and
   `apps/api/src/curie_api/routers/approvals.py` (409 handling for late clicks
   and cancelled re-raise refusal).
3. `packages/curie-internal/src/curie_internal/identity_approval.py` (continuity
   and creation/registration status literals).
4. `apps/worker/src/curie_connector_proxy/server.py` (loopback
   `POST /_curie/approval-cancel`), `apps/worker/src/curie_worker/binding.py`
   (`_approval_decision_from_row`), and
   `apps/worker/src/curie_worker/kernel/approval.py` (`_settled_outcome`,
   `_finalize_settled_card`, `_settle_if_decided_before_registration`).
5. `packages/channel-gateway/src/curie_channel_gateway/slack/approval_actions.py`
   (`_SETTLED_CARD_HEADERS`, 409 cancelled refresh),
   `packages/channel-gateway/src/curie_channel_gateway/slack/blocks.py`
   (`cancelled_approval_card`),
   `packages/channel-gateway/src/curie_channel_gateway/slack/slack_sink.py`, and
   `adapters/discord/src/curie_discord_adapter/egress.py`.
6. Regenerated `apps/api/openapi.json` and `apps/ui/src/api/generated.ts`,
   `apps/ui/src/views/obs/RealApprovals.tsx` (status filter and chip), and
   `cli/src/guide.rs` (documenting `[approval cancelled]`).

At implementation, verify through real API, Postgres, Valkey, caller-proxy, and
worker boundaries:

1. Valid HTTPS proxy-authenticated cancellation of a connector's own pending
   dynamic approval transitions it to `cancelled`, clears `next_remind_at`,
   leaves `resolved_by` null, reseals `identity_context`, records the
   `cancelled` audit entry, and returns 200 with closed JSON and
   `Cache-Control: no-store`. Repeating the same cancel call is idempotent (200,
   no duplicate audit row or wake).
2. Missing, invalid, or cleartext proxy auth is refused (403 `https_required` or
   401 `invalid_proxy_auth`); non-loopback requests to
   `POST /_curie/approval-cancel` on the caller proxy are refused; unknown
   nonces, ordinary approvals, another agent's nonce, and another connector's
   nonce on the same agent all return 404 `approval_not_found`.
3. Racing cancellation against approval, rejection, and deadline expiry yields
   exactly one terminal outcome under the row lock: a cancel that loses to
   `approved`, `rejected`, or `expired` returns 409 with that terminal status
   and never overwrites it; a late click on a cancelled approval returns 409
   with a cancelled detail (never `"already resolved by None"` and never 410),
   refreshes the card, and mints no grant.
4. The cancelled resume turn wakes the parked session with `[approval cancelled]`,
   `author = "system"`, no execution grant, and settles the remembered Slack
   card (including an ADR 0272 approver DM card and the late-registration race)
   to header `Cancelled`, buttons removed, and no approver named.
5. An automatic re-raise of the same withdrawn request during the cancelled
   resume turn is refused with 409 and audited as `reraise_refused` without
   naming a rejecting approver; a new person-started turn in the same thread can
   raise a fresh approval for the same tool and succeed.

## Consequences

1. Withdrawn requests stop showing live Approve and Reject buttons (including in
   ADR 0272 approver DMs), stop generating ADR 0273 reminders, and wake the
   parked session so the conversation closes cleanly without waiting for an
   approver or an SLA timeout.
2. The audit trail, console, and #6123 status reads cleanly distinguish
   requester withdrawal (`cancelled`, empty `resolved_by`) from an approver's
   negative decision (`rejected`) and a deadline lapse (`expired`).
3. No frozen contract (`packages/aci-protocol`, `packages/plugin-format`, or new
   fields on `channel_protocol.SettledOutcome`) and no database migration are
   required.
4. Because card settlement rides the existing resume wake and post-registration
   check (same as expiry under ADR 0179 and ADR 0273), if a cancelled row's
   resume wake cannot be published (for example, the original invoker's HTTP
   identity was revoked), the card stays unedited until the wake succeeds or a
   stale click triggers the 409 card refresh.
5. Rolling upgrade order matters: deploy the updated API, worker, Slack gateway,
   and Discord adapter before connectors begin calling
   `POST /_curie/approval-cancel`, because older continuity readers and card
   renderers do not recognize `"cancelled"`.

## Alternatives considered and rejected

1. **Map requester withdrawal to `rejected`.** Rejected because `rejected`
   records an authenticated approver's negative decision under ADR 0106;
   overloading it corrupts the audit trail, forces a fictional `resolved_by` or
   breaks approver-named card rendering, and misleads #6123 status consumers
   about whether an approver denied the request.
2. **Map requester withdrawal to `expired`.** Rejected because `expired` records
   an unanswered route deadline under ADR 0273; overloading it misstates why the
   request ended, bypasses the re-raise guard (expired approvals do not refuse
   automatic re-raise), and triggers timeout handling instead of withdrawal
   handling in the resumed turn.
3. **Platform-side withdraw (let the requester or Slack UI cancel directly in
   Curie without the connector).** Rejected because the connector owns the
   business request lifecycle and its durable ledger; a platform-only cancel
   would desynchronize Curie from the connector's ledger and require Curie to
   encode connector-specific withdrawal rules.

## ADR 0045 back-links on acceptance

Keep ADR 0179 `Accepted` and preserve its body. On acceptance of ADR 0303, add a
partial-amendment back-link after ADR 0179's status line:

1. ADR 0179 decision 1: ADR 0303 adds `Cancelled` as a fourth settled-card
   outcome beside `Approved`, `Rejected`, and `Expired`, removing the actions
   block and naming no approver.
