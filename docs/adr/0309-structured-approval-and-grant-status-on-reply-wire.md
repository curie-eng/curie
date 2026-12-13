# 309. Structured approval and grant status on the reply wire

Date: 2026-12-13

Status: Accepted

## Context

Channel adapters built on [ADR-0020](0020-message-port-rendering-free-channel-interface.md) and [ADR-0096](0096-one-neutral-channel-port-across-ingress-and-egress.md) receive turn output over the neutral reply wire (`packages/channel-protocol/src/channel_protocol/reply.py`). Reply wire `1.5` (`PENDING_APPROVAL_REPLY_WIRE_VERSION`) added an opt-in `pending_approval_id` field on the paused `ReplyUpdate` when `agent_channels.reply_wire_version` is `"1.5"` (migration `0210_channel_reply_wire_version.py`).

For a web chat channel adapter, `pending_approval_id` alone is not enough to render approval or access-grant state:

1. When an approval is resolved, withdrawn, or expired, or when a downstream grant is applied, revoked, expired, or fails, the adapter receives only model-authored or platform-authored prose on the resume turn (or nothing at all if the grant changes after the turn completes).
2. `SettledOutcome` on `ReplyUpdate` is emitted only to the approval card's destination (such as a Slack policy channel or an approver DM under [ADR-0272](0272-approver-dm-delivery-uses-one-selected-recipient.md)), not to the requesting channel's reply path when the card is routed elsewhere, and it models card settlement rather than grant lifecycle transitions.
3. Adapters cannot render structured status badges, approver attribution, or grant details (resource, level, duration, request id) without fragile prose parsing or out-of-band API polling.

Supporting structured status updates also changes the channel port contract: grant transitions (`applied`, `revoked`, `expired`, `failed`) and asynchronous approval withdrawals can occur after `TurnCompleted` has already closed the turn's initial reply stream.

## Decision

Introduce opt-in reply wire `"1.6"` (`APPROVAL_STATUS_REPLY_WIRE_VERSION`) with an additive structured `approval_status` payload on `ReplyUpdate`.

### 1. Opt-in via `agent_channels.reply_wire_version`

1. Widen the database check constraint `agent_channels_reply_wire_version_ck` (from migration `0210_channel_reply_wire_version.py`) to allow `NULL`, `'1.5'`, or `'1.6'`.
2. Widen `ChannelBindingWrite.reply_wire_version` in `apps/api/src/curie_api/schemas/channels.py` to `Literal["1.5", "1.6"] | None = None`.
3. Adapters that keep `reply_wire_version` as `NULL` or `"1.5"` never receive `"1.6"` payloads or `approval_status` fields. Because `channel_protocol` models use `extra="forbid"`, omitting absent fields preserves strict backward compatibility for `1.0` through `1.5` adapters.

### 2. Wire shape and `ReplyUpdate` rules

Add `ApprovalStatusUpdate` to `packages/channel-protocol/src/channel_protocol/reply.py` and an optional `approval_status: ApprovalStatusUpdate | None = None` field on `ReplyUpdate`, omitted when `None`:

1. `approval_id: str` (the durable `Approval.id`, matching `pending_approval_id` when present).
2. `request_id: str | None = None` (correlation id for the underlying request or ticket, when distinct or supplied).
3. `approval_state: Literal["pending", "approved", "rejected", "withdrawn", "expired"]`.
4. `grant_state: Literal["applied", "revoked", "expired", "failed"] | None = None`.
5. `approver_display_name: str | None = None`.
6. `resource: str | None = None`.
7. `level: str | None = None`.
8. `duration: str | None = None`.
9. `sequence: int` (strictly positive integer starting at `1`, monotonically incremented per durable transition of that approval).

Two valid `1.6` `ReplyUpdate` forms exist:

1. **Pause-notice form**: emitted at approval pause alongside `text` (and optional `text_mode="plain"` and `plain_notice`) and `pending_approval_id`, carrying `approval_status` with `approval_state="pending"` and `sequence=1`.
2. **Status-only form**: emitted on any subsequent state transition, carrying `version="1.6"`, a platform-minted `delivery_id`, and `approval_status` with `sequence >= 2`, and carrying no `text`, `message`, `settled`, `nav`, `progress`, `text_mode`, or `message_mode`. Adapters on `1.6` branch on `approval_status` first (mirroring `progress` in `1.1`) so a status-only update never overwrites or clears buffered answer text.

### 3. Ordering, post-turn updates, idempotency, and redelivery

1. **Post-turn updates**: A `1.6` binding may receive status-only `ReplyUpdate` events for a `conversation_id` and `reply_ref` after `TurnCompleted` has been delivered (for example, when a grant is applied, revoked, expired, or fails after the resume turn finishes). Adapters opting into `"1.6"` must accept `approval_status` updates on completed turns without reopening turn streaming.
2. **Idempotency**: Every status-only `ReplyUpdate` carries a `delivery_id` UUID minted once per durable state transition. Retries of an ambiguous delivery carry the same `delivery_id`, so adapters dedupe on `delivery_id` and return `200` with `{}` (or the prior `ReplyAck`).
3. **Out-of-order protection**: Concurrent or delayed deliveries may arrive out of order. Adapters order updates per `approval_id` by `sequence` and ignore any update with `sequence <= last_seen_sequence`.

### 4. Component emission ownership

1. **Approval creation (`pending`)**: `curie_worker` (`apps/worker/src/curie_worker/kernel/approval.py`) emits the initial `approval_status` (`approval_state="pending"`, `sequence=1`) on the pause `ReplyUpdate` when the route's `reply_wire_version == "1.6"`.
2. **Approval resolution (`approved`, `rejected`), withdrawal (`withdrawn`), and expiry (`expired`)**: `curie_api` owns every `Approval` state transition (`apps/api/src/curie_api/routers/approvals.py`, `apps/api/src/curie_api/identity/http_approval_answer.py`, `apps/api/src/curie_api/sweeper.py`, and connector cancellation). In the same transaction that commits the status change, `curie_api` records the next monotonic `sequence`, a stable `delivery_id`, and the status payload in a durable outbox row, and enqueues delivery to `curie_worker`.
3. **Grant lifecycle (`applied`, `revoked`, `expired`, `failed`)**: When a connector or platform execution applies, revokes, expires, or fails a grant, it reports the transition to an authenticated `curie_api` endpoint, which persists the outbox row with the next `sequence` and `delivery_id` and enqueues delivery to `curie_worker`.
4. **Authenticated egress**: `curie_worker` (`ReplySinkRouter` and `HttpReplyAdapter` in `apps/worker/src/curie_worker/reply_sink.py` and `packages/channel-gateway/src/curie_channel_gateway/reply_transport.py`) remains the sole holder of `CURIE_ADAPTER_CREDENTIALS` and delivers every `"1.6"` `ReplyUpdate` to the stored `TargetRoute` (`reply_kind`, `reply_channel`, `reply_endpoint`, `reply_adapter`).

### 5. Tenant and authorization boundary

1. **Scoped delivery**: Status updates are delivered only to the originating turn's stored `AgentChannel` route (`reply_kind`, `reply_channel`, `reply_endpoint`, `reply_adapter`) and only when that binding opted into `"1.6"`. `TargetRoute` never appears on the wire.
2. **Connector authentication**: Any connector-reported withdrawal or grant-status transition authenticates via `X-Curie-Connector-Proxy-Auth` (per [ADR-0297](0297-connectors-verify-the-caller-and-the-human-decision.md)) and is scoped strictly to the registration's `agent_id`, `tenant_id`, and `connector` name; a connector cannot emit status updates for another agent or tenant.
3. **Display-only payload**: `ApprovalStatusUpdate` carries no authority, credentials, tokens, internal principal IDs, raw `granted_arguments`, or `identity_context`. `approver_display_name` is populated only from the resolved approver's display name on `approved` or `rejected` (never `resolution_note` unless separately authorized, and `None` on `pending`, `withdrawn`, and `expired`).

## Alternatives considered

1. **Have the web chat channel adapter poll `GET /approvals/{id}`**. Rejected. It requires the adapter to hold approval-read API credentials across the full pending and grant lifetime, misses post-approval grant transitions (`applied`, `revoked`, `expired`, `failed`), and cannot push updates to the channel turn.
2. **Reuse `SettledOutcome` (`ReplyUpdate.settled`)**. Rejected. `settled` is emitted only to the approval card's channel (often a Slack policy channel or approver DM rather than the requesting channel), carries card-replacement semantics, and cannot represent `pending`, `withdrawn`, or post-turn `grant_state` without breaking `1.0` to `1.5` card renderers.
3. **Parse prose or overload `curie_progress` (`ProgressCard`)**. Rejected. Prose is fragile and model-authored, and `ProgressCard` is model-driven task progress with a fixed state enum rather than authoritative approval or grant state.
4. **Have `curie_api` POST directly to adapter endpoints**. Rejected. `curie_api` does not hold `CURIE_ADAPTER_CREDENTIALS`; `curie_worker` is the single authenticated egress boundary under [ADR-0096](0096-one-neutral-channel-port-across-ingress-and-egress.md).
5. **Add `approval_status` to reply wire `1.5` without a new version**. Rejected. `channel_protocol` models forbid extra fields (`extra="forbid"`), so unversioned additions would break `1.5` adapters.

## Consequences

1. Web chat channel adapters opting into `reply_wire_version = "1.6"` can render live approval and grant state without prose parsing or API polling.
2. Existing `1.0` through `1.5` adapters and bindings with `reply_wire_version` unset or `"1.5"` are unaffected.
3. A dedicated outbox and worker delivery path ensures `curie_api` never needs adapter egress secrets and guarantees at-least-once, idempotent (`delivery_id`), and sequence-ordered (`sequence`) status delivery even after `TurnCompleted`.
