"""The channel ingress API (ADR-0096 phase 2, #1459).

Channel endpoints and their request/response models live here rather than
in ``schemas.channels``:

- ``POST /channels/token`` (platform key, or an adapter principal serving the
  binding, ADR-0154) mints a ``chn`` token over a binding ROW's id plus a
  bumped generation, so an ingress adapter holds a credential scoped to
  exactly one binding instead of the platform key, and a remint revokes the
  token it replaces.
- ``POST /channels/turns`` (platform key OR a ``chn`` token) enqueues a
  ``QueuedTurn`` for the binding named in the BODY, once the binding's caller
  list (ADR 0175) admits the turn's author; a refused author is a 403.
- ``POST /channels/admission`` (platform key only) answers the same admission
  question for the Slack dispatcher, which has no database of its own.

``POST /channels/turns/admission`` checks a receiver-signed turn using the same
channel credential and HTTP identity admission as enqueue, without claiming or
enqueueing it. Declared test drivers use it before their ping or turn budget.

**Kind and address ride in the BODY, not the path.** An address is an opaque
routing key matched on equality; it may contain ``@``, ``.``, ``/``, ``?`` or
``#``, and a path segment silently 404s on the ``/`` case instead of failing
loudly.

**``X-API-Key``, not ``Authorization: Bearer``.** Every authenticated router in
this API reads ``X-API-Key`` (``auth.py``); one header, one parser, and the
wrong one is simply absent.

**The platform mints the turn; the request never routes itself.** ``kind``,
``endpoint`` and ``adapter`` come from the binding row loaded during token
validation, never from the request body (plan D4.1). Accepting an endpoint from
the wire would let one token point the platform's AUTHENTICATED egress at any
URL, which is credential capture rather than merely SSRF.
"""

from __future__ import annotations

import logging
import secrets
import time
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Any
from urllib.parse import urlsplit

import redis.asyncio as redis
from aci_protocol import (
    STREAM_PAYLOAD_FIELD,
    Attachment,
    QueuedTurn,
    ReplyHandle,
    TurnSource,
)
from curie_internal.keyspace import CHANNEL_KEY_PREFIX
from curie_telemetry import (
    TRACEPARENT_STREAM_FIELD,
    inject_trace_context,
    operation_span,
    record_metric,
)
from fastapi import (
    APIRouter,
    Depends,
    Header,
    HTTPException,
    Request,
    Response,
    status,
)
from fastapi.exceptions import RequestValidationError
from opentelemetry.trace import SpanKind, StatusCode
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from curie_api.crud import channels as crud_channels

# The API's Valkey client is built without `decode_responses`, so values come
# back as bytes; `text` is the package's named, documented decode for exactly
# that, and this router is not the place for a seventh copy of the expression.
from curie_api.graveyardwatcher import text
from curie_api.schemas.channels import ChannelBinding

from .. import (
    adapter_principal,
    admission,
    channel_token,
    identity_audit,
    identity_fence,
    team_authorization,
)
from ..admission import AdmissionDecision
from ..approval_auth import PlatformOrAdapter, platform_key_or_adapter
from ..auth import (
    require_api_key,
    require_non_principal_administrator,
    require_platform_key,
    verify_platform_key,
)
from ..channel_token import CHANNEL_ENQUEUE_SCOPE
from ..config import get_settings
from ..delivery import (
    DeliveryGuardRefusal,
    backlog_reservation,
    claim_delivery,
    duplicate_stream_id,
    enqueue_owned,
    read_identity_delivery_receipt_with_slot,
    settle_failed_delivery,
    sha16,
    take_backlog_slot,
)
from ..deps import SessionDep
from ..factory_slack import mapped_slack_root
from ..identity import connect
from ..identity.http_invocation import (
    binding_requires_http_identity,
    current_http_invocation,
    enforce_expected_identity,
)
from ..identity.slack import SlackEvidence
from ..models import AgentChannel
from ..wirebody import read_bounded_body
from .identity_connect import public_api_prefix

if TYPE_CHECKING:
    from ..identity.http_invocation import CurrentHttpInvocation

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/channels", tags=["channels"])

# The kind whose reply route is legitimately implicit: Slack replies go through
# the worker's CONFIGURED Slack origin (a wire-supplied endpoint would hand the
# bot token to whatever URL a turn named), so an unset endpoint/adapter pair is
# COMPLETE for `slack` and half-configured for anything else.
_IMPLICIT_ROUTE_KIND = "slack"

# The one detail string every ingress auth failure returns, identical for "no
# credential" and "wrong credential" -- the same string `require_state_access`
# uses. A caller that can tell the two apart (or spot a stale generation) can
# enumerate live bindings and probe rebinds.
_AUTH_DETAIL = "missing or invalid credential"

# The delivery claim key, per BINDING and delivery: `event_id` is derived from
# `(channel_id, delivery_id)` and never `delivery_id` alone, so two adapters
# sharing an upstream id space -- two AgentMail inboxes, two webhook sources --
# cannot swallow each other's turns (E16).

# The 403 a refused caller earns at the channel port (ADR 0175 decision 2). The
# adapter has already proved it speaks for this binding, so saying "refused"
# reveals nothing it did not know; the detail names no list entry and no
# message content.
#
# The detail is a stable machine-readable CODE, not a sentence, because it is
# the one thing an adapter settles on: a 403 carrying exactly this detail is
# final, and any other 403 (a proxy, a firewall, a future authorization check
# on this route) stays retryable, so infrastructure in front of the API can
# never make an adapter drop mail for good. A body code rather than a header,
# because the refusal and its marker then travel as one JSON document that no
# intermediary adds on its own, and a proxy that rewrites the body fails safe
# (the adapter retries). Frozen with the mail adapter's reader in
# `tests/vectors/channel-port-refusal.json`.
CALLER_NOT_ALLOWED_DETAIL = "caller_not_allowed"

# The bound on how many ids one admission question may carry. The dispatcher
# sends at most two (a sender plus the bot id that posted as it); the headroom
# is for a future channel, and the cap keeps one request from making the check
# walk an arbitrarily long list.
_MAX_ADMISSION_CALLERS = 10


# --- request/response models --------------------------------------------------


class ChannelTokenRequest(ChannelBinding):
    """Mint request: the binding pair to scope the token to, plus its lifetime.

    Subclasses `ChannelBinding` so the SAME `validate_channel_binding` the
    agents API runs judges the pair here (E11). Two write paths cannot drift
    into two rules -- that drift is how #143 happened -- and an operator reads
    the identical message from either endpoint.
    """

    # An hour by default; a week is the ceiling. The TTL and the generation are
    # the only two things standing in for the revocation list phase 2
    # deliberately does not build, so an unbounded lifetime would remove one of
    # them. Minting itself is a rotation write: it bumps generation so a remint
    # revokes the token it replaces (#2379).
    ttl_s: int = Field(default=3600, gt=0, le=604800)

    # The route's IDENTITY half (ADR-0168 decision 3), optional so every
    # caller that predates it -- CLI, UI, the e2e proof -- keeps minting
    # exactly as before: an omission resolves through `route_identity` to the
    # default Slack identity, or to a non-Slack pair's one route; a pair
    # holding several answers 409 (`crud.channels.AmbiguousRoute`). Not validated as a slug here the
    # way `ChannelBindingWrite.adapter` is: this field NAMES a route to look
    # up, it never gets written to one, so there is no config-map-key shape
    # for a caller-supplied value to violate.
    adapter: str | None = None


class ChannelTokenOut(BaseModel):
    token: str


class TurnIn(ChannelBinding):
    """One inbound delivery, as the adapter presents it.

    `extra="ignore"`, unlike its parent: the body deliberately does NOT model
    `endpoint` or `adapter` (plan D4.1), and naming them must CHANGE NOTHING
    rather than 422 -- the fields are simply not part of what a caller gets a
    say in. The platform reads both from the binding row.

    `delivery_id` is the adapter's own stable upstream identifier (AgentMail's
    `message_id`, a webhook's delivery id). The platform derives `event_id` from
    it deterministically, so an adapter that never saw the response converges by
    retrying rather than by enqueuing a second turn.

    `attachments` are references, never bytes (ADR-0153 decision 1). Each `id`
    is the adapter's own, and the worker asks that adapter for the file. The
    empty default keeps a body from an adapter that predates the field valid.
    The field has to be modelled: `extra="ignore"` would otherwise accept the
    key and drop it.
    """

    model_config = ConfigDict(extra="ignore", from_attributes=True)

    delivery_id: str
    conversation_id: str
    author: str
    text: str
    reply_ref: str
    attachments: list[Attachment] = []


class AdmissionIn(ChannelBinding):
    """One admission question from the Slack dispatcher (ADR 0175 decision 2).

    Subclasses `ChannelBinding` so the route pair is judged by the same
    `validate_channel_binding` every other binding surface runs. `adapter`
    names the identity half of the route (ADR-0168 decision 3), resolved
    exactly as `POST /channels/token` resolves it: omitted means the default
    Slack identity. `callers` is every id the channel reports for the caller;
    any one of them on the list admits.
    """

    adapter: str | None = None
    callers: list[Annotated[str, Field(max_length=256)]] = Field(
        default_factory=list, max_length=_MAX_ADMISSION_CALLERS
    )
    slack: SlackEvidence | None = None


class AdmissionOut(BaseModel):
    """The admission answer.

    `restricted` says whether the route carries a list at all, so the
    dispatcher can cache an unrestricted route as open to every caller and ask
    again only when that entry expires.
    """

    allowed: bool
    restricted: bool
    # Whether ANY binding on this install carries a list. The dispatcher
    # remembers it for the same stale window as every other answer, so a cold
    # miss during an outage on an install with no list anywhere is admitted:
    # a list that does not exist cannot refuse anyone.
    install_restricted: bool
    connect_url: str | None = None


class TurnAccepted(BaseModel):
    """The ingress receipt. `duplicate` says whether THIS request enqueued.

    `stream_id` is None only while another request holds the claim and has not
    enqueued yet (the 202 case): there is no id to hand back yet, and the
    adapter's retry loop already knows what "come back" means.
    """

    event_id: str
    stream_id: str | None
    duplicate: bool
    # @spec HTTP-INVOCATION-EXECUTION-27: on a duplicate, the reply slot the accepted
    # turn's receipt retains. Serialized only when set, so a caller that submits no
    # slot keeps reading the three-field receipt.
    reply_ref: str | None = None
    # Display and correlation for the adapter that just admitted the turn.
    # Set only from an open HTTP identity invocation, and omitted otherwise.
    # Never authority: resolve and resume keep ignoring a caller-supplied principal.
    tenant_id: str | None = None
    subject: str | None = None
    principal_id: str | None = None


# --- shared helpers -----------------------------------------------------------


def _parse_turn(raw: bytes) -> TurnIn:
    """Validate the raw body as a `TurnIn`, reporting failures as FastAPI would.

    The handler reads the body itself (the size bound has to run before anything
    else touches it), so this restores the 422 an ordinary body parameter would
    have produced -- same `loc`, same message text, which is what lets T-C7
    compare the ingress's validation messages against the agents API's.
    """

    try:
        return TurnIn.model_validate_json(raw)
    except ValidationError as exc:
        raise RequestValidationError(
            [
                {**error, "loc": ("body", *error.get("loc", ()))}
                for error in exc.errors(
                    include_url=False, include_context=False, include_input=False
                )
            ]
        ) from exc


async def _resolve_binding(
    session: Any, kind: str, adapter: str | None, address: str
) -> AgentChannel | None:
    """The binding row for one `(kind, adapter, address)` route, or None.

    The kind too, never the address alone: one address can be bound under two
    kinds, and resolving on the address would let one kind's adapter reach the
    other kind's agent. Delegates to `crud.channels.binding_for_route` (ADR-0168
    decision 3), which narrows to `adapter`'s RESOLVED identity -- an omitted
    Slack adapter still means the default app -- and answers a pair holding
    several routes under an omitted non-Slack adapter with a 409 here.
    """

    try:
        return await crud_channels.binding_for_route(
            session, kind, adapter, address, tenant_id=None
        )
    except crud_channels.AmbiguousRoute as exc:
        raise _ambiguous(exc) from exc


def _ambiguous(exc: crud_channels.AmbiguousRoute) -> HTTPException:
    return HTTPException(status.HTTP_409_CONFLICT, str(exc))


def _route_is_configured(row: AgentChannel) -> bool:
    """Whether this binding can actually deliver a reply.

    `slack` needs no per-binding route (D4.4): the worker's configured Slack
    origin is what actually delivers, and a Slack row carries its identity and
    no endpoint, so it is answered by kind and never reaches the test below.
    Every other kind needs both halves, and the DB CHECK guarantees they are
    both-or-neither, so testing one of them would be enough -- both are tested
    because the guarantee is the database's, not this function's.
    """

    if row.kind == _IMPLICIT_ROUTE_KIND:
        return True
    return row.endpoint is not None and row.adapter is not None


def _unroutable(kind: str, address: str) -> HTTPException:
    """E17's refusal, in ONE place because BOTH endpoints owe it.

    Refusing at the mint closes only the token-bearing path: the platform key is
    accepted at the ingress by design, so a first-party caller could otherwise
    post a turn for a route-less non-`slack` binding and have it enqueued with
    `endpoint=None, adapter=None`, fail closed in the worker's reply sink, and
    escalate to a human far from the request that caused it -- the mid-turn
    failure E17 exists to prevent. One rule, one message, stated once.
    """

    return HTTPException(
        status.HTTP_409_CONFLICT,
        f"the binding for kind {kind!r} at address {address!r} has no reply "
        "route: set its endpoint and adapter before minting a token for it or "
        "posting turns to it, or its turns would be enqueued with nowhere to "
        "reply and no credential to reply with. Send them on "
        "PATCH /agents/{agent_id}/channels, selecting this binding with "
        f"?kind={kind}&address={address} -- or on POST /agents/{{agent_id}}"
        "/channels when adding the binding. The agent-level `channel` field is "
        "retired and rejects a binding write.",
    )


# --- POST /channels/token -----------------------------------------------------


@router.post("/token", response_model=ChannelTokenOut)
async def mint_channel_token(
    data: ChannelTokenRequest,
    session: SessionDep,
    caller: Annotated[
        PlatformOrAdapter,
        Depends(platform_key_or_adapter(adapter_principal.SCOPE_CHANNELS_TOKEN)),
    ],
) -> ChannelTokenOut:
    """Mint a `chn` token for one binding (platform key or adapter principal).

    Never a `chn` token: it does exactly one thing, enqueue for the binding in
    its claims. If it could mint, a compromised adapter would defeat both the
    TTL and the generation -- the only two things standing in for a revocation
    list. An adapter principal (ADR-0154) may mint only for a binding in its own
    set, so a compromised adapter renews its own binding's token and nothing
    else, under the same cap and the same generation bump.

    The token claims the ROW's id and the generation this mint stamps. Minting
    is a rotation write: it bumps the row under `FOR UPDATE` and signs the NEW
    value, so a remint revokes the token it replaces (#2379). The token also
    dies when the pair is deleted and recreated (a new row id) and when the
    binding is re-pointed or merely re-asserted (another bump).
    """

    adapter = caller.adapter
    if adapter is not None:
        # Decide served vs unknown on an UNLOCKED read first: an adapter must
        # never take `FOR UPDATE` on a row it does not serve, and unknown vs
        # unserved must read identically (same detail, same lack of a lock) so
        # an adapter cannot probe which pairs are bound outside its own set.
        # Selected by the TRIPLE (`data.adapter`, ADR-0168 decision 3), not
        # only the pair: an omitted `data.adapter` still resolves to the
        # default Slack identity through `route_identity`, so an unchanged
        # caller keeps naming the same row it always did. An ambiguous pair
        # names no single binding, and answering its 409 here would tell a
        # principal serving neither route how many the pair holds, so it
        # reads as unserved too.
        try:
            unlocked_row = await crud_channels.binding_for_route(
                session, data.kind, data.adapter, data.address, tenant_id=None
            )
        except crud_channels.AmbiguousRoute:
            unlocked_row = None
        if unlocked_row is None or unlocked_row.id not in adapter.bindings:
            raise HTTPException(
                status.HTTP_403_FORBIDDEN, "adapter principal does not serve this binding"
            )

    # Locked, not the unlocked `_resolve_binding` the ingress uses: two concurrent
    # mints that both read N and both write N+1 would stamp the same generation
    # on two tokens, and neither rotation would revoke the other. `populate_existing`
    # is the same load-bearing choice as `crud.channels.lock_agent_bindings`. Only reached
    # for a row the adapter (or the platform key) actually serves.
    try:
        row = await crud_channels.binding_for_route(
            session,
            data.kind,
            data.adapter,
            data.address,
            for_update=True,
            tenant_id=caller.tenant_id,
        )
    except crud_channels.AmbiguousRoute as exc:
        raise _ambiguous(exc) from exc
    if row is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"no agent is bound to channel kind {data.kind!r} at address "
            f"{data.address!r}; bind one before minting a token for it",
        )
    if not _route_is_configured(row):
        # E17: refuse at MINT time, so the operator error surfaces at bind time
        # rather than as a fail-closed escalation mid-turn, in the worker, far
        # from the request that caused it. `ingest_turn` raises the same refusal.
        raise _unroutable(data.kind, data.address)
    row.generation += 1
    token = channel_token.mint(
        get_settings().api_key,
        channel_id=str(row.id),
        generation=row.generation,
        scope=CHANNEL_ENQUEUE_SCOPE,
        exp=int(time.time()) + data.ttl_s,
    )
    await session.commit()
    if adapter is not None:
        # ADR-0154: the mint audit record (approval_audit is per-approval).
        logger.info(
            "channel token minted principal_kind=adapter subject=%s binding=%s",
            adapter.subject,
            row.id,
        )
    return ChannelTokenOut(token=token)


# --- POST /channels/turns -----------------------------------------------------


# Both names below are built from the SAME digest of the same `delivery_id`, so
# the handler hashes once and hands the digest to each: they name one delivery,
# and re-deriving it per name is work paid on every ingress request.
def _event_id(channel_id: uuid.UUID, digest: str) -> str:
    return f"chn-{channel_id}-{digest}"


def _claim_key(channel_id: uuid.UUID, digest: str) -> str:
    return f"{CHANNEL_KEY_PREFIX}:delivery:{channel_id}:{digest}"


def _verify_credential(x_api_key: str | None) -> channel_token.ChannelClaims | None:
    """The STATELESS half of the ingress 401 matrix: no row, no query, no I/O.

    The platform key first (operator/first-party), which authenticates on its own
    and carries no binding claim -- `None` is its "authenticated, nothing
    claimed". Else the header, if present at all, is verified as a `chn` token
    against the shared key: signature, scope and expiry are decidable without
    touching the database, so a caller holding no valid credential is refused
    BEFORE it can make the API query anything. Without that ordering a network
    attacker floods small well-formed bodies, each costing a binding lookup, and
    exhausts the database pool through a route that answers 401.

    Every failure -- absent header, malformed token, an expired token, a foreign
    key's signature, the wrong scope, the right token in the wrong header --
    raises the identical 401. `_authorize` decides the row-dependent half.
    """

    if verify_platform_key(x_api_key):
        return None
    if x_api_key is not None:
        claims = channel_token.verify_claims(
            x_api_key, get_settings().api_key, scope=CHANNEL_ENQUEUE_SCOPE
        )
        if claims is not None:
            return claims
    raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail=_AUTH_DETAIL)


def _authorize(claims: channel_token.ChannelClaims | None, row: AgentChannel | None) -> None:
    """The STATEFUL half: bind already-verified claims to the loaded row.

    A token names one binding ROW at one GENERATION, so a token for another
    binding, for a pair that resolves to nothing, or for a generation the row has
    moved past is refused here -- with the identical detail string the stateless
    half uses, because a caller that can tell "no credential" from "wrong
    binding" from "stale generation" can enumerate live bindings and probe
    rebinds. The platform key claims no binding and passes.
    """

    if claims is None:
        return
    if row is None or str(row.id) != claims.channel_id or row.generation != claims.generation:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail=_AUTH_DETAIL)


async def _claimed_row(
    session: Any, claims: channel_token.ChannelClaims, kind: str, address: str
) -> AgentChannel | None:
    """The row a verified `chn` claim names, if it is still the body's pair.

    None otherwise, which `_authorize` refuses with the identical 401: a caller
    must not learn whether its token's row moved, was deleted, or never
    matched the pair it posted to.
    """

    try:
        channel_id = uuid.UUID(claims.channel_id)
    except ValueError:
        return None
    row: AgentChannel | None = await session.get(AgentChannel, channel_id)
    if row is None or row.kind != kind or row.address != address:
        return None
    return row


def _record_refusal(
    row: AgentChannel,
    decision: AdmissionDecision,
    *,
    surface: str,
    level: int = logging.INFO,
) -> None:
    """Log one refused caller: the binding and the reason, never the message.

    The log line is what an operator greps when a listed person reports the bot
    is silent, so it names the binding row and the stable reason token. It never
    names the caller id or any of the message: a refused caller is by definition
    someone the operator did not expect, and their text is not ours to keep.

    Args:
        row: the binding the caller was refused on.
        decision: the refusal `admit` returned.
        surface: which endpoint refused, for the log line.
        level: the log level. The channel port logs at INFO, one line per
            refused delivery. The admission question logs at DEBUG: in a busy
            shared channel most callers may be unlisted, and the dispatcher's
            `curie.turn.refused` counter already counts every refusal.
    """

    logger.log(
        level,
        "caller refused surface=%s binding=%s kind=%s reason=%s",
        surface,
        row.id,
        row.kind,
        decision.reason.value,
    )


def _mint_turn(row: AgentChannel, body: TurnIn, event_id: str) -> QueuedTurn:
    """Build the `QueuedTurn` from the BINDING ROW plus the delivery's content.

    Three fields the request gets no say in: `kind` (the routing half),
    `endpoint` (where the reply goes) and `adapter` (whose credential
    authenticates it). This is the only mint site that produces non-Slack turns,
    so leaving `adapter` unset here would leave every production email turn
    without an egress-credential selector on the pre-resolution path.

    `event_id` is passed in rather than re-derived: the handler needs it before
    the claim (every duplicate answer carries it) and this turn must carry the
    identical one.
    """

    return QueuedTurn(
        event_id=event_id,
        conversation_id=body.conversation_id,
        author=body.author,
        text=body.text,
        # A channel-port turn is a PERSON writing on some transport (an email they
        # sent, a message they typed). The transport is `reply_handle.kind`; this
        # field is about who caused the turn, and the answer here is a human.
        # ADR-0079's hook ingress is a separate route and will say `WEBHOOK`.
        source=TurnSource.SLACK,
        # ADR-0153 decision 2: the field the Slack dispatcher fills, so both
        # ingress paths reach the same resolver.
        attachments=body.attachments,
        reply_handle=ReplyHandle(
            kind=row.kind,
            channel=row.address,
            placeholder=body.reply_ref,
            endpoint=row.endpoint,
            adapter=row.adapter,
        ),
        received_at=datetime.now(UTC).isoformat(),
    )


def _identity_echo(http_invocation: CurrentHttpInvocation | None) -> dict[str, str]:
    """Receipt fields from an open HTTP identity invocation, or nothing.

    Display and correlation only. ``subject`` is included only when the
    directory outcome is resolved, and ``principal_id`` only when a principal
    row was applied.
    """

    if http_invocation is None:
        return {}
    tenant_id, subject, principal_id = http_invocation.receipt_correlation()
    fields = {"tenant_id": tenant_id}
    if subject is not None:
        fields["subject"] = subject
    if principal_id is not None:
        fields["principal_id"] = principal_id
    return fields


async def _stored_identity_echo(
    client: Any,
    stream: str,
    current: str,
    http_invocation: CurrentHttpInvocation | None,
) -> dict[str, str]:
    """The identity sealed on the original turn, or nothing if it cannot be read.

    A pending claim has not sealed a turn yet. A readable stream entry is the
    original capsule, never the retry's fresh lookup.
    """

    if http_invocation is None or current.startswith("pending:"):
        return {}
    rows = await client.xrange(stream, min=current, max=current, count=1)
    if not rows:
        return {}
    fields = {text(name): value for name, value in (rows[0][1] or {}).items()}
    capsule = fields.get("curie_identity_context_v1")
    if capsule is None:
        return {}
    return http_invocation.sealed_receipt_identity(text(capsule))


def _enforce_signed_identity(current: Any) -> None:
    """Compare a signed expectation with the identity this lookup already resolved.

    The boundary has finished lookup. This does not look the subject up again.
    """
    enforce_expected_identity(current.verified_facts(), current.expected_resolved_identity())


def _duplicate(
    event_id: str,
    current: str,
    response: Response,
    *,
    reply_ref: str = "",
    identity: dict[str, str] | None = None,
) -> TurnAccepted:
    """Answer a delivery someone else owns, from what the claim key holds.

    The status and the None-vs-id decision live in `delivery.duplicate_stream_id`
    so the hook ingress cannot drift from them; only this route's receipt SHAPE
    is built here. A retained reply slot is named only beside a stream id
    (@spec HTTP-INVOCATION-EXECUTION-27).
    """

    fields = dict(identity or {})
    stream_id = duplicate_stream_id(current, response)
    if stream_id is not None and reply_ref:
        fields["reply_ref"] = reply_ref
    return TurnAccepted(event_id=event_id, stream_id=stream_id, duplicate=True, **fields)


@router.post("/turns/admission", status_code=204, response_class=Response)
async def check_receiver_admission(
    request: Request,
    x_api_key: Annotated[str | None, Header()] = None,
    x_curie_receiver_proof: Annotated[str | None, Header()] = None,
) -> Response:
    """Apply the turn's authenticated HTTP identity admission without claiming a delivery.

    ADR 0202 pings and bounded driver turns ask before any reply or budget write.
    The same receiver proof, channel credential and live authority checks as
    enqueue apply; no caller or directory decision is made by the gateway.
    """
    raw = await read_bounded_body(
        request, get_settings().channel_turn_max_body_bytes, subject="channel turn body",
    )
    body = _parse_turn(raw)
    if not x_api_key or not x_curie_receiver_proof:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid_http_receiver")
    try:
        async with current_http_invocation(
            request, body=body, submitted_bytes=raw,
            channel_credential=x_api_key, receiver_proof=x_curie_receiver_proof,
        ) as current:
            _enforce_signed_identity(current)
            return Response(status_code=204, headers={"Cache-Control": "private, no-store"})
    except DeliveryGuardRefusal:
        raise HTTPException(503, "identity_authority_unavailable") from None


# @spec COMMON-ADMISSION-EXTRACTION-1
# @spec COMMON-ADMISSION-EXTRACTION-3
# @spec COMMON-ADMISSION-EXTRACTION-4
@router.post("/turns", response_model=TurnAccepted, response_model_exclude_unset=True)
async def ingest_turn(
    request: Request,
    response: Response,
    session: SessionDep,
    x_api_key: Annotated[str | None, Header()] = None,
    x_curie_receiver_proof: Annotated[str | None, Header()] = None,
) -> TurnAccepted:
    """Enqueue one inbound delivery for the binding the body names.

    Order is load-bearing, and every step of it earns its place:

    1. the size bound, before authentication and before JSON parsing, so an
       oversized body is refused without the server ever HMAC-verifying or
       deserializing it;
    2. the body, parsed next because the credential is scoped to the binding the
       body CLAIMS and a 422 costs no database work either;
    3. the credential's SIGNATURE, verified statelessly -- no row, no query. An
       attacker with no valid credential must not be able to make this route
       query the database, or a flood of small well-formed bodies exhausts the
       connection pool behind a 401;
    4. the binding row, loaded only for a caller that already authenticated;
    5. the claims bound to that row, and only then does an unknown pair earn a
       404 -- a caller with no credential learns nothing about which bindings
       exist;
    6. the binding's caller list (ADR 0175), before any claim, quota slot or
       queue write, so a refused author costs nothing but this request and
       answers 403.
    """

    settings = get_settings()
    raw = await read_bounded_body(
        request,
        settings.channel_turn_max_body_bytes,
        subject="channel turn body",
    )
    body = _parse_turn(raw)
    if x_curie_receiver_proof is not None and not x_api_key:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid_http_receiver")
    claims = _verify_credential(x_api_key)
    await identity_fence.lock_identity_reader(session)
    # `TurnIn` deliberately does not model `adapter` (plan D4.1, `TurnIn`'s own
    # docstring): the credential -- not the body -- names the binding. A `chn`
    # token's claim names its ROW, so that row is loaded by id and must be the
    # pair the body claims; the pair alone can hold several routes (ADR-0168
    # decision 3). A platform-key turn names no row, so `None` resolves to the
    # default Slack identity or the pair's single non-Slack route, and an
    # ambiguous pair is a 409.
    if claims is not None:
        row = await _claimed_row(session, claims, body.kind, body.address)
    else:
        row = await _resolve_binding(session, body.kind, None, body.address)
    _authorize(claims, row)
    if row is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"no agent is bound to channel kind {body.kind!r} at address {body.address!r}",
        )
    if not _route_is_configured(row):
        # The mint's refusal, on the ingress. Enqueuing here would hand the
        # worker a turn with nowhere to reply and no credential to reply with.
        raise _unroutable(body.kind, body.address)

    # @spec HTTP-INVOCATION-EXECUTION-2 HTTP-INVOCATION-EXECUTION-3
    # HTTP-INVOCATION-EXECUTION-22: the binding's registered identity, not the
    # tenant alone, selects this lane; a supplied proof always enters it.
    http_mode = await binding_requires_http_identity(
        session, getattr(request.app.state, "http_identity_runtime", None), row,
    )
    if http_mode or x_curie_receiver_proof is not None:
        if claims is None or not x_curie_receiver_proof:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid_http_receiver")
        # @spec HTTP-INVOCATION-EXECUTION-4/15: external lookup holds no reader.
        await session.rollback()
        assert x_api_key is not None
        try:
            async with current_http_invocation(
                request, body=body, submitted_bytes=raw,
                channel_credential=x_api_key, receiver_proof=x_curie_receiver_proof,
            ) as current:
                _enforce_signed_identity(current)
                return await _enqueue_turn(
                    request, response, current.session, current.row, body, claims,
                    http_invocation=current,
                )
        except DeliveryGuardRefusal as exc:
            if exc.code == "intent_conflict":
                raise HTTPException(409, "delivery_intent_conflict") from None
            raise HTTPException(503, "identity_authority_unavailable") from None

    # ADR 0175: the one admission check, after the credential proved it speaks
    # for this binding and before anything is claimed or queued. The adapter is
    # trusted to send the sender it authenticated, as it always was; `author`
    # is that sender. The platform key is not exempt: the list is about who
    # wrote the message, not who carried it.
    def on_list_refusal(decision: AdmissionDecision) -> None:
        """@spec COMMON-ADMISSION-EXTRACTION-3"""
        _record_refusal(row, decision, surface="channel-port")
        record_metric(
            "curie.turn.refused",
            attributes={"service.name": "curie-api", "reason": decision.reason.value},
        )

    decision = await admission.evaluate_invocation(
        session,
        row,
        [body.author],
        surface="channel-port",
        email=body.author if row.kind == "email" else None,
        on_list_refusal=on_list_refusal,
    )
    if not decision.allowed:
        raise HTTPException(status.HTTP_403_FORBIDDEN, CALLER_NOT_ALLOWED_DETAIL)

    return await _enqueue_turn(request, response, session, row, body, claims)


# @spec HTTP-INVOCATION-EXECUTION-7 HTTP-INVOCATION-EXECUTION-15
async def _enqueue_turn(
    request: Request, response: Response, session: AsyncSession, row: AgentChannel,
    body: TurnIn, claims: channel_token.ChannelClaims | None,
    *, http_invocation: CurrentHttpInvocation | None = None,
) -> TurnAccepted:
    """Use the existing delivery owner inside the caller's live boundary."""
    settings = get_settings()
    fresh_identity = _identity_echo(http_invocation)
    # One hash of the `delivery_id`, shared by the two names derived from it.
    digest = sha16(body.delivery_id)
    event_id = _event_id(row.id, digest)
    client: redis.Redis = request.app.state.valkey
    key = _claim_key(row.id, digest)
    owner = f"pending:{secrets.token_hex(16)}"

    # The generation, re-read at the LAST moment before the claim. The row above
    # was loaded at the top of the request, and both a rebind
    # (`update_channel_binding`) and a remint (`mint_channel_token`) bump the
    # generation, so a credential revoked mid-request would otherwise still
    # enqueue against the binding it no longer names. Re-reading here narrows
    # that race from the whole request to the gap below; it does NOT close it --
    # a bump committing between this SELECT and the XADD still lands, and
    # closing that honestly needs a row lock held across the enqueue, which
    # phase 2 does not take (FU: revocation list).
    if claims is not None:
        current_generation = await session.scalar(
            select(AgentChannel.generation).where(AgentChannel.id == row.id)
        )
        if current_generation != claims.generation:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, detail=_AUTH_DETAIL)

    reservation = backlog_reservation(
        key_prefix=f"{CHANNEL_KEY_PREFIX}:backlog:{row.id}",
        window_s=settings.channel_binding_backlog_window_s,
    )
    preserve_quota = False

    # Two attempts, not a loop: the second exists only for the narrow case where
    # the claim key expired between our failed `SET NX` and the `GET` that would
    # have named its owner. If that repeats, the honest answer is "someone is
    # mid-flight" -- never a second XADD.
    for _attempt in range(2):
        if await claim_delivery(client, key, owner, settings.channel_delivery_lease_s):
            try:
                if not await take_backlog_slot(
                    client,
                    reservation=reservation,
                    limit=settings.channel_binding_backlog_limit,
                ):
                    # Over this binding's quota: give the claim back so the delivery
                    # is not locked out for a lease, and tell the adapter to retry.
                    # Metered per binding, so one compromised or runaway adapter
                    # cannot fill the shared stream for every other tenant.
                    preserve_quota = True
                    logger.warning(
                        "channel ingress refused event_id=%s kind=%s: binding backlog "
                        "quota of %d per %ds exceeded",
                        event_id,
                        row.kind,
                        settings.channel_binding_backlog_limit,
                        settings.channel_binding_backlog_window_s,
                    )
                    raise HTTPException(
                        status.HTTP_429_TOO_MANY_REQUESTS,
                        "too many new deliveries for this binding; retry later",
                        headers={"Retry-After": str(settings.channel_binding_backlog_window_s)},
                    )
                # Minted and serialized only once this request holds both the claim
                # and a quota slot: an adapter retrying an already-enqueued delivery
                # is the steady state for an at-least-once ingress, and every one of
                # those requests answers from `event_id` alone and would have thrown
                # the payload away.
                turn = _mint_turn(row, body, event_id)
                identity_arguments: dict[str, Any] = {}
                # @spec HTTP-INVOCATION-EXECUTION-27/29: only a Slack delivery names a
                # reply slot; an email reply_ref stays inside its intent.
                reply_slot = body.reply_ref if row.kind == "slack" else ""
                if http_invocation is not None:
                    assert turn.reply_handle is not None
                    # @spec HTTP-INVOCATION-EXECUTION-27: a nonempty slot is the
                    # placeholder the worker edits; an empty one replies fresh.
                    # Non-Slack HTTP deliveries (e.g. email) keep their own
                    # per-delivery reply_ref on reply_handle.placeholder while
                    # leaving reply_slot empty in the identity seal.
                    reply_handle = turn.reply_handle
                    if row.kind == "slack":
                        reply_handle = reply_handle.model_copy(
                            update={"placeholder": reply_slot or None},
                        )
                    elif row.kind == "email":
                        reply_handle = reply_handle.model_copy(
                            update={"placeholder": body.reply_ref or None},
                        )
                    turn = turn.model_copy(update={
                        "author_principal": http_invocation.principal_ref,
                        "reply_handle": reply_handle,
                    })
                payload = turn.model_dump_json()
                if http_invocation is not None:
                    context, guard = http_invocation.seal_payload(
                        payload=payload, event_id=event_id,
                        original_invocation_id=event_id, reservation=reservation,
                        receipt_key=f"{key}:identity", reply_ref=reply_slot,
                    )
                    identity_arguments = {"identity_context": context, "guard": guard}
                carrier: dict[str, str] = {}
                enqueue_error: Exception | None = None
                enqueue_result: tuple[bool, str] | None = None
                with operation_span(
                    "curie.queue.enqueue",
                    kind=SpanKind.PRODUCER,
                    attributes={"service.name": "curie-api", "source": "api"},
                ) as span:
                    inject_trace_context(carrier)
                    try:
                        enqueue_result = await enqueue_owned(
                            client,
                            key=key,
                            stream=settings.runs_stream,
                            owner=owner,
                            payload=payload,
                            payload_field=STREAM_PAYLOAD_FIELD,
                            lease_s=settings.channel_delivery_lease_s,
                            transport_field=(
                                TRACEPARENT_STREAM_FIELD
                                if TRACEPARENT_STREAM_FIELD in carrier
                                else None
                            ),
                            transport_value=carrier.get(TRACEPARENT_STREAM_FIELD),
                            **identity_arguments,
                        )
                    except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                        enqueue_error = exc
                        span.set_status(StatusCode.ERROR)
                        span.add_event("queue.enqueue.failed", {"outcome": "failure"})
                    else:
                        assert enqueue_result is not None
                        span.add_event(
                            "queue.enqueued" if enqueue_result[0] else "queue.duplicate",
                            {"outcome": "success" if enqueue_result[0] else "pending"},
                        )
                if enqueue_error is not None:
                    record_metric(
                        "curie.queue.enqueue",
                        attributes={
                            "service.name": "curie-api",
                            "source": "api",
                            "outcome": "failure",
                        },
                    )
                    raise enqueue_error
                assert enqueue_result is not None
                enqueued, current = enqueue_result
                if enqueued:
                    record_metric(
                        "curie.queue.enqueue",
                        attributes={
                            "service.name": "curie-api",
                            "source": "api",
                            "outcome": "success",
                        },
                    )
                    record_metric(
                        "curie.turn.accepted",
                        attributes={
                            "service.name": "curie-api",
                            "source": "api",
                            "outcome": "accepted",
                        },
                    )
                    logger.info(
                        "channel ingress enqueued event_id=%s stream_id=%s kind=%s",
                        event_id,
                        current,
                        row.kind,
                    )
                    return TurnAccepted(
                        event_id=event_id, stream_id=current, duplicate=False, **fresh_identity
                    )
                # Branch (c): our lease was re-claimed while we were slow. The other
                # claimant owns the delivery; we do not enqueue on top of it.
                slot = ""
                if http_invocation is not None and not current.startswith("pending:"):
                    # @spec HTTP-INVOCATION-EXECUTION-27: name the accepted slot.
                    _owner, slot = await read_identity_delivery_receipt_with_slot(
                        client, key=key, receipt_key=f"{key}:identity",
                        intent_digest=http_invocation.intent_digest,
                    )
                stored = await _stored_identity_echo(
                    client, settings.runs_stream, current, http_invocation,
                )
                return _duplicate(event_id, current, response, reply_ref=slot, identity=stored)
            except BaseException:
                await settle_failed_delivery(
                    client,
                    key=key,
                    owner=owner,
                    reservation=reservation,
                    preserve_quota=preserve_quota,
                )
                raise
        held: bytes | str | None
        slot = ""
        if http_invocation is not None:
            # @spec HTTP-INVOCATION-EXECUTION-14: historical claims require metadata.
            # @spec HTTP-INVOCATION-EXECUTION-27: and name the accepted turn's slot.
            held, slot = await read_identity_delivery_receipt_with_slot(
                client, key=key, receipt_key=f"{key}:identity",
                intent_digest=http_invocation.intent_digest,
            )
        else:
            held = await client.get(key)
        if held is not None:
            held_text = text(held)
            stored = await _stored_identity_echo(
                client, settings.runs_stream, held_text, http_invocation,
            )
            return _duplicate(event_id, held_text, response, reply_ref=slot, identity=stored)

    response.status_code = status.HTTP_202_ACCEPTED
    return TurnAccepted(event_id=event_id, stream_id=None, duplicate=True)


class SlackRootIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    channel_identity: str = Field(min_length=1, max_length=256)
    channel: str = Field(min_length=1, max_length=64)
    root_ts: str = Field(min_length=1, max_length=64)


@router.post("/factory-slack/mapped-root", dependencies=[Depends(require_platform_key)])
async def is_factory_slack_root(data: SlackRootIn, session: SessionDep, response: Response) -> bool:
    """Check whether a Socket Mode receiver's thread belongs to a factory run."""
    response.headers["Cache-Control"] = "no-store"
    mapping = await mapped_slack_root(session, data.channel_identity, data.channel, data.root_ts)
    return mapping is not None


# --- POST /channels/admission ---------------------------------------------------


# @spec COMMON-ADMISSION-EXTRACTION-1
# @spec COMMON-ADMISSION-EXTRACTION-3
# @spec COMMON-ADMISSION-EXTRACTION-4
@router.post(
    "/admission",
    response_model=AdmissionOut,
    response_model_exclude_none=True,
    dependencies=[Depends(require_api_key), Depends(require_non_principal_administrator)],
)
async def check_admission(
    data: AdmissionIn, session: SessionDep, response: Response
) -> AdmissionOut:
    """Answer whether a caller may start a turn on a route (platform key only).

    The Slack dispatcher's half of ADR 0175 decision 2: it has no database, so
    it asks here, after its own filters and before it claims the event or posts
    a placeholder. The answer comes from the same `admission.admit` the channel
    port runs, so the two channels cannot disagree about one list.

    Platform key only, never a `chn` token or an adapter principal: an adapter
    already gets its answer as the 403 on `POST /channels/turns`, and this
    route would otherwise let a token scoped to one binding ask about every
    other binding's list.

    An unbound route answers allowed and unrestricted: the list lives on the
    binding, and what happens to a mention of an unbound channel is routing's
    call, unchanged by this ADR.
    """

    response.headers["Cache-Control"] = "private, no-store"
    await identity_fence.lock_identity_reader(session)
    row = await crud_channels.binding_for_route(
        session, data.kind, data.adapter, data.address, tenant_id=None
    )

    def on_list_refusal(decision: AdmissionDecision) -> None:
        """@spec COMMON-ADMISSION-EXTRACTION-3"""
        # The dispatcher counts its own refusal (`curie.turn.refused` with
        # service curie-dispatcher); counting it here too would double every
        # Slack refusal, so this side only logs the binding and reason.
        if row is not None:
            _record_refusal(row, decision, surface="admission", level=logging.DEBUG)

    decision = await admission.evaluate_invocation(
        session,
        row,
        data.callers,
        surface="admission",
        slack=data.slack,
        on_list_refusal=on_list_refusal,
    )
    connect_url = None
    allowed, restricted = decision.allowed, decision.restricted
    human = decision.team_decision
    if row is not None and human is not None:
        if not allowed and human.restricted:
            identity_audit.record(
                session,
                tenant_id=row.tenant_id,
                event_type="invocation.refused",
                actor="channel-admission",
                principal_id=human.principal_id,
                team_id=human.team_id,
                details={"reason": human.reason, "epoch": human.epoch, "digest": human.digest},
            )
            origin = urlsplit(get_settings().oidc_redirect_uri)
            if (
                human.unlinked
                and decision.list_decision.allowed
                and data.slack is not None
                and data.slack.user_id in data.callers
                and get_settings().oidc_enabled
                and origin.scheme == "https"
                and origin.netloc
            ):
                token = await connect.issue_for_sender(
                    session,
                    tenant_id=row.tenant_id,
                    provider="slack",
                    channel_identity=row.adapter or "default",
                    slack=data.slack,
                )
                if token is not None:
                    connect_url = (
                        f"{origin.scheme}://{origin.netloc}{public_api_prefix()}"
                        f"/identity/connect/{token}"
                    )
            await session.commit()
    install_restricted = (
        restricted
        or await crud_channels.any_binding_restricted(session)
        or await team_authorization.any_invocation_team(session)
    )
    return AdmissionOut(
        allowed=allowed,
        restricted=restricted,
        install_restricted=install_restricted,
        connect_url=connect_url,
    )
