"""The neutral reply wire: what the platform sends a channel adapter (ADR-0096).

Four versioned events -- ``turn.status``, ``reply.update``, ``reply.post`` and
``turn.completed`` -- carried as a discriminated union so an adapter switches on
one field instead of trying each model in turn. Every event names its
``ReplyTarget`` (kind, address, conversation, opaque reply ref) and NOTHING about
where the platform is delivering it: the endpoint and the egress-credential
selector travel as a transport-level argument, never as a wire field, so a
published body can never tell an adapter (or anyone who reads one) where the
platform's authenticated egress points.

Two contracts an adapter must build against:

- **Delivery is AT-LEAST-ONCE.** The worker's completion outbox is durable and
  separately retryable, so a confirmed-but-uncleared record is re-emitted. Every
  duplicate carries the SAME ``event_id``.
- **``turn.completed`` is idempotent per ``event_id``, and may arrive for a
  conversation the adapter already considers finished** (a redelivery of an
  earlier terminal turn, or a sweeper draining a record after an outage). An
  adapter MUST dedupe on ``TurnCompleted.event_id`` -- on a best-effort in-memory
  basis at minimum, which is the conformance floor. Durable dedupe across a
  restart is the adapter's own quality bar and cannot be enforced by the
  platform: an in-memory-only adapter can double-send after a restart.

``reply_ref`` is OPAQUE and adapter-minted: Slack's is the placeholder ``ts``,
email's is the upstream message id. The platform never parses it.

Five wire versions, and a body carries the one it needs (ADR-0130 section 4,
ADR-0227):

- **1.0** (``REPLY_WIRE_VERSION``) is every form above. The models are closed,
  so an adapter built against 1.0 refuses any body carrying a field it does not
  model. Every 1.0 body therefore serializes exactly as it did before 1.1
  existed: an absent 1.1 field is omitted from the body, never sent as null.
- **1.1** (``PROGRESS_REPLY_WIRE_VERSION``) adds two optional fields to
  ``reply.update`` and ``reply.post`` and changes nothing else.
  ``delivery_id`` is a canonical lowercase UUID the platform mints for one
  externally visible operation (one post, or one edit of a posted message), and
  it is the adapter's idempotency key for that operation: a retry of an
  ambiguous attempt carries the same ``delivery_id``, so the adapter adopts the
  earlier result instead of posting twice. It flows OUTBOUND, platform to
  adapter, and is unrelated to the inbound ``delivery_id`` an adapter sends to
  ``POST /channels/turns`` to name its own upstream message. ``progress`` is
  the rendering-free progress payload from ``channel_protocol.progress``: a
  ``ProgressCard`` on ``reply.update`` or ``reply.post``, or a
  ``ProgressMilestone`` on ``reply.post``.
- **1.2** (``VERBATIM_REPLY_WIRE_VERSION``) is exclusively a text-only
  ``reply.update`` with ``text_mode: "verbatim"``, nonempty text, and a
  ``delivery_id``. It carries no message, settlement, navigation or progress.
- **1.3** (``SCOPED_REPLY_WIRE_VERSION``) is a replace edit or a private post.
  It does not require ``delivery_id``. A present ``delivery_id`` stays the
  optional 1.1 field. A ``reply.update`` carries ``message_mode: "replace"``,
  a ``message``, and a ``target.reply_ref``, and no ``text``, ``settled``,
  ``nav``, ``progress`` or ``text_mode``. A ``reply.post`` carries
  ``audience_user`` and no ``progress``, and its ``message`` has no
  ``interaction``.

- **1.4** (``PLAIN_REPLY_WIRE_VERSION``) is an opt-in text-only update or post
  with ``text_mode: "plain"``; adapters display its text without markup.

- **1.5** (``PENDING_APPROVAL_REPLY_WIRE_VERSION``) is a text update that may
  carry ``pending_approval_id``. A plain notice on this wire still uses
  ``text_mode: "plain"``. The field is correlation only.

- **1.6** (``APPROVAL_STATUS_REPLY_WIRE_VERSION``, ADR 0309) is a
  ``reply.update`` carrying structured ``approval_status``, in one of two forms.
  The pause notice is a 1.5 text update whose ``approval_status`` is
  ``pending`` at ``sequence`` 1 and names the same approval as
  ``pending_approval_id``; it carries no ``delivery_id``. The status-only
  update carries a ``delivery_id`` and an ``approval_status`` at ``sequence``
  2 or later and none of the answer fields, so an adapter that switches on
  ``approval_status`` first never mistakes it for answer text.

The version is ``"1.1"`` when the body carries ``delivery_id`` without
``text_mode``, ``"1.2"`` for verbatim updates, ``"1.3"`` for a replace
edit or a private post, ``"1.4"`` for plain-text updates or posts, and
``"1.5"`` for a text update that names a pending approval, and ``"1.6"`` for
a body carrying ``approval_status``.
A body carrying ``progress`` carries
``delivery_id``, except 1.3 and 1.4 bodies, which are refused for their own
shapes before that rule. ``turn.status`` and ``turn.completed`` have no 1.1 field and are
1.0 only. A body that breaks either rule is refused at validation, so no
producer can put a 1.1 version on a body a 1.0 adapter could otherwise have
read, or a 1.1 field on a body labelled 1.0.

A progress body is never an answer (ADR-0130 section 5). A ``reply.update``
carrying ``progress`` carries no ``text``, ``message``, ``settled`` or ``nav``,
so an adapter that switches on ``progress`` first never mistakes a card edit for
answer text. A ``reply.post`` carrying ``progress`` still carries its
``message``, whose ``text`` is the mandatory plain-text fallback, and that
message has no ``interaction``: the approval card remains the only actionable
platform message (ADR-0130 section 3).

Each of those cross-field rules refuses with its own error type, never a bare
``value_error``: ``reply_wire_version``, ``progress_delivery_id``,
``progress_not_an_answer``, ``progress_not_actionable``, ``replace_shape``,
``audience_shape``, ``approval_status_shape`` and
``approval_status_not_an_answer``, plus ``progress_terminal`` from ``channel_protocol.progress``.
The type is stable for
a decoder in any language to match on, and it keeps the error list
JSON-serializable. A ``value_error`` carries the raised exception object in its
context, so an adapter that answers a refused body with its validation errors, as
the Discord adapter's 422 does, would instead fail to encode its own refusal.
"""

from typing import Annotated, Any, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    StrictInt,
    StringConstraints,
    model_serializer,
    model_validator,
)
from pydantic_core import PydanticCustomError

from .models import OutboundMessage
from .progress import ProgressCard, ProgressMilestone

ReplyWireVersion = Literal["1.0", "1.1", "1.2", "1.3", "1.4", "1.5", "1.6"]
REPLY_WIRE_VERSION: Literal["1.0"] = "1.0"
PROGRESS_REPLY_WIRE_VERSION: Literal["1.1"] = "1.1"
VERBATIM_REPLY_WIRE_VERSION: Literal["1.2"] = "1.2"
SCOPED_REPLY_WIRE_VERSION: Literal["1.3"] = "1.3"
PLAIN_REPLY_WIRE_VERSION: Literal["1.4"] = "1.4"
PENDING_APPROVAL_REPLY_WIRE_VERSION: Literal["1.5"] = "1.5"
APPROVAL_STATUS_REPLY_WIRE_VERSION: Literal["1.6"] = "1.6"
_STRICT = ConfigDict(extra="forbid")

DeliveryId = Annotated[
    str,
    StringConstraints(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"),
]
"""A UUID in its canonical form, the one ``str(uuid.UUID(...))`` produces."""

# The fields newer wires added. Absent, each is left out of the serialized body rather
# than sent as null: a 1.0-built adapter's closed models refuse an unknown key
# even when its value is null.
_OPTIONAL_WIRE_FIELDS = (
    "delivery_id", "progress", "text_mode", "message_mode", "audience_user", "plain_notice",
    "pending_approval_id", "approval_status",
)
# The reply wire 1.0 answer fields a 1.6 status-only update leaves out of its body
# entirely (ADR 0309 status-only form), where every other update serializes them as null.
_STATUS_ONLY_ABSENT_FIELDS = ("text", "message", "settled", "nav")
_STATUS_ONLY_FORBIDDEN_FIELDS = (
    *_STATUS_ONLY_ABSENT_FIELDS, "progress", "text_mode", "plain_notice",
    "pending_approval_id", "message_mode",
)
_DELIVERY_ID_DESCRIPTION = (
    "Reply wire 1.1. The platform-minted idempotency key of this one post or edit; "
    "a retry of an ambiguous attempt carries the same value. Outbound, and unrelated "
    "to the inbound delivery_id an adapter sends to POST /channels/turns."
)


class ReplyTarget(BaseModel):
    """Where a reply belongs, in the channel's own terms.

    ``conversation_id`` is None for a message that belongs to no conversation
    (a policy-routed approval card posted top-level in a channel that never
    asked). ``reply_ref`` is None when the channel has no addressable handle to
    edit yet.
    """

    model_config = _STRICT

    kind: str
    address: str
    conversation_id: str | None
    reply_ref: str | None


class NavAffordance(BaseModel):
    """The no-dead-ends way back, in wire terms.

    The worker-local ``NavPack`` cannot cross into this package without
    inverting the dependency, so the worker's sink layer maps an ENABLED pack to
    this and a disabled one to ``None``: absence is the disabled form, and there
    is no dead affordance on the wire.
    """

    model_config = _STRICT

    label: str
    command: str


class SettledOutcome(BaseModel):
    """How an approval ended, for the settled-card render.

    ``decision`` is None when nobody decided, which is the expiry case; a
    non-None value is the resolved case and brings ``resolver`` with it.
    """

    model_config = _STRICT

    requested_by: str
    decision: str | None = None
    resolver: str | None = None
    note: str | None = None


class ApprovalStatusUpdate(BaseModel):
    """An approval's structured state, display only (ADR 0309, reply wire 1.6).

    ``sequence`` starts at 1 for the pending pause notice and grows by one per
    durable transition of the approval, so an adapter orders updates per
    ``approval_id`` and ignores any whose ``sequence`` it has already seen.
    ``grant_state`` is set only alongside ``approval_state="approved"``.
    ``approver_display_name`` is the resolved approver's display name on
    ``approved`` and ``rejected``, and None otherwise; it is never an internal
    principal id or an email address. No field carries authority.
    """

    model_config = _STRICT

    approval_id: str
    request_id: str | None = None
    approval_state: Literal["pending", "approved", "rejected", "withdrawn", "expired"]
    grant_state: Literal["applied", "revoked", "expired", "failed"] | None = None
    approver_display_name: str | None = None
    resource: str | None = None
    level: str | None = None
    duration: str | None = None
    # Strict: a JSON true or "1" is not a sequence.
    sequence: StrictInt

    @model_validator(mode="after")
    def _state_combination(self) -> Self:
        if self.sequence < 1:
            raise PydanticCustomError(
                "approval_status_shape", "approval_status sequence starts at 1"
            )
        if self.grant_state is not None and self.approval_state != "approved":
            raise PydanticCustomError(
                "approval_status_shape",
                "grant_state is set only when approval_state is approved",
            )
        if self.approver_display_name is not None and self.approval_state not in (
            "approved", "rejected",
        ):
            raise PydanticCustomError(
                "approval_status_shape",
                "approver_display_name is set only when approval_state is approved or rejected",
            )
        return self


class _ReplyEventBase(BaseModel):
    model_config = _STRICT

    version: ReplyWireVersion
    target: ReplyTarget


def _refuse_approval_status_wire(data: Any) -> Any:
    """Refuse a reply wire 1.6 claim on an event that has no 1.6 form (ADR 0309).

    Runs before field validation, so the refusal names the rule
    (``reply_wire_version``) rather than the version literal it would otherwise
    fail.
    """

    if isinstance(data, dict) and data.get("version") == APPROVAL_STATUS_REPLY_WIRE_VERSION:
        raise PydanticCustomError(
            "reply_wire_version",
            "reply wire 1.6 is a reply.update carrying approval_status",
        )
    return data


class _DeliveredEvent(_ReplyEventBase):
    """The shared 1.1 rules of the two events that carry a delivery identity.

    The fields themselves are declared on each subclass, after every 1.0 field,
    because a field declared here would be serialized ahead of ``event``.
    """

    def _progress_wire(self) -> tuple[str | None, ProgressCard | ProgressMilestone | None]:
        """This body's ``(delivery_id, progress)``."""
        raise NotImplementedError

    def _require_scoped_shape(self) -> None:
        """Refuse a 1.3 body that is not a well-shaped replace edit or audience post."""
        raise NotImplementedError

    def _require_plain_shape(self) -> None:
        """Refuse a plain-text body with conflicting content."""
        raise NotImplementedError

    def _require_approval_status_shape(self) -> None:
        """Refuse a 1.6 body that is neither a pause notice nor a status-only update."""
        raise NotImplementedError

    @model_validator(mode="after")
    def _version_names_the_wire_the_body_uses(self) -> Self:
        # 1.3 does not require delivery_id. Its shape errors win over the 1.1
        # progress rules and over the 1.2 text_mode rule, which run later.
        if self.version == APPROVAL_STATUS_REPLY_WIRE_VERSION:
            self._require_approval_status_shape()
            return self
        if self.version == PLAIN_REPLY_WIRE_VERSION:
            self._require_plain_shape()
            return self
        if self.version == PENDING_APPROVAL_REPLY_WIRE_VERSION:
            # 1.5 is a 1.0 text update, or a 1.4 plain text update, that may
            # name a pending approval. Both shapes refuse every other wire's fields.
            if getattr(self, "text_mode", None) == "plain":
                self._require_plain_shape()
            elif getattr(self, "text_mode", None) is not None or not getattr(self, "text", None):
                raise PydanticCustomError(
                    "reply_wire_version",
                    "reply wire 1.5 is a text update: nonempty text, "
                    "with text_mode plain or omitted",
                )
            delivery_id, progress = self._progress_wire()
            if (
                delivery_id is not None
                or progress is not None
                or getattr(self, "message", None) is not None
                or getattr(self, "settled", None) is not None
                or getattr(self, "nav", None) is not None
                or getattr(self, "message_mode", None) is not None
            ):
                raise PydanticCustomError(
                    "reply_wire_version",
                    "reply wire 1.5 carries pending_approval_id on a text update, "
                    "not delivery_id, progress, message, settled, nav or message_mode",
                )
            return self
        if self.version == SCOPED_REPLY_WIRE_VERSION:
            self._require_scoped_shape()
            return self
        delivery_id, progress = self._progress_wire()
        if self.version == REPLY_WIRE_VERSION:
            if delivery_id is not None or progress is not None:
                raise PydanticCustomError(
                    "reply_wire_version",
                    "delivery_id and progress need reply wire 1.1; a 1.0 body carries neither",
                )
        elif delivery_id is None:
            if progress is not None:
                raise PydanticCustomError("progress_delivery_id", "progress needs a delivery_id")
            raise PydanticCustomError(
                "reply_wire_version",
                "a reply wire 1.1 or 1.2 body carries a delivery_id; "
                "send a body without one as 1.0",
            )
        if (
            getattr(self, "message_mode", None) is not None
            or getattr(self, "audience_user", None) is not None
        ):
            raise PydanticCustomError(
                "reply_wire_version",
                "message_mode and audience_user need reply wire 1.3",
            )
        return self

    @model_serializer(mode="wrap")
    def _omit_absent_progress_wire_fields(
        self, handler: SerializerFunctionWrapHandler
    ) -> dict[str, Any]:
        body: dict[str, Any] = handler(self)
        for name in _OPTIONAL_WIRE_FIELDS:
            if getattr(self, name, None) is None:
                body.pop(name, None)
        if (
            getattr(self, "approval_status", None) is not None
            and getattr(self, "delivery_id", None) is not None
        ):
            for name in _STATUS_ONLY_ABSENT_FIELDS:
                body.pop(name, None)
        return body


class TurnStatus(_ReplyEventBase):
    """The channel's liveness caption. An EMPTY status is the clear."""

    version: Literal["1.0"]
    event: Literal["turn.status"]
    status: str

    _no_approval_status_wire = model_validator(mode="before")(_refuse_approval_status_wire)


class PlainNotice(BaseModel):
    """A platform notice with an optional verified Slack user mention."""

    model_config = _STRICT

    before: str
    after: str = ""
    user_id: Annotated[str, StringConstraints(pattern=r"^[UW][A-Z0-9]{2,}$")] | None = None

    def text(self) -> str:
        mention = f"<@{self.user_id}>" if self.user_id is not None else ""
        return self.before + mention + self.after


class ReplyUpdate(_DeliveredEvent):
    """The turn's reply, edited in place where the channel supports it.

    ``text`` is a streamed or final reply. ``message`` plus ``settled`` is the
    other form: an already-posted platform message being settled (an approval
    card that expired or was resolved). ``progress`` is the third, 1.1 only: an
    edit of the progress card ``target.reply_ref`` names, carrying none of the
    answer fields. ``message_mode`` replace is the fourth, 1.3 only: ``message``
    replaces the posted message ``target.reply_ref`` names.
    """

    event: Literal["reply.update"]
    text: str | None = None
    message: OutboundMessage | None = None
    settled: SettledOutcome | None = None
    nav: NavAffordance | None = None
    delivery_id: DeliveryId | None = Field(default=None, description=_DELIVERY_ID_DESCRIPTION)
    progress: ProgressCard | None = Field(
        default=None,
        description=(
            "Reply wire 1.1. An edit of the progress card target.reply_ref names; "
            "the body then carries no text, message, settled or nav."
        ),
    )
    text_mode: Literal["verbatim", "plain"] | None = Field(
        default=None,
        description="Reply wire 1.2 verbatim or 1.4 plain-text rendering.",
    )
    plain_notice: PlainNotice | None = None
    # The approval the requester's pause notice is waiting on. Omitted otherwise.
    # Adapters bind to it without parsing the notice text. It does not grant authority.
    pending_approval_id: str | None = Field(
        default=None,
        description=(
            "Set on the requester's paused reply.update, including when the card "
            "is delivered by approver direct message. Display and correlation for "
            "the adapter that received the notice."
        ),
    )
    message_mode: Literal["replace"] | None = Field(
        default=None,
        description=(
            "Reply wire 1.3. Replace the posted message target.reply_ref names "
            "with message. The body then carries no text, settled, nav, progress "
            "or text_mode, and message.interaction is absent."
        ),
    )
    approval_status: ApprovalStatusUpdate | None = Field(
        default=None,
        description=(
            "Reply wire 1.6. The approval's structured state: pending at sequence 1 "
            "on the pause notice, or a later transition on a status-only update that "
            "carries a delivery_id and no answer fields."
        ),
    )

    def _require_approval_status_shape(self) -> None:
        status = self.approval_status
        if status is None:
            raise PydanticCustomError(
                "reply_wire_version", "a reply wire 1.6 update carries approval_status"
            )
        if self.delivery_id is not None:
            # Status-only: a later transition, never answer text.
            if status.sequence < 2:
                raise PydanticCustomError(
                    "approval_status_shape",
                    "a status-only update carries a sequence of 2 or more; "
                    "the sequence 1 pause notice carries no delivery_id",
                )
            # Present at all, even as an explicit null, is refused.
            if self.model_fields_set.intersection(_STATUS_ONLY_FORBIDDEN_FIELDS):
                raise PydanticCustomError(
                    "approval_status_not_an_answer",
                    "a status-only update carries no text, message, settled, nav, "
                    "progress, text_mode, plain_notice, pending_approval_id or message_mode",
                )
            return
        # Pause notice: the 1.5 text update, naming the pending approval.
        if (
            status.approval_state != "pending"
            or status.sequence != 1
            or status.grant_state is not None
            or self.pending_approval_id != status.approval_id
            or not self.text
            or self.text_mode == "verbatim"
            or any(
                value is not None
                for value in (
                    self.message, self.settled, self.nav, self.progress, self.message_mode,
                )
            )
        ):
            raise PydanticCustomError(
                "approval_status_shape",
                "a pause notice is nonempty text naming its pending approval at sequence 1, "
                "with no delivery_id, message, settled, nav, progress or message_mode",
            )
        if self.text_mode == "plain":
            self._require_plain_shape()

    @model_validator(mode="after")
    def _approval_status_needs_its_wire(self) -> Self:
        # Present at all, even as an explicit null, needs the 1.6 wire.
        if (
            "approval_status" in self.model_fields_set
            and self.version != APPROVAL_STATUS_REPLY_WIRE_VERSION
        ):
            raise PydanticCustomError(
                "reply_wire_version", "approval_status requires reply wire 1.6"
            )
        return self

    def _require_plain_shape(self) -> None:
        if (
            self.text_mode != "plain"
            or not self.text
            or (
                self.plain_notice is not None
                and (
                    not self.plain_notice.text()
                    or not self.text.endswith(self.plain_notice.text())
                )
            )
            or any(
                value is not None
                for value in (
                    self.message,
                    self.settled,
                    self.nav,
                    self.progress,
                    self.message_mode,
                )
            )
        ):
            raise PydanticCustomError("plain_reply_shape", "plain update needs only text")

    def _progress_wire(self) -> tuple[str | None, ProgressCard | None]:
        return self.delivery_id, self.progress

    def _require_scoped_shape(self) -> None:
        if self.message_mode != "replace":
            raise PydanticCustomError(
                "reply_wire_version",
                "a reply wire 1.3 update requires message_mode replace",
            )
        if (
            self.message is None
            or self.message.interaction is not None
            or self.target.reply_ref is None
            or any(
                value is not None
                for value in (self.text, self.settled, self.nav, self.progress, self.text_mode)
            )
        ):
            raise PydanticCustomError(
                "replace_shape",
                "a replace update carries a message and a reply_ref, and no text, "
                "settled, nav, progress or text_mode, and its message carries no interaction",
            )

    @model_validator(mode="after")
    def _progress_is_not_an_answer(self) -> Self:
        if self.progress is not None and any(
            value is not None for value in (self.text, self.message, self.settled, self.nav)
        ):
            raise PydanticCustomError(
                "progress_not_an_answer",
                "a progress update carries no text, message, settled or nav: a card "
                "edit is never answer text or an approval settlement",
            )
        return self

    @model_validator(mode="after")
    def _verbatim_is_text_only(self) -> Self:
        if self.plain_notice is not None and self.version not in (
            PLAIN_REPLY_WIRE_VERSION,
            PENDING_APPROVAL_REPLY_WIRE_VERSION,
            APPROVAL_STATUS_REPLY_WIRE_VERSION,
        ):
            raise PydanticCustomError("reply_wire_version", "plain notice requires reply wire 1.4")
        if self.version == VERBATIM_REPLY_WIRE_VERSION:
            if self.text_mode != "verbatim":
                raise PydanticCustomError(
                    "reply_wire_version", "reply wire 1.2 requires text_mode verbatim"
                )
            if (
                self.text is None
                or self.text == ""
                or any(
                    value is not None
                    for value in (self.message, self.settled, self.nav, self.progress)
                )
            ):
                raise PydanticCustomError(
                    "verbatim_reply_shape",
                    "a verbatim update needs nonempty text and no message, settled, "
                    "nav or progress",
                )
        elif self.text_mode == "verbatim" or (
            self.text_mode == "plain"
            and self.version
            not in (
                PLAIN_REPLY_WIRE_VERSION,
                PENDING_APPROVAL_REPLY_WIRE_VERSION,
                APPROVAL_STATUS_REPLY_WIRE_VERSION,
            )
        ):
            raise PydanticCustomError(
                "reply_wire_version", "text_mode verbatim requires reply wire 1.2"
            )
        return self


class ReplyPost(_DeliveredEvent):
    """A NEW platform-owned message, acked with its ref.

    The approval card, or, 1.1 only, a progress card's first revision or a
    milestone, or, 1.3 only, a private post for one ``audience_user``.
    ``message.text`` is the complete plain-text fallback in every form.
    """

    version: Literal["1.0", "1.1", "1.3", "1.4"]
    event: Literal["reply.post"]

    _no_approval_status_wire = model_validator(mode="before")(_refuse_approval_status_wire)
    message: OutboundMessage
    requested_by: str
    delivery_id: DeliveryId | None = Field(default=None, description=_DELIVERY_ID_DESCRIPTION)
    progress: Annotated[ProgressCard | ProgressMilestone, Field(discriminator="kind")] | None = (
        Field(
            default=None,
            description=(
                "Reply wire 1.1. A progress card's first revision or a milestone; "
                "message.text is its plain-text fallback and carries no interaction."
            ),
        )
    )
    text_mode: Literal["plain"] | None = None
    audience_user: (
        Annotated[str, StringConstraints(min_length=1, max_length=64, pattern=r"^[A-Z0-9]+$")]
        | None
    ) = Field(
        default=None,
        description=(
            "Reply wire 1.3. The only user who may see this post. The body then "
            "carries no progress, and message.interaction is absent."
        ),
    )

    def _require_plain_shape(self) -> None:
        if (
            self.text_mode != "plain"
            or not self.message.text
            or self.message.interaction is not None
            or self.message.links
            or self.message.fields
            or self.message.header is not None
            or self.message.status is not None
            or self.message.footer is not None
            or self.progress is not None
            or self.audience_user is not None
        ):
            raise PydanticCustomError("plain_reply_shape", "plain post needs only text")

    @model_validator(mode="after")
    def _plain_mode_requires_version(self) -> Self:
        if self.text_mode is not None and self.version != PLAIN_REPLY_WIRE_VERSION:
            raise PydanticCustomError("reply_wire_version", "plain mode requires reply wire 1.4")
        return self

    def _progress_wire(self) -> tuple[str | None, ProgressCard | ProgressMilestone | None]:
        return self.delivery_id, self.progress

    def _require_scoped_shape(self) -> None:
        if self.audience_user is None:
            raise PydanticCustomError(
                "reply_wire_version",
                "a reply wire 1.3 post requires audience_user",
            )
        if self.progress is not None or self.message.interaction is not None:
            raise PydanticCustomError(
                "audience_shape",
                "an audience post carries no progress and its message carries no interaction",
            )

    @model_validator(mode="after")
    def _progress_is_not_actionable(self) -> Self:
        if self.progress is not None and self.message.interaction is not None:
            raise PydanticCustomError(
                "progress_not_actionable",
                "a progress post's message carries no interaction: the approval "
                "card stays the only actionable platform message",
            )
        return self


class TurnCompleted(_ReplyEventBase):
    """The turn reached a terminal outcome. The adapter's delivery trigger.

    ``event_id`` is the dedupe key: at-least-once delivery means a duplicate is
    unavoidable, so it is made identifiable rather than pretended away.
    """

    version: Literal["1.0"]
    event: Literal["turn.completed"]
    event_id: str
    outcome: Literal["delivered", "dropped", "escalated", "awaiting-approval"]

    _no_approval_status_wire = model_validator(mode="before")(_refuse_approval_status_wire)


ReplyEvent = Annotated[
    TurnStatus | ReplyUpdate | ReplyPost | TurnCompleted,
    Field(discriminator="event"),
]


class ReplyAck(BaseModel):
    """What an adapter answers with. ``ref`` is None when it mints no handle.

    ``channel`` is the conversation the provider says a new top-level post
    landed in, when that differs from the address posted to (ADR 0272: a
    Slack post to a user id lands in the bot's DM with that user, a ``D...``
    id). None when the adapter reports no such conversation, and then omitted
    from the wire, so a strict reader that predates the field reads every
    other ack unchanged.
    """

    model_config = _STRICT

    ref: str | None = None
    channel: str | None = Field(default=None, exclude_if=lambda value: value is None)
