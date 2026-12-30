import base64
import re
import uuid
from datetime import datetime
from typing import Annotated, Any, ClassVar, Literal, cast

from aci_protocol.turn import DEFAULT_IDENTITY, SLACK_KIND
from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    GetJsonSchemaHandler,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic.json_schema import JsonSchemaValue
from pydantic_core import CoreSchema

from .. import adapter_principal
from .channels import (
    BUILTIN_CLUSTER_MESSAGE_ADAPTER,
    CALLER_MAX_CHARS,
    CHANNEL_KIND,
    EMAIL_CALLER,
    EMAIL_KIND,
    MAX_ALLOWED_CALLERS,
    SLACK_USER_ID,
    SLACK_USERGROUP_ID,
    ChannelBinding,
    ChannelBindingOut,
    ChannelRouteWrite,
    normalize_caller_id,
)


class _StoredWithoutNulls(BaseModel):
    """Serializes to the stored-JSONB shape: unset keys are absent, not null.

    Route bindings are dumped straight into ``agents.approval_routes`` by every
    persist site, and a plain dump would rewrite every pre-#420 binding with an
    ``approvers: null`` sibling (and every group-only approvers block with a
    ``users: null`` one) on the next write. Making that an invariant of the
    models themselves, rather than asking each caller for ``exclude_none=True``,
    keeps the stored shape from depending on every writer remembering.

    Tripwire for a future reader: subclasses are validation-side only today
    (request bodies), which is why the committed ``openapi.json`` carries one
    schema each. Using one in a RESPONSE model would make FastAPI split it into
    ``-Input``/``-Output`` variants, because the wrap serializer above makes the
    dumped shape differ from the validated one.
    """

    _explicit_null_fields: ClassVar[frozenset[str]] = frozenset()

    @model_serializer(mode="wrap")
    def _dump_without_nulls(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        return {
            k: v
            for k, v in handler(self).items()
            if v is not None or k in self._explicit_null_fields & self.model_fields_set
        }


def oidc_approval_user(issuer: str, subject: str) -> str:
    return f"oidc:{issuer} {subject}"


class ApprovalApprovers(_StoredWithoutNulls):
    """WHO may resolve a route's approvals (#420), as opposed to the binding's
    ``resolution``, which is only WHERE the interactive card posts.

    Declaring an approvers block is what lets a request sit in a broad channel
    where everyone can see it while only a narrow set may act on it. Omitting it
    keeps the zero-setup default in Slack: the resolution-card channel's members
    are the approvers. Notification recipients never enter this policy.

    ``group`` and ``users`` are Slack's entries; ``emails`` is email's (ADR-0177 amendment).
    Each surface reads only its own: a Slack card never reads ``emails``, and an
    email card never reads ``users`` or ``group``.
    """

    # A typo in an optional key must not be ignored: silently dropping it would
    # leave no approvers block at read time, falling the route back to channel
    # membership and widening the approver set the operator meant to narrow.
    model_config = ConfigDict(extra="forbid")

    # A Slack user group whose current members are the approvers. Membership is
    # resolved by the API against Slack at resolve time, never asserted by the
    # caller. Ignored when ``users`` is set.
    group: str | None = None
    # An explicit allowlist of Slack user IDs. Takes precedence over ``group``
    # (issue #420 settles the precedence rather than refusing the combination),
    # and needs no Slack lookup at all.
    users: list[str] | None = None
    # An explicit list of approver email addresses (ADR-0177 amendment), read only for a
    # card shown in an email thread. Separate from the binding's
    # ``allowed_callers``: being allowed to talk to a bot is not being allowed to
    # approve what it does. Stored lowercase, the form the mail adapter reports a
    # verified sender in.
    emails: list[str] | None = None

    @field_validator("group")
    @classmethod
    def _check_group(cls, value: str | None) -> str | None:
        if value is None:
            return value
        if not SLACK_USERGROUP_ID.match(value):
            raise ValueError(
                f"approvers group {value!r} is not a Slack user-group ID: pass "
                "the ID (e.g. S0123ABCD), not a @handle or a name -- a handle "
                "never resolves, and a C-prefixed value is a channel, not a "
                "user group. Find it via the usergroups.list API."
            )
        return value

    @field_validator("users")
    @classmethod
    def _check_users(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return value
        if not value:
            # Neither "unset" (omit the key) nor "nobody may approve": as silent
            # config the latter is a footgun, since the approval could then only
            # ever expire.
            raise ValueError("approvers users, when present, must contain at least one user ID")
        for user in value:
            if user.startswith("oidc:"):
                issuer, separator, subject = user.removeprefix("oidc:").partition(" ")
                if not separator or not issuer or not subject:
                    raise ValueError("OIDC approver entries require an exact issuer and subject")
                _issuer_text(issuer)
                _ticket_text(subject)
            elif not SLACK_USER_ID.match(user):
                raise ValueError(
                    f"approvers user {user!r} is not a Slack user ID: pass the "
                    "ID (e.g. U0123ABCD, or W0123ABCD on enterprise grid), not "
                    "a @handle or a display name."
                )
        return value

    @field_validator("emails")
    @classmethod
    def _check_emails(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return value
        if not value:
            # The same footgun as an empty ``users``: silent config for "nobody",
            # so every email approval on the route could only ever expire.
            raise ValueError("approvers emails, when present, must contain at least one address")
        stored: list[str] = []
        for address in value:
            if len(address) > CALLER_MAX_CHARS or not EMAIL_CALLER.match(address):
                raise ValueError(
                    f"approvers email {address[:CALLER_MAX_CHARS]!r} is not one bare "
                    "email address: list exact addresses like approver@example.com, "
                    "with no display name, no angle brackets and no domain-only or "
                    "wildcard entries."
                )
            normalized = normalize_caller_id(EMAIL_KIND, address)
            if normalized not in stored:
                stored.append(normalized)
        if len(stored) > MAX_ALLOWED_CALLERS:
            raise ValueError(
                f"approvers emails holds {len(stored)} distinct addresses; the limit "
                f"is {MAX_ALLOWED_CALLERS} per route."
            )
        return stored

    @model_validator(mode="after")
    def _check_not_empty(self) -> "ApprovalApprovers":
        if self.group is None and self.users is None and self.emails is None:
            raise ValueError(
                "approvers must declare at least one of group, users or emails; "
                "omit the approvers block entirely to keep channel membership"
            )
        return self

    @property
    def slack_declared(self) -> bool:
        """Whether this block names any Slack approver (``users`` or ``group``)."""

        return self.users is not None or self.group is not None


class ApprovalResolutionTarget(ChannelBinding):
    """A fixed channel for a route's approval card.

    ``kind`` is an explicit extension point, but it is intentionally Slack-only
    until a second adapter can present the scoped verified identity ADR-0096
    requires. Merely teaching an adapter to render buttons cannot widen this
    authority boundary. A card reaches any other channel only through
    ``ApprovalRequestingSurfaceTarget``, and only in the conversation that
    asked (ADR-0177).
    """

    kind: Literal["slack"]


REQUESTING_SURFACE_MODE = "requesting_surface"


class ApprovalRequestingSurfaceTarget(BaseModel):
    """Show the card in the conversation that asked, on any channel (ADR-0177).

    The other form of a route's ``resolution``: instead of a fixed Slack
    channel, the card goes where the request was asked, exactly as a routeless
    approval's card already does. Who may answer then follows the channel the
    card lands on: Slack keeps its approver sets, and any other channel admits
    only an address on the route's approver ``emails`` (``approvers.EmailApprovers``,
    ADR-0177 amendment).

    Strict on purpose. ``mode`` is the whole object: a stray ``kind`` or
    ``address`` beside it is a mix of the two forms, which the ADR refuses
    rather than guessing which half the operator meant.
    """

    model_config = ConfigDict(extra="forbid")

    mode: Literal["requesting_surface"]


APPROVER_DM_MODE = "approver_dm"


class ApprovalApproverDmTarget(BaseModel):
    """Deliver the one card to the selected approver's DM (ADR 0272 decision 1).

    The third form of a route's ``resolution``. ``identity`` names the Slack
    bot identity (the same lowercase slug as a notification target's
    ``adapter``; ``default`` is the default app and is stored as written) whose
    installation posts the card to the one canonical person an approver ticket
    selected. Valid only on a route that also registers ``approver_ticket``, and
    never with a ``notification``; the route writer checks the first and that
    the identity has a registered receiver. Strict, like the requesting-surface
    form: no ``kind``, ``address`` or recipient may ride beside it.
    """

    model_config = ConfigDict(extra="forbid")

    mode: Literal["approver_dm"]
    identity: str

    @field_validator("identity")
    @classmethod
    def _identity_slug(cls, value: str) -> str:
        if not CHANNEL_KIND.match(value) or value == BUILTIN_CLUSTER_MESSAGE_ADAPTER:
            raise ValueError(
                "approver_dm identity must name a configured Slack bot identity as a "
                "lowercase slug, for example default"
            )
        return value


class ApprovalNotificationTarget(ChannelRouteWrite, _StoredWithoutNulls):
    """A visibility-only approval ping target and its server-side transport.

    A Slack target names no transport, and may name its identity in
    `adapter`. Every other kind needs the full endpoint/adapter pair at write
    time, so a declared notification cannot persist as a permanently
    undeliverable best-effort branch.
    """

    @model_validator(mode="after")
    def _default_identity_stays_implicit(self) -> "ApprovalNotificationTarget":
        # A stored JSON document, not a route row: keep the default implicit so
        # stored routes and every comparison of them are unchanged.
        if self.kind == SLACK_KIND and self.adapter == DEFAULT_IDENTITY:
            self.__dict__["adapter"] = None
        return self

    @model_validator(mode="after")
    def _require_non_slack_transport(self) -> "ApprovalNotificationTarget":
        if self.kind != "slack" and self.endpoint is None:
            raise ValueError(
                "a non-slack approval notification target requires both endpoint "
                "and adapter; only slack can use the worker's configured default "
                "transport"
            )
        return self


MAX_TICKET_TEXT_BYTES = 256
MAX_ISSUER_BYTES = 2048
MAX_ROLE_POLICY_VERSION = 2_147_483_647
_BASE64URL = re.compile(r"[A-Za-z0-9_-]+")


def _clean_ticket_text(value: str, limit: int) -> str:
    """The frozen ticket contract's text hygiene (ADR 0271): bounded UTF-8, no
    surrounding whitespace and no control characters, so a registered value
    compares byte for byte with the signed ticket claim."""

    if value != value.strip() or any(ord(c) < 32 or 127 <= ord(c) <= 159 for c in value):
        raise ValueError("must carry no surrounding whitespace or control characters")
    if not 1 <= len(value.encode("utf-8")) <= limit:
        raise ValueError(f"must be 1 to {limit} UTF-8 bytes")
    return value


def _ticket_text(value: str) -> str:
    return _clean_ticket_text(value, MAX_TICKET_TEXT_BYTES)


def _issuer_text(value: str) -> str:
    return _clean_ticket_text(value, MAX_ISSUER_BYTES)


TicketText = Annotated[str, AfterValidator(_ticket_text)]


class ApproverTicketCeilingUser(_StoredWithoutNulls):
    """One exact canonical person the operator allows inside the pinned role."""

    model_config = ConfigDict(extra="forbid")

    issuer: Annotated[str, AfterValidator(_issuer_text)]
    subject: TicketText


class ApproverTicketCeiling(_StoredWithoutNulls):
    """The operator ceiling a selector chooses inside (ADR 0271 decision 1).

    ``approver_role_version`` names the agent access-policy version whose
    approver role the operator approves. ``approver_role`` is server-owned: the
    platform pins that role's canonical JSON on write and returns it on
    readback, and a write may echo it back unchanged or omit it.
    """

    model_config = ConfigDict(extra="forbid")

    approver_role_version: Annotated[int, Field(strict=True, ge=1, le=MAX_ROLE_POLICY_VERSION)]
    users: (
        Annotated[list[ApproverTicketCeilingUser], Field(min_length=1, max_length=128)] | None
    ) = None
    approver_role: Annotated[str, Field(strict=True, min_length=2)] | None = None

    @field_validator("users")
    @classmethod
    def _unique_users(
        cls, value: list[ApproverTicketCeilingUser] | None
    ) -> list[ApproverTicketCeilingUser] | None:
        if value is not None and len({(u.issuer, u.subject) for u in value}) != len(value):
            raise ValueError("ceiling users must name each issuer and subject once")
        return value


class _TicketSigner(_StoredWithoutNulls):
    """One hosted connector tool and the Ed25519 key its preparation tickets carry."""

    model_config = ConfigDict(extra="forbid")

    connector: TicketText
    tool: TicketText
    key_id: TicketText
    public_key: str

    @field_validator("connector")
    @classmethod
    def _hosted_connector(cls, value: str) -> str:
        # The live name is mcp__<connector>__<tool>, split once on the first
        # "__"; a plugin server is never a hosted connector.
        if "__" in value or value.startswith("plugin_"):
            raise ValueError(
                "connector must be a declared hosted connector name: no '__' and no "
                "'plugin_' prefix"
            )
        return value

    @field_validator("public_key")
    @classmethod
    def _ed25519_public_key(cls, value: str) -> str:
        if _BASE64URL.fullmatch(value):
            try:
                raw = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
            except ValueError:
                raw = b""
            if len(raw) == 32 and base64.urlsafe_b64encode(raw).rstrip(b"=").decode() == value:
                return value
        raise ValueError("public_key must be the unpadded base64url of a 32-byte Ed25519 key")

    def public_key_bytes(self) -> bytes:
        return base64.urlsafe_b64decode(self.public_key + "=" * (-len(self.public_key) % 4))


class ApproverTicketRegistration(_TicketSigner):
    """A selector registered on one approval route (ADR 0271 decision 1).

    One hosted connector and one exact upstream tool, the Ed25519 public key
    (unpadded base64url of 32 bytes) and key id its tickets are verified with,
    and the mandatory ceiling. The private key never reaches the platform.
    """

    ceiling: ApproverTicketCeiling


class SourceTicketSignerRegistration(_TicketSigner):
    """A provenance-only preparation signer on an explicit-users route (ADR 0297).

    The same connector, tool, key id and public key as ``approver_ticket``, and
    no ceiling: the route's ``approvers.users`` list decides who resolves. Its
    ``cat2`` tickets carry an empty ``approvers`` array and the signed source
    provenance an approver must acknowledge. It enables neither dynamic
    selection nor requester exclusion, and is mutually exclusive with an
    ``approver_ticket`` registration for the same connector tool.
    """


class ApprovalExemptGroup(_StoredWithoutNulls):
    """The one identity provider group exempt from requester exclusion (ADR 0271).

    Named by canonical issuer and stable group id, compared byte for byte with
    the requester's current directory groups at answer time.
    """

    model_config = ConfigDict(extra="forbid")

    issuer: Annotated[str, AfterValidator(_issuer_text)]
    id: TicketText


class ApprovalSeparation(_StoredWithoutNulls):
    """Requester exclusion on an approval route (ADR 0271 decision 6).

    On a route that registers an ``approver_ticket`` selector, omitting it
    stores ``{"exclude_requester": true}`` and ``false`` is the audited opt-out.
    On any other route it is stored as written: ``true`` enables static
    exclusion, and omitting it keeps ordinary ADR 0106 self-confirmation.
    ``exempt_group`` is valid only beside ``exclude_requester: true``.
    """

    model_config = ConfigDict(extra="forbid")

    exclude_requester: Annotated[bool, Field(strict=True)]
    exempt_group: ApprovalExemptGroup | None = None

    @model_validator(mode="after")
    def _exemption_needs_exclusion(self) -> "ApprovalSeparation":
        if self.exempt_group is not None and not self.exclude_requester:
            raise ValueError(
                "exempt_group applies only with exclude_requester true: an exemption "
                "without requester exclusion is invalid (ADR 0271 decision 6)"
            )
        return self


class ApprovalRouteBinding(_StoredWithoutNulls):
    """One strict workspace binding for a declared approval route (#1460).

    ``resolution`` is the single verified-identity action surface: a fixed
    Slack channel, the conversation that asked (ADR-0177), or the one selected
    approver's DM (ADR 0272).
    ``notification`` may make the pending request visible elsewhere, but its
    message carries no interaction. ``approvers`` continues to narrow WHO may
    act through the resolution card path and is never inferred from notification
    recipients. ``approver_ticket`` registers a per-request approver selector and
    ``separation`` the route's requester exclusion, with or without a selector
    (ADR 0271).
    """

    model_config = ConfigDict(extra="forbid")

    _explicit_null_fields = frozenset({"expires_in_seconds"})

    resolution: (
        ApprovalResolutionTarget | ApprovalRequestingSurfaceTarget | ApprovalApproverDmTarget
    )
    notification: ApprovalNotificationTarget | None = None
    approvers: ApprovalApprovers | None = None
    expires_in_seconds: int | None = Field(default=None, strict=True, gt=0, le=315_360_000)
    remind_every_s: int | None = Field(default=None, strict=True, gt=0, le=2**31 - 1)
    proof_required_tools: list[str] | None = Field(default=None, min_length=1, max_length=256)

    @field_validator("proof_required_tools")
    @classmethod
    def _proof_tools_are_connector_tools(cls, value: list[str] | None) -> list[str] | None:
        if value is not None and (
            len(value) != len(set(value))
            or any(re.fullmatch(r"mcp__(?!plugin_)[^_].*?__.+", tool) is None for tool in value)
        ):
            raise ValueError("proof_required_tools must list distinct MCP connector tools")
        return value

    approver_ticket: ApproverTicketRegistration | None = None
    source_ticket_signer: SourceTicketSignerRegistration | None = None
    separation: ApprovalSeparation | None = None

    @model_validator(mode="after")
    def _source_signer_needs_explicit_users(self) -> "ApprovalRouteBinding":
        # ADR 0297: the provenance-only path resolves through the explicit users
        # list, and one route registers one signing authority.
        if self.source_ticket_signer is None:
            return self
        if self.approver_ticket is not None:
            raise ValueError(
                "source_ticket_signer and approver_ticket are mutually exclusive: a "
                "connector tool has one signing authority"
            )
        if self.approvers is None or not self.approvers.users:
            raise ValueError(
                "source_ticket_signer needs an explicit approvers.users list: the "
                "provenance-only route resolves only through listed users"
            )
        return self

    @model_validator(mode="after")
    def _emails_need_the_requesting_surface(self) -> "ApprovalRouteBinding":
        # ADR-0177 amendment A1: only a requesting_surface route shows its card in
        # an email thread. A fixed target is a Slack channel, where an address
        # can never be verified, so an email list there could only admit nobody.
        if (
            self.approvers is not None
            and self.approvers.emails is not None
            and not isinstance(self.resolution, ApprovalRequestingSurfaceTarget)
        ):
            raise ValueError(
                "approvers emails need a requesting_surface resolution: a fixed "
                "target shows its card in Slack, where an email address cannot be "
                'verified. Use {"mode": "requesting_surface"}, or list Slack users.'
            )
        return self

    @model_validator(mode="after")
    def _targets_must_differ(self) -> "ApprovalRouteBinding":
        if isinstance(self.resolution, ApprovalApproverDmTarget):
            if self.notification is not None:
                # ADR 0272 decision 1: one card in one DM, and nothing else.
                raise ValueError(
                    "approver_dm_notification: an approver_dm resolution cannot carry a "
                    "notification; the card goes only to the selected approver's DM"
                )
            return self
        if isinstance(self.resolution, ApprovalRequestingSurfaceTarget):
            if self.notification is not None:
                # ADR-0177 decision 1: the card already joins the thread that
                # asked, so there is nobody further to notify.
                raise ValueError(
                    "a requesting_surface resolution cannot carry a notification: "
                    "the card is already shown in the conversation that asked"
                )
            return self
        if self.notification is not None and (
            self.resolution.kind,
            self.resolution.address,
        ) == (self.notification.kind, self.notification.address):
            raise ValueError(
                "approval notification must differ from the resolution target; "
                "a duplicate target adds no notification surface"
            )
        return self


class ApprovalTargetOut(ChannelBindingOut):
    """Display-safe target identity; stored transport is write-only.

    This is deliberately a tolerant read projection. Write models validate the
    channel kind/address pair before persistence, while reads must still expose
    a malformed historical address so an operator can repair it.
    """

    # Stored bindings contain endpoint/adapter. Accept and discard those
    # server-controlled fields so AgentOut never discloses them. `endpoint` is
    # not a declared field at all, so `extra="ignore"` drops it; `adapter` IS
    # declared, inherited from `ChannelBindingOut` (ADR-0168 decision 3), but
    # a notification/resolution target's `adapter` is TRANSPORT (which egress
    # credential authenticates it), not a route identity -- decision 3 only
    # widens the read shape for an agent's own channel bindings, whose
    # `adapter` names the Slack app -- so it is excluded from serialization
    # here to keep this read shape exactly as it always was.
    model_config = ConfigDict(extra="ignore")

    adapter: str | None = Field(default=None, exclude=True)
    # A binding's caller list (ADR 0175), inherited from `ChannelBindingOut`,
    # has no meaning on an approval target, which is where a card is posted,
    # not a place a caller starts a turn; excluded for the same reason as
    # `adapter` above, so this read shape stays exactly as it was.
    allowed_callers: list[str] | None = Field(default=None, exclude=True)
    allowed_approvers: list[str] | None = Field(default=None, exclude=True)
    # A tracker surface's trigger label (#4361), inherited from
    # `ChannelBindingOut`, starts no work on an approval target; excluded so
    # this read shape stays exactly as it was.
    trigger_label: str | None = Field(default=None, exclude=True)
    # Reply wire opt-in is a channel binding column, not part of a card target.
    reply_wire_version: str | None = Field(default=None, exclude=True)


class ApprovalApproversOut(BaseModel):
    """Repair-oriented read projection of the stored approver declaration."""

    model_config = ConfigDict(extra="ignore")

    group: str | None = None
    users: list[str] | None = None
    emails: list[str] | None = None


class ApprovalRequestingSurfaceTargetOut(BaseModel):
    """Read projection of ``ApprovalRequestingSurfaceTarget`` (ADR-0177).

    Tolerant like every read shape here, so a hand-edited row still reads back
    for repair instead of failing the whole agent response.
    """

    model_config = ConfigDict(extra="ignore")

    mode: str


class ApprovalApproverDmTargetOut(BaseModel):
    """Read projection of ``ApprovalApproverDmTarget`` (ADR 0272); tolerant for repair."""

    model_config = ConfigDict(extra="ignore")

    mode: Literal["approver_dm"]
    identity: str


class ApproverTicketCeilingUserOut(BaseModel):
    """Read projection of one ceiling user; tolerant for repair."""

    model_config = ConfigDict(extra="ignore")

    issuer: str | None = None
    subject: str | None = None


class ApproverTicketCeilingOut(BaseModel):
    """Read projection of a registration ceiling, including the server-owned pin."""

    model_config = ConfigDict(extra="ignore")

    approver_role_version: int | None = None
    approver_role: str | None = None
    users: list[ApproverTicketCeilingUserOut] | None = None


class ApproverTicketOut(BaseModel):
    """Read projection of a selector registration (ADR 0271). The public key is
    public material and reads back so a readback can be written back."""

    model_config = ConfigDict(extra="ignore")

    connector: str | None = None
    tool: str | None = None
    key_id: str | None = None
    public_key: str | None = None
    ceiling: ApproverTicketCeilingOut | None = None


class SourceTicketSignerOut(BaseModel):
    """Read projection of a source-ticket signer registration (ADR 0297). The
    public key is public material and reads back so a readback can be written
    back."""

    model_config = ConfigDict(extra="ignore")

    connector: str | None = None
    tool: str | None = None
    key_id: str | None = None
    public_key: str | None = None


class ApprovalExemptGroupOut(BaseModel):
    """Read projection of a stored exempt group; tolerant for repair."""

    model_config = ConfigDict(extra="ignore")

    issuer: str | None = None
    id: str | None = None


class ApprovalSeparationOut(BaseModel):
    """Read projection of the stored, effective requester exclusion.

    ``exempt_group`` is omitted, not null, when the route stores none, so a
    route without one reads back exactly as before.
    """

    model_config = ConfigDict(extra="ignore")

    exclude_requester: bool | None = None
    exempt_group: ApprovalExemptGroupOut | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class ApprovalRouteBindingOut(BaseModel):
    """The required resolution plus optional, redacted visibility policy.

    ``approver_ticket``, ``source_ticket_signer`` and ``separation`` are
    omitted, not null, on a route without them, so every existing route reads
    back exactly as before.
    """

    model_config = ConfigDict(extra="ignore")

    resolution: (
        ApprovalTargetOut | ApprovalApproverDmTargetOut | ApprovalRequestingSurfaceTargetOut
    )
    notification: ApprovalTargetOut | None = None
    approvers: ApprovalApproversOut | None = None
    expires_in_seconds: int | None = None
    remind_every_s: int | None = None

    @model_serializer(mode="wrap")
    def _preserve_deadline_presence(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        result: dict[str, Any] = handler(self)
        if "expires_in_seconds" not in self.model_fields_set:
            result.pop("expires_in_seconds", None)
        if self.remind_every_s is None:
            result.pop("remind_every_s", None)
        return result

    @classmethod
    def __get_pydantic_json_schema__(
        cls, core_schema: CoreSchema, handler: GetJsonSchemaHandler
    ) -> JsonSchemaValue:
        return handler(
            cast(
                CoreSchema,
                {key: value for key, value in core_schema.items() if key != "serialization"},
            )
        )

    proof_required_tools: list[str] | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    approver_ticket: ApproverTicketOut | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    source_ticket_signer: SourceTicketSignerOut | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    separation: ApprovalSeparationOut | None = Field(
        default=None, exclude_if=lambda value: value is None
    )


class ApprovalResolve(BaseModel):
    """One resolution attempt. Exactly one attempt wins (compare-and-set), and
    the server-side authorizer decides whether the authenticated principal may
    resolve it. Identity and channel evidence come only from that credential;
    this body carries no caller-asserted actor fields (ADR-0106)."""

    decision: Literal["approved", "rejected"]
    note: str | None = None
    # ADR 0297: the source revision the approver verified, required to approve
    # an approval whose signed preparation flags AI-transcribed content. The
    # CLI and console send the revision; the Slack control sends its SHA-256.
    source_revision: Annotated[str, AfterValidator(_ticket_text)] | None = None
    source_revision_sha256: (
        Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")] | None
    ) = None

    @model_validator(mode="after")
    def _one_acknowledgement(self) -> "ApprovalResolve":
        if self.source_revision is not None and self.source_revision_sha256 is not None:
            raise ValueError("send source_revision or source_revision_sha256, not both")
        return self

    @model_validator(mode="before")
    @classmethod
    def _reject_retired_approval_identity_fields(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        for field in ("resolved_by", "actor_channel"):
            if field in data:
                raise ValueError(
                    f"{field} is no longer accepted by approval resolution "
                    "(ADR-0106): remove the field and authenticate with an "
                    "approval principal instead"
                )
        return data


class _RecoveryRequest(BaseModel):
    """Shared shape of a break-glass request (#2753).

    ``reason`` is the ENTIRE after-the-fact review surface for an operation that
    bypasses the ordinary approver set, so a blank one is refused rather than
    stored: an unexplained administrative rejection is exactly the thing the
    accepted blast radius relies on being reviewable.

    ``recovery_key`` is caller-supplied and makes the operation idempotent. A
    retried request carrying the same key is a READ of the recorded outcome; a
    different key against an already-recovered record is a second intent and a
    conflict.
    """

    reason: str = Field(min_length=1)
    recovery_key: str = Field(min_length=1)

    @field_validator("reason", "recovery_key")
    @classmethod
    def _nonblank(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("must not be blank")
        return stripped


class ApprovalRecover(_RecoveryRequest):
    """One administrative settlement of a stranded approval.

    ``rejected`` is the only disposition there is. There is deliberately no
    approve-on-behalf-of: an administrative path that could grant would let a
    platform-key holder authorize the action a human was asked about, which is
    a different power from settling a record nobody can reach.
    """

    disposition: Literal["rejected"]


class ApprovalRecoveryOut(BaseModel):
    """The RECORDED outcome of an administrative settlement.

    Every field is read back off the row, so a replay of the same
    ``recovery_key`` renders an identical body rather than a fresh one.
    """

    model_config = ConfigDict(from_attributes=True)

    approval_id: uuid.UUID
    status: str
    recovery_key: str | None
    reason: str | None
    actor: str | None
    recovered_at: datetime | None


class ApprovalIdentityFactsOut(BaseModel):
    """Per-row FACTS about one pending approval (#2753).

    Facts, never verdicts: nothing here says a row cannot be resolved. A route
    whose approver set is the card channel's membership is a HEALTHY route that
    any attested chat click resolves, and it is reported like any other row.
    """

    id: uuid.UUID
    agent_id: uuid.UUID | None
    status: str
    route: str | None
    reply_kind: str
    reply_adapter: str | None
    reply_channel: str
    card_channel: str | None
    has_reply_placeholder: bool
    created_at: datetime
    facts: list[str]


class ApprovalReplyIdentityDeclaration(BaseModel):
    """The skeleton the migration workflow consumes.

    Everything but the id is the OPERATOR's to fill in. The report never
    pre-fills provenance it does not have: a guessed reply kind is precisely the
    silent misroute the declaration document exists to prevent.
    """

    approval_id: uuid.UUID
    reply_kind: str | None = None
    reply_adapter: str | None = None
    actor: str | None = None
    reason: str | None = None


class ApprovalIdentityReportOut(BaseModel):
    """A pure read an operator runs on a broken installation.

    It makes no Slack call and reads only ``approvals`` and ``agent_channels``,
    so it still answers against a schema old enough that the fence refuses to
    serve it.
    """

    approvals: list[ApprovalIdentityFactsOut]
    declarations: list[ApprovalReplyIdentityDeclaration]


class ApprovalPrincipalMint(BaseModel):
    """Administrative request to mint one operator approval credential."""

    subject: str = Field(min_length=1)

    @field_validator("subject")
    @classmethod
    def _nonblank_subject(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("subject must not be blank")
        return value


class ApprovalPrincipalOut(BaseModel):
    """One-time delivery of a short-lived operator approval credential."""

    token: str
    subject: str
    kind: Literal["operator"] = "operator"
    expires_at: datetime


class AdapterPrincipalMint(BaseModel):
    """Administrative request to issue one channel adapter credential (ADR-0154)."""

    subject: str = Field(min_length=1)
    binding_ids: list[uuid.UUID] = Field(min_length=1)
    ttl_s: int = Field(
        default=adapter_principal.DEFAULT_TTL_SECONDS,
        gt=0,
        le=adapter_principal.MAX_TTL_SECONDS,
    )

    @field_validator("subject")
    @classmethod
    def _nonblank_subject(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("subject must not be blank")
        return value


class AdapterPrincipalRotate(BaseModel):
    """Self-rotation request: only the next credential's lifetime is chosen."""

    model_config = ConfigDict(extra="forbid")

    ttl_s: int = Field(
        default=adapter_principal.DEFAULT_TTL_SECONDS,
        gt=0,
        le=adapter_principal.MAX_TTL_SECONDS,
    )


class AdapterPrincipalOut(BaseModel):
    """One-time delivery of a channel adapter credential."""

    token: str
    subject: str
    kind: Literal["adapter"] = "adapter"
    binding_ids: list[uuid.UUID]
    scopes: list[str]
    expires_at: datetime


class ApprovalOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    agent_id: uuid.UUID | None
    conversation_id: str
    author: str
    summary: str
    display_summary: str | None = None
    reply_channel: str
    reply_placeholder: str | None
    reply_endpoint: str | None
    dedupe_key: str
    route: str | None
    card_channel: str | None
    # Gate provenance (#544): which gate fired, and the tool a grant is bound to.
    # Both NULL for a pre-#544 row. A permission gate carries granted_tool; a
    # policy gate carries it too when the operator opted the manifest gate into
    # grantability (grantableViaPolicy, #558), and NULL otherwise.
    gate_kind: str | None
    granted_tool: str | None
    status: str
    expires_at: datetime | None
    resolved_by: str | None
    resolution_note: str | None
    created_at: datetime
    resolved_at: datetime | None
    # ADR 0297: the signed source revision an approver must verify and submit
    # to approve, when the preparation flagged AI-transcribed content. Omitted,
    # not null, on every other row, so those read back exactly as before.
    source_revision: str | None = Field(default=None, exclude_if=lambda value: value is None)


class ApprovalCreateOut(ApprovalOut):
    """Display attribution for creation, separate from the durable turn author."""

    requested_by: str | None = None


class ApprovalAuditOut(BaseModel):
    """One audit entry (#247): who attempted what, and the authorizer snapshot
    that counted (or refused) them."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    approval_id: uuid.UUID
    action: str
    actor: str
    actor_channel: str | None
    principal_kind: (
        Literal["chat", "console", "operator", "adapter", "platform", "test_driver"] | None
    )
    authenticated: bool
    # The adapter that transported an `adapter` principal's decision
    # (ADR-0154); `actor` is the sender it authenticated. NULL otherwise.
    principal_subject: str | None
    decision: str
    team_id: uuid.UUID | None = None
    team_epoch: int | None = None
    team_digest: str | None = None
    authorizer: str | None
    authorized: bool
    reason: str | None
    # The membership facts that decided it (#420): the group and the actor's
    # verdict, the allowlist that counted, or the channels compared. NULL for
    # writers that made no membership decision (the expiry sweeper) and for rows
    # written before the column existed.
    evidence: dict[str, Any] | None
    created_at: datetime
