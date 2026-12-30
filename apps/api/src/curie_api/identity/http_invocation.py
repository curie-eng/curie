"""Current HTTP invocation composition. @spec HTTP-INVOCATION-EXECUTION-1/2/4/5/6/15/29."""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Annotated, Any, Literal, Never, Protocol, Self, SupportsIndex

from aci_protocol import PrincipalRef
from curie_internal import identity_context as codec
from curie_internal.identity_authority import (
    IDENTITY_CALLER_WAIT_SECONDS,
    TurnAuthorityRequestV1,
    TurnAuthorityResponseV1,
    TurnAuthorityResponseV2,
    TurnAuthorityScopeV1,
    TurnRequesterV1,
)
from fastapi import HTTPException, Request
from pydantic import Field, model_validator
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from curie_api import (
    admission,
    agent_role_policy,
    approval_selection,
    channel_token,
    identity_fence,
    principal_authority,
)
from curie_api.agent_role_evaluation import RoleFilterContext, evaluate_role_filter_layer
from curie_api.config import get_settings
from curie_api.delivery import (
    BacklogReservation,
    DeliveryEnqueueGuard,
    DeliveryIdentityContext,
    DeliveryValidityWindow,
    is_reply_slot,
)
from curie_api.identity.delivery_validity import identity_delivery_window
from curie_api.identity.http_credential_registry import (
    ProviderCredentialRegistry,
    ResolvedProviderCredential,
)
from curie_api.identity.http_transport import (
    ADMISSION_UNAVAILABLE_DETAIL,
    AdmissionUnavailable,
    HttpIdentityClient,
    HttpIdentityObservation,
)
from curie_api.identity.slack import (
    SLACK_ENTERPRISE_KIND,
    SLACK_WORKSPACE_KIND,
    SlackEvidence,
    derive_registered_sender,
)
from curie_api.identity.source_authenticator import (
    SourceAttestationV1,
    SourceAuthenticatorV1,
    SourceRegistrationV1,
    load_source_authenticator,
)
from curie_api.models import (
    Agent,
    AgentAccessPolicy,
    AgentChannel,
    ChannelIdentity,
    IdentityNamespace,
    Principal,
    ProviderInstallation,
    Team,
    Tenant,
    TenantIdentityProvider,
)
from curie_api.schemas.agent_access import (
    AgentRolePolicyV1,
    RoleConfigurationV1,
    SurfaceAccountSelectorV1,
)
from curie_api.schemas.http_authority import HttpSelectionV1
from curie_api.schemas.http_identity import (
    CanonicalUUID,
    FactsModel,
    FactsRefusal,
    LookupRequestV1,
    NamespaceV1,
    ScopeV1,
    SenderV1,
    ValidatedFacts,
    validate_lookup,
)


class ReceiverRegistrationV1(FactsModel):
    """@spec HTTP-INVOCATION-EXECUTION-1/15."""

    schema_version: codec.Version
    receiver_id: CanonicalUUID
    generation: codec.Generation
    tenant_id: CanonicalUUID
    channel_identity_id: CanonicalUUID
    channel_identity_name: codec.Identifier
    provider_installation_id: CanonicalUUID
    namespace: NamespaceV1
    installation_account: codec.Identifier
    bot_user_id: codec.Identifier
    binding_ids: Annotated[tuple[CanonicalUUID, ...], Field(min_length=1, max_length=256)]
    human_native_ids: Annotated[tuple[codec.Identifier, ...], Field(max_length=256)]
    # Operator-trusted Slack Connect partners (ADR 0261 decision 1). Absent or
    # empty is the existing registration. @spec HTTP-INVOCATION-EXECUTION-24.
    trusted_namespaces: Annotated[tuple[NamespaceV1, ...], Field(max_length=256)] = ()

    @model_validator(mode="after")
    def consistent_scope(self) -> Self:
        """@spec HTTP-INVOCATION-EXECUTION-15/21/24."""
        namespace = self.namespace
        ordinary = (
            namespace.kind == SLACK_WORKSPACE_KIND and namespace.key == self.installation_account
        )
        grid = (
            namespace.kind == SLACK_ENTERPRISE_KIND and namespace.key != self.installation_account
        )
        entries = self.trusted_namespaces
        allowed = {SLACK_WORKSPACE_KIND, SLACK_ENTERPRISE_KIND} if ordinary else {
            SLACK_WORKSPACE_KIND,
        }
        keys = {entry.key for entry in entries}
        ids = {entry.id for entry in entries}
        if (
            namespace.authority != "" or not (ordinary or grid)
            or len(set(self.binding_ids)) != len(self.binding_ids)
            or len(set(self.human_native_ids)) != len(self.human_native_ids)
            or any(entry.authority != "" or entry.kind not in allowed for entry in entries)
            or len(keys) != len(entries) or len(ids) != len(entries)
            or namespace.key in keys or self.installation_account in keys
            or namespace.id in ids
        ):
            raise ValueError("invalid_receiver_registration")
        return self

    def namespace_for_key(self, key: str) -> NamespaceV1 | None:
        """The registered namespace a derived sender key names, if any.

        The registration's own namespace for its own key, otherwise the trusted
        entry with that key. @spec HTTP-INVOCATION-EXECUTION-24.
        """
        if key == self.namespace.key:
            return self.namespace
        return next((entry for entry in self.trusted_namespaces if entry.key == key), None)

    def recorded_namespace(self, recorded: NamespaceV1 | codec.ContextNamespaceV1) -> (
        NamespaceV1 | None
    ):
        """Own namespace or the trusted entry exactly equal to a recorded one.

        Every later check accepts a recorded sender namespace only through this,
        so removing an entry refuses its members. @spec HTTP-INVOCATION-EXECUTION-24.
        """
        value = recorded.model_dump()
        return next((
            candidate for candidate in (self.namespace, *self.trusted_namespaces)
            if candidate.model_dump() == value
        ), None)

    def trusted_keys(self, kind: str) -> frozenset[str]:
        """@spec HTTP-INVOCATION-EXECUTION-24."""
        return frozenset(entry.key for entry in self.trusted_namespaces if entry.kind == kind)


EMAIL_DOMAIN_KIND = "email_domain"
_MAX_EMAIL_DOMAINS = 16


class EmailReceiverRegistrationV1(FactsModel):
    """An operator's mail adapter registration. @spec HTTP-INVOCATION-EXECUTION-29.

    Email bindings have no ChannelIdentity or ProviderInstallation rows, so
    both ids are operator-chosen stable values. Each domain is a namespace
    descriptor the sender's address must fall in.
    """

    schema_version: codec.Version
    receiver_id: CanonicalUUID
    generation: codec.Generation
    tenant_id: CanonicalUUID
    channel_identity_id: CanonicalUUID
    provider_installation_id: CanonicalUUID
    binding_ids: Annotated[tuple[CanonicalUUID, ...], Field(min_length=1, max_length=256)]
    domains: Annotated[
        tuple[NamespaceV1, ...], Field(min_length=1, max_length=_MAX_EMAIL_DOMAINS),
    ]

    @model_validator(mode="after")
    def consistent_domains(self) -> Self:
        """@spec HTTP-INVOCATION-EXECUTION-29: lowercase unique email_domain keys."""
        keys = [domain.key for domain in self.domains]
        if (
            any(
                domain.kind != EMAIL_DOMAIN_KIND or domain.authority != ""
                or domain.key != domain.key.lower() or "@" in domain.key
                or len(domain.key) > 253
                or any(c.isspace() or not c.isprintable() for c in domain.key)
                for domain in self.domains
            )
            or len(set(keys)) != len(keys)
            or len({domain.id for domain in self.domains}) != len(self.domains)
            or len(set(self.binding_ids)) != len(self.binding_ids)
        ):
            raise ValueError("invalid_email_receiver_registration")
        return self

    def domain(self, key: str) -> NamespaceV1 | None:
        """The trusted descriptor for one address domain. @spec HTTP-INVOCATION-EXECUTION-29."""
        return next((domain for domain in self.domains if domain.key == key), None)


AnyReceiverRegistration = (
    ReceiverRegistrationV1 | EmailReceiverRegistrationV1 | SourceRegistrationV1
)


def independent_human(registration: AnyReceiverRegistration, native_id: str) -> bool:
    """Operator-declared human evidence; email declares none. @spec HTTP-INVOCATION-EXECUTION-29."""
    return isinstance(registration, ReceiverRegistrationV1) and (
        native_id in registration.human_native_ids
    )


class HttpInvocationRuntime:
    """@spec HTTP-INVOCATION-EXECUTION-1/15/29."""

    __slots__ = (
        "_providers", "_receivers", "_receiver_keys", "_email_receivers", "_email_keys",
        "_context_keys", "_signing_key", "_sources",
    )
    _providers: ProviderCredentialRegistry
    _receivers: Mapping[tuple[str, int], ReceiverRegistrationV1]
    _receiver_keys: codec.IdentityKeyring
    _email_receivers: Mapping[tuple[str, int], EmailReceiverRegistrationV1]
    _email_keys: codec.IdentityKeyring
    _context_keys: codec.IdentityKeyring
    _signing_key: tuple[str, int]
    _sources: Mapping[str, tuple[SourceRegistrationV1, SourceAuthenticatorV1]]

    def __new__(cls, *args: object, **kwargs: object) -> Self:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        raise TypeError("http_invocation_runtime_not_public")

    def __setattr__(self, name: str, value: object) -> None:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        raise AttributeError("immutable_http_invocation_runtime")

    def __delattr__(self, name: str) -> None:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        raise AttributeError("immutable_http_invocation_runtime")

    def __getstate__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        raise TypeError("http_invocation_runtime_not_serializable")

    def __reduce_ex__(self, protocol: SupportsIndex) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        raise TypeError("http_invocation_runtime_not_serializable")

    def __repr__(self) -> str:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        return "HttpInvocationRuntime()"

    def __bool__(self) -> Never:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        raise TypeError("http_invocation_runtime_is_not_permission")


def build_http_invocation_runtime(
    providers: ProviderCredentialRegistry,
    receiver_registrations: tuple[tuple[ReceiverRegistrationV1, bytes], ...],
    context_keys: tuple[tuple[str, int, bytes], ...],
    *,
    signing_key: tuple[str, int],
    email_receivers: tuple[tuple[EmailReceiverRegistrationV1, bytes], ...] = (),
    source_authenticators: tuple[SourceRegistrationV1, ...] = (),
) -> HttpInvocationRuntime:
    """@spec HTTP-INVOCATION-EXECUTION-1/15/29."""
    try:
        if (
            type(providers) is not ProviderCredentialRegistry
            or type(receiver_registrations) is not tuple or len(receiver_registrations) > 256
            or type(email_receivers) is not tuple or len(email_receivers) > 256
            or type(source_authenticators) is not tuple or len(source_authenticators) > 256
            or not (receiver_registrations or email_receivers or source_authenticators)
            or type(context_keys) is not tuple or type(signing_key) is not tuple
            or len(signing_key) != 2
        ):
            raise ValueError
        receivers = {}
        receiver_keys = []
        materials = set()
        for item in receiver_registrations:
            if type(item) is not tuple or len(item) != 2:
                raise ValueError
            supplied, material = item
            if type(supplied) is not ReceiverRegistrationV1:
                raise ValueError
            registration = ReceiverRegistrationV1.model_validate(supplied.model_dump())
            pair = (registration.receiver_id, registration.generation)
            if pair in receivers or type(material) is not bytes or len(material) != 32:
                raise ValueError
            if material in materials:
                raise ValueError
            materials.add(material)
            receivers[pair] = registration
            receiver_keys.append((*pair, material))
        email, email_keys = _email_registrations(email_receivers, receivers, materials)
        sources = _source_registrations(source_authenticators, slack=receivers, email=email)
        context_ring = codec.build_identity_keyring("context", context_keys)
        references = set()
        for key_id, generation, material in context_keys:
            if material in materials:
                raise ValueError
            materials.add(material)
            references.add((key_id, generation))
        if (
            type(signing_key[0]) is not str or type(signing_key[1]) is not int
            or signing_key not in references
        ):
            raise ValueError
        runtime = object.__new__(HttpInvocationRuntime)
        object.__setattr__(runtime, "_providers", providers)
        object.__setattr__(runtime, "_receivers", MappingProxyType(receivers))
        object.__setattr__(runtime, "_receiver_keys", codec.build_identity_keyring(
            "receiver", tuple(receiver_keys),
        ))
        object.__setattr__(runtime, "_email_receivers", MappingProxyType(email))
        object.__setattr__(runtime, "_email_keys", codec.build_identity_keyring(
            "receiver", email_keys,
        ))
        object.__setattr__(runtime, "_context_keys", context_ring)
        object.__setattr__(runtime, "_signing_key", signing_key)
        object.__setattr__(runtime, "_sources", MappingProxyType(sources))
        return runtime
    except Exception:  # noqa: BLE001 - initializer failures never disclose key material.
        raise ValueError("invalid_http_invocation_runtime") from None


def _email_registrations(
    supplied: tuple[tuple[EmailReceiverRegistrationV1, bytes], ...],
    slack: Mapping[tuple[str, int], ReceiverRegistrationV1],
    materials: set[bytes],
) -> tuple[dict[tuple[str, int], EmailReceiverRegistrationV1], tuple[tuple[str, int, bytes], ...]]:
    """Email registrations whose keys and ids are unique across the runtime.

    Several registrations may trust one domain, but only under one namespace
    id, and that id names no other domain (ADR 0266). ``materials`` already
    holds every Slack receiver key and gains each email key, so the later
    context keys are compared against both.
    @spec HTTP-INVOCATION-EXECUTION-29.
    """
    slack_ids = {registration.receiver_id for registration in slack.values()}
    slack_scopes = {
        value for registration in slack.values()
        for value in (registration.channel_identity_id, registration.provider_installation_id)
    }
    # Own and trusted Slack namespaces alike. @spec HTTP-INVOCATION-EXECUTION-24/29.
    slack_namespaces = {
        namespace.id for registration in slack.values()
        for namespace in (registration.namespace, *registration.trusted_namespaces)
    }
    slack_bindings = {
        binding for registration in slack.values() for binding in registration.binding_ids
    }
    registrations: dict[tuple[str, int], EmailReceiverRegistrationV1] = {}
    keys: list[tuple[str, int, bytes]] = []
    receiver_ids: set[str] = set()
    scopes: set[str] = set()
    # One namespace id per domain key and one domain key per namespace id.
    namespace_of: dict[str, str] = {}
    domain_of: dict[str, str] = {}
    bindings: set[str] = set()
    for item in supplied:
        if type(item) is not tuple or len(item) != 2:
            raise ValueError
        value, material = item
        if type(value) is not EmailReceiverRegistrationV1:
            raise ValueError
        registration = EmailReceiverRegistrationV1.model_validate(value.model_dump())
        own_scope = {registration.channel_identity_id, registration.provider_installation_id}
        own_bindings = set(registration.binding_ids)
        if (
            registration.receiver_id in receiver_ids or registration.receiver_id in slack_ids
            or own_scope & (scopes | slack_scopes)
            or any(
                domain.id in slack_namespaces
                or namespace_of.get(domain.key, domain.id) != domain.id
                or domain_of.get(domain.id, domain.key) != domain.key
                for domain in registration.domains
            )
            or own_bindings & (bindings | slack_bindings)
            or type(material) is not bytes or len(material) != 32 or material in materials
        ):
            raise ValueError
        receiver_ids.add(registration.receiver_id)
        scopes |= own_scope
        for domain in registration.domains:
            namespace_of[domain.key] = domain.id
            domain_of[domain.id] = domain.key
        bindings |= own_bindings
        materials.add(material)
        pair = (registration.receiver_id, registration.generation)
        registrations[pair] = registration
        keys.append((*pair, material))
    return registrations, tuple(keys)


def _source_registrations(
    supplied: tuple[SourceRegistrationV1, ...],
    *,
    slack: Mapping[tuple[str, int], ReceiverRegistrationV1],
    email: Mapping[tuple[str, int], EmailReceiverRegistrationV1],
) -> dict[str, tuple[SourceRegistrationV1, SourceAuthenticatorV1]]:
    """Keep external source registrations disjoint from built-in identities."""
    builtins: tuple[ReceiverRegistrationV1 | EmailReceiverRegistrationV1, ...] = (
        *slack.values(), *email.values(),
    )
    bindings = {binding for registration in builtins for binding in registration.binding_ids}
    receiver_ids = {registration.receiver_id for registration in builtins}
    scope_ids = {
        value for registration in builtins
        for value in (registration.channel_identity_id, registration.provider_installation_id)
    }
    builtin_namespace_ids = {
        item.id for registration in slack.values()
        for item in (registration.namespace, *registration.trusted_namespaces)
    } | {item.id for registration in email.values() for item in registration.domains}
    sources = {}
    namespaces: dict[str, tuple[str, str, codec.ContextNamespaceV1]] = {}
    for configured in supplied:
        if type(configured) is not SourceRegistrationV1:
            raise ValueError
        registration = SourceRegistrationV1.model_validate(configured)
        own_scope = {registration.channel_identity_id, registration.provider_installation_id}
        namespace = registration.namespace
        descriptor = (registration.tenant_id, registration.kind, namespace)
        if (
            registration.binding_id in bindings or registration.receiver_id in receiver_ids
            or len(own_scope) != 2 or own_scope & scope_ids
            or namespace.id in builtin_namespace_ids
            or namespaces.get(namespace.id, descriptor) != descriptor
        ):
            raise ValueError
        sources[registration.binding_id] = (
            registration, load_source_authenticator(registration.authenticator),
        )
        bindings.add(registration.binding_id)
        receiver_ids.add(registration.receiver_id)
        scope_ids |= own_scope
        namespaces[namespace.id] = descriptor
    return sources


def registered_external_source(
    runtime: object, binding: AgentChannel,
) -> SourceRegistrationV1 | None:
    """Match an operator registration to the current target binding."""
    if type(runtime) is not HttpInvocationRuntime:
        return None
    selected = runtime._sources.get(str(binding.id))
    if selected is None:
        return None
    source, _ = selected
    if source.kind != binding.kind or source.tenant_id != str(binding.tenant_id):
        return None
    return source


def registers_binding_identity(
    runtime: HttpInvocationRuntime | None, *, tenant_id: uuid.UUID, kind: str, adapter: str | None,
) -> bool:
    """Whether an operator registration names this binding's Slack identity.

    Every binding of a registered identity counts, listed in binding_ids or not,
    so an unlisted one refuses at ingress instead of staying legacy. No runtime
    registers nothing. @spec HTTP-INVOCATION-EXECUTION-22.
    """
    if runtime is None or kind != "slack":
        return False
    name = adapter or "default"
    return any(
        registration.tenant_id == str(tenant_id) and registration.channel_identity_name == name
        for registration in runtime._receivers.values()
    )


def registered_binding_ids(runtime: object, tenant_id: uuid.UUID) -> frozenset[str]:
    """Binding ids an operator receiver registration of this tenant lists.

    Both Slack registrations (``ReceiverRegistrationV1``) and email
    registrations (``EmailReceiverRegistrationV1``) count, by their explicit
    ``binding_ids`` only. HTTP classification is deliberately not consulted: a
    migrated or filtered role classifies a binding as HTTP-required with no
    receiver behind it. No runtime, or anything that is not the API's own
    runtime, registers nothing. @spec CONNECTOR-REQUESTER-1.
    """
    if type(runtime) is not HttpInvocationRuntime:
        return frozenset()
    tenant = str(tenant_id)
    registrations: tuple[AnyReceiverRegistration, ...] = (
        *runtime._receivers.values(),
        *runtime._email_receivers.values(),
    )
    return frozenset(
        binding
        for registration in registrations
        if registration.tenant_id == tenant
        for binding in registration.binding_ids
    )


async def tenant_selects_http_identity(session: AsyncSession, tenant_id: uuid.UUID) -> bool:
    """Whether the tenant has an HTTP identity selection.

    SQL presence keeps corrupt JSON null out of the legacy path (criteria 15
    and 17). @spec HTTP-INVOCATION-EXECUTION-22 CONNECTOR-REQUESTER-1.
    """
    selected = await session.scalar(
        select(TenantIdentityProvider.http_selection.is_not(None)).where(
            TenantIdentityProvider.tenant_id == tenant_id,
        )
    )
    return selected is True


async def binding_requires_http_identity(
    session: AsyncSession, runtime: HttpInvocationRuntime | None, binding: AgentChannel,
) -> bool:
    """The one per-binding HTTP classification.

    SQL presence keeps corrupt JSON null out of the legacy path (criteria 15 and
    17). In a selected tenant a registered identity requires HTTP identity, and
    so does an agent whose invocation or approver role only HTTP facts can
    evaluate. Turn ingress, the worker's classification route and approval
    continuity all ask this. @spec HTTP-INVOCATION-EXECUTION-22
    HTTP-APPROVAL-CONTINUITY-14.

    So does every binding of an agent whose route map registers a selector,
    enforces requester exclusion or an exemption, or cannot be read: only HTTP
    facts can judge those routes (ADR 0271 decision 5). A protected external
    registration requires HTTP identity even when no authority is selected.
    @spec REQUEST-APPROVAL-5/6 HTTP-INVOCATION-EXECUTION-33.
    """
    if registered_external_source(runtime, binding) is not None:
        return True
    if not await tenant_selects_http_identity(session, binding.tenant_id):
        return False
    if registers_binding_identity(
        runtime, tenant_id=binding.tenant_id, kind=binding.kind, adapter=binding.adapter,
    ):
        return True
    if await _routes_need_http_facts(session, binding):
        return True
    return await _roles_need_http_facts(session, binding)


async def _routes_need_http_facts(session: AsyncSession, binding: AgentChannel) -> bool:
    """The binding's agent has a canonical or unreadable approval route.

    Read fresh by agent id; a missing agent row reads as not required, as the
    role check does. @spec REQUEST-APPROVAL-5/6.
    """
    routes = await session.scalar(
        select(Agent.approval_routes).where(Agent.id == binding.agent_id),
    )
    return approval_selection.routes_require_http(routes)


async def _roles_need_http_facts(session: AsyncSession, binding: AgentChannel) -> bool:
    """A migrated or filtered invocation or approver role is never legacy-evaluable.

    A migrated role keeps no team requirement and agent-owned filters are read
    only from HTTP facts, so the legacy path would admit callers, or answer
    approvals for actors, they exclude. An unreadable policy fails closed.
    @spec HTTP-INVOCATION-EXECUTION-22 HTTP-APPROVAL-CONTINUITY-14.
    """
    result = (await session.execute(select(
        AgentAccessPolicy, AgentAccessPolicy.role_configuration.is_(None),
    ).where(AgentAccessPolicy.agent_id == binding.agent_id))).one_or_none()
    if result is None:
        return False
    row, sql_null = result
    try:
        policy = agent_role_policy.stored_snapshot(
            row, sql_null, tenant_id=binding.tenant_id, agent_id=binding.agent_id,
        )
    except agent_role_policy.RolePolicyRefusal:
        return True
    if policy is None:
        return False
    return any(
        _role_requires_http(role) for role in (policy.roles.invocation, policy.roles.approver)
    )


def _role_requires_http(role: RoleConfigurationV1 | None) -> bool:
    return role is not None and (role.legacy_state == "migrated" or role.filter is not None)


def _invalid_receiver() -> Never:
    """@spec HTTP-INVOCATION-EXECUTION-2/15."""
    raise HTTPException(401, "invalid_http_receiver")


def _unavailable() -> Never:
    """@spec HTTP-INVOCATION-EXECUTION-4/15."""
    raise HTTPException(503, "identity_authority_unavailable")


def _deny() -> Never:
    """@spec HTTP-INVOCATION-EXECUTION-5/15."""
    raise HTTPException(403, "caller_not_allowed")


def enforce_expected_identity(
    facts: ValidatedFacts, expected: codec.ContextCanonicalV1 | None,
) -> None:
    """Refuse when a signed expectation is not the identity the lookup resolved.

    The comparison is exact on the canonical issuer and subject already on
    ``facts``. A lookup that did not resolve, or that resolved a value the
    canonical identity cannot hold, is a mismatch. It does not look the
    subject up again, and the refusal names no identity values.
    """
    if expected is None:
        return
    try:
        resolved = resolved_identity(facts)
    except ValueError:
        resolved = None
    if resolved != expected:
        raise HTTPException(403, "identity_mismatch")


class OriginalAssociation(Protocol):
    """Preserved invoker provenance a later phase checks. @spec HTTP-APPROVAL-CONTINUITY-8."""

    @property
    def scope(self) -> codec.InvocationScopeV1: ...
    @property
    def receiver_id(self) -> str: ...
    @property
    def receiver_generation(self) -> int: ...
    @property
    def independent_human(self) -> bool: ...
    @property
    def canonical(self) -> codec.ContextCanonicalV1 | None: ...


@dataclass(frozen=True)
class SourceCapture:
    """@spec HTTP-INVOCATION-EXECUTION-4/15."""

    authority: principal_authority.AuthorityCapture
    agent_id: uuid.UUID
    fingerprint: str = field(repr=False)
    sender: SenderV1
    policy: AgentRolePolicyV1 | None
    policy_version: int | None
    retained_group: tuple[str, str] | None


@dataclass(frozen=True)
class AuthenticatedSource:
    """Core-authenticated source, never worker claims. @spec HTTP-INVOCATION-EXECUTION-2/8."""

    binding_id: str
    binding_generation: int
    sender: SenderV1
    agent_id: str | None = None
    address: str | None = None
    represented: codec.ContextCanonicalV1 | None = None
    expected_identity: codec.ContextCanonicalV1 | None = None


def _receiver_source(
    registration: ReceiverRegistrationV1, proof: codec.ReceiverProofV1,
    claims: channel_token.ChannelClaims, body: Any,
) -> AuthenticatedSource:
    """@spec HTTP-INVOCATION-EXECUTION-2/15/21/24/26."""
    # A Connect channel (shared flag True) is attributed by the owner below; an
    # absent flag is never a channel of either kind. A direct message (ADR 0263)
    # is attributed by the same owner and routed by the same binding checks.
    if (
        proof.binding_id != claims.channel_id or proof.binding_generation != claims.generation
        or proof.channel_identity_id != registration.channel_identity_id
        or proof.provider_installation_id != registration.provider_installation_id
        or proof.slack.delivery not in {"app_mention", "message"}
        or type(proof.slack.is_ext_shared_channel) is not bool
        or body.kind != "slack" or body.address != proof.native_channel_id
        or body.delivery_id != proof.delivery_id or body.conversation_id != proof.conversation_id
        # @spec HTTP-INVOCATION-EXECUTION-27: only a Slack timestamp names a slot.
        or (body.reply_ref != "" and not is_reply_slot(body.reply_ref))
    ):
        _invalid_receiver()
    evidence = SlackEvidence.model_validate(proof.slack.model_dump(mode="json"))
    sender, namespace = registered_sender(registration, evidence)
    if sender != body.author:
        _invalid_receiver()
    return AuthenticatedSource(
        claims.channel_id, claims.generation,
        SenderV1(
            provider="slack", channel_identity_id=registration.channel_identity_id,
            provider_installation_id=registration.provider_installation_id,
            namespace=namespace, native_id=sender,
        ),
        address=proof.native_channel_id,
    )


def registered_sender(
    registration: ReceiverRegistrationV1, evidence: SlackEvidence,
) -> tuple[str, NamespaceV1]:
    """The registered sender's native ID and namespace, or invalid receiver.

    @spec HTTP-INVOCATION-EXECUTION-21/24 HTTP-APPROVAL-CONTINUITY-7.
    """
    sender = derive_registered_sender(
        evidence,
        namespace_kind=registration.namespace.kind,
        namespace_authority=registration.namespace.authority,
        namespace_key=registration.namespace.key,
        installation_account=registration.installation_account,
        trusted_workspaces=registration.trusted_keys(SLACK_WORKSPACE_KIND),
        trusted_organisations=registration.trusted_keys(SLACK_ENTERPRISE_KIND),
    )
    namespace = None if not isinstance(sender, tuple) else registration.namespace_for_key(
        sender[0],
    )
    if not isinstance(sender, tuple) or namespace is None:
        _invalid_receiver()
    return sender[1], namespace


async def current_slack_scope(
    session: AsyncSession, registration: ReceiverRegistrationV1, tenant_id: uuid.UUID,
) -> None:
    """The registered Slack identity, installation and namespace rows, current.

    @spec HTTP-INVOCATION-EXECUTION-15/21.
    """
    identity = await session.get(
        ChannelIdentity, uuid.UUID(registration.channel_identity_id), populate_existing=True,
    )
    installation = await session.get(
        ProviderInstallation, uuid.UUID(registration.provider_installation_id),
        populate_existing=True,
    )
    namespace = await session.get(
        IdentityNamespace, uuid.UUID(registration.namespace.id), populate_existing=True,
    )
    if (
        identity is None or identity.tenant_id != tenant_id or identity.provider != "slack"
        or identity.name != registration.channel_identity_name or identity.status != "active"
        or identity.installation_mismatch
        or str(identity.provider_installation_id) != registration.provider_installation_id
        or installation is None or installation.tenant_id != tenant_id
        or installation.provider != "slack" or installation.status != "connected"
        or installation.authority != registration.namespace.authority
        or installation.external_account_id != registration.installation_account
        or namespace is None or namespace.tenant_id != tenant_id or namespace.provider != "slack"
        or namespace.status != "active" or namespace.authority != registration.namespace.authority
        or namespace.kind != registration.namespace.kind
        or namespace.key != registration.namespace.key
    ):
        _invalid_receiver()


def _email_receiver_source(
    runtime: HttpInvocationRuntime, receiver_proof: str,
    claims: channel_token.ChannelClaims, body: Any, submitted_bytes: bytes,
) -> tuple[EmailReceiverRegistrationV1, AuthenticatedSource, codec.EmailReceiverProofV1]:
    """The sender a registered mail adapter signed for exactly this submission.

    Every mismatch is an invalid receiver; a verified address outside the
    registration's domains is a caller refusal. Both precede any lookup. The
    verified proof is returned for the delivery intent.
    @spec HTTP-INVOCATION-EXECUTION-27/29.
    """
    proof = codec.verify_email_receiver_proof(receiver_proof, runtime._email_keys)
    if not isinstance(proof, codec.EmailReceiverProofV1):
        _invalid_receiver()
    registration = runtime._email_receivers.get((proof.receiver_id, proof.receiver_generation))
    listing = [
        candidate for candidate in runtime._email_receivers.values()
        if claims.channel_id in candidate.binding_ids
    ]
    author = body.author
    if (
        registration is None or listing != [registration]
        or proof.binding_id != claims.channel_id
        or proof.body_sha256 != hashlib.sha256(submitted_bytes).hexdigest()
        or body.kind != "email" or type(author) is not str
        or proof.delivery_id != body.delivery_id or proof.sender != author.lower()
    ):
        _invalid_receiver()
    namespace = registration.domain(proof.sender.rpartition("@")[2])
    if namespace is None:
        _deny()
    signed_expectation = proof.expected_identity
    return registration, AuthenticatedSource(
        claims.channel_id, claims.generation,
        SenderV1(
            provider="email", channel_identity_id=registration.channel_identity_id,
            provider_installation_id=registration.provider_installation_id,
            namespace=namespace, native_id=proof.sender,
        ),
        address=body.address,
        expected_identity=None if signed_expectation is None else codec.ContextCanonicalV1(
            issuer=signed_expectation.issuer, subject=signed_expectation.subject,
        ),
    ), proof


async def _external_receiver_source(
    runtime: HttpInvocationRuntime, receiver_proof: str,
    claims: channel_token.ChannelClaims, body: Any, submitted_bytes: bytes,
) -> tuple[SourceRegistrationV1, AuthenticatedSource, SourceAttestationV1]:
    """@spec HTTP-INVOCATION-EXECUTION-33."""
    configured = runtime._sources.get(claims.channel_id)
    if configured is None or len(receiver_proof) > 16_384:
        _invalid_receiver()
    registration, authenticate = configured
    if body.kind != registration.kind:
        _invalid_receiver()
    try:
        async with asyncio.timeout(2):
            result = await authenticate(receiver_proof)
    except Exception:  # noqa: BLE001 - never expose a proof or verifier configuration.
        _unavailable()
    if type(result) is not SourceAttestationV1:
        _invalid_receiver()
    try:
        proof = SourceAttestationV1.model_validate(result)
    except ValueError:
        _invalid_receiver()
    if (
        proof.receiver_id != registration.receiver_id
        or proof.receiver_generation != registration.generation
        or proof.binding_id != registration.binding_id
        or proof.binding_generation != claims.generation
        or proof.body_sha256 != hashlib.sha256(submitted_bytes).hexdigest()
        or proof.delivery_id != body.delivery_id or proof.issuer != registration.issuer
        or proof.subject != body.author
    ):
        _invalid_receiver()
    signed_expectation = proof.expected_identity
    return registration, _external_source(
        registration, binding_generation=claims.generation,
        represented=codec.ContextCanonicalV1(issuer=proof.issuer, subject=proof.subject),
        address=body.address,
        expected_identity=None if signed_expectation is None else codec.ContextCanonicalV1(
            issuer=signed_expectation.issuer, subject=signed_expectation.subject,
        ),
    ), proof


def _external_source(
    registration: SourceRegistrationV1, *, binding_generation: int,
    represented: codec.ContextCanonicalV1, agent_id: str | None = None, address: str | None = None,
    expected_identity: codec.ContextCanonicalV1 | None = None,
) -> AuthenticatedSource:
    return AuthenticatedSource(
        registration.binding_id, binding_generation,
        SenderV1(
            provider=registration.kind, channel_identity_id=registration.channel_identity_id,
            provider_installation_id=registration.provider_installation_id,
            namespace=NamespaceV1.model_validate(registration.namespace.model_dump()),
            native_id=represented.subject,
        ),
        agent_id=agent_id, address=address, represented=represented,
        expected_identity=expected_identity,
    )


Role = Literal["invocation", "approver"]


async def capture_source(
    session: AsyncSession,
    registration: AnyReceiverRegistration,
    source: AuthenticatedSource,
    *,
    writer_agent: uuid.UUID | None = None,
    role: Role = "invocation",
    binding_identity: bool = True,
) -> tuple[SourceCapture, AgentChannel]:
    """One source's current scope for one role.

    An answering actor's receiver may differ from the binding's identity: its
    required identity comes from the server-resolved approval target, checked by
    the answer owner, so ``binding_identity`` is false there.
    @spec HTTP-INVOCATION-EXECUTION-2/4/5/15/29 HTTP-APPROVAL-CONTINUITY-8.
    """
    tenant_id = uuid.UUID(registration.tenant_id)
    if writer_agent is not None:
        await principal_authority.lock_scope(session, tenant_id)
        await agent_role_policy.lock_policy_rows(
            session, tenant_id=tenant_id, agent_id=writer_agent, require_active=True,
        )
    tenant = await session.get(Tenant, tenant_id, populate_existing=True)
    idp_result = (await session.execute(select(
        TenantIdentityProvider, TenantIdentityProvider.http_selection.is_(None),
    ).where(TenantIdentityProvider.tenant_id == tenant_id))).one_or_none()
    if tenant is None or tenant.status != "active":
        _deny()
    if idp_result is None or idp_result[1] or idp_result[0].http_selection is None:
        _unavailable()
    idp = idp_result[0]
    config = principal_authority.stored_configuration(idp)
    if not isinstance(config.selection, HttpSelectionV1):
        _unavailable()
    binding_query = select(AgentChannel).where(AgentChannel.id == uuid.UUID(source.binding_id))
    if writer_agent is not None:
        binding_query = binding_query.with_for_update()
    binding = await session.scalar(binding_query.execution_options(populate_existing=True))
    # An email turn's approval is answered by a Slack actor whose receiver lists
    # no email binding; the answer owner binds it to the stored fixed Slack card
    # instead. @spec HTTP-APPROVAL-CONTINUITY-7.
    email_origin = (
        not binding_identity and isinstance(registration, ReceiverRegistrationV1)
        and binding is not None and binding.kind == "email"
    )
    if (
        binding is None
        or (str(binding.id) not in registration.binding_ids and not email_origin)
        or binding.tenant_id != tenant_id or binding.generation != source.binding_generation
        or (source.address is not None and source.address != binding.address)
        or (source.agent_id is not None and source.agent_id != str(binding.agent_id))
        or source.sender.channel_identity_id != registration.channel_identity_id
        or source.sender.provider_installation_id != registration.provider_installation_id
    ):
        _invalid_receiver()
    if isinstance(registration, EmailReceiverRegistrationV1):
        # @spec HTTP-INVOCATION-EXECUTION-29: no identity, installation or namespace row.
        if (
            binding.kind != "email" or source.sender.provider != "email"
            or source.sender.namespace not in registration.domains
        ):
            _invalid_receiver()
    elif isinstance(registration, SourceRegistrationV1):
        if (
            binding.kind != registration.kind or binding.endpoint is None
            or binding.adapter is None or role != "invocation"
        ):
            _invalid_receiver()
        if config.selection.issuer != registration.issuer:
            _unavailable()
    elif (
        (binding.kind != "slack" and not email_origin)
        or (binding_identity and (binding.adapter or "default")
            != registration.channel_identity_name)
        or (binding.endpoint is not None and not email_origin)
        or source.sender.provider != "slack"
        # Own or trusted entry exactly. @spec HTTP-INVOCATION-EXECUTION-24.
        or registration.recorded_namespace(source.sender.namespace) is None
    ):
        _invalid_receiver()
    agent = await session.get(Agent, binding.agent_id, populate_existing=True)
    if agent is None or agent.tenant_id != tenant_id or agent.status != "active":
        _deny()
    policy_result = (await session.execute(select(
        AgentAccessPolicy, AgentAccessPolicy.role_configuration.is_(None),
    ).where(AgentAccessPolicy.agent_id == agent.id))).one_or_none()
    policy_row, sql_null = (None, True) if policy_result is None else policy_result
    policy = agent_role_policy.stored_snapshot(
        policy_row, sql_null, tenant_id=tenant_id, agent_id=agent.id,
    )
    if isinstance(registration, ReceiverRegistrationV1):
        await current_slack_scope(session, registration, tenant_id)
    role_config = None if policy is None else getattr(policy.roles, role)
    if isinstance(registration, SourceRegistrationV1) and (
        role_config is None or not _role_requires_http(role_config)
        or (role_config.filter is None and binding.allowed_callers is None)
    ):
        _deny()
    team_id = None if policy_row is None else (
        policy_row.invocation_team_id if role == "invocation" else policy_row.approver_team_id
    )
    group = None
    team_state = None
    if team_id is not None and (role_config is None or role_config.legacy_state != "migrated"):
        team = await session.get(Team, team_id, populate_existing=True)
        if (
            team is None or team.tenant_id != tenant_id or team.source != "idp_group"
            or not team.external_id or not idp.managed_by or team.managed_by != idp.managed_by
            or team.epoch < 1 or team.last_synced_at is None
        ):
            _deny()
        group = (idp.issuer, team.external_id)
        team_state = (str(team.id), team.managed_by, team.external_id, team.epoch, team.digest,
                      team.last_synced_at.isoformat())
    fingerprint = json.dumps({
        "role": role,
        "configuration": config.model_dump(mode="json"),
        "managed_by": idp.managed_by, "governed_domains": idp.governed_domains,
        "agent": str(agent.id), "binding": str(binding.id), "generation": binding.generation,
        "kind": binding.kind, "address": binding.address, "adapter": binding.adapter,
        "endpoint": binding.endpoint, "topic": str(binding.topic_id),
        "allowed_callers": binding.allowed_callers,
        "allowed_approvers": binding.allowed_approvers if role == "approver" else None,
        "policy": None if policy is None else policy.model_dump(mode="json"),
        "policy_version": None if policy_row is None else policy_row.version,
        "invocation_team": str(team_id),
        "approver_team": None if policy_row is None else str(policy_row.approver_team_id),
        "sql_null": sql_null, "team": team_state,
        "registration": registration.model_dump(mode="json"),
    }, sort_keys=True, separators=(",", ":"))
    return SourceCapture(
        principal_authority.AuthorityCapture(config, idp.lifecycle_generation), agent.id,
        fingerprint, source.sender, policy,
        None if policy_row is None else policy_row.version, group,
    ), binding


def lookup_request(
    registration: AnyReceiverRegistration, captured: SourceCapture,
    credential: ResolvedProviderCredential, *, purpose: Literal["invocation", "approval"],
) -> LookupRequestV1:
    """A fresh bounded lookup for one source and provider purpose.

    @spec HTTP-INVOCATION-EXECUTION-4 HTTP-APPROVAL-CONTINUITY-8.
    """
    return LookupRequestV1(
        schema_version=1, request_id=str(uuid.uuid4()), purpose=purpose,
        authority_version=captured.authority.configuration.version,
        scope=ScopeV1(
            tenant_id=registration.tenant_id, expected_issuer=credential.target.expected_issuer,
            sender=captured.sender,
        ),
    )


def source_facts(
    response_bytes: bytes, lookup: LookupRequestV1, credential: ResolvedProviderCredential,
    *, expected: codec.ContextCanonicalV1 | None = None,
) -> ValidatedFacts:
    """@spec HTTP-INVOCATION-EXECUTION-4/5."""
    facts = validate_lookup(response_bytes, lookup, credential.limits, now=datetime.now(UTC))
    if isinstance(facts, FactsRefusal):
        _unavailable()
    # Before the service and human denials, so an expected identity that the
    # lookup did not resolve still refuses as identity_mismatch.
    enforce_expected_identity(facts, expected)
    if facts.sender_kind in {"service", "agent"}:
        _deny()
    if facts.outcome != "unresolved" and (
        facts.identity is None or facts.identity.kind != "human" or facts.sender_kind != "human"
    ):
        _deny()
    return facts


def source_permission(
    capture: SourceCapture, binding: AgentChannel, facts: ValidatedFacts, independent_human: bool,
    original: codec.InvocationContextV1 | OriginalAssociation | None = None,
    *, role_name: Role = "invocation", answer_version: int | None = None,
    admission_ids: tuple[str, ...] | None = None,
    represented: codec.ContextCanonicalV1 | None = None,
    expected_identity: codec.ContextCanonicalV1 | None = None,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-5/15/33 HTTP-APPROVAL-CONTINUITY-8."""
    enforce_expected_identity(facts, expected_identity)
    if represented is not None and resolved_identity(facts) != represented:
        _deny()
    if role_name == "approver" and answer_version not in (1, 2):
        _unavailable()
    caller_ids = (
        admission_ids
        if admission_ids is not None and role_name == "approver" and answer_version == 2
        else (capture.sender.native_id,)
    )
    if not admission.admit(
        binding, caller_ids,
        approver=role_name == "approver" and answer_version == 2,
    ).allowed:
        _deny()
    role = None if capture.policy is None else getattr(capture.policy.roles, role_name)
    raw = role is not None and role.legacy_state == "migrated" and role.filter is not None and any(
        isinstance(entry, SurfaceAccountSelectorV1)
        and entry.provider == capture.sender.provider
        and entry.namespace == capture.sender.namespace
        and entry.native_id == capture.sender.native_id for entry in role.filter.entries
    )
    if facts.outcome != "resolved":
        if not (raw and independent_human) or capture.retained_group is not None:
            _deny()
    elif role is not None:
        result = evaluate_role_filter_layer(
            capture.policy, facts,
            context=RoleFilterContext(
                tenant_id=capture.authority.configuration.tenant_id, agent_id=str(capture.agent_id),
                role=role_name, request=facts.request,
            ),
            now=datetime.now(UTC),
        )
        if result.status != "match":
            _deny()
    if original is not None and facts.outcome == "resolved":
        identity = facts.identity
        assert identity is not None
        association_matches = original.canonical is not None and (
            original.canonical.issuer == identity.issuer
            and original.canonical.subject == identity.subject
        )
        if not association_matches and not (raw and independent_human):
            _deny()
    if capture.retained_group is not None and (
        facts.groups is None
        or capture.retained_group not in {(group.issuer, group.id) for group in facts.groups}
    ):
        _deny()
    # The v1 provenance grammar has no absence representation for this version.
    if capture.policy_version is None:
        _unavailable()


@dataclass(frozen=True)
class CurrentHttpInvocation:
    """Live boundary only. @spec HTTP-INVOCATION-EXECUTION-4/6/15."""

    row: AgentChannel = field(repr=False)
    session: AsyncSession = field(repr=False)
    intent_digest: str = field(repr=False)
    principal_ref: PrincipalRef | None
    _runtime: HttpInvocationRuntime = field(repr=False)
    _registration: AnyReceiverRegistration = field(repr=False)
    _capture: SourceCapture = field(repr=False)
    _facts: ValidatedFacts = field(repr=False)
    _application: principal_authority.PrincipalApplication = field(repr=False)
    _stable: str = field(repr=False)
    _validity: DeliveryValidityWindow = field(repr=False)
    _response_bytes: bytes = field(repr=False)
    _lookup: LookupRequestV1 = field(repr=False)
    _credential: ResolvedProviderCredential = field(repr=False)
    _source: AuthenticatedSource = field(repr=False)
    _client: HttpIdentityClient = field(repr=False)
    _original: codec.InvocationContextV1 | None = field(repr=False)
    _sealable: bool = field(default=True, repr=False)
    _open: bool = field(default=True, repr=False)

    def verified_facts(self) -> ValidatedFacts:
        if not self._open or not self.session.in_transaction():
            _unavailable()
        return self._facts

    def verified_identity(self) -> codec.ContextCanonicalV1 | None:
        """The freshly verified canonical identity, only for a resolved outcome.

        Valid only while the boundary is open. @spec CONNECTOR-REQUESTER-1.
        """
        return resolved_identity(self.verified_facts())

    def receipt_correlation(self) -> tuple[str, str | None, str | None]:
        """Tenant, subject and principal for the enqueue receipt. Not authority.

        The registration tenant is always present. The subject is present only
        when the directory outcome is resolved. The principal id is present
        only when a principal row was applied. Valid only while this boundary
        is open.
        """
        identity = self.verified_identity()
        principal = self.principal_ref
        return (
            str(self._registration.tenant_id),
            None if identity is None else identity.subject,
            None if principal is None else principal.principal_id,
        )

    def sealed_receipt_identity(self, capsule: str) -> dict[str, str]:
        """Display fields from the capsule sealed with the original turn.

        A duplicate retry must not substitute a fresh lookup. An unreadable
        capsule yields nothing, so the receipt omits the echo.
        """
        opened = codec.open_invocation_context(capsule, self._runtime._context_keys)
        if not isinstance(opened, codec.InvocationContextV1):
            return {}
        fields = {"tenant_id": str(opened.scope.tenant_id)}
        if opened.outcome == "resolved" and opened.canonical is not None:
            fields["subject"] = opened.canonical.subject
        if opened.principal is not None:
            fields["principal_id"] = opened.principal.principal_id
        return fields

    def expected_resolved_identity(self) -> codec.ContextCanonicalV1 | None:
        """The signed directory identity, when the source attestation carried one.

        Valid only while the boundary is open. Absent means no signed expectation.
        """
        if not self._open or not self.session.in_transaction():
            _unavailable()
        return self._source.expected_identity

    def require_original_requester(self) -> None:
        """The original requester, freshly resolved, active and unchanged, or a refusal.

        Valid only while the boundary is open. @spec REQUEST-APPROVAL-4.
        """
        if not self._open or not self.session.in_transaction():
            _unavailable()
        original_requester_current(
            self._facts, self._application.principal_id is not None, self._original,
        )

    def publication_window(self) -> tuple[str, DeliveryValidityWindow]:
        """The stable fence read under this open reader and its T1 window.

        Valid only while the boundary that yielded it is open; a closed or
        released reader is unavailable. @spec HTTP-APPROVAL-CONTINUITY-11.
        """
        if not self._open or not self.session.in_transaction():
            _unavailable()
        return self._stable, self._validity

    def seal_payload(
        self, *, payload: str, event_id: str, original_invocation_id: str,
        reservation: BacklogReservation, receipt_key: str, reply_ref: str = "",
    ) -> tuple[DeliveryIdentityContext, DeliveryEnqueueGuard]:
        """@spec HTTP-INVOCATION-EXECUTION-6/15/27."""
        if not self._sealable or not self._open or not self.session.in_transaction():
            _unavailable()
        config = self._capture.authority.configuration
        selection = config.selection
        assert isinstance(selection, HttpSelectionV1)
        identity = self._facts.identity
        sender = self._capture.sender
        principal = self.principal_ref
        policy_version = self._capture.policy_version
        if policy_version is None:
            _unavailable()
        context = codec.InvocationContextV1(
            schema_version=1, purpose="invocation", key_id=self._runtime._signing_key[0],
            key_generation=self._runtime._signing_key[1], event_id=event_id,
            original_event_id=original_invocation_id,
            scope=codec.InvocationScopeV1(
                tenant_id=config.tenant_id, agent_id=str(self.row.agent_id),
                binding_id=str(self.row.id), binding_generation=self.row.generation,
                channel_identity_id=sender.channel_identity_id,
                provider_installation_id=sender.provider_installation_id, provider=sender.provider,
                native_id=sender.native_id,
                namespace=codec.ContextNamespaceV1.model_validate(sender.namespace.model_dump()),
            ),
            receiver_id=self._registration.receiver_id,
            receiver_generation=self._registration.generation,
            independent_human=independent_human(self._registration, sender.native_id),
            provider_issuer=selection.issuer, provider_version=config.version,
            provider_credential_id=selection.credential_ref.id,
            provider_credential_generation=selection.credential_ref.generation,
            lifecycle_generation=self._application.lifecycle_generation,
            role_policy_version=policy_version,
            outcome=self._application.outcome,
            canonical=None if identity is None else codec.ContextCanonicalV1(
                issuer=identity.issuer, subject=identity.subject,
            ),
            principal=None if principal is None else codec.ContextPrincipalV1(
                principal_id=principal.principal_id,
                authorization_version=principal.authorization_version,
            ),
            payload_sha256=hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        )
        return (
            DeliveryIdentityContext(
                codec.seal_invocation_context(context, self._runtime._context_keys),
                self.intent_digest, receipt_key, reply_ref,
            ),
            DeliveryEnqueueGuard(
                identity_fence.FENCE_KEY, self._stable, self._validity, reservation,
            ),
        )


@asynccontextmanager
async def current_http_invocation(
    request: Request, *, body: Any, submitted_bytes: bytes,
    channel_credential: str, receiver_proof: str,
) -> AsyncIterator[CurrentHttpInvocation]:
    """@spec HTTP-INVOCATION-EXECUTION-2/4/5/6/15."""
    if not channel_credential or not receiver_proof:
        _invalid_receiver()
    runtime = getattr(request.app.state, "http_identity_runtime", None)
    client = getattr(request.app.state, "http_identity_client", None)
    if type(runtime) is not HttpInvocationRuntime or not isinstance(client, HttpIdentityClient):
        _unavailable()
    claims = channel_token.verify_claims(
        channel_credential, get_settings().api_key, scope=channel_token.CHANNEL_ENQUEUE_SCOPE,
    )
    if claims is None:
        _invalid_receiver()
    registration: AnyReceiverRegistration
    verified: codec.ReceiverProofV1 | codec.EmailReceiverProofV1 | SourceAttestationV1
    if body.kind == "email":
        # @spec HTTP-INVOCATION-EXECUTION-29: only an email proof names an email sender.
        registration, source, verified = _email_receiver_source(
            runtime, receiver_proof, claims, body, submitted_bytes,
        )
    elif body.kind == "slack":
        proof = codec.verify_receiver_proof(receiver_proof, runtime._receiver_keys)
        if not isinstance(proof, codec.ReceiverProofV1):
            _invalid_receiver()
        slack = runtime._receivers.get((proof.receiver_id, proof.receiver_generation))
        if slack is None or proof.body_sha256 != hashlib.sha256(submitted_bytes).hexdigest():
            _invalid_receiver()
        registration, source = slack, _receiver_source(slack, proof, claims, body)
        verified = proof
    else:
        registration, source, verified = await _external_receiver_source(
            runtime, receiver_proof, claims, body, submitted_bytes,
        )
    async with current_source_authority(
        request, runtime=runtime, client=client, registration=registration, source=source,
        intent_digest=delivery_intent_digest(verified, body),
    ) as current:
        yield current


def delivery_intent_digest(
    proof: codec.ReceiverProofV1 | codec.EmailReceiverProofV1 | SourceAttestationV1, body: Any,
) -> str:
    """The immutable delivery a receipt records, excluding the authenticated reply slot.

    Receiver, binding, native delivery, conversation and sender evidence come from
    the verified proof without its body digest; address, author, text and
    attachments come from the parsed body without reply_ref. A Slack redelivery
    with a fresh placeholder is therefore the same intent. Email and external
    deliveries have no reply slot, so their intent includes reply_ref.
    @spec HTTP-INVOCATION-EXECUTION-27/29/33.
    """
    slot = {"reply_ref"} if isinstance(proof, codec.ReceiverProofV1) else set()
    delivery = body.model_dump(mode="json", exclude=slot)
    receiver = proof.model_dump(mode="json", exclude={"body_sha256"})
    canonical = json.dumps(
        {
            "delivery": delivery, "purpose": "http_delivery_intent", "receiver": receiver,
            "schema_version": 1,
        },
        ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class _StaleCapture(Exception):
    """Another identity writer committed after this attempt's capture.

    @spec HTTP-INVOCATION-EXECUTION-4.
    """


_COMPOSITION_ATTEMPTS = 3
# One monotonic deadline bounds a whole composition: lock waits, provider
# lookups, writer settlement and final revalidation, across every retry. The
# dispatcher receiver and the worker stop waiting after
# IDENTITY_CALLER_WAIT_SECONDS, so the budget is derived from that shared value
# and leaves this margin for request handling before the composition and the
# enqueue after it. Authority is never yielded after the caller gave up.
_COMPOSITION_MARGIN_SECONDS = 1.0
_COMPOSITION_BUDGET_SECONDS = IDENTITY_CALLER_WAIT_SECONDS - _COMPOSITION_MARGIN_SECONDS


@asynccontextmanager
async def current_source_authority(
    request: Request, *, runtime: HttpInvocationRuntime, client: HttpIdentityClient,
    registration: AnyReceiverRegistration, source: AuthenticatedSource,
    intent_digest: str = "", original: codec.InvocationContextV1 | None = None,
    preserve_inactive: bool = False,
) -> AsyncIterator[CurrentHttpInvocation]:
    """One caller's lookup/application/reader owner, purpose and role invocation.

    Two-subject approval operations compose the same phases in
    ``http_approval_answer``. @spec HTTP-INVOCATION-EXECUTION-4/5/8 HTTP-APPROVAL-CONTINUITY-8.
    """
    factory = request.app.state.sessionmaker
    valkey = request.app.state.valkey
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _COMPOSITION_BUDGET_SECONDS
    for _attempt in range(_COMPOSITION_ATTEMPTS):
        try:
            # Expiry cancels the current phase; owned writers still settle or
            # discard their lease before the timeout surfaces as unavailable.
            async with asyncio.timeout_at(deadline):
                async with factory() as session, session.begin():
                    await identity_fence.lock_identity_reader(session)
                    captured, _ = await capture_source(session, registration, source)
                    credential = runtime._providers.resolve(captured.authority.configuration)
                    if not isinstance(credential, ResolvedProviderCredential):
                        _unavailable()
                lookup = lookup_request(registration, captured, credential, purpose="invocation")
                observation = await client.lookup(
                    target=credential.target, bearer=credential.bearer, request=lookup,
                    limits=credential.limits, deadline=deadline,
                )
                if isinstance(observation, AdmissionUnavailable):
                    # Capacity, not an identity denial. Raised before enqueue.
                    raise HTTPException(503, ADMISSION_UNAVAILABLE_DETAIL)
                if not isinstance(observation, HttpIdentityObservation):
                    # Continue before _unavailable(); that helper's HTTPException is re-raised.
                    if (
                        isinstance(observation, FactsRefusal)
                        and observation.code == "unavailable"
                        and loop.time() < deadline
                    ):
                        continue
                    _unavailable()
                if source.expected_identity is not None:
                    # Refuse before the writer and its Valkey fence. A mismatch
                    # must not change admission state.
                    source_facts(
                        observation.response_bytes, lookup, credential,
                        expected=source.expected_identity,
                    )
                async with identity_fence.mutation(factory, valkey) as writer:
                    async with writer.begin():
                        current, _ = await capture_source(
                            writer, registration, source, writer_agent=captured.agent_id,
                        )
                        if current != captured:
                            raise _StaleCapture
                        facts = source_facts(
                            observation.response_bytes, lookup, credential,
                            expected=source.expected_identity,
                        )
                        identity = facts.identity
                        if source.represented is not None and (
                            identity is None or identity.issuer != source.represented.issuer
                            or identity.subject != source.represented.subject
                        ):
                            _deny()
                        if (
                            preserve_inactive and original is not None
                            and original.principal is not None
                        ):
                            principal = await writer.get(
                                Principal, uuid.UUID(original.principal.principal_id),
                                populate_existing=True,
                            )
                            if principal is None or principal.status != "active":
                                _unavailable()
                        application = await principal_authority.apply_http_principal(
                            writer, capture=captured.authority, request=lookup,
                            response_bytes=observation.response_bytes,
                        )
                        await writer.commit()
                # Leaving the writer successfully acknowledges stable settlement as well as
                # COMMIT.
        except (HTTPException, _StaleCapture) as error:
            if isinstance(error, HTTPException):
                raise
            continue
        except Exception:  # noqa: BLE001 - authority failures carry no provider or credential data.
            _unavailable()
        live: CurrentHttpInvocation | None = None
        async with factory() as session, session.begin():
            try:
                async with asyncio.timeout_at(deadline):
                    await identity_fence.lock_identity_reader(session)
                    current, binding = await capture_source(session, registration, source)
                    if (
                        request.app.state.http_identity_runtime is not runtime
                        or request.app.state.http_identity_client is not client
                    ):
                        _unavailable()
                    generation = current.authority.lifecycle_generation
                    if (
                        current.fingerprint != captured.fingerprint
                        or generation != application.lifecycle_generation
                    ):
                        raise _StaleCapture
                    facts = source_facts(observation.response_bytes, lookup, credential)
                    if application.principal_id is not None:
                        principal = await session.get(Principal, application.principal_id)
                        identity = facts.identity
                        if (
                            principal is None
                            or str(principal.tenant_id) != registration.tenant_id
                            or identity is None or principal.idp_issuer != identity.issuer
                            or principal.idp_subject != identity.subject
                            or principal.type != "human"
                            or principal.status != identity.account_status
                            or principal.authorization_version
                            != application.authorization_version
                        ):
                            _unavailable()
                    source_permission(
                        current, binding, facts,
                        independent_human(registration, current.sender.native_id), original,
                        represented=source.represented,
                        expected_identity=source.expected_identity,
                    )
                    stable = await valkey.get(identity_fence.FENCE_KEY)
                    if isinstance(stable, bytes):
                        stable = stable.decode("ascii")
                    if type(stable) is not str or not stable.startswith("stable:"):
                        _unavailable()
                    uuid.UUID(stable.removeprefix("stable:"))
                    validity = identity_delivery_window(facts, credential.limits)
                    principal_ref = None
                    if application.principal_id is not None:
                        assert application.authorization_version is not None
                        principal_ref = PrincipalRef(
                            principal_id=str(application.principal_id),
                            authorization_version=application.authorization_version,
                        )
                    if loop.time() >= deadline:
                        _unavailable()
                    live = CurrentHttpInvocation(
                        binding, session, intent_digest, principal_ref, runtime, registration,
                        current, facts, application, stable, validity,
                        observation.response_bytes, lookup, credential, source, client,
                        original, _sealable=original is None,
                    )
            except _StaleCapture:
                pass
            except HTTPException:
                raise
            except Exception:  # noqa: BLE001 - fail closed without disclosing authority inputs.
                _unavailable()
            if live is not None:
                try:
                    yield live
                finally:
                    object.__setattr__(live, "_open", False)
                return
    _unavailable()


def resolved_identity(facts: ValidatedFacts) -> codec.ContextCanonicalV1 | None:
    """A fresh lookup's canonical identity when, and only when, it resolved.

    @spec CONNECTOR-REQUESTER-1.
    """
    identity = facts.identity
    if facts.outcome != "resolved" or identity is None:
        return None
    return codec.ContextCanonicalV1(issuer=identity.issuer, subject=identity.subject)


def original_requester_current(
    facts: ValidatedFacts, principal_applied: bool, original: codec.InvocationContextV1 | None,
) -> None:
    """Refuse unless a fresh lookup names the original requester as an active human.

    ``source_permission`` admits a migrated raw-account sender whose lookup is
    unresolved or inactive, or whose canonical association changed since the
    original invocation. A creation that carries an approver ticket never
    relies on that exception: the fresh lookup must resolve (which the wire
    contract makes an active account) to a human with an applied principal
    whose canonical identity equals the one the original invocation sealed.
    Anything else refuses as ``caller_not_allowed``. @spec REQUEST-APPROVAL-4.
    """
    identity = facts.identity
    canonical = None if original is None else original.canonical
    if (
        facts.outcome != "resolved" or identity is None or identity.kind != "human"
        or identity.account_status != "active" or not principal_applied or canonical is None
        or (identity.issuer, identity.subject) != (canonical.issuer, canonical.subject)
    ):
        _deny()


class RequesterIdentityStateInvalid(Exception):
    """The agent row is missing, or its opt-in is not a stored boolean.

    @spec CONNECTOR-REQUESTER-1.
    """


async def requester_identity_opted_in(
    session: AsyncSession, scope: TurnAuthorityScopeV1,
) -> bool:
    """The operator's connector requester identity opt-in, read in this reader.

    A missing agent row or a value that is not a boolean raises
    ``RequesterIdentityStateInvalid``. @spec CONNECTOR-REQUESTER-1.
    """
    row = (
        await session.execute(
            select(Agent.connector_requester_identity).where(
                Agent.id == uuid.UUID(scope.agent_id),
                Agent.tenant_id == uuid.UUID(scope.tenant_id),
            )
        )
    ).first()
    if row is None or type(row[0]) is not bool:
        raise RequesterIdentityStateInvalid
    return row[0]


def verified_requester(
    tenant_id: str, *, sealed: codec.ContextCanonicalV1 | None, sealed_human: bool,
    current: codec.ContextCanonicalV1 | None, current_human: bool,
) -> TurnRequesterV1 | None:
    """The original requester, projected only after an explicit equality check.

    ``sealed`` is the canonical association the original invocation sealed,
    ``current`` the one this check just verified fresh (None unless resolved).
    A resolved identity that differs from a sealed one refuses
    (``caller_not_allowed``): the raw-account exception in
    ``source_permission`` tolerates that mismatch for admission, so the
    projection never relies on it. A requester exists only when both sides
    name the same human with an applied principal; otherwise it is null.
    @spec CONNECTOR-REQUESTER-1 HTTP-APPROVAL-CONTINUITY-8.
    """
    if current is None:
        return None
    if sealed is not None and (sealed.issuer, sealed.subject) != (current.issuer, current.subject):
        _deny()
    if sealed is None or not sealed_human or not current_human:
        return None
    return TurnRequesterV1(tenant_id=tenant_id, issuer=sealed.issuer, subject=sealed.subject)


def turn_authority_projection(
    check: TurnAuthorityRequestV1, requester: TurnRequesterV1 | None,
) -> TurnAuthorityResponseV2:
    """The version 2 continue of an opted-in agent. @spec CONNECTOR-REQUESTER-1."""
    return TurnAuthorityResponseV2(
        schema_version=2, request_id=check.request_id, stage=check.stage,
        event_id=check.event_id,
        context_sha256=hashlib.sha256(check.context.encode("ascii")).hexdigest(),
        scope=check.scope, decision="continue", reason="current_authority",
        requester=requester,
    )


def turn_authority_response(
    check: TurnAuthorityRequestV1,
    decision: Literal["continue", "refuse", "unavailable"],
    reason: Literal[
        "current_authority", "caller_not_allowed", "invalid_context", "unsupported_resume",
        "authority_unavailable",
    ],
) -> TurnAuthorityResponseV1:
    """@spec HTTP-INVOCATION-EXECUTION-8/16."""
    return TurnAuthorityResponseV1(
        schema_version=1, request_id=check.request_id, stage=check.stage,
        event_id=check.event_id,
        context_sha256=hashlib.sha256(check.context.encode("ascii")).hexdigest(),
        scope=check.scope, decision=decision, reason=reason,
    )


def invocation_source(
    runtime: HttpInvocationRuntime, context: codec.InvocationContextV1 | OriginalAssociation,
) -> tuple[ReceiverRegistrationV1, AuthenticatedSource]:
    """Authenticated source scope only.

    A recorded namespace must be the registration's own or one of its trusted
    entries exactly. @spec HTTP-APPROVAL-CONTINUITY-4/9 HTTP-INVOCATION-EXECUTION-24.
    """
    scope = context.scope
    registration = runtime._receivers.get((context.receiver_id, context.receiver_generation))
    namespace = None if registration is None else registration.recorded_namespace(
        scope.namespace,
    )
    if (
        registration is None or registration.tenant_id != scope.tenant_id
        or scope.binding_id not in registration.binding_ids or scope.provider != "slack"
        or registration.channel_identity_id != scope.channel_identity_id
        or registration.provider_installation_id != scope.provider_installation_id
        or namespace is None
        or context.independent_human != (scope.native_id in registration.human_native_ids)
    ):
        _invalid_receiver()
    source = AuthenticatedSource(
        scope.binding_id, scope.binding_generation,
        SenderV1(
            provider=scope.provider, channel_identity_id=scope.channel_identity_id,
            provider_installation_id=scope.provider_installation_id,
            namespace=namespace, native_id=scope.native_id,
        ),
        agent_id=scope.agent_id,
    )
    return registration, source


def turn_invocation_source(
    runtime: HttpInvocationRuntime, context: codec.InvocationContextV1 | OriginalAssociation,
) -> tuple[AnyReceiverRegistration, AuthenticatedSource]:
    """Reconstruct the original invoker from the current source registration.

    The turn check and approval continuity share the built-in source paths.
    @spec HTTP-INVOCATION-EXECUTION-16/29/33 HTTP-APPROVAL-CONTINUITY-4/11.
    """
    scope = context.scope
    if scope.provider == "slack":
        return invocation_source(runtime, context)
    if scope.provider != "email":
        configured = runtime._sources.get(scope.binding_id)
        if configured is None:
            _invalid_receiver()
        external, _ = configured
        canonical = context.canonical
        if (
            scope.tenant_id != external.tenant_id or scope.provider != external.kind
            or scope.channel_identity_id != external.channel_identity_id
            or scope.provider_installation_id != external.provider_installation_id
            or scope.namespace != external.namespace or context.independent_human is not False
            or context.receiver_id != external.receiver_id
            or context.receiver_generation != external.generation
            or canonical is None or canonical.issuer != external.issuer
            or canonical.subject != scope.native_id
        ):
            _invalid_receiver()
        return external, _external_source(
            external, binding_generation=scope.binding_generation,
            represented=canonical, agent_id=scope.agent_id,
        )
    registration = runtime._email_receivers.get((context.receiver_id, context.receiver_generation))
    namespace = None
    if registration is not None:
        namespace = next((
            domain for domain in registration.domains
            if domain.model_dump() == scope.namespace.model_dump()
        ), None)
    if (
        registration is None or namespace is None
        or registration.tenant_id != scope.tenant_id
        or scope.binding_id not in registration.binding_ids
        or registration.channel_identity_id != scope.channel_identity_id
        or registration.provider_installation_id != scope.provider_installation_id
        or context.independent_human is not False
        or not codec.is_email_sender(scope.native_id)
        or scope.native_id.rpartition("@")[2] != namespace.key
    ):
        _invalid_receiver()
    return registration, AuthenticatedSource(
        scope.binding_id, scope.binding_generation,
        SenderV1(
            provider="email", channel_identity_id=registration.channel_identity_id,
            provider_installation_id=registration.provider_installation_id,
            namespace=namespace, native_id=scope.native_id,
        ),
        agent_id=scope.agent_id,
    )


async def check_http_turn_authority(
    request: Request, check: TurnAuthorityRequestV1,
) -> TurnAuthorityResponseV1 | TurnAuthorityResponseV2:
    """Version 2 only for a continue on an opted-in agent; otherwise exactly version 1.

    @spec HTTP-INVOCATION-EXECUTION-5/8/16 CONNECTOR-REQUESTER-1.
    """
    runtime = getattr(request.app.state, "http_identity_runtime", None)
    client = getattr(request.app.state, "http_identity_client", None)
    if type(runtime) is not HttpInvocationRuntime or not isinstance(client, HttpIdentityClient):
        return turn_authority_response(check, "unavailable", "authority_unavailable")
    context = codec.open_invocation_context(check.context, runtime._context_keys)
    if not isinstance(context, codec.InvocationContextV1):
        return turn_authority_response(check, "refuse", "invalid_context")
    scope = context.scope
    if (
        check.payload_sha256 != context.payload_sha256 or check.event_id != context.event_id
        or check.scope.tenant_id != scope.tenant_id or check.scope.agent_id != scope.agent_id
        or check.scope.binding_id != scope.binding_id
        or check.scope.binding_generation != scope.binding_generation
    ):
        return turn_authority_response(check, "refuse", "invalid_context")
    try:
        registration, source = turn_invocation_source(runtime, context)
    except HTTPException:
        return turn_authority_response(check, "refuse", "invalid_context")
    if check.approval_id is not None:
        return turn_authority_response(check, "refuse", "unsupported_resume")
    try:
        async with current_source_authority(
            request, runtime=runtime, client=client, registration=registration,
            source=source, original=context,
        ) as current:
            result = await current_turn_answer(
                check, current.session,
                sealed=context.canonical, sealed_human=context.principal is not None,
                current=current.verified_identity(),
                current_human=current.principal_ref is not None,
            )
        return result
    except HTTPException as error:
        if error.status_code == 401:
            return turn_authority_response(check, "refuse", "invalid_context")
        if error.status_code == 403:
            return turn_authority_response(check, "refuse", "caller_not_allowed")
        return turn_authority_response(check, "unavailable", "authority_unavailable")
    except (SQLAlchemyError, RedisError, identity_fence.IdentityWriterUnavailable):
        return turn_authority_response(check, "unavailable", "authority_unavailable")


async def current_turn_answer(
    check: TurnAuthorityRequestV1, session: AsyncSession, *,
    sealed: codec.ContextCanonicalV1 | None, sealed_human: bool,
    current: codec.ContextCanonicalV1 | None, current_human: bool,
) -> TurnAuthorityResponseV1 | TurnAuthorityResponseV2:
    """The continue answer, decided inside the final current-authority reader.

    An agent that has not opted in gets today's exact version 1 continue. An
    opted-in agent gets version 2 with the verified original requester, or a
    null one; a changed canonical association refuses. A missing agent row or
    an opt-in that is not a boolean refuses as ``invalid_context``.
    @spec CONNECTOR-REQUESTER-1.
    """
    try:
        opted_in = await requester_identity_opted_in(session, check.scope)
    except RequesterIdentityStateInvalid:
        return turn_authority_response(check, "refuse", "invalid_context")
    if not opted_in:
        return turn_authority_response(check, "continue", "current_authority")
    requester = verified_requester(
        check.scope.tenant_id, sealed=sealed, sealed_human=sealed_human,
        current=current, current_human=current_human,
    )
    return turn_authority_projection(check, requester)


@asynccontextmanager
async def current_http_approval_caller(
    request: Request, context: codec.InvocationContextV1, *, preserve_inactive: bool = False,
) -> AsyncIterator[CurrentHttpInvocation]:
    """Read-only preparation for the separate insert owner.

    @spec HTTP-APPROVAL-CONTINUITY-4/9.
    """
    runtime = getattr(request.app.state, "http_identity_runtime", None)
    client = getattr(request.app.state, "http_identity_client", None)
    if type(runtime) is not HttpInvocationRuntime or not isinstance(client, HttpIdentityClient):
        _unavailable()
    registration, source = turn_invocation_source(runtime, context)
    async with current_source_authority(
        request, runtime=runtime, client=client, registration=registration,
        source=source, original=context, preserve_inactive=preserve_inactive,
    ) as caller:
        yield caller


async def revalidate_http_approval_caller(
    request: Request, writer: AsyncSession, caller: CurrentHttpInvocation, *,
    original_requester: bool,
) -> None:
    """No external I/O; only the separate borrowed writer. @spec HTTP-APPROVAL-CONTINUITY-9.

    ``original_requester`` (an approver-ticket creation) rechecks, in this same
    writer transaction and after the principal row is reread, that the caller
    is still the original requester. @spec REQUEST-APPROVAL-4.
    """
    if caller._open or not writer.in_transaction():
        _unavailable()
    if (
        request.app.state.http_identity_runtime is not caller._runtime
        or request.app.state.http_identity_client is not caller._client
    ):
        _unavailable()
    current, binding = await capture_source(
        writer, caller._registration, caller._source, writer_agent=caller._capture.agent_id,
    )
    if current != caller._capture:
        _unavailable()
    facts = source_facts(caller._response_bytes, caller._lookup, caller._credential)
    if caller._application.principal_id is not None:
        principal = await writer.get(
            Principal, caller._application.principal_id, populate_existing=True,
        )
        if (
            principal is None or facts.identity is None or principal.type != "human"
            or principal.tenant_id != uuid.UUID(caller._registration.tenant_id)
            or principal.idp_issuer != facts.identity.issuer
            or principal.idp_subject != facts.identity.subject
            or principal.status != facts.identity.account_status
            or principal.authorization_version != caller._application.authorization_version
        ):
            _unavailable()
    source_permission(
        current, binding, facts,
        independent_human(caller._registration, current.sender.native_id), caller._original,
    )
    if original_requester:
        original_requester_current(
            facts, caller._application.principal_id is not None, caller._original,
        )
