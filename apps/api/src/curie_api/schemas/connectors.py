"""Schemas for hosted connector registrations and workload proof exchange (ADR 0297)."""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ..connector_proofs import validate_proxy_public_key


class HostedConnectorRegistrationOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    connector: str
    audience: str
    proof_required: bool
    effective_proof_required: bool
    proxy_key_generation: int
    has_proxy_public_key: bool
    admitted_agents: list[str] | None = None
    # ADR 0297 hosted peer calls: the connector URNs admitted to call this
    # connector as a peer, its rendered peer MCP URL and its upload URL.
    peer_callers: list[str] | None = None
    peer_mcp_url: str | None = None
    peer_upload_url: str | None = None
    has_peer_credential: bool = False
    created_at: datetime
    updated_at: datetime


_CONNECTOR_NAME = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")


class PeerCallerRef(BaseModel):
    """One hosted connector, by its agent and connector names, in the same tenant."""

    model_config = ConfigDict(extra="forbid")

    agent: str = Field(min_length=1, max_length=255)
    connector: str = Field(min_length=1, max_length=63)

    @field_validator("connector")
    @classmethod
    def _check_connector(cls, value: str) -> str:
        if _CONNECTOR_NAME.fullmatch(value) is None:
            raise ValueError("connector name must be 1 to 63 lowercase letters, digits or hyphens")
        return value


def validate_peer_upload_url(value: str) -> str:
    """An absolute http(s) URL with a path and no credentials, query or fragment."""

    if not value or any(ch.isspace() or ord(ch) < 32 for ch in value) or len(value) > 2048:
        raise ValueError("peer_upload_url must be an absolute http(s) URL")
    try:
        parts = urlsplit(value)
        _ = parts.port
    except ValueError:
        raise ValueError("peer_upload_url must be an absolute http(s) URL") from None
    if (
        parts.scheme not in ("http", "https")
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or "?" in value
        or "#" in value
        or parts.path in ("", "/")
    ):
        raise ValueError("peer_upload_url must be an absolute http(s) URL with an upload path")
    return value


class HostedConnectorProofUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    proof_required: bool
    proxy_public_key: str | None = None
    rotate_proxy_key: bool = False
    admitted_agents: list[str] | None = None
    # ADR 0297 hosted peer calls. Omitted leaves the stored value; null clears it.
    peer_callers: list[PeerCallerRef] | None = Field(default=None, max_length=64)
    peer_upload_url: str | None = None

    @field_validator("peer_upload_url")
    @classmethod
    def _check_peer_upload_url(cls, value: str | None) -> str | None:
        return None if value is None else validate_peer_upload_url(value)

    @field_validator("proxy_public_key")
    @classmethod
    def _check_proxy_public_key(cls, value: str | None) -> str | None:
        if value is not None:
            validate_proxy_public_key(value)
        return value

    @field_validator("admitted_agents")
    @classmethod
    def _check_admitted_agents(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        if any(not isinstance(item, str) or not item.strip() for item in value):
            raise ValueError("admitted_agents entries must be nonempty strings")
        return value


class ConnectorProxyKeyRegister(BaseModel):
    """Register ONLY the public half of a connector proxy's Ed25519 identity."""

    model_config = ConfigDict(extra="forbid")

    key_generation: int = Field(ge=1)
    proxy_public_key: str

    @field_validator("proxy_public_key")
    @classmethod
    def _check_proxy_public_key(cls, value: str) -> str:
        validate_proxy_public_key(value)
        return value


class ConnectorPeerCredentialRegister(BaseModel):
    """Register ONLY the SHA-256 of a connector's locally generated peer credential."""

    model_config = ConfigDict(extra="forbid")

    credential_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ConnectorProxyIdentitySpec(BaseModel):
    """Public metadata an applier uses to generate a per-connector proxy keypair.

    Carries zero private key material. The applier generates an Ed25519 keypair
    locally, writes the Secret directly to Kubernetes, and registers only the
    public key via ``PUT /agents/{agent_id}/connectors/{connector}/proxy-key``.
    """

    connector: str
    registration_id: uuid.UUID
    tenant_id: uuid.UUID
    audience: str
    issuer: str
    exchange_audience: str
    secret_name: str
    labels: dict[str, str] = Field(default_factory=dict)
    key_generation: int = Field(ge=1)
    registered_public_key: str | None = None
    # ADR 0297 hosted peer calls: the Secret holding this connector's opaque
    # peer-exchange credential, generated where the Secret is written, and the
    # SHA-256 the API has registered for it. Both null when it calls no peer.
    peer_credential_secret_name: str | None = None
    registered_peer_credential_sha256: str | None = None


class WorkloadExchangeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    caller_token: str = Field(min_length=1, max_length=4096)
    scope: str = Field(min_length=1, max_length=32)
    aud: str = Field(min_length=1, max_length=256)
    # Upload and attachment_upload scopes require the proxy-computed body digest.
    body_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class WorkloadExchangeResponse(BaseModel):
    workload_token: str


class PeerExchangeRequest(BaseModel):
    """A calling connector asks for a workload token addressed to a peer (ADR 0297)."""

    model_config = ConfigDict(extra="forbid")

    aud: str = Field(min_length=1, max_length=256)
    scope: str = Field(min_length=1, max_length=32)
    # Required for scope ``upload`` and refused for scope ``mcp``.
    body_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class ApprovalGrantRegistration(BaseModel):
    """The worker registers an approved resume's single execution grant (ADR 0297)."""

    model_config = ConfigDict(extra="forbid")

    approval_id: uuid.UUID
    grant: str = Field(min_length=1, max_length=8192)


class ApprovalGrantRegistered(BaseModel):
    """``registered`` binds the grant; ``not_required`` means the row carries no proof."""

    status: str


class ApprovalRedemptionRequest(BaseModel):
    """The proxy presents the verified matching grant and its inspected digest."""

    model_config = ConfigDict(extra="forbid")

    grant: str = Field(min_length=1, max_length=8192)
    args_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class ApprovalRedemptionResponse(BaseModel):
    approval_token: str


class ApprovalStatusRequest(BaseModel):
    """The owning connector names one of its approvals by its ticket nonce (ADR 0301).

    The nonce travels in the body so it stays out of URLs and access logs.
    """

    model_config = ConfigDict(extra="forbid", strict=True)

    nonce: str = Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")


class ApprovalStatusResponse(BaseModel):
    """The approval's decision and nothing else: no approver, note or conversation."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["pending", "approved", "rejected", "expired", "withdrawn"]
    terminal: bool
    # UTC; null while pending and for a row whose deadline passed unanswered.
    resolved_at: datetime | None


class ApprovalTicketReference(BaseModel):
    """One request a connector issued, named by its preparation ticket's identity."""

    model_config = ConfigDict(extra="forbid")

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    connector: str = Field(min_length=1, max_length=63)
    nonce: str = Field(pattern=r"^[A-Za-z0-9_-]{43}$")


class ApprovalWithdrawalRequest(ApprovalTicketReference):
    """The exact request a connector issued, named by its own preparation ticket.

    ``tenant_id``, ``agent_id`` and ``connector`` repeat the ticket's signed
    claims and must equal the authenticated registration's; ``nonce`` is the
    ticket's single-use nonce, which the approval stored at creation. Nothing
    here selects by resource, message text or recency (#6310).
    """


class ApprovalWithdrawalResponse(BaseModel):
    """The request's terminal state after a withdrawal.

    ``withdrawn`` is the only success state, whether this call or an earlier
    identical one settled it.
    """

    status: Literal["withdrawn"]
    resolved_at: datetime


GrantState = Literal["applied", "revoked", "expired", "failed"]


class ApprovalGrantStatusRequest(ApprovalTicketReference):
    """A grant transition of an approved request, reported by its issuing connector.

    The ticket identity names the approval exactly as a withdrawal does
    (ADR 0309 decision 5.2). ``grant_state`` and the optional details are
    display-only: they are relayed to a reply wire 1.6 binding and carry no
    authority, grant no access and change no approval.
    """

    grant_state: GrantState
    request_id: str | None = Field(default=None, min_length=1, max_length=128)
    resource: str | None = Field(default=None, min_length=1, max_length=256)
    level: str | None = Field(default=None, min_length=1, max_length=64)
    duration: str | None = Field(default=None, min_length=1, max_length=64)


class ApprovalGrantStatusResponse(BaseModel):
    """The approval's state and the reported grant transition.

    ``queued`` is True when the approval's originating binding is on reply
    wire 1.6 and an update is owed for this report, whether this call or an
    identical earlier report wrote it.
    """

    approval_state: Literal["approved"]
    grant_state: GrantState
    queued: bool


class ConnectorStateTokenRequest(BaseModel):
    """Administrative mint request for a hosted connector state token (ADR 0311)."""

    model_config = ConfigDict(extra="forbid")

    ttl_s: int = Field(default=86_400, ge=60, le=2_592_000)


class ConnectorStateTokenOut(BaseModel):
    """A minted ``state.connector`` token scoped to one hosted connector namespace."""

    token: str
    credential_id: str
    agent_id: uuid.UUID
    connector: str
    registration_id: uuid.UUID
    namespace: str
    generation: int
    expires_at: datetime


class ConnectorStateTokenRevokeRequest(BaseModel):
    """Revoke one connector state token by ``credential_id`` or all via ``all=True``."""

    model_config = ConfigDict(extra="forbid")

    credential_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    all: bool = False

    @model_validator(mode="after")
    def _exactly_one_target(self) -> ConnectorStateTokenRevokeRequest:
        if (self.credential_id is not None) == self.all:
            raise ValueError("specify exactly one of credential_id or all=true")
        return self


class ConnectorStateTokenRevokeOut(BaseModel):
    """Result of a connector state token revocation."""

    revoked: Literal["credential", "all"]
    credential_id: str | None = None
    generation: int
