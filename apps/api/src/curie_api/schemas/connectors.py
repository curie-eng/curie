"""Schemas for hosted connector registrations and workload proof exchange (ADR 0297)."""

from __future__ import annotations

import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator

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
    created_at: datetime
    updated_at: datetime


class HostedConnectorProofUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    proof_required: bool
    proxy_public_key: str | None = None
    rotate_proxy_key: bool = False
    admitted_agents: list[str] | None = None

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


class WorkloadExchangeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    caller_token: str = Field(min_length=1, max_length=4096)
    scope: str = Field(min_length=1, max_length=32)
    aud: str = Field(min_length=1, max_length=256)
    # ADR 0297: required for scope ``upload`` and refused for scope ``mcp``.
    body_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class WorkloadExchangeResponse(BaseModel):
    workload_token: str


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
