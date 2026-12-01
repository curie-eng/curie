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


class WorkloadExchangeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    caller_token: str = Field(min_length=1, max_length=4096)
    scope: str = Field(min_length=1, max_length=32)
    aud: str = Field(min_length=1, max_length=256)


class WorkloadExchangeResponse(BaseModel):
    workload_token: str
