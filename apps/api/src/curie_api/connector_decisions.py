"""Approval creation input and the internal facts consumed at redemption."""

import hashlib
import json
import math
import uuid
from decimal import Decimal
from typing import Any, Literal, Never

import rfc8785
from aci_protocol import ApprovalRequest
from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field

from . import approver_tickets
from .models import Agent


class DecisionIdentity(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    kind: Literal["slack", "oidc", "operator"]
    issuer: str = Field(min_length=1)
    subject: str = Field(min_length=1)


class DecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    tenant_id: uuid.UUID
    agent_id: uuid.UUID
    connector: str = Field(min_length=1)
    tool: str = Field(min_length=1)
    args_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    requester: DecisionIdentity


class SourceAcknowledgement(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    source_revision: str = Field(min_length=1)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate arguments member")
        result[key] = value
    return result


def _nonfinite(_: str) -> Never:
    raise ValueError("nonfinite arguments number")


def _number(text: str) -> int | float:
    decimal = Decimal(text)
    number = float(text)
    if not math.isfinite(number) or Decimal(rfc8785.dumps(number).decode("ascii")) != decimal:
        raise ValueError("inexact arguments number")
    if decimal == decimal.to_integral_value() and abs(decimal) > 9_007_199_254_740_991:
        raise ValueError("arguments integer outside the safe range")
    return number


def _digest(arguments: Any) -> str:
    if not isinstance(arguments, dict):
        raise ValueError("arguments must be an object")
    return hashlib.sha256(rfc8785.dumps(arguments)).hexdigest()


def _read(raw: bytes) -> Any:
    return json.loads(
        raw.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_nonfinite,
        parse_int=_number, parse_float=_number,
    )


def arguments_digest(raw: bytes) -> str:
    return _digest(_read(raw))


def creation_arguments_digest(raw: bytes) -> str:
    """Inspect the API envelope before the request model converts its arguments."""
    arguments = _read(raw)["approval"].get("granted_arguments")
    return _digest({} if arguments is None else arguments)


def proof_target(
    routes: Any, route: str | None, granted_tool: str | None,
) -> tuple[str, str] | None:
    """Only an explicitly enabled connector/tool can produce proof facts."""
    pair = approver_tickets.live_pair(granted_tool)
    if pair is None or not isinstance(routes, dict):
        return None
    owners = [
        name for name, binding in routes.items()
        if isinstance(binding, dict) and granted_tool in (binding.get("proof_required_tools") or ())
    ]
    if not owners:
        return None
    if owners != [route]:
        raise ValueError("approval proof route mismatch")
    return pair


def approval_proof_tools(routes: Any) -> dict[str, tuple[str, ...]]:
    """Each connector's upstream tools some route binding flags for approval proof."""
    found: dict[str, set[str]] = {}
    if not isinstance(routes, dict):
        return {}
    for binding in routes.values():
        if not isinstance(binding, dict):
            continue
        for live in binding.get("proof_required_tools") or ():
            pair = approver_tickets.live_pair(live)
            if pair is not None:
                found.setdefault(pair[0], set()).add(pair[1])
    return {connector: tuple(sorted(tools)) for connector, tools in found.items()}


def requested_proof(agent: Agent | None, data: ApprovalRequest) -> tuple[str, str] | None:
    try:
        return proof_target(
            None if agent is None else agent.approval_routes, data.route, data.granted_tool,
        )
    except (TypeError, ValueError):
        raise HTTPException(403, "binding_mismatch") from None


def installation_issuer(value: str) -> str:
    prefix = "urn:curie:installation:"
    try:
        if value != prefix + str(uuid.UUID(value.removeprefix(prefix))):
            raise ValueError
    except ValueError:
        raise HTTPException(503, "authority_unavailable") from None
    return value
