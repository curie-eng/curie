"""Database access for immutable hosted connector registrations (ADR 0297)."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ..connector_proofs import connector_audience
from ..models import HostedConnectorRegistration


async def ensure_registration(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    connector: str,
    commit: bool = True,
) -> HostedConnectorRegistration:
    """Return this agent's persistent connector registration, allocating its UUID once."""
    stmt = (
        pg_insert(HostedConnectorRegistration)
        .values(
            id=uuid.uuid4(),
            tenant_id=tenant_id,
            agent_id=agent_id,
            connector=connector,
        )
        .on_conflict_do_nothing(
            constraint="hosted_connector_registrations_agent_connector_key"
        )
    )
    await session.execute(stmt)
    if commit:
        await session.commit()
    else:
        await session.flush()
    row = await get_registration(session, agent_id=agent_id, connector=connector)
    assert row is not None
    return row


async def get_registration(
    session: AsyncSession, *, agent_id: uuid.UUID, connector: str
) -> HostedConnectorRegistration | None:
    row: HostedConnectorRegistration | None = await session.scalar(
        select(HostedConnectorRegistration).where(
            HostedConnectorRegistration.agent_id == agent_id,
            HostedConnectorRegistration.connector == connector,
        )
    )
    return row


async def get_registration_by_id(
    session: AsyncSession, connector_id: uuid.UUID
) -> HostedConnectorRegistration | None:
    row: HostedConnectorRegistration | None = await session.scalar(
        select(HostedConnectorRegistration).where(
            HostedConnectorRegistration.id == connector_id
        )
    )
    return row


async def list_registrations(
    session: AsyncSession, agent_id: uuid.UUID
) -> list[HostedConnectorRegistration]:
    rows = await session.scalars(
        select(HostedConnectorRegistration)
        .where(HostedConnectorRegistration.agent_id == agent_id)
        .order_by(HostedConnectorRegistration.connector)
    )
    return list(rows)


async def set_connector_proof_config(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    connector: str,
    proof_required: bool,
    proxy_public_key: str | None = None,
    proxy_public_key_provided: bool = False,
    rotate_proxy_key: bool = False,
    admitted_agents: Sequence[str] | None = None,
    admitted_agents_provided: bool = False,
) -> HostedConnectorRegistration:
    """Create or update operator proof configuration while preserving the immutable UUID."""
    row = await ensure_registration(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        connector=connector,
        commit=False,
    )
    row.proof_required = proof_required
    if rotate_proxy_key:
        row.proxy_key_generation += 1
        row.proxy_public_key = None
    if proxy_public_key_provided:
        row.proxy_public_key = proxy_public_key
    if admitted_agents_provided:
        row.admitted_agents = list(admitted_agents) if admitted_agents is not None else None
    await session.commit()
    await session.refresh(row)
    return row


class ProxyKeyConflictError(ValueError):
    """Raised when registering a proxy public key conflicts with the row's generation or key."""


async def register_proxy_public_key(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    connector: str,
    key_generation: int,
    proxy_public_key: str,
) -> HostedConnectorRegistration | None:
    """Persist ONLY the public half of a connector proxy keypair for its current generation.

    Idempotent when the same ``(key_generation, proxy_public_key)`` is registered
    again; fails closed on stale generation or conflicting key for the same
    generation so rotation is always explicit via ``rotate_proxy_key``.
    """
    row: HostedConnectorRegistration | None = await session.scalar(
        select(HostedConnectorRegistration)
        .where(
            HostedConnectorRegistration.agent_id == agent_id,
            HostedConnectorRegistration.connector == connector,
        )
        .with_for_update()
    )
    if row is None:
        return None
    if row.proxy_key_generation != key_generation:
        raise ProxyKeyConflictError(
            f"proxy key generation mismatch: expected {row.proxy_key_generation}, "
            f"got {key_generation}"
        )
    if row.proxy_public_key is not None:
        if row.proxy_public_key == proxy_public_key:
            return row
        raise ProxyKeyConflictError(
            "a different proxy_public_key is already registered for this generation; "
            "call rotate_proxy_key before registering a replacement key"
        )
    row.proxy_public_key = proxy_public_key
    await session.commit()
    await session.refresh(row)
    return row


async def sync_registration_render_state(
    session: AsyncSession,
    row: HostedConnectorRegistration,
    *,
    admitted_agents: list[str],
    proxy_public_key: str | None = None,
) -> HostedConnectorRegistration:
    """Persist rendered admits list and derived proxy public key when changed."""
    changed = False
    if row.admitted_agents != admitted_agents:
        row.admitted_agents = admitted_agents
        changed = True
    if proxy_public_key is not None and row.proxy_public_key != proxy_public_key:
        row.proxy_public_key = proxy_public_key
        changed = True
    if changed:
        await session.commit()
        await session.refresh(row)
    return row


async def resolve_proof_destination_audience(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, connector: str
) -> str:
    """Return the immutable audience URN for a hosted connector registration.

    Used by ADR 0297 Run 3's ``proof_destination_audience`` approval column so
    approvals bind to the exact connector UUID without duplicating allocation.
    """
    row = await ensure_registration(
        session,
        tenant_id=tenant_id,
        agent_id=agent_id,
        connector=connector,
        commit=False,
    )
    return connector_audience(row.tenant_id, row.id)
