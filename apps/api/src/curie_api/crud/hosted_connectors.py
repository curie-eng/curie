"""Database access for immutable hosted connector registrations (ADR 0297)."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

from sqlalchemy import null, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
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


async def lock_registration(
    session: AsyncSession, *, agent_id: uuid.UUID, connector: str
) -> HostedConnectorRegistration | None:
    """Lock and freshly load a connector registration by ``(agent_id, connector)`` (ADR 0311)."""
    row: HostedConnectorRegistration | None = await session.scalar(
        select(HostedConnectorRegistration)
        .where(
            HostedConnectorRegistration.agent_id == agent_id,
            HostedConnectorRegistration.connector == connector,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    return row


async def lock_registration_by_id(
    session: AsyncSession, connector_id: uuid.UUID
) -> HostedConnectorRegistration | None:
    """Lock and freshly load a connector registration by ``id`` (ADR 0311)."""
    row: HostedConnectorRegistration | None = await session.scalar(
        select(HostedConnectorRegistration)
        .where(HostedConnectorRegistration.id == connector_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    return row


async def bump_state_token_generation(
    session: AsyncSession, *, agent_id: uuid.UUID, connector: str
) -> int | None:
    """Atomically increment ``state_token_generation`` in SQL to revoke all state tokens."""
    generation: int | None = await session.scalar(
        update(HostedConnectorRegistration)
        .where(
            HostedConnectorRegistration.agent_id == agent_id,
            HostedConnectorRegistration.connector == connector,
        )
        .values(
            state_token_generation=HostedConnectorRegistration.state_token_generation + 1
        )
        .returning(HostedConnectorRegistration.state_token_generation)
    )
    if generation is None:
        return None
    await session.commit()
    return generation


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
    peer_callers: Sequence[uuid.UUID] | None = None,
    peer_callers_provided: bool = False,
    peer_upload_url: str | None = None,
    peer_upload_url_provided: bool = False,
) -> HostedConnectorRegistration:
    """Create or update operator proof configuration while preserving the immutable UUID.

    ``peer_callers`` are registration IDs already resolved in the same tenant
    (ADR 0297 hosted peer calls); they are stored as canonical UUID text.
    """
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
    clear_admitted = False
    if admitted_agents_provided:
        if admitted_agents is None:
            clear_admitted = True
        else:
            row.admitted_agents = list(admitted_agents)
    if peer_callers_provided:
        row.peer_callers = (
            sorted({str(item) for item in peer_callers}) if peer_callers is not None else None
        )
    if peer_upload_url_provided:
        row.peer_upload_url = peer_upload_url
    await session.flush()
    if clear_admitted:
        # SQL NULL, not JSON null, for the JSONB column; the 0217 trigger bumps
        # state_token_generation once when active admission is withdrawn.
        await session.execute(
            update(HostedConnectorRegistration)
            .where(HostedConnectorRegistration.id == row.id)
            .values(admitted_agents=null())
        )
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
    peer_mcp_url: str | None = None,
) -> HostedConnectorRegistration:
    """Persist rendered admits list, peer MCP URL and derived proxy public key when changed."""
    changed = False
    if row.admitted_agents != admitted_agents:
        row.admitted_agents = admitted_agents
        changed = True
    if row.peer_mcp_url != peer_mcp_url:
        row.peer_mcp_url = peer_mcp_url
        changed = True
    if proxy_public_key is not None and row.proxy_public_key != proxy_public_key:
        row.proxy_public_key = proxy_public_key
        changed = True
    if changed:
        await session.commit()
        await session.refresh(row)
    return row


async def revoke_peer_credential(
    session: AsyncSession, row: HostedConnectorRegistration
) -> HostedConnectorRegistration:
    """Forget a connector's peer credential digest once it renders no peer credential."""
    if row.peer_credential_sha256 is not None:
        row.peer_credential_sha256 = None
        await session.commit()
        await session.refresh(row)
    return row


async def clear_proof_state(
    session: AsyncSession, row: HostedConnectorRegistration, *, keep_proxy_key: bool = False
) -> HostedConnectorRegistration:
    """Forget what only a proof connector holds once its effective proof is off.

    That is its peer MCP URL and peer credential digest and, unless
    ``keep_proxy_key``, its proxy public key; the reconciler registers a fresh
    proxy key if proof comes back. The operator's proof switch keeps the key
    until the next render, so the direct exchange still authenticates the
    proxy and refuses on proof.
    """
    proxy_key = None if not keep_proxy_key else row.proxy_public_key
    if (
        row.proxy_public_key != proxy_key
        or row.peer_mcp_url is not None
        or row.peer_credential_sha256 is not None
    ):
        row.proxy_public_key = proxy_key
        row.peer_mcp_url = None
        row.peer_credential_sha256 = None
        await session.commit()
        await session.refresh(row)
    return row


async def forget_hosted_state(
    session: AsyncSession, row: HostedConnectorRegistration
) -> HostedConnectorRegistration:
    """Forget what renders and reconciler passes recorded for a connector no longer hosted.

    Its admitted agents, proxy public key, peer MCP URL and peer credential
    digest describe a hosted pod that no longer exists; operator configuration
    (proof, peer callers, upload URL, key generation) is kept.
    """
    if (
        row.admitted_agents is not None
        or row.proxy_public_key is not None
        or row.peer_mcp_url is not None
        or row.peer_credential_sha256 is not None
    ):
        # SQL NULL, not a JSON null, for the JSONB column.
        await session.execute(
            update(HostedConnectorRegistration)
            .where(HostedConnectorRegistration.id == row.id)
            .values(
                admitted_agents=null(),
                proxy_public_key=None,
                peer_mcp_url=None,
                peer_credential_sha256=None,
            )
        )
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


class PeerCredentialConflictError(ValueError):
    """Another registration already holds this peer credential digest."""


async def register_peer_credential(
    session: AsyncSession,
    *,
    agent_id: uuid.UUID,
    connector: str,
    credential_sha256: str,
) -> HostedConnectorRegistration | None:
    """Bind the SHA-256 of a locally generated peer credential to this registration.

    The credential bytes never reach the API. Registering a new digest replaces
    the old one, which revokes the previous credential at once.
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
    if row.peer_credential_sha256 != credential_sha256:
        row.peer_credential_sha256 = credential_sha256
        try:
            await session.commit()
        except IntegrityError:
            await session.rollback()
            raise PeerCredentialConflictError(
                "this peer credential digest is registered to another connector"
            ) from None
        await session.refresh(row)
    return row


async def get_registration_by_peer_credential(
    session: AsyncSession, credential_sha256: str
) -> HostedConnectorRegistration | None:
    row: HostedConnectorRegistration | None = await session.scalar(
        select(HostedConnectorRegistration).where(
            HostedConnectorRegistration.peer_credential_sha256 == credential_sha256
        )
    )
    return row


async def list_registrations_by_ids(
    session: AsyncSession, tenant_id: uuid.UUID, ids: Sequence[uuid.UUID]
) -> list[HostedConnectorRegistration]:
    """The registrations with these IDs in ``tenant_id``; others are absent."""
    if not ids:
        return []
    rows = await session.scalars(
        select(HostedConnectorRegistration)
        .where(
            HostedConnectorRegistration.tenant_id == tenant_id,
            HostedConnectorRegistration.id.in_(list(ids)),
        )
        .order_by(HostedConnectorRegistration.id)
    )
    return list(rows)


async def list_peer_targets(
    session: AsyncSession, *, tenant_id: uuid.UUID, caller_id: uuid.UUID
) -> list[HostedConnectorRegistration]:
    """Registrations in ``tenant_id`` that admit ``caller_id`` as a peer caller."""
    rows = await session.scalars(
        select(HostedConnectorRegistration)
        .where(
            HostedConnectorRegistration.tenant_id == tenant_id,
            HostedConnectorRegistration.id != caller_id,
            HostedConnectorRegistration.peer_callers.contains([str(caller_id)]),
        )
        .order_by(HostedConnectorRegistration.id)
    )
    return list(rows)


def peer_caller_ids(row: HostedConnectorRegistration) -> frozenset[uuid.UUID]:
    """The registration IDs ``row`` admits as peer callers; malformed entries are ignored."""
    found: set[uuid.UUID] = set()
    for item in row.peer_callers or []:
        try:
            found.add(uuid.UUID(str(item)))
        except ValueError:
            continue
    return frozenset(found)
