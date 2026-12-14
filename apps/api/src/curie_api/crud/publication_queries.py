"""Database access for publication queries."""

import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from ..models import Deployment, Publication


async def get_publication(
    session: AsyncSession,
    publication_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
) -> Publication | None:
    tid = tenant_id
    stmt = (
        select(Publication)
        .options(selectinload(Publication.lineage))
        .where(Publication.id == publication_id)
    )
    if tid is not None:
        stmt = stmt.join(Deployment, Publication.deployment_id == Deployment.id).where(
            Deployment.tenant_id == tid
        )
    publication: Publication | None = await session.scalar(stmt)
    return publication


async def get_publication_by_approval(
    session: AsyncSession, approval_id: uuid.UUID
) -> Publication | None:
    publication: Publication | None = await session.scalar(
        select(Publication)
        .options(selectinload(Publication.lineage))
        .where(Publication.approval_id == approval_id)
    )
    return publication


async def list_publications(
    session: AsyncSession,
    *,
    limit: int = 100,
    tenant_id: uuid.UUID | None,
) -> list[Publication]:
    tid = tenant_id
    stmt = (
        select(Publication)
        .options(selectinload(Publication.lineage))
        .order_by(Publication.created_at.desc())
    )
    if tid is not None:
        stmt = stmt.join(Deployment, Publication.deployment_id == Deployment.id).where(
            Deployment.tenant_id == tid
        )
    result = await session.scalars(stmt.limit(limit))
    return list(result)
