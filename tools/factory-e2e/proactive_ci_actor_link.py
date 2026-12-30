"""Link the authenticated fixture Slack user to the fixture console principal."""

from __future__ import annotations

import asyncio
import json
import re
import sys
from uuid import UUID


async def link(data: dict[str, str]) -> dict[str, str]:
    from curie_api import identity_fence
    from curie_api.config import get_settings
    from curie_api.db import create_engine, create_sessionmaker
    from curie_api.models import (
        DEFAULT_TENANT_ID,
        ChannelIdentity,
        IdentityLink,
        IdentityNamespace,
        Principal,
        ProviderInstallation,
    )
    from redis.asyncio import Redis
    from sqlalchemy import select

    tenant, principal = UUID(data["tenant"]), UUID(data["principal"])
    if (
        tenant != DEFAULT_TENANT_ID
        or not re.fullmatch(r"T[A-Z0-9]{6,}", data["team"])
        or not re.fullmatch(r"U[A-Z0-9]{6,}", data["user"])
    ):
        return {"status": "fail", "reason": "fixture_link_identity_invalid"}

    engine = create_engine()
    settings = get_settings()
    valkey = Redis.from_url(settings.valkey_dsn(), **settings.valkey_client_options())
    try:
        async with identity_fence.mutation(create_sessionmaker(engine), valkey) as session:
            namespaces = (
                select(IdentityNamespace)
                .join(
                    ProviderInstallation,
                    ProviderInstallation.authority == IdentityNamespace.authority,
                )
                .join(
                    ChannelIdentity,
                    ChannelIdentity.provider_installation_id == ProviderInstallation.id,
                )
                .where(
                    IdentityNamespace.tenant_id == tenant,
                    IdentityNamespace.provider == "slack",
                    IdentityNamespace.kind == "slack_workspace",
                    IdentityNamespace.key == data["team"],
                    IdentityNamespace.status == "active",
                    ProviderInstallation.tenant_id == tenant,
                    ProviderInstallation.provider == "slack",
                    ProviderInstallation.external_account_id == data["team"],
                    ChannelIdentity.tenant_id == tenant,
                    ChannelIdentity.provider == "slack",
                    ChannelIdentity.name == "default",
                    ChannelIdentity.installation_mismatch.is_(False),
                )
            )
            namespace = await session.scalar(namespaces)
            if namespace is None:
                return {"status": "fail", "reason": "slack_identity_not_reported"}
            actor = await session.get(Principal, principal)
            if actor is None or actor.tenant_id != tenant or actor.status != "active":
                return {"status": "fail", "reason": "fixture_link_principal_inactive"}
            existing = await session.scalar(
                select(IdentityLink).where(
                    IdentityLink.identity_namespace_id == namespace.id,
                    IdentityLink.provider_native_id == data["user"],
                    IdentityLink.revoked_at.is_(None),
                )
            )
            if existing:
                if existing.principal_id != principal:
                    return {"status": "fail", "reason": "fixture_link_actor_collision"}
            else:
                session.add(
                    IdentityLink(
                        tenant_id=tenant,
                        identity_namespace_id=namespace.id,
                        provider_native_id=data["user"],
                        principal_id=principal,
                        created_by_principal_id=principal,
                        verification_source="admin_mapped",
                    )
                )
            await session.commit()
        return {"status": "pass"}
    finally:
        await valkey.aclose()
        await engine.dispose()


def main() -> int:
    try:
        report = asyncio.run(link(json.load(sys.stdin)))
    except (OSError, KeyError, TypeError, ValueError):
        report = {"status": "fail", "reason": "fixture_link_input_invalid"}
    print(json.dumps(report))
    return int(report["status"] != "pass")


if __name__ == "__main__":
    sys.exit(main())
