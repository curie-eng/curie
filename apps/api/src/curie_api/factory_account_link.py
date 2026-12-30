"""Offer a private account link to a person a factory thread refused (ADR 0322).

A refusal for a missing Slack or GitHub link is final for its message. On a
service-mode installation this module adds what the person can do about it: a
single-use link only they receive, or the settings the operator has to fill in.

The steer route passes every answer through `with_account_link`, so a surface
behind that route needs no code of its own: it names one of `MISSING_LINK_CODES`
as its outcome, or as the reason of its own refusal outcome. Any other surface
calls `offer_account_link`.
"""

from __future__ import annotations

import logging
from typing import Final

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from .config import Settings
from .factory_slack import code_host_links, mapped_slack_root
from .forges.types import GITHUB
from .identity import account_linking, connect
from .identity.service import resolve_principal
from .identity.slack import SlackEvidence
from .models import (
    DEFAULT_TENANT_ID,
    IdentityConnectToken,
    IdentityNamespace,
    Principal,
    TenantIdentityProvider,
    WorkItem,
)
from .schemas.workitems import FactoryAccountLinkOut, FactorySlackSteerIn, FactorySlackSteerOut

logger = logging.getLogger(__name__)

#: The refusal codes a missing account link causes.
MISSING_LINK_CODES: Final = frozenset({"sender_unverified", "code_host_identity_missing"})


async def offer_account_link(
    session: AsyncSession,
    *,
    channel_identity: str,
    channel: str,
    root_ts: str,
    evidence: SlackEvidence,
    settings: Settings,
    client: httpx.AsyncClient,
) -> FactoryAccountLinkOut | None:
    """What this verified sender can do to be recognized in this run's thread.

    None when linking would not help: personal mode, a tenant whose directory
    links accounts, a repository outside the configured GitHub host, a sender
    the workspace evidence does not identify, or a person already linked. Commits
    ``session`` when it issues a link. ``evidence`` must come from a verified
    receipt: the link is issued to the Slack account it names.
    """

    if settings.factory_model_auth_mode != "service":
        return None
    mapping = await mapped_slack_root(session, channel_identity, channel, root_ts)
    item = None if mapping is None else await session.get(WorkItem, mapping[0])
    if item is None or item.repository.kind != GITHUB:
        return None
    if await session.get(TenantIdentityProvider, DEFAULT_TENANT_ID) is not None:
        return None
    resolution = await resolve_principal(
        session,
        tenant_id=DEFAULT_TENANT_ID,
        provider="slack",
        channel_identity=channel_identity,
        slack=evidence,
    )
    relink = False
    if resolution.principal_id is not None:
        # Only a person who signed in with this GitHub host can restore a link here:
        # this sign-in would find a different person for anyone else.
        person = await session.get(Principal, resolution.principal_id)
        relink = (
            person is not None
            and person.idp_issuer == account_linking.github_issuer(item.repository.host)
            and not await code_host_links(session, person.id, item.repository)
        )
    if resolution.reason != "no_link" and not relink:
        return None
    if not account_linking.enabled(settings):
        return FactoryAccountLinkOut(state="off")
    missing = account_linking.missing_settings(settings)
    if missing:
        logger.warning("account linking is not set up: missing %s", ", ".join(missing))
        return FactoryAccountLinkOut(state="setup_needed", missing=missing)
    config = account_linking.configuration(settings)
    if config is None or config.host.lower() != item.repository.host.lower():
        return None
    token = await connect.issue_for_sender(
        session,
        tenant_id=DEFAULT_TENANT_ID,
        provider="slack",
        channel_identity=channel_identity,
        slack=evidence,
        allow_personal_issuer=True,
        relink=relink,
    )
    if token is None:
        # Issuance is spaced and capped per account, so an earlier link stands.
        return FactoryAccountLinkOut(state="recent")
    row = await session.get(IdentityConnectToken, connect.hash_token(token))
    assert row is not None
    namespace = await session.get(IdentityNamespace, row.identity_namespace_id)
    assert namespace is not None
    user_id, workspace = row.provider_native_id, namespace.key
    # Committed first: no lock is held while Slack answers for the names.
    await session.commit()
    await connect.capture_slack_profile(
        session,
        token=token,
        identity=channel_identity,
        user_id=user_id,
        workspace=workspace,
        settings=settings,
        client=client,
    )
    await session.commit()
    return FactoryAccountLinkOut(
        state="offered",
        url=f"{account_linking.public_api_base(settings)}/identity/connect/{token}",
    )


async def with_account_link(
    session: AsyncSession,
    data: FactorySlackSteerIn,
    answer: FactorySlackSteerOut,
    *,
    settings: Settings,
    client: httpx.AsyncClient,
) -> FactorySlackSteerOut:
    """``answer``, with an offer when a missing link caused it.

    `factory_slack.steer` validated ``data.receipt`` before it can answer one of
    these codes: the evidence is this delivery's own.
    """

    if MISSING_LINK_CODES.isdisjoint({answer.outcome, answer.reason}):
        return answer
    offer = await offer_account_link(
        session,
        channel_identity=data.channel_identity,
        channel=data.channel,
        root_ts=data.root_ts,
        evidence=SlackEvidence.model_validate(data.receipt.get("evidence")),
        settings=settings,
        client=client,
    )
    return answer if offer is None else answer.model_copy(update={"account_link": offer})
