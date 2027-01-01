"""Sender-bound, single-use account connection (ADR 0220 sections 3 and 4).

The caller owns the transaction. Only the provider resolver may establish the
chat account. Browser sign-in supplies the person; neither input is a mapping
chosen by an administrator. Token plaintext never enters a database row.
"""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
import unicodedata
import uuid
from datetime import UTC, datetime, timedelta
from urllib.parse import urlsplit

import httpx
from curie_channel_gateway.read_models import AccountProfile
from curie_channel_gateway.read_transport import GatewayError
from pydantic import TypeAdapter
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from .. import identity_audit, principal_authority
from ..config import Settings, get_settings
from ..crud.console import principal_is_active
from ..identities import gateway_client
from ..models import (
    IdentityConnectToken,
    IdentityLink,
    IdentityNamespace,
    Principal,
    Team,
    TenantIdentityProvider,
)
from ..oidc import OidcClaims
from . import account_linking
from .service import find_or_create_namespace, resolve_principal
from .slack import SlackEvidence

TOKEN_TTL = timedelta(minutes=10)
PROMPT_SPACING = timedelta(minutes=1)
MAX_ACCOUNT_TOKENS = 5
TOKEN_PATTERN = re.compile(r"[A-Za-z0-9_-]{43}\Z")


class ConnectRefused(ValueError):
    """A bounded, non-sensitive rejection; never include token values."""


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def personal_console_origin(settings: Settings) -> str | None:
    origin = urlsplit(settings.oidc_redirect_uri)
    if (
        settings.factory_model_auth_mode == "personal"
        and settings.oidc_enabled
        and origin.scheme == "https"
        and origin.netloc
    ):
        return f"https://{origin.netloc}"
    return None


def plan_url(settings: Settings) -> str | None:
    origin = personal_console_origin(settings)
    return f"{origin}/settings/claude-plan" if origin else None


async def configured_provider(
    session: AsyncSession, tenant_id: uuid.UUID
) -> TenantIdentityProvider | None:
    # @spec HTTP-PRINCIPAL-ADOPTION-V1-10. Retained metadata is not authority.
    try:
        _, config = await principal_authority.lock_scope(session, tenant_id)
        if config is None:
            return None
        if config.http_selection is not None:
            selected = principal_authority.stored_configuration(config)
            if selected.selection.mode == "disabled":
                return None
    except principal_authority.PrincipalAuthorityRefusal:
        return None
    if config.governed_domains is None or config.managed_by is None:
        return None
    # A configured issuer alone must not turn an empty projection into an
    # identity authority. A successful full snapshot is required once.
    synced = await session.scalar(
        select(Team.id)
        .where(
            Team.tenant_id == tenant_id,
            Team.source == "idp_group",
            Team.managed_by == config.managed_by,
            Team.epoch > 0,
            Team.last_synced_at.is_not(None),
        )
        .limit(1)
    )
    return config if synced is not None else None


async def connect_issuer(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    *,
    allow_personal_issuer: bool = True,
) -> str | None:
    try:
        await principal_authority.lock_scope(session, tenant_id)
    except principal_authority.PrincipalAuthorityRefusal:
        return None
    config = await configured_provider(session, tenant_id)
    if config is not None:
        return config.issuer
    settings = get_settings()
    issuer = (
        settings.oidc_issuer
        if personal_console_origin(settings) is not None
        else account_linking.issuer(settings)
    )
    if issuer is None:
        return None
    # A retained directory configuration must not acquire a different issuer
    # when a snapshot becomes unavailable or its authority is disabled.
    if await session.get(TenantIdentityProvider, tenant_id) is not None:
        return None
    # Validation of a token already issued keeps this issuer. New
    # issuance opts in through issue_for_sender; ordinary admission does not.
    if not allow_personal_issuer:
        return None
    return issuer


async def issue_for_sender(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    provider: str,
    channel_identity: str,
    slack: SlackEvidence | None,
    allow_personal_issuer: bool = False,
    relink: bool = False,
) -> str | None:
    """A new token for this sender, or None when none may be issued now.

    ``relink`` also accepts a linked sender: the caller found that the person's
    GitHub link is gone, and confirming restores it (ADR 0322).
    """

    resolution = await resolve_principal(
        session,
        tenant_id=tenant_id,
        provider=provider,
        channel_identity=channel_identity,
        slack=slack,
    )
    if resolution.reason != "no_link" and not (relink and resolution.reason == "linked"):
        return None
    if resolution.namespace_id is None or slack is None:
        return None
    # resolve_principal has already derived and verified this exact native id.
    native_id = slack.user_id
    if native_id is None:
        return None
    issuer = await connect_issuer(
        session, tenant_id, allow_personal_issuer=allow_personal_issuer
    )
    namespace = await session.scalar(
        select(IdentityNamespace)
        .where(
            IdentityNamespace.id == resolution.namespace_id,
            IdentityNamespace.tenant_id == tenant_id,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if namespace is None or namespace.status != "active" or issuer is None:
        return None
    existing = await session.scalar(
        select(IdentityLink.id).where(
            IdentityLink.identity_namespace_id == namespace.id,
            IdentityLink.provider_native_id == native_id,
            IdentityLink.revoked_at.is_(None),
        )
    )
    if existing is not None and not relink:
        return None
    now = datetime.now(UTC)
    account = (
        IdentityConnectToken.identity_namespace_id == namespace.id,
        IdentityConnectToken.provider_native_id == native_id,
    )
    # Bounded per-account storage: retain the current ten minute issuance
    # budget, deleting only old tokens for this exact trusted account.
    await session.execute(
        delete(IdentityConnectToken).where(
            *account,
            IdentityConnectToken.expires_at <= now,
        )
    )
    rows = list(await session.scalars(select(IdentityConnectToken).where(*account)))
    if len(rows) >= MAX_ACCOUNT_TOKENS or any(
        row.created_at > now - PROMPT_SPACING for row in rows
    ):
        return None
    raw = secrets.token_urlsafe(32)
    session.add(
        IdentityConnectToken(
            token_hash=hash_token(raw),
            tenant_id=tenant_id,
            identity_namespace_id=namespace.id,
            provider_native_id=native_id,
            idp_issuer=issuer,
            expires_at=now + TOKEN_TTL,
            created_at=now,
        )
    )
    await session.flush()
    return raw


async def capture_slack_profile(
    session: AsyncSession,
    *,
    token: str,
    identity: str,
    user_id: str,
    workspace: str,
    settings: Settings,
    client: httpx.AsyncClient,
) -> None:
    gateway = gateway_client(settings, client)
    if gateway is None:
        return
    try:
        profile = await gateway.call(
            identity,
            "account_profile",
            {"user_id": user_id, "workspace": workspace},
            TypeAdapter(AccountProfile),
        )
    except (GatewayError, httpx.HTTPError, TimeoutError):
        return
    row = await session.get(IdentityConnectToken, hash_token(token))
    assert row is not None
    for column, value in (
        ("slack_display_name", profile.display_name),
        ("slack_handle", profile.handle),
        ("slack_workspace_name", profile.workspace_name),
    ):
        if isinstance(value, str) and value.strip():
            label = "".join(c for c in value if unicodedata.category(c) not in {"Cc", "Cf"})[:256]
            if label.strip():
                setattr(row, column, label)
    await session.flush()


async def live_token(
    session: AsyncSession, token: str, *, lock: bool = False
) -> IdentityConnectToken:
    if not TOKEN_PATTERN.fullmatch(token):
        raise ConnectRefused("invalid_connect")
    # @spec HTTP-PRINCIPAL-ADOPTION-V1-4. Discover only the tenant before locking.
    tenant_id = await session.scalar(select(IdentityConnectToken.tenant_id).where(
        IdentityConnectToken.token_hash == hash_token(token)
    ))
    if tenant_id is None:
        raise ConnectRefused("invalid_connect")
    issuer = await connect_issuer(session, tenant_id)
    query = select(IdentityConnectToken).where(IdentityConnectToken.token_hash == hash_token(token))
    if lock:
        query = query.with_for_update()
    row = await session.scalar(query.execution_options(populate_existing=True))
    if row is None or row.consumed_at is not None or row.expires_at <= datetime.now(UTC):
        raise ConnectRefused("invalid_connect")
    namespace = await session.get(
        IdentityNamespace, row.identity_namespace_id, populate_existing=True
    )
    if (
        issuer is None
        or issuer != row.idp_issuer
        or namespace is None
        or namespace.tenant_id != row.tenant_id
        or namespace.status != "active"
    ):
        raise ConnectRefused("invalid_connect")
    return row


async def _connection_principal(
    session: AsyncSession, *, tenant_id: uuid.UUID, principal_id: uuid.UUID,
) -> Principal:
    """@spec HTTP-PRINCIPAL-ADOPTION-V1-10."""
    try:
        person = await principal_authority.guarded_principal(
            session, tenant_id=tenant_id, principal_id=principal_id,
        )
    except principal_authority.PrincipalAuthorityRefusal:
        raise ConnectRefused("invalid_connect") from None
    if person is None:
        raise ConnectRefused("invalid_connect")
    return person


async def preserve_verified_claims(
    session: AsyncSession,
    *,
    token: str,
    principal: Principal,
    claims: OidcClaims,
) -> None:
    row = await live_token(session, token, lock=True)
    principal = await _connection_principal(
        session, tenant_id=row.tenant_id, principal_id=principal.id,
    )
    if (
        principal.tenant_id != row.tenant_id
        or principal.idp_issuer != row.idp_issuer
        or claims.issuer != row.idp_issuer
        or claims.subject != principal.idp_subject
        or not await principal_is_active(session, principal)
    ):
        raise ConnectRefused("invalid_connect")
    # The strict boolean comes from the server-validated ID token. A stored
    # Principal.email is a display attribute and cannot substitute for proof.
    config = await configured_provider(session, row.tenant_id)
    parsed = (
        governed_email(claims.email, list(config.governed_domains or []))
        if claims.raw.get("email_verified") is True and claims.email and config
        else None
    )
    row.verified_email = parsed[0] if parsed else None
    row.verified_principal_id = principal.id
    row.verified_at = datetime.now(UTC)
    await session.flush()


def start_browser_sign_in(row: IdentityConnectToken, flow: str) -> None:
    """Record the one sign-in this locked token waits for, replacing an earlier one.

    The hash shares the column of the browser proof. It can never pass as one:
    `browser_principal` also needs the verified person, which this clears.
    """
    row.browser_proof_hash = hash_token(flow)
    row.verified_principal_id = None
    row.verified_at = None
    row.verified_email = None


def _waits_for(row: IdentityConnectToken, value: str) -> bool:
    return (
        row.verified_principal_id is None
        and row.browser_proof_hash is not None
        and hmac.compare_digest(row.browser_proof_hash, hash_token(value))
    )


def spend_browser_sign_in(row: IdentityConnectToken, flow: str) -> None:
    """Consume the sign-in ``flow`` started; refuse any other, or a second use."""
    if not _waits_for(row, flow):
        raise ConnectRefused("invalid_connect")
    row.browser_proof_hash = hash_token(f"spent.{flow}")


def require_spent_sign_in(row: IdentityConnectToken, flow: str) -> None:
    """Refuse a sign-in that a newer one replaced while its provider answered."""
    if not _waits_for(row, f"spent.{flow}"):
        raise ConnectRefused("invalid_connect")


async def bind_browser_proof(
    session: AsyncSession,
    *,
    token: str,
    principal: Principal,
    claims: OidcClaims,
) -> str:
    """Bind validated OIDC identity to this browser without admin authority."""
    await preserve_verified_claims(session, token=token, principal=principal, claims=claims)
    row = await live_token(session, token, lock=True)
    proof = secrets.token_urlsafe(32)
    row.browser_proof_hash = hash_token(proof)
    await session.flush()
    return proof


async def browser_principal(
    session: AsyncSession,
    *,
    token: str,
    proof: str,
    lock: bool = False,
) -> Principal | None:
    """Authenticate only this account confirmation; never a console session."""
    if not TOKEN_PATTERN.fullmatch(proof):
        return None
    try:
        row = await live_token(session, token, lock=lock)
    except ConnectRefused:
        return None
    if (
        row.browser_proof_hash is None
        or row.verified_principal_id is None
        or row.verified_at is None
        or not hmac.compare_digest(row.browser_proof_hash, hash_token(proof))
    ):
        return None
    person = await session.get(Principal, row.verified_principal_id, populate_existing=True)
    if (
        person is None
        or person.tenant_id != row.tenant_id
        or person.type != "human"
        or person.idp_issuer != row.idp_issuer
        or not await principal_is_active(session, person)
    ):
        return None
    return person


def governed_email(email: str, domains: list[str]) -> tuple[str, str] | None:
    if len(email) > 320 or email != email.strip() or email.count("@") != 1:
        return None
    local, domain = email.rsplit("@", 1)
    domain = domain.lower()
    if not local or not domain or domain not in domains or any(ord(c) < 33 for c in email):
        return None
    # The mail transport and directory both use the normalized mailbox form
    # from schemas.channels.normalize_caller_id, including the local part.
    return f"{local}@{domain}".lower(), domain


async def link_verified_email(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    principal: Principal,
    email: str,
    issuer: str,
) -> None:
    config = await configured_provider(session, tenant_id)
    if config is None or issuer != config.issuer:
        return
    parsed = governed_email(email, list(config.governed_domains or []))
    if parsed is None:
        return
    address, domain = parsed
    found_namespace = await find_or_create_namespace(
        session,
        tenant_id=tenant_id,
        provider="email",
        authority=issuer,
        kind="email_domain",
        key=domain,
    )
    namespace = await session.scalar(
        select(IdentityNamespace)
        .where(IdentityNamespace.id == found_namespace.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if namespace is None or namespace.status != "active":
        return
    # @spec HTTP-PRINCIPAL-ADOPTION-V1-10.
    principal = await _connection_principal(
        session, tenant_id=tenant_id, principal_id=principal.id,
    )
    existing = await session.scalar(
        select(IdentityLink).where(
            IdentityLink.identity_namespace_id == namespace.id,
            IdentityLink.provider_native_id == address,
            IdentityLink.revoked_at.is_(None),
        )
    )
    # Any existing live mapping is authoritative; in particular directory
    # reassignment always wins, and connect never replaces another person's link.
    if existing is not None:
        return
    session.add(
        IdentityLink(
            tenant_id=tenant_id,
            identity_namespace_id=namespace.id,
            provider_native_id=address,
            principal_id=principal.id,
            verification_source="provider_event_verified",
            created_by_principal_id=principal.id,
        )
    )
    await session.flush()


async def _confirm_pair(
    session: AsyncSession,
    row: IdentityConnectToken,
    person: Principal,
    *,
    slack: IdentityNamespace,
    github: IdentityNamespace,
) -> None:
    """Link the token's Slack account and the signed-in GitHub account to one person.

    The caller holds both namespaces and the person locked. Both links are
    checked before either is written, so a refusal leaves no half pair.
    """

    accounts = (
        (slack, row.provider_native_id, row.slack_display_name),
        (github, person.idp_subject, person.display_name),
    )
    try:
        held = [
            await account_linking.current_link(session, namespace, native_id, person)
            for namespace, native_id, _ in accounts
        ]
    except account_linking.AccountTaken:
        raise ConnectRefused("account_already_linked") from None
    row.consumed_at = datetime.now(UTC)
    for (namespace, native_id, label), existing in zip(accounts, held, strict=True):
        if existing is not None:
            continue
        link = IdentityLink(
            tenant_id=row.tenant_id,
            identity_namespace_id=namespace.id,
            provider_native_id=native_id,
            principal_id=person.id,
            verification_source="provider_event_verified",
            created_by_principal_id=person.id,
            display_label=label,
        )
        session.add(link)
        await session.flush()
        identity_audit.record(
            session,
            tenant_id=row.tenant_id,
            event_type="identity.account_connected",
            actor=f"principal:{person.id}",
            principal_id=person.id,
            details={"identity_namespace_id": str(namespace.id), "link_id": str(link.id)},
        )


async def confirm(session: AsyncSession, *, token: str, principal: Principal) -> None:
    row = await live_token(session, token, lock=True)
    namespace_ids = {row.identity_namespace_id}
    github_id = None
    if account_linking.is_github_issuer(row.idp_issuer):
        found = await account_linking.github_namespace(session, row.tenant_id, row.idp_issuer)
        github_id = found.id
        namespace_ids.add(github_id)
    if row.verified_principal_id == principal.id and row.verified_at and row.verified_email:
        config = await configured_provider(session, row.tenant_id)
        parsed = (
            governed_email(row.verified_email, list(config.governed_domains or []))
            if config else None
        )
        if parsed is not None:
            email_namespace = await find_or_create_namespace(
                session,
                tenant_id=row.tenant_id,
                provider="email",
                authority=row.idp_issuer,
                kind="email_domain",
                key=parsed[1],
            )
            namespace_ids.add(email_namespace.id)
    # Directory ingestion uses this same deterministic namespace order before
    # locking principals. Locking chat then email can otherwise invert it.
    namespaces = list(
        await session.scalars(
            select(IdentityNamespace)
            .where(IdentityNamespace.id.in_(namespace_ids))
            .order_by(IdentityNamespace.id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    )
    namespace = next((ns for ns in namespaces if ns.id == row.identity_namespace_id), None)
    # Re-read the principal while holding a lock: concurrent deactivation and
    # connection serialize rather than admitting a stale in-memory principal.
    person = await _connection_principal(
        session, tenant_id=row.tenant_id, principal_id=principal.id,
    )
    if (
        person is None
        or person.tenant_id != row.tenant_id
        or person.idp_issuer != row.idp_issuer
        or person.type != "human"
        or not await principal_is_active(session, person)
        or namespace is None
        or namespace.status != "active"
    ):
        raise ConnectRefused("invalid_connect")
    if github_id is not None:
        github = next((ns for ns in namespaces if ns.id == github_id), None)
        if github is None or github.status != "active":
            raise ConnectRefused("invalid_connect")
        await _confirm_pair(session, row, person, slack=namespace, github=github)
        return
    existing = await session.scalar(
        select(IdentityLink.id).where(
            IdentityLink.identity_namespace_id == namespace.id,
            IdentityLink.provider_native_id == row.provider_native_id,
            IdentityLink.revoked_at.is_(None),
        )
    )
    if existing is not None:
        raise ConnectRefused("account_already_linked")
    row.consumed_at = datetime.now(UTC)
    link = IdentityLink(
        tenant_id=row.tenant_id,
        identity_namespace_id=namespace.id,
        provider_native_id=row.provider_native_id,
        principal_id=person.id,
        verification_source="provider_event_verified",
        created_by_principal_id=person.id,
    )
    session.add(link)
    await session.flush()
    if (
        row.verified_principal_id == person.id
        and row.verified_at is not None
        and row.verified_email
    ):
        await link_verified_email(
            session,
            tenant_id=row.tenant_id,
            principal=person,
            email=row.verified_email,
            issuer=row.idp_issuer,
        )
    identity_audit.record(
        session,
        tenant_id=row.tenant_id,
        event_type="identity.account_connected",
        actor=f"principal:{person.id}",
        principal_id=person.id,
        details={"identity_namespace_id": str(namespace.id), "link_id": str(link.id)},
    )
