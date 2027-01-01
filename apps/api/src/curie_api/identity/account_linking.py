"""Slack and GitHub account linking on a service-mode installation (ADR 0322).

A service-mode installation may have no Console organization sign-in, so nobody
can become a principal there. This module makes the factory GitHub App's user
authorization the sign-in for the connect flow in ``connect.py``: the principal
is keyed by the GitHub account's numeric id, and confirming links the Slack
account the token was issued to and that GitHub account to it.

This module answers what is configured and writes the GitHub half of the pair.
It reads no request and holds no token.
"""

from __future__ import annotations

import base64
import hashlib
import uuid
from urllib.parse import urlencode, urlsplit

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import Settings
from ..forges.registry import forges_registry
from ..models import IdentityLink, IdentityNamespace, Principal
from .github_link import Configuration
from .service import find_or_create_namespace

CALLBACK = "/identity/connect/github/callback"
#: ``Principal.idp_issuer`` of a person who signed in with GitHub. Not a URL,
#: so no OIDC provider's ``iss`` can ever equal it.
ISSUER_PREFIX = "github-app:"
_OIDC_CALLBACK = "/console/oidc/callback"


class AccountTaken(ValueError):
    """The Slack or GitHub account, or the person, already has another link."""


def github_issuer(host: str) -> str:
    return ISSUER_PREFIX + host.lower()


def is_github_issuer(issuer: str) -> bool:
    return issuer.startswith(ISSUER_PREFIX)


def enabled(settings: Settings) -> bool:
    """Whether the operator left account linking on. Personal mode keeps ADR 0281's flow."""

    service = settings.factory_model_auth_mode == "service"
    return service and settings.factory_account_linking_enabled


def public_api_base(settings: Settings) -> str | None:
    """The API's https base as a person's browser reaches it, or None.

    A configured organization sign-in already names it. Otherwise it is the
    Console origin, whose web server passes ``/api`` on to the API.
    """

    if settings.oidc_redirect_uri:
        redirect = urlsplit(settings.oidc_redirect_uri)
        if redirect.scheme != "https" or not redirect.path.endswith(_OIDC_CALLBACK):
            return None
        return f"https://{redirect.netloc}{redirect.path.removesuffix(_OIDC_CALLBACK)}"
    origin = urlsplit(settings.console_origin.strip())
    if (
        origin.scheme != "https"
        or not origin.netloc
        or "@" in origin.netloc
        or origin.path not in ("", "/")
        or origin.query
        or origin.fragment
    ):
        return None
    return f"https://{origin.netloc}/api"


def missing_settings(settings: Settings) -> list[str]:
    """The settings an operator still has to fill in, by the name they set them under."""

    missing = []
    if forges_registry(settings).github_code_host() is None:
        missing.append("factory.codeHosts")
    if not settings.factory_github_app_client_id:
        missing.append("factory.githubAppClientId")
    if not settings.factory_github_app_client_secret.get_secret_value():
        missing.append("factory.githubAppClientSecretExistingSecret")
    if public_api_base(settings) is None:
        # A configured sign-in address wins, so only fixing that one helps.
        missing.append(
            "CURIE_OIDC_REDIRECT_URI (an https address)"
            if settings.oidc_redirect_uri
            else "console.origin (an https address)"
        )
    return missing


def configuration(settings: Settings) -> Configuration | None:
    """The GitHub sign-in, or None when it is off or not completely set up."""

    if not enabled(settings) or missing_settings(settings):
        return None
    host = forges_registry(settings).github_code_host()
    base = public_api_base(settings)
    assert host is not None and base is not None  # missing_settings checked both
    return Configuration(
        host.config.host, host.html_base, host.config.api_url.rstrip("/"), base + CALLBACK
    )


def issuer(settings: Settings) -> str | None:
    config = configuration(settings)
    return None if config is None else github_issuer(config.host)


def authorize_url(settings: Settings, config: Configuration, *, state: str, verifier: str) -> str:
    """GitHub's sign-in URL. The account picker always shows, so a browser signed
    in to a second GitHub account cannot link it unnoticed.

    https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/generating-a-user-access-token-for-a-github-app
    """

    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
    return (
        config.web
        + "/login/oauth/authorize?"
        + urlencode(
            {
                "client_id": settings.factory_github_app_client_id,
                "redirect_uri": config.callback,
                "state": state,
                "code_challenge": challenge.rstrip(b"=").decode(),
                "code_challenge_method": "S256",
                "prompt": "select_account",
            }
        )
    )


async def github_namespace(
    session: AsyncSession, tenant_id: uuid.UUID, issuer: str
) -> IdentityNamespace:
    host = issuer.removeprefix(ISSUER_PREFIX)
    return await find_or_create_namespace(
        session,
        tenant_id=tenant_id,
        provider="github",
        authority=host,
        kind="github_host",
        key=host,
    )


async def current_link(
    session: AsyncSession, namespace: IdentityNamespace, native_id: str, person: Principal
) -> IdentityLink | None:
    """This account's active link to ``person``, or None when both are still free.

    Raises `AccountTaken` when the account belongs to someone else, or when the
    person already has a different account in this namespace: one person holds
    one Slack account per workspace and one GitHub account per host.
    """

    links = list(
        await session.scalars(
            select(IdentityLink).where(
                IdentityLink.identity_namespace_id == namespace.id,
                IdentityLink.revoked_at.is_(None),
                or_(
                    IdentityLink.provider_native_id == native_id,
                    IdentityLink.principal_id == person.id,
                ),
            )
        )
    )
    if any(
        link.provider_native_id != native_id or link.principal_id != person.id for link in links
    ):
        raise AccountTaken("account_already_linked")
    return links[0] if links else None
