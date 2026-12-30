"""Console session exchange and authenticated current-session inspection.

ADR-0083, first slice (#1044) of #630. Before this change the console held the shared platform
administrator key in browser code -- resolved from `?api_key=`, a build
variable, or a published dev default -- which put a credential that authorizes
deployments, approvals, budgets and the kill switch into browser history, request
logs and referrers, revocable only by rotating the Secret and restarting the API.

Two endpoints, deliberately asymmetric:

- ``POST /console/login-codes`` requires the immutable platform-key-only
  dependency. Minting is an administrative act, and the CLI is the intended
  caller. The administrator-selected subject is bound to the row at mint time.
- ``POST /console/session`` requires NO credential, because the login code IS the
  credential being presented. It is the one unauthenticated write in the API, so
  it is bounded on purpose: the code is single-use and short-lived, a failure is
  indistinguishable from any other failure (so codes cannot be probed), and
  success grants a session, never the platform key.

Session request budgets are shared across API replicas through Valkey and keyed
by the socket peer address. ``POST /console/session`` permits 30 requests and
``GET /console/session`` permits 120 requests in separate 60 second windows.
Forwarded client addresses are ignored, so users behind one proxy share the
corresponding budgets. An exhausted budget returns 429 with a Retry After header
before database work; an unavailable limiter returns 503. Authenticated routes
must opt in explicitly. The administrative login code mint does not opt in.

ADR-0106 consumes the live session only as an approval principal. The cookie
does not become a platform key and cannot call either administrative mint.

Readers accept only ``__Host-curie_console_session``. Sessions already minted
under ``curie_console_session`` stop working; the session TTL is 12 hours, and
the operator exchanges a new login code.

Generic OIDC login (#2908, ADR 0155) is a second way to arrive at the same
kind of session: ``GET /console/oidc/login`` redirects to the IdP with PKCE,
``GET /console/oidc/callback`` exchanges the code server-side and mints a
session bound to a principal instead of a ``subject``. No token ever reaches
browser script -- the reason for a server-side code flow rather than an
endpoint that accepts an ID token from the page. ``GET /console/principal`` is
the first route guarded by ``require_principal_session``.

``POST /console/logout`` ends either kind of session.
"""

import hmac
import logging
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Cookie, Depends, HTTPException, Request, Response, status
from fastapi.responses import JSONResponse, RedirectResponse

from curie_api.crud import console as crud_console
from curie_api.schemas.console import (
    ConsoleLoginCodeMint,
    ConsoleLoginCodeOut,
    ConsoleSessionExchange,
    ConsoleSessionOut,
    ConsoleSessionPrincipal,
    ConsoleSignInMethodsOut,
    PrincipalOut,
)

from .. import oidc
from ..approval_auth import enforce_console_cookie_origin, set_console_session_cookie
from ..auth import (
    CONSOLE_SESSION_COOKIE,
    authorized_console_principal,
    require_platform_key,
    require_principal_session,
)
from ..config import get_settings
from ..deps import SessionDep
from ..identity import account_linking
from ..identity import connect as identity_connect
from ..models import Principal, TenantIdentityProvider
from ..principal_authority import PrincipalAuthorityRefusal
from ..rate_limit import require_rate_limit
from .identity_connect import (
    CONNECT_COOKIE,
    clear_connect_cookies,
    connect_path,
    refusal_page,
    set_browser_proof_cookie,
    wants_html,
)
from .identity_me import FLOW_COOKIE

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/console", tags=["console"])

#: The cookie the console authenticates with. `HttpOnly` is the property that
#: makes this strictly stronger than the status quo: page script cannot read it,
#: so injected script cannot exfiltrate the credential it authenticates with.
SESSION_COOKIE = CONSOLE_SESSION_COOKIE


async def limit_session_exchange(request: Request) -> None:
    await require_rate_limit(request, route="console_session_post", limit=30, window_seconds=60)


async def limit_current_session(request: Request) -> None:
    await require_rate_limit(request, route="console_session_get", limit=120, window_seconds=60)


async def limit_logout(request: Request) -> None:
    await require_rate_limit(request, route="console_logout", limit=30, window_seconds=60)


async def limit_oidc(request: Request, *, route: str) -> None:
    # Login and callback write (an attempt row; an IdP exchange and a session),
    # so they get the write budget although both are GETs. Called after the
    # OIDC-enabled check, not as a dependency, so a disabled install keeps its
    # plain 404 and never reaches Valkey.
    await require_rate_limit(request, route=route, limit=30, window_seconds=60)


@router.post(
    "/login-codes",
    response_model=ConsoleLoginCodeOut,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_platform_key)],
)
async def create_login_code(
    data: ConsoleLoginCodeMint, session: SessionDep, response: Response
) -> ConsoleLoginCodeOut:
    """Mint a single-use login code for an operator to copy into the console."""
    code, row = await crud_console.create_console_login_code(session, subject=data.subject)
    response.headers["Cache-Control"] = "no-store"
    return ConsoleLoginCodeOut(
        code=code,
        subject=data.subject,
        expires_at=row.login_code_expires_at,
    )


@router.post(
    "/session", response_model=ConsoleSessionOut, dependencies=[Depends(limit_session_exchange)]
)
async def exchange_login_code(
    data: ConsoleSessionExchange, response: Response, session: SessionDep
) -> ConsoleSessionOut:
    """Exchange a login code for a session cookie.

    Unauthenticated by design (see the module docstring). Every rejection is the
    same 401 with the same text: an unknown code, an already-consumed one, an
    expired one and a revoked row are indistinguishable to the caller, so this
    endpoint cannot be used to enumerate which codes exist.
    """
    exchanged = await crud_console.exchange_console_login_code(session, data.code)
    if exchanged is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid or expired login code",
        )
    token, row = exchanged

    # The token leaves the server ONLY here and ONLY as a cookie. `httponly`
    # keeps it away from page script; `secure` keeps it off plaintext hops.
    # SameSite=Strict stays. It does not stop a same-site cross-origin form,
    # which is why the cookie-only origin check exists.
    set_console_session_cookie(response, token)
    # Note the response body: an expiry, never the token. Returning it would hand
    # the credential back to the JavaScript this whole design keeps it from.
    assert row.session_expires_at is not None  # set by the exchange above
    response.headers["Cache-Control"] = "no-store"
    return _operator_session(row.subject, row.session_expires_at)


@router.get(
    "/session", response_model=ConsoleSessionOut, dependencies=[Depends(limit_current_session)]
)
async def current_session(
    session: SessionDep,
    response: Response,
    console_session: Annotated[str | None, Cookie(alias=SESSION_COOKIE)] = None,
) -> ConsoleSessionOut:
    """Return the immutable subject of the live session in the HttpOnly cookie."""

    row = await crud_console.live_console_session(session, console_session or "")
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing, invalid, or expired console session",
            headers={"Cache-Control": "no-store"},
        )
    expires_at = row.session_expires_at
    if expires_at is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing, invalid, or expired console session",
            headers={"Cache-Control": "no-store"},
        )
    if row.principal_id is not None:
        principal = await authorized_console_principal(session, console_session or "", live_row=row)
        if principal is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="missing, invalid, or expired console session",
                headers={"Cache-Control": "no-store"},
            )
        response.headers["Cache-Control"] = "no-store"
        return ConsoleSessionOut(
            subject=f"principal:{principal.id}",
            expires_at=expires_at,
            kind="principal",
            principal=ConsoleSessionPrincipal(
                id=principal.id,
                display_name=principal.display_name,
                email=principal.email,
            ),
        )
    subject = row.subject
    if subject is None or not subject.strip():
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing, invalid, or expired console session",
            headers={"Cache-Control": "no-store"},
        )
    response.headers["Cache-Control"] = "no-store"
    return _operator_session(subject, expires_at)


@router.get(
    "/sign-in-methods",
    response_model=ConsoleSignInMethodsOut,
    dependencies=[Depends(limit_current_session)],
)
async def sign_in_methods(response: Response) -> ConsoleSignInMethodsOut:
    """Report whether Console OIDC sign-in is enabled. No credential required.

    A presented X-API-Key is not a credential for this route. The login screen
    reads it before a session exists, and the answer does not depend on the header.
    """

    response.headers["Cache-Control"] = "no-store"
    return ConsoleSignInMethodsOut(oidc=bool(get_settings().oidc_enabled))


def _operator_session(subject: str | None, expires_at: datetime) -> ConsoleSessionOut:
    return ConsoleSessionOut(
        subject=subject,
        expires_at=expires_at,
        kind="operator",
        principal=None,
    )


@router.post(
    "/logout",
    status_code=status.HTTP_204_NO_CONTENT,
    response_class=Response,
    dependencies=[Depends(limit_logout)],
)
async def logout(
    request: Request,
    session: SessionDep,
    console_session: Annotated[str | None, Cookie(alias=SESSION_COOKIE)] = None,
) -> Response:
    """Revoke the session in the cookie, whichever login minted it, and clear it.

    Deliberately no credential beyond the cookie itself: the cookie names the
    one session this can end, and ``X-API-Key`` is not a way to name one.
    Always the same 204, whether the cookie was live, unknown, already revoked
    or absent, so logout is idempotent and says nothing about which it was.
    SameSite=Strict keeps a cross-site page from logging someone out, but not a
    same-site cross-origin form (#3000), so a present cookie's origin must also
    match before the session is touched.
    """
    if console_session:
        enforce_console_cookie_origin(request)
        row = await crud_console.live_console_session(session, console_session)
        if row is not None:
            await crud_console.revoke_console_session(session, row)
    response = Response(
        status_code=status.HTTP_204_NO_CONTENT, headers={"Cache-Control": "no-store"}
    )
    # Same name, path and flags as the set, or the browser keeps its cookie.
    response.delete_cookie(SESSION_COOKIE, path="/", secure=True, httponly=True, samesite="strict")
    # The ten-minute GitHub link flow cookie outlives its session by design,
    # so a sign-out that leaves it keeps a live link-flow credential in the
    # browser (#5829). Same flags start_github_link sets, so the browser
    # replaces its cookie.
    response.delete_cookie(FLOW_COOKIE, path="/", secure=True, httponly=True, samesite="lax")
    return response


# --- generic OIDC login (#2908) ------------------------------------------------

#: Carries ``state`` from the login redirect to the callback in the same
#: browser. The callback requires the query ``state`` to equal it, which is the
#: login-CSRF binding: an attacker cannot make a victim's browser complete a
#: login the attacker started, because the victim's browser never got this
#: cookie. SameSite=Lax (not Strict) because the callback arrives as a
#: top-level navigation FROM the IdP's site, and Strict would withhold it.
#:
#: The ``__Host-`` prefix makes the browser accept the cookie only when it is
#: Secure, Path=/ and host-only (no Domain). Without it a sibling subdomain or
#: a plaintext response could plant a state of the attacker's choosing, which
#: turns the binding back into login CSRF. The callback reads only this name.
#: Path=/ is also what the prefix requires, and it keeps the cookie reaching
#: the callback when the API sits behind a path prefix such as ``/api``.
OIDC_STATE_COOKIE = "__Host-curie_oidc_state"
#: Where a completed OIDC login returns. Same flags and scope as the state
#: cookie, and only ever one of the two paths the console is allowed to open.
OIDC_RETURN_COOKIE = "__Host-curie_oidc_return"
_OIDC_COOKIE_PATH = "/"
# Fixed console paths. The cookie and the redirect use these constants, never
# the string the request supplied, even when that string compares equal.
_RETURN_ROOT = "/"
_RETURN_CLAUDE_PLAN = "/settings/claude-plan"
_NO_STORE = {"Cache-Control": "no-store"}
#: The one body every refused callback gets. Never the IdP's `error` or
#: `error_description`: those are attacker-influenced strings, and echoing
#: which step failed would tell a prober what to fix.
_OIDC_REFUSED = "OIDC login failed"


def _require_oidc_enabled() -> None:
    # 404, not 403: with OIDC off the routes should look like they do not
    # exist, exactly as they did before this feature.
    if not get_settings().oidc_enabled:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, headers=_NO_STORE)


def _accepted_return_to(value: str | None) -> str | None:
    """The allowlisted console path, or none.

    The result is ``_RETURN_ROOT`` or ``_RETURN_CLAUDE_PLAN``, never
    ``value``. An absolute URL, a protocol-relative path, and a path that
    contains a backslash do not match either constant.
    """

    if value == _RETURN_CLAUDE_PLAN:
        return _RETURN_CLAUDE_PLAN
    if value == _RETURN_ROOT:
        return _RETURN_ROOT
    return None


def _clear_state_cookie(response: Response) -> None:
    # Same name, path and flags as the set: a browser only replaces (and so
    # only deletes) the cookie those match, and it refuses a __Host- cookie
    # that is not Secure with Path=/. Every terminal callback response clears
    # the return cookie in the same breath, including a login that never set one.
    response.delete_cookie(
        OIDC_STATE_COOKIE, path=_OIDC_COOKIE_PATH, secure=True, httponly=True, samesite="lax"
    )
    response.delete_cookie(
        OIDC_RETURN_COOKIE, path=_OIDC_COOKIE_PATH, secure=True, httponly=True, samesite="lax"
    )


def _refuse_callback(reason: str) -> JSONResponse:
    """The single indistinguishable callback failure; the reason goes to logs only."""

    logger.warning("oidc callback refused: %s", reason)
    response = JSONResponse(
        status_code=status.HTTP_401_UNAUTHORIZED,
        content={"detail": _OIDC_REFUSED},
        headers=_NO_STORE,
    )
    _clear_state_cookie(response)
    return response


def _refuse_callback_for(request: Request, reason: str) -> Response:
    """The callback refusal; a browser mid account-connect gets the refusal page.

    Same status, generic JSON detail and cookie handling as `_refuse_callback`.
    When the browser carries a live connect cookie (it came from a connect link)
    and Accept names text/html, the body is the link-refusal page instead of raw
    JSON, whatever stopped the sign-in: a cancelled consent, a lapsed link or a
    refused identity. The reason still goes to logs only.
    """
    if not (request.cookies.get(CONNECT_COOKIE) and wants_html(request)):
        return _refuse_callback(reason)
    logger.warning("oidc callback refused: %s", reason)
    response = refusal_page(status.HTTP_401_UNAUTHORIZED, _NO_STORE, page=400)
    _clear_state_cookie(response)
    return response


@router.get("/oidc/login", status_code=status.HTTP_302_FOUND, response_class=RedirectResponse)
async def oidc_login(
    request: Request, session: SessionDep, return_to: str | None = None
) -> RedirectResponse:
    """Start an OIDC login: persist an attempt and redirect to the IdP.

    Discovery runs first so a misconfigured or mixed-up IdP fails here, before
    an attempt row exists and before the browser is sent anywhere.
    """
    _require_oidc_enabled()
    await limit_oidc(request, route="console_oidc_login")
    try:
        metadata = await oidc.discover()
    except oidc.OidcError as exc:
        logger.warning("oidc discovery failed: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="identity provider unavailable",
            headers=_NO_STORE,
        ) from None
    try:
        start = await crud_console.create_oidc_login_attempt(session)
    except crud_console.OidcLoginAttemptsExhausted:
        # No row, no state cookie: a refused start leaves nothing behind.
        logger.warning("oidc login refused: live login attempt cap reached")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="too many logins in progress; try again shortly",
            headers=_NO_STORE,
        ) from None
    response = RedirectResponse(
        oidc.authorization_url(
            metadata,
            state=start.state,
            nonce=start.nonce,
            challenge=start.code_challenge,
        ),
        status_code=status.HTTP_302_FOUND,
        headers=_NO_STORE,
    )
    response.set_cookie(
        OIDC_STATE_COOKIE,
        start.state,
        max_age=int(crud_console.OIDC_LOGIN_TTL.total_seconds()),
        path=_OIDC_COOKIE_PATH,
        httponly=True,
        secure=True,
        samesite="lax",
    )
    accepted = _accepted_return_to(return_to)
    if accepted == _RETURN_CLAUDE_PLAN:
        return_cookie = _RETURN_CLAUDE_PLAN
    elif accepted == _RETURN_ROOT:
        return_cookie = _RETURN_ROOT
    else:
        return_cookie = None
    if return_cookie is not None:
        response.set_cookie(
            OIDC_RETURN_COOKIE,
            return_cookie,
            max_age=int(crud_console.OIDC_LOGIN_TTL.total_seconds()),
            path=_OIDC_COOKIE_PATH,
            httponly=True,
            secure=True,
            samesite="lax",
        )
    else:
        # A missing or rejected return_to must not keep a path from an earlier
        # login. Only this response's browser is still in the flow; 429 and the
        # attempt cap return before any cookie is written.
        response.delete_cookie(
            OIDC_RETURN_COOKIE,
            path=_OIDC_COOKIE_PATH,
            secure=True,
            httponly=True,
            samesite="lax",
        )
    return response


@router.get(
    "/oidc/callback",
    status_code=status.HTTP_303_SEE_OTHER,
    response_class=RedirectResponse,
    responses={401: {"description": "The login was refused"}},
)
async def oidc_callback(
    request: Request,
    session: SessionDep,
    code: str | None = None,
    state: str | None = None,
    error: str | None = None,
    # title: keep the schema title the prefix-free name gave it, not the
    # "  Host-..." pydantic derives from the __Host- alias.
    state_cookie: Annotated[
        str | None, Cookie(alias=OIDC_STATE_COOKIE, title="Curie Oidc State")
    ] = None,
) -> Response:
    """Finish an OIDC login and mint a principal console session.

    The order is the security argument: bind ``state`` to this browser's
    cookie, then spend the server-side attempt (single use, committed before
    anything else can fail), and only then touch the IdP with the code and the
    stored PKCE verifier. The ID token is validated against the attempt's
    nonce, the principal is resolved and must be active in an active tenant,
    and only then does a session exist. Every terminal response clears the
    state cookie, and every refusal looks the same. A rate-limited 429 is not
    terminal: it comes before the attempt is touched and keeps the cookie, so
    the same callback can complete after ``Retry-After``.

    The ``code`` and ``state`` in the query may land in access logs. That is
    tolerated: the code is useless without the verifier that never left the
    server, and the state is single-use and cookie-bound.
    """
    _require_oidc_enabled()
    await limit_oidc(request, route="console_oidc_callback")
    if (
        not state
        or not state_cookie
        or not hmac.compare_digest(state.encode("utf-8"), state_cookie.encode("utf-8"))
    ):
        return _refuse_callback_for(request, "state does not match the state cookie")
    attempt = await crud_console.consume_oidc_login_attempt(session, state)
    if attempt is None:
        return _refuse_callback_for(request, "unknown, consumed or expired login attempt")
    if error is not None:
        return _refuse_callback_for(request, "the IdP returned an error")
    if not code:
        return _refuse_callback_for(request, "no authorization code")
    try:
        id_token = await oidc.exchange_code(code, attempt.code_verifier)
        claims = await oidc.validate_id_token(id_token, nonce=attempt.nonce)
    except oidc.OidcError as exc:
        return _refuse_callback_for(request, str(exc))
    response: Response
    connect_token = request.cookies.get(CONNECT_COOKIE)
    connect_row = None
    if connect_token:
        try:
            connect_row = await identity_connect.live_token(session, connect_token, lock=True)
        except identity_connect.ConnectRefused:
            response = _refuse_callback_for(request, "invalid account connection")
            clear_connect_cookies(response)
            return response
        if account_linking.is_github_issuer(connect_row.idp_issuer):
            # A service-mode account link waits for GitHub, not for this sign-in,
            # so an open one must not stop an ordinary Console login.
            connect_token = connect_row = None
    if connect_row is not None:
        if claims.issuer != connect_row.idp_issuer:
            response = _refuse_callback_for(request, "account connection issuer mismatch")
            clear_connect_cookies(response)
            return response
    # live_token locks the tenant and only accepts the fallback when there is
    # no directory configuration. Both paths can use the same issuer URL.
    if (
        connect_row is None
        or await session.get(TenantIdentityProvider, connect_row.tenant_id) is None
    ) and not oidc.meets_required_claims(claims, get_settings().oidc_required_claims):
        response = _refuse_callback_for(request, "ID token lacks a required claim")
        if connect_row is not None:
            clear_connect_cookies(response)
        return response
    # @spec HTTP-PRINCIPAL-ADOPTION-V1-10, HTTP-PRINCIPAL-ADOPTION-V1-11.
    try:
        principal = await crud_console.resolve_principal(
            session, claims, **({"tenant_id": connect_row.tenant_id} if connect_row else {})
        )
    except PrincipalAuthorityRefusal:
        await session.rollback()
        response = _refuse_callback_for(request, "principal authority refused login")
        if connect_token:
            clear_connect_cookies(response)
        return response
    if not await crud_console.principal_is_active(session, principal):
        # Undo the attribute refresh: a refused login changes nothing.
        await session.rollback()
        response = _refuse_callback_for(request, "principal or tenant is not active")
        if connect_token:
            clear_connect_cookies(response)
        return response
    if connect_token:
        try:
            proof = await identity_connect.bind_browser_proof(
                session, token=connect_token, principal=principal, claims=claims
            )
        except identity_connect.ConnectRefused:
            await session.rollback()
            response = _refuse_callback_for(request, "account connection no longer valid")
            clear_connect_cookies(response)
            return response
    if connect_token:
        await session.commit()
        response = RedirectResponse(
            connect_path(request, connect_token),
            status_code=status.HTTP_303_SEE_OTHER,
            headers=_NO_STORE,
        )
        response.headers["Referrer-Policy"] = "no-referrer"
        set_browser_proof_cookie(response, proof)
    else:
        try:
            token, _ = await crud_console.create_principal_console_session(session, principal)
        except PrincipalAuthorityRefusal:
            await session.rollback()
            return _refuse_callback_for(request, "principal authority refused login")
        returned = _accepted_return_to(request.cookies.get(OIDC_RETURN_COOKIE))
        if returned == _RETURN_CLAUDE_PLAN:
            destination = _RETURN_CLAUDE_PLAN
        else:
            destination = _RETURN_ROOT
        response = RedirectResponse(
            destination, status_code=status.HTTP_303_SEE_OTHER, headers=_NO_STORE
        )
        set_console_session_cookie(response, token)
    _clear_state_cookie(response)
    return response


@router.get("/principal", response_model=PrincipalOut)
async def current_principal(
    principal: Annotated[Principal, Depends(require_principal_session)],
    response: Response,
) -> PrincipalOut:
    """Return the principal the OIDC session cookie authenticates."""

    response.headers["Cache-Control"] = "no-store"
    return PrincipalOut.model_validate(principal)
