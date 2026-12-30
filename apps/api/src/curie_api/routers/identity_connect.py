"""Private browser confirmation for a sender-bound account-connect capability."""

import hmac
import re
import secrets
from collections.abc import Callable, Coroutine, Mapping
from typing import Annotated, Any
from urllib.parse import urlsplit

from fastapi import APIRouter, Form, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.routing import APIRoute
from starlette.exceptions import HTTPException as StarletteHTTPException

from ..approval_auth import enforce_console_cookie_origin
from ..config import get_settings
from ..crud import console as crud_console
from ..deps import SessionDep
from ..identity import account_linking, connect, github_link
from ..models import IdentityNamespace
from ..oidc import OidcClaims
from ..principal_authority import PrincipalAuthorityRefusal
from .identity_connect_pages import (
    REFUSALS,
    STYLE_SRC,
    ConfirmForm,
    SignIn,
    SlackLabels,
    render_connect_page,
    render_connected_page,
    render_pair_connected_page,
    render_pair_page,
    render_refusal_page,
)

CONNECT_COOKIE = "__Host-curie_identity_connect"
CSRF_COOKIE = "__Host-curie_identity_connect_csrf"
PROOF_COOKIE = "__Host-curie_identity_connect_proof"
#: A service-mode account link's token. Not `CONNECT_COOKIE`: the Console's OIDC
#: callback reads that one, and an open account link must not redirect or refuse
#: an ordinary Console login.
PAIR_COOKIE = "__Host-curie_identity_connect_pair"
#: The GitHub sign-in this browser started: ``<state>.<PKCE verifier>``.
GITHUB_COOKIE = "__Host-curie_identity_connect_github"
PRIVATE_HEADERS = {
    "Cache-Control": "private, no-store",
    # Fetch sets a non-GET Origin to the value null under no-referrer, which
    # the console origin check rejects. strict-origin keeps the real Origin on
    # a same-scheme POST and sends only the origin, never the token path, as Referer.
    # https://fetch.spec.whatwg.org/#append-a-request-origin-header
    "Referrer-Policy": "strict-origin",
    "Content-Security-Policy": (
        # The one inline stylesheet is allowed by its hash, nothing else.
        f"default-src 'none'; style-src {STYLE_SRC}; form-action 'self'; "
        "frame-ancestors 'none'; base-uri 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
}


# A comma or semicolon splits only outside a quoted string, so a quoted
# parameter value cannot smuggle in a media range of its own.
_OUTSIDE_QUOTES = r'{sep}(?=(?:[^"]*"[^"]*")*[^"]*$)'
_QVALUE = re.compile(r"0(\.\d{0,3})?|1(\.0{0,3})?")


def wants_html(request: Request) -> bool:
    """True when Accept names the text/html media range itself with a valid nonzero q.

    `*/*`, a parameter that merely contains the text, and a malformed or zero
    weight do not count: only a browser that asks for a page gets one.
    """
    accept = request.headers.get("accept", "")
    for part in re.split(_OUTSIDE_QUOTES.format(sep=","), accept):
        media, *params = (
            piece.strip() for piece in re.split(_OUTSIDE_QUOTES.format(sep=";"), part)
        )
        if media.lower() != "text/html":
            continue
        quality = "1"
        for param in params:
            name, _, value = param.partition("=")
            if name.strip().lower() == "q":
                quality = value.strip()
        if _QVALUE.fullmatch(quality) and float(quality or "0") > 0:
            return True
    return False


def refusal_page(
    status: int, headers: Mapping[str, str] | None = None, *, page: int | None = None
) -> HTMLResponse:
    """A refusal page; `page` picks the wording when it differs from the HTTP status."""
    return HTMLResponse(
        render_refusal_page(page or status),
        status_code=status,
        headers={**(headers or {}), **PRIVATE_HEADERS},
    )


def private_refusal(request: Request, status: int, detail: str) -> Response:
    """The connect route's refusal for code that runs before the route (the writer fence)."""
    if status in REFUSALS and wants_html(request):
        return refusal_page(status)
    return JSONResponse({"detail": detail}, status_code=status, headers=PRIVATE_HEADERS)


class PrivateConnectRoute(APIRoute):
    """Keep validation/parser errors private as well as successful pages.

    A browser (Accept includes text/html) gets a 400, 401 or 403 as a styled
    page; every other client keeps the JSON detail.
    """

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def private_handler(request: Request) -> Response:
            try:
                response = await handler(request)
            except RequestValidationError:
                if wants_html(request):
                    return refusal_page(400)
                return JSONResponse(
                    {"detail": "invalid account confirmation"},
                    status_code=400,
                    headers=PRIVATE_HEADERS,
                )
            except StarletteHTTPException as exc:
                # The base class: a malformed multipart body raises Starlette's,
                # not FastAPI's subclass, and must stay private too.
                if exc.status_code in REFUSALS and wants_html(request):
                    return refusal_page(exc.status_code, exc.headers)
                exc.headers = {**(exc.headers or {}), **PRIVATE_HEADERS}
                raise
            response.headers.update(PRIVATE_HEADERS)
            return response

        return private_handler


router = APIRouter(
    prefix="/identity/connect", tags=["identity-connect"], route_class=PrivateConnectRoute
)


def public_api_prefix() -> str:
    """Trusted proxy prefix from the configured public address, never a return URL."""
    settings = get_settings()
    path = urlsplit(settings.oidc_redirect_uri).path
    if not path:
        return urlsplit(account_linking.public_api_base(settings) or "").path
    suffix = "/console/oidc/callback"
    return path[: -len(suffix)] if path.endswith(suffix) else ""


def public_path(request: Request, path: str) -> str:
    return public_api_prefix() + path


def connect_path(request: Request, token: str) -> str:
    return public_path(request, f"/identity/connect/{token}")


def set_browser_proof_cookie(response: Response, proof: str) -> None:
    response.set_cookie(
        PROOF_COOKIE, proof, max_age=600, path="/", secure=True, httponly=True, samesite="lax"
    )


def clear_connect_cookies(response: Response) -> None:
    for name in (CONNECT_COOKIE, CSRF_COOKIE, PROOF_COOKIE, PAIR_COOKIE, GITHUB_COOKIE):
        response.delete_cookie(name, path="/", secure=True, httponly=True, samesite="lax")


def refused() -> HTTPException:
    return HTTPException(400, "invalid or expired account connection", headers=PRIVATE_HEADERS)


@router.get("/{token}", response_class=HTMLResponse, name="identity_connect_page")
async def connect_page(token: str, request: Request, session: SessionDep) -> HTMLResponse:
    try:
        row = await connect.live_token(session, token)
    except connect.ConnectRefused:
        raise refused() from None
    namespace = await session.get(IdentityNamespace, row.identity_namespace_id)
    assert namespace is not None  # live_token checked it
    personal = get_settings().factory_model_auth_mode == "personal"
    pair = account_linking.is_github_issuer(row.idp_issuer)
    labels = SlackLabels(row.slack_display_name, row.slack_handle, row.slack_workspace_name)
    slack = labels if personal and namespace.provider == "slack" else None
    principal = await connect.browser_principal(
        session, token=token, proof=request.cookies.get(PROOF_COOKIE, "")
    )
    if principal is not None and (
        principal.tenant_id != row.tenant_id or principal.idp_issuer != row.idp_issuer
    ):
        raise refused()
    csrf = secrets.token_urlsafe(32)
    action: SignIn | ConfirmForm
    if principal is None:
        action = SignIn(
            connect_path(request, token) + "/github"
            if pair
            else public_path(request, "/console/oidc/login")
        )
    else:
        action = ConfirmForm(
            who=principal.display_name or principal.idp_subject,
            target=connect_path(request, token),
            csrf=csrf,
        )
    response = HTMLResponse(
        render_pair_page(
            user_id=row.provider_native_id,
            workspace_id=namespace.key,
            slack=labels,
            action=action,
        )
        if pair
        else render_connect_page(
            provider=namespace.provider,
            user_id=row.provider_native_id,
            workspace_id=namespace.key,
            slack=slack,
            action=action,
        ),
        headers=PRIVATE_HEADERS,
    )
    for name, value in ((PAIR_COOKIE if pair else CONNECT_COOKIE, token), (CSRF_COOKIE, csrf)):
        response.set_cookie(
            name, value, max_age=600, path="/", secure=True, httponly=True, samesite="lax"
        )
    return response


@router.get("/{token}/github", response_class=RedirectResponse)
async def start_github_sign_in(token: str, session: SessionDep) -> RedirectResponse:
    """Send this browser to GitHub to prove which GitHub account it is signed in to."""
    settings = get_settings()
    config = account_linking.configuration(settings)
    try:
        row = await connect.live_token(session, token, lock=True)
    except connect.ConnectRefused:
        raise refused() from None
    if config is None or not account_linking.is_github_issuer(row.idp_issuer):
        raise refused()
    state, verifier = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    flow = f"{state}.{verifier}"
    connect.start_browser_sign_in(row, flow)
    await session.commit()
    response = RedirectResponse(
        account_linking.authorize_url(settings, config, state=state, verifier=verifier),
        status_code=303,
    )
    for name, value in ((PAIR_COOKIE, token), (GITHUB_COOKIE, flow)):
        response.set_cookie(
            name, value, max_age=600, path="/", secure=True, httponly=True, samesite="lax"
        )
    return response


@router.get("/github/callback", response_class=RedirectResponse)
async def finish_github_sign_in(
    request: Request, session: SessionDep, code: str = "", state: str = ""
) -> Response:
    """Bind the proven GitHub account to this browser, then show the confirmation.

    The state must match this browser's cookie, and the row spends it before
    GitHub is asked, so neither a forwarded callback URL nor a replay works. No
    link is written here: only the confirmation form writes one.
    """
    settings = get_settings()
    config = account_linking.configuration(settings)
    token = request.cookies.get(PAIR_COOKIE, "")
    flow = request.cookies.get(GITHUB_COOKIE, "")
    expected, _, verifier = flow.partition(".")
    if (
        config is None
        or not state
        or not verifier
        or not hmac.compare_digest(state.encode(), expected.encode())
    ):
        raise refused()
    try:
        row = await connect.live_token(session, token, lock=True)
        connect.spend_browser_sign_in(row, flow)
    except connect.ConnectRefused:
        raise refused() from None
    tenant_id, issuer = row.tenant_id, row.idp_issuer
    await session.commit()
    if not code:
        raise refused()
    try:
        account_id, login = await github_link.verified_account(
            settings, config, code, code_verifier=verifier
        )
    except github_link.ProviderRefused:
        raise refused() from None
    claims = OidcClaims(issuer=issuer, subject=account_id, email=None, display_name=login)
    try:
        # Again, and first: while GitHub answers, the link can lapse, linking can be
        # switched off and a newer sign-in can start. A refusal leaves no person behind.
        row = await connect.live_token(session, token, lock=True)
        connect.require_spent_sign_in(row, flow)
        person = await crud_console.resolve_principal(session, claims, tenant_id=tenant_id)
        proof = await connect.bind_browser_proof(
            session, token=token, principal=person, claims=claims
        )
    except (connect.ConnectRefused, PrincipalAuthorityRefusal):
        await session.rollback()
        raise refused() from None
    await session.commit()
    response = RedirectResponse(connect_path(request, token), status_code=303)
    set_browser_proof_cookie(response, proof)
    response.delete_cookie(GITHUB_COOKIE, path="/", secure=True, httponly=True, samesite="lax")
    return response


@router.post("/{token}/confirm", response_class=HTMLResponse)
async def confirm_connection(
    token: str,
    request: Request,
    session: SessionDep,
    csrf: Annotated[str, Form(min_length=43, max_length=43)],
) -> Response:
    enforce_console_cookie_origin(request)
    bound = [request.cookies.get(name, "") for name in (CONNECT_COOKIE, PAIR_COOKIE)]
    expected = request.cookies.get(CSRF_COOKIE, "")
    if (
        not expected
        or not any(hmac.compare_digest(token.encode(), value.encode()) for value in bound)
        or not hmac.compare_digest(csrf.encode(), expected.encode())
    ):
        raise refused()
    principal = await connect.browser_principal(
        session, token=token, proof=request.cookies.get(PROOF_COOKIE, ""), lock=True
    )
    if principal is None:
        raise HTTPException(401, "sign in required", headers=PRIVATE_HEADERS)
    pair = account_linking.is_github_issuer(principal.idp_issuer)
    try:
        await connect.confirm(session, token=token, principal=principal)
        await session.commit()
    except connect.ConnectRefused as exc:
        await session.rollback()
        if pair and str(exc) == "account_already_linked":
            # This browser proved the GitHub account, so it may learn this much.
            raise HTTPException(409, "account already linked", headers=PRIVATE_HEADERS) from None
        raise refused() from None
    response: Response
    if get_settings().factory_model_auth_mode == "personal":
        response = RedirectResponse(
            "/settings/claude-plan", status_code=303, headers=PRIVATE_HEADERS
        )
    elif pair:
        response = HTMLResponse(render_pair_connected_page(), headers=PRIVATE_HEADERS)
    else:
        response = HTMLResponse(render_connected_page(), headers=PRIVATE_HEADERS)
    clear_connect_cookies(response)
    return response
