"""Refuse a console write whose cookie no longer names the identity the page acts as.

Every tab of one browser shares the HttpOnly ``__Host-curie_console_session``
cookie. When a second person signs in from another tab, the cookie swaps under
a form the first person still has open, and that person's next click would
otherwise send their input with the new person's credential. The console
therefore sends, on every state-changing request, the identity it believes it
acts as in ``X-Curie-Expected-Principal``: ``<kind>:<subject>``, exactly what
``GET /console/session`` returned (``operator:<subject>`` for a login-code
session, ``principal:principal:<id>`` for a principal-bound one), percent
encoded because subjects are free-form and a browser refuses non-Latin-1 header
values. This middleware is the one place that compares it with the identity
the live cookie row names, before any route, dependency or identity fence runs,
so a refused request writes nothing.

Rules, in order:

1. Safe methods (GET, HEAD, OPTIONS) pass untouched.
2. No console session cookie passes untouched and the header is ignored: the
   platform key, sandbox and state tokens, adapters, webhooks and machine
   identities are not exposed to the shared-cookie swap.
3. A cookie that names no live session passes untouched, so the route's own
   authentication answers (usually 401, which makes the console re-probe).
4. A live cookie with the header: a mismatch, or a header that does not
   percent-decode, is refused.
5. A live cookie without the header is refused only for a browser-issued
   request, one that carries ``Sec-Fetch-Mode``. Page script can neither set
   nor strip that forbidden header, and every current browser sends it on
   fetch and form posts. The header is not required of every cookie request
   because the Rust CLI's owner client (``cli/src/api.rs`` ``OwnerApiClient``,
   behind ``curie cluster subscription ...`` and other owner commands)
   authenticates owner routes with a copied console cookie plus ``Origin``;
   requiring the header there would break the CLI, and only the browser
   console is exposed to the shared-cookie swap.

The session row is read only when a decision depends on it: a cookie request
with neither the header nor ``Sec-Fetch-Mode`` passes without a read, and so
does one whose origin the route's own cookie origin check will refuse (403),
which keeps those refusals free of any session lookup.

A refusal is 409 with ``expected_principal_mismatch`` or
``expected_principal_required``. Neither the header value nor the cookie is
logged.
"""

import re
from urllib.parse import unquote

from starlette.requests import HTTPConnection, Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from .auth import CONSOLE_SESSION_COOKIE

EXPECTED_PRINCIPAL_HEADER = "X-Curie-Expected-Principal"
MISMATCH = "expected_principal_mismatch"
REQUIRED = "expected_principal_required"

_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})

#: Browser writes that never act as the console session, so they need no header.
_EXEMPT: tuple[tuple[str, re.Pattern[str]], ...] = (
    # The login-code exchange replaces the cookie rather than acting as it; the
    # login screen may run while another tab's session is still live.
    ("POST", re.compile(r"/console/session")),
    # The server-rendered account confirmation: its credential is the connect
    # proof cookie, never a console session (``identity.connect.browser_principal``),
    # and an HTML form cannot set a header.
    ("POST", re.compile(r"/identity/connect/[^/]+/confirm")),
)


def _exempt(method: str, path: str) -> bool:
    return any(method == verb and pattern.fullmatch(path) for verb, pattern in _EXEMPT)


def _decoded(value: str) -> str | None:
    try:
        return unquote(value, errors="strict")
    except UnicodeDecodeError:
        return None


def _same_origin(scope: Scope) -> bool:
    from fastapi import HTTPException

    from .approval_auth import enforce_console_cookie_origin

    try:
        enforce_console_cookie_origin(Request(scope))
    except HTTPException:
        return False
    return True


class ExpectedPrincipalMiddleware:
    """Pure ASGI: compare the console's expected identity with the live cookie's."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or scope["method"] in _SAFE_METHODS
            or _exempt(scope["method"], scope["path"])
        ):
            await self.app(scope, receive, send)
            return
        connection = HTTPConnection(scope)
        token = connection.cookies.get(CONSOLE_SESSION_COOKIE)
        claimed = connection.headers.get(EXPECTED_PRINCIPAL_HEADER)
        browser = "sec-fetch-mode" in connection.headers
        if not token or (claimed is None and not browser) or not _same_origin(scope):
            # No decision depends on the row: the CLI shape passes, and the
            # route's own origin check refuses a foreign origin (403) before
            # any session lookup, as it did without this middleware.
            await self.app(scope, receive, send)
            return
        from .crud import console as crud_console

        async with scope["app"].state.sessionmaker() as session:
            row = await crud_console.live_console_session(session, token)
        if row is None:
            await self.app(scope, receive, send)
            return
        if row.principal_id is not None:
            actual = f"principal:principal:{row.principal_id}"
        else:
            actual = f"operator:{row.subject or ''}"
        if claimed is not None:
            refusal = None if _decoded(claimed) == actual else MISMATCH
        else:
            refusal = REQUIRED
        if refusal is None:
            await self.app(scope, receive, send)
            return
        response = JSONResponse(
            {"detail": refusal}, status_code=409, headers={"Cache-Control": "no-store"}
        )
        await response(scope, receive, send)
