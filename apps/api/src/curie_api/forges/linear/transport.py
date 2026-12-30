"""The Linear GraphQL transport (https://linear.app/developers/graphql).

Every request is one POST of a GraphQL document to the configured endpoint
(``https://api.linear.app/graphql``) carrying the personal API key as the raw
``Authorization`` header value, with no ``Bearer`` prefix, as Linear documents
for personal API keys. The header is built per request from the operation's
`TokenSnapshot` (read at the first request, so a replaced token file is used by
the next operation, #4630) and never stored, logged, or put in an exception: a
failure is raised outside the handler with only the operation's name.

Fail closed (#6111 AC 2). Linear answers errors in a top-level ``errors``
array, with HTTP 200 when a query partly succeeds, and a rate limit with HTTP
429 and ``extensions.code`` ``RATELIMITED``
(https://linear.app/developers/rate-limiting). So:

1. HTTP 401, or an error whose ``extensions.code`` is
   ``AUTHENTICATION_ERROR``, is `Unauthorized`; HTTP 403 is `Forbidden`;
2. any other non-empty ``errors`` array, partial ``data`` included, is
   `Unavailable`, as are a 429, a 5xx, any other non-2xx answer, a transport
   error, a body that is not a JSON object and a ``data`` that is not one;
3. a connection page whose ``pageInfo.hasNextPage`` is true without a new,
   non-empty ``endCursor``, or a listing that has not ended after `MAX_PAGES`
   pages, is `Unavailable`, so no partial listing is ever returned.

Nothing is slept on, whatever ``Retry-After`` says: the poll pass keeps its
cursor and comes back on its own schedule.
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import secrets
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

import httpx

from curie_api.forges.errors import Unauthorized, Unavailable

if TYPE_CHECKING:
    from curie_api.forges.credential_providers import TokenSnapshot

logger = logging.getLogger(__name__)

# A listing that has not ended after this many pages is not trusted to end.
MAX_PAGES = 1000
# Linear returns 50 nodes when a query names no page size
# (https://linear.app/developers/pagination); the adapter asks for that many.
PAGE_SIZE = 50
_AUTHENTICATION = "AUTHENTICATION_ERROR"
# Keys `LinearTransport.credential_fingerprint`; never leaves the process.
_FINGERPRINT_KEY = secrets.token_bytes(32)


class Forbidden(Unauthorized):
    """An HTTP 403: the key is valid but may not do this. A caller that counts a
    refused write as done tells it from a 401 by this class."""


def _codes(errors: Sequence[Any]) -> set[str]:
    codes: set[str] = set()
    for error in errors:
        extensions = error.get("extensions") if isinstance(error, dict) else None
        code = extensions.get("code") if isinstance(extensions, dict) else None
        if isinstance(code, str):
            codes.add(code)
    return codes


def _answer(response: httpx.Response, what: str) -> dict[str, Any]:
    status = response.status_code
    if status == 401:
        raise Unauthorized(what)
    if status == 403:
        raise Forbidden(what)
    body: Any = None
    if response.content:
        try:
            body = response.json()
        except ValueError:
            body = None
    errors = body.get("errors") if isinstance(body, dict) else None
    if isinstance(errors, list) and errors and _AUTHENTICATION in _codes(errors):
        raise Unauthorized(what)
    if not 200 <= status < 300 or not isinstance(body, dict):
        raise Unavailable(what)
    if errors is not None and (not isinstance(errors, list) or errors):
        raise Unavailable(what)
    data = body.get("data")
    if not isinstance(data, dict):
        raise Unavailable(what)
    return data


def _at(data: Mapping[str, Any], path: Sequence[str], what: str) -> Mapping[str, Any]:
    node: Any = data
    for key in path:
        node = node.get(key) if isinstance(node, dict) else None
    if not isinstance(node, dict):
        raise Unavailable(what)
    return node


def page_of(connection: Mapping[str, Any], what: str) -> tuple[list[dict[str, Any]], str | None]:
    """A connection's nodes and the cursor after them, or None when it ended.

    Relay pagination (https://linear.app/developers/pagination): ``nodes``
    and ``pageInfo { hasNextPage endCursor }``. Any node that is not an object,
    or a next page with no cursor, is `Unavailable`.
    """

    nodes = connection.get("nodes")
    info = connection.get("pageInfo")
    if not isinstance(nodes, list) or not all(isinstance(node, dict) for node in nodes):
        raise Unavailable(what)
    more = info.get("hasNextPage") if isinstance(info, dict) else None
    if not isinstance(more, bool):
        raise Unavailable(what)
    if not more:
        return nodes, None
    cursor = info.get("endCursor") if isinstance(info, dict) else None
    if not isinstance(cursor, str) or not cursor:
        raise Unavailable(what)
    return nodes, cursor


class LinearTransport:
    """One Linear GraphQL endpoint and its personal API key."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        entry: str,
        api_url: str,
        token: TokenSnapshot,
    ) -> None:
        self._client = client
        # The configured entry's name, so a log line tells two entries apart.
        self.entry = entry
        self._api = api_url.rstrip("/")
        self._token = token

    def __repr__(self) -> str:
        return f"LinearTransport(entry={self.entry!r}, api={self._api!r})"

    def credential_fingerprint(self) -> str:
        """A keyed digest of this operation's key, so a cached identity can tell
        the key it was verified with from a replacement. The key is random per
        process, so the digest names no token outside it."""

        return hmac.new(_FINGERPRINT_KEY, self._token.value().encode(), hashlib.sha256).hexdigest()

    async def query(
        self, document: str, variables: Mapping[str, Any] | None = None, *, what: str
    ) -> dict[str, Any]:
        """The ``data`` of one GraphQL request; ``what`` names it in errors."""

        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": self._token.value(),
        }
        response = None
        try:
            response = await self._client.post(
                self._api,
                json={"query": document, "variables": dict(variables or {})},
                headers=headers,
                follow_redirects=False,
            )
        except httpx.HTTPError as error:
            failure = type(error).__name__
        if response is None:
            logger.warning(
                "Linear %r %s at %s failed in transport: %s", self.entry, what, self._api, failure
            )
            raise Unavailable(what)
        return _answer(response, what)

    async def mutate(
        self, document: str, variables: Mapping[str, Any], *, field: str, what: str
    ) -> dict[str, Any]:
        """The payload of mutation ``field``, which must say ``success: true``."""

        payload = _at(await self.query(document, variables, what=what), (field,), what)
        if payload.get("success") is not True:
            raise Unavailable(what)
        return dict(payload)

    async def paginate(
        self,
        document: str,
        variables: Mapping[str, Any],
        path: Sequence[str],
        *,
        what: str,
    ) -> list[dict[str, Any]]:
        """Every node of the connection at ``path`` in ``data``, across every page.

        ``document`` takes ``$first: Int`` and ``$after: String``. Any page that
        fails, or a next page that cannot be asked for, raises `Unavailable`, so
        a partial listing is never returned.
        """

        nodes: list[dict[str, Any]] = []
        after: str | None = None
        seen: set[str] = set()
        for _ in range(MAX_PAGES):
            data = await self.query(
                document, {**variables, "first": PAGE_SIZE, "after": after}, what=what
            )
            batch, after = page_of(_at(data, path, what), what)
            nodes.extend(batch)
            if after is None:
                return nodes
            if after in seen:
                raise Unavailable(what)
            seen.add(after)
        raise Unavailable(what)
