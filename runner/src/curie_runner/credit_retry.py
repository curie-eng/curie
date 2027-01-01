"""Wait out OpenRouter's in-flight 402 below the CLI, one HTTP request at a time.

OpenRouter reserves credit for every running request. When the reservations of
several runs fill the account, it refuses the next request with HTTP 402, a
``Retry-After`` header and ``limit_source: openrouter_in_flight_budget``, and
documents that refusal as wait-and-retry:
https://openrouter.ai/docs/api/reference/limits
https://openrouter.ai/docs/api/reference/errors-and-debugging
The bundled CLI does not retry a 402, so the refusal ended the turn and lost the
run's work.

The CLI owns the model loop, so the retry lives under it: a loopback relay
between the CLI and OpenRouter. A refused request never reached a model, so
sending the same bytes again repeats no tool call and no generation, and it
covers the main loop and every subagent alike. Everything else passes through
unchanged, including a 402 that means the credit is gone. When the retries are
used up the last refusal passes through too, and ``translate`` classifies it as
before.

The relay holds no credential and adds no reach: it dials one fixed origin, and
only the caller's own headers authenticate. It never logs a header or a body.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import re
import time
import zlib
from collections.abc import Mapping

import aiohttp
from aiohttp import hdrs, web
from curie_internal.provider_scope import OPENROUTER_HOST
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from .sdk_auth import BASE_URL_ENV

logger = logging.getLogger(__name__)

# The operator's off switch: a runner-local setting, not a BootEnv key. On unless
# it says otherwise. ``RunnerConfig`` refuses the boot on a bad value.
CREDIT_RETRY_ENV = "CURIE_CREDIT_RETRY"
# The only provider known to send this refusal. No other endpoint is relayed.
RELAYED_HOSTS = frozenset({OPENROUTER_HOST})
IN_FLIGHT_RETRIES = 3
# A longer Retry-After wins over this one.
IN_FLIGHT_WAIT_S = 60.0
# Several runs are refused together; do not send them all back together.
_JITTER_S = 5.0
# The last attempt starts within this time of the request's arrival. The CLI
# drops a request that has no response headers after 300 seconds (measured with
# the bundled 2.1.354) and sends it again, so that attempt needs a share of it.
_RETRY_WINDOW_S = 210.0
# Named so a test can hold the wait without real time.
_sleep = asyncio.sleep

# The CLI honors these itself. The relay does not, so it stands aside.
_CUSTOM_NETWORK_ENV = frozenset(
    {
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "claude_code_http_proxy",
        "claude_code_https_proxy",
        "claude_code_client_cert",
        "node_extra_ca_certs",
    }
)
# RFC 9110 section 7.6.1, plus the headers each hop writes for itself.
_HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)
# The body is already read here, so an Expect has been answered.
_REQUEST_ONLY = frozenset({"host", "content-length", "accept-encoding", "expect"})
_MAX_HEADER_BYTES = 64 * 1024

_IN_FLIGHT_SOURCE = "openrouter_in_flight_budget"
# Observed 2026-12-27: 'This request would exceed your available credits given
# your current in-flight requests. Retry after in-flight requests settle, or add
# credits.'
_IN_FLIGHT_TEXT = re.compile(r"given your current in-flight requests\. Retry after", re.IGNORECASE)


def credit_retry_enabled(env: Mapping[str, str]) -> bool:
    """Read the off switch. Anything but true or false raises.

    A misspelled or blank value would otherwise leave the relay on for an operator who
    believes it is off.
    """

    raw = env.get(CREDIT_RETRY_ENV, "true").strip().lower()
    if raw in ("1", "true"):
        return True
    if raw in ("0", "false"):
        return False
    raise ValueError(f"{CREDIT_RETRY_ENV} must be true or false")


def relay_upstream(env: Mapping[str, str]) -> str | None:
    """The base URL to relay for a CLI spawned with ``env``, or None for no relay."""

    if not credit_retry_enabled(env):
        logger.info("in-flight credit retry is off: %s is false", CREDIT_RETRY_ENV)
        return None
    base_url = env.get(BASE_URL_ENV, "").strip()
    try:
        url = URL(base_url)
    except ValueError:
        return None
    # The caller's own headers authenticate, never a login inside the URL.
    if url.host not in RELAYED_HOSTS or url.user or url.password:
        return None
    if any(value and name.lower() in _CUSTOM_NETWORK_ENV for name, value in env.items()):
        logger.info("in-flight credit retry is off: a custom proxy or certificate is configured")
        return None
    return base_url.rstrip("/")


def is_in_flight_refusal(status: int, headers: Mapping[str, str], body: bytes) -> bool:
    """True for a 402 that only says other requests hold the credit.

    ``limit_source`` decides when the body has one, because the provider asks
    callers to branch on it. The sentence decides for a body without it.
    """

    if status != 402 or headers.get("X-Should-Retry", "").strip().lower() == "false":
        return False
    encoding = headers.get(hdrs.CONTENT_ENCODING, "").strip().lower()
    if encoding == "gzip":
        try:
            body = zlib.decompress(body, wbits=31)
        except zlib.error:
            return False
    elif encoding not in ("", "identity"):
        return False
    try:
        error = json.loads(body)["error"]
        metadata = error.get("metadata") or {}
        source, message = metadata.get("limit_source"), error.get("message")
    except (ValueError, KeyError, TypeError, AttributeError):
        return False
    if source is not None:
        return bool(source == _IN_FLIGHT_SOURCE)
    return isinstance(message, str) and bool(_IN_FLIGHT_TEXT.search(message))


def in_flight_wait_s(headers: Mapping[str, str]) -> float:
    """Seconds to wait before the next attempt: at least what the provider asks."""

    try:
        asked = float(headers.get(hdrs.RETRY_AFTER, ""))
    except ValueError:
        asked = 0.0
    # ``max`` keeps its first argument against a NaN.
    return max(IN_FLIGHT_WAIT_S, asked)


def _end_to_end(
    headers: CIMultiDictProxy[str], *, drop: frozenset[str] = frozenset()
) -> CIMultiDict[str]:
    named = {
        name.strip().lower()
        for value in headers.getall(hdrs.CONNECTION, [])
        for name in value.split(",")
    }
    skipped = _HOP_BY_HOP | drop | named
    return CIMultiDict(
        (name, value) for name, value in headers.items() if name.lower() not in skipped
    )


class CreditRetryRelay:
    """A loopback HTTP server that forwards every request to one base URL."""

    def __init__(self, upstream: str) -> None:
        self._upstream = upstream
        self._client: aiohttp.ClientSession | None = None
        self._runner: web.AppRunner | None = None

    async def start(self) -> str:
        """Listen on a free loopback port and return the base URL to give the CLI."""

        # The CLI owns every timeout. When it gives up it closes the connection,
        # which cancels the handler and with it a wait or the provider request.
        self._client = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=0),
            cookie_jar=aiohttp.DummyCookieJar(),
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=30),
            auto_decompress=False,
            trust_env=False,
            max_line_size=_MAX_HEADER_BYTES,
            max_field_size=_MAX_HEADER_BYTES,
        )
        # Zero means no limit: a long conversation is several megabytes.
        app = web.Application(client_max_size=0)
        app.router.add_route("*", "/{tail:.*}", self._forward)
        self._runner = web.AppRunner(
            app,
            access_log=None,
            handler_cancellation=True,
            auto_decompress=False,
            shutdown_timeout=1.0,
            max_line_size=_MAX_HEADER_BYTES,
            max_field_size=_MAX_HEADER_BYTES,
        )
        try:
            await self._runner.setup()
            await web.TCPSite(self._runner, "127.0.0.1", 0).start()
        except BaseException:
            await self.close()
            raise
        port = self._runner.addresses[0][1]
        return f"http://127.0.0.1:{port}"

    async def close(self) -> None:
        runner, self._runner = self._runner, None
        client, self._client = self._client, None
        try:
            if runner is not None:
                await runner.cleanup()
        finally:
            if client is not None:
                await client.close()

    async def _forward(self, request: web.Request) -> web.StreamResponse:
        deadline = time.monotonic() + _RETRY_WINDOW_S
        body = await request.read()
        headers = _end_to_end(request.headers, drop=_REQUEST_ONLY)
        # Only gzip can be read back out of a refusal without a new dependency.
        accepted = request.headers.get(hdrs.ACCEPT_ENCODING, "")
        headers[hdrs.ACCEPT_ENCODING] = "gzip" if "gzip" in accepted.lower() else "identity"
        url = URL(self._upstream + request.raw_path, encoded=True)
        attempt = 0
        while True:
            try:
                refused_for = await self._attempt(
                    request,
                    url,
                    headers,
                    body,
                    retry_until=deadline if attempt < IN_FLIGHT_RETRIES else None,
                )
            except (aiohttp.ClientError, OSError) as exc:
                # Drop the CLI's connection, which is what a cancelled handler
                # does. The CLI then sees the transport failure it would have
                # seen itself, so its own retries still apply.
                logger.warning("model provider connection failed: %s", type(exc).__name__)
                raise asyncio.CancelledError from exc
            if isinstance(refused_for, web.StreamResponse):
                return refused_for
            attempt += 1
            logger.warning(
                "model provider refused a request while other requests hold the credit; "
                "retry %d of %d in %.0f seconds",
                attempt,
                IN_FLIGHT_RETRIES,
                refused_for,
            )
            await _sleep(refused_for)

    async def _attempt(
        self,
        request: web.Request,
        url: URL,
        headers: CIMultiDict[str],
        body: bytes,
        *,
        retry_until: float | None,
    ) -> web.StreamResponse | float:
        """Send once. Return the relayed response, or the seconds to wait first."""

        assert self._client is not None
        async with self._client.request(
            request.method,
            url,
            headers=headers,
            data=body or None,
            allow_redirects=False,
            skip_auto_headers=(hdrs.USER_AGENT, hdrs.CONTENT_TYPE, hdrs.ACCEPT),
        ) as upstream:
            refusal: bytes | None = None
            if upstream.status == 402:
                refusal = await upstream.read()
                if retry_until is not None and is_in_flight_refusal(
                    upstream.status, upstream.headers, refusal
                ):
                    wait = in_flight_wait_s(upstream.headers) + random.uniform(0, _JITTER_S)
                    if time.monotonic() + wait <= retry_until:
                        return wait
            response = web.StreamResponse(
                status=upstream.status,
                reason=upstream.reason,
                headers=_end_to_end(upstream.headers),
            )
            await response.prepare(request)
            if refusal is not None:
                await response.write(refusal)
            elif request.method != hdrs.METH_HEAD:
                async for chunk in upstream.content.iter_any():
                    await response.write(chunk)
            with contextlib.suppress(ConnectionResetError):
                await response.write_eof()
            return response
