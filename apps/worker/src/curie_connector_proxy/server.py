"""The caller proxy's HTTP side (ADR-0168 decision 7).

It admits a request whose ``X-Curie-Caller`` token is signed by a configured
public key, unexpired, and names an agent on the connector's rendered
``admits`` list, and forwards it to the server on ``127.0.0.1``. Any other
request is refused in the shape ``tests/vectors/connector-caller-refusal.json``
freezes, without contacting the server.

The bundled Claude CLI sends the caller header on OAuth discovery and
registration requests as well as on ``/mcp``. On a connector with gated
tools, caller-token traffic requires inspectable JSON-RPC on POST and
accepts bodyless GET and DELETE. Declared routes admit connector-scoped
``ccr`` tokens and stream under their own body limits (ADR 0240).

ADR 0271 decision 7: when an admitted ``tools/call`` spends a grant, the proxy
tells the connector so with one ``X-Curie-Grant-Verified`` header carrying the
grant's ``jti``. Inbound copies of that header are dropped on every path.

ADR 0297 hosted peer calls: a request with no caller token and exactly one
``X-Curie-Workload`` is a peer call when peers are configured. The proxy
verifies the peer token (issuer, its own audience, scope and, on the upload
listener, the spooled body digest), requires its subject to be an admitted
peer connector and its originating agent to be an admitted agent, refuses any
gated tool with ``peer_gated_tool`` before redemption or forwarding, and
forwards the same token. Grant and approval headers never pass.

ADR 0301: the connector implementation, and only it, asks the proxy over
loopback for the decision of an approval its own ticket created, by POSTing
``{"nonce": ...}`` to ``/_curie/approval-status``. The proxy signs the API call
with its own identity, which the implementation never holds, and returns the
API's closed answer. Every spelling of that path is answered here and never
forwarded to the implementation, unless the bundle declared a route on it.
"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import logging
import posixpath
import re
import tempfile
import time
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from email.headerregistry import ContentTypeHeader, HeaderRegistry
from fnmatch import fnmatchcase
from typing import Protocol
from urllib.parse import quote, unquote, urlsplit

from aiohttp import ClientError, ClientSession, ClientTimeout, TCPConnector, web
from aiohttp.typedefs import Handler
from curie_connector_auth import OnlineKeys, ProofRefused, Verifier, mcp_args_sha256
from multidict import CIMultiDict, CIMultiDictProxy
from nacl.signing import VerifyKey
from yarl import URL

from . import caller, proof
from .canonical import canonical_arguments

LISTEN_PORT_ENV = "CURIE_CALLER_PROXY_PORT"
UPSTREAM_PORT_ENV = "CURIE_CALLER_PROXY_UPSTREAM_PORT"
UPSTREAM_HOST_ENV = "CURIE_CALLER_PROXY_UPSTREAM_HOST"
PUBLIC_KEYS_ENV = "CURIE_CALLER_PROXY_PUBLIC_KEYS"
ADMITS_ENV = "CURIE_CALLER_PROXY_ADMITS"
GATED_TOOLS_ENV = "CURIE_CALLER_PROXY_GATED_TOOLS"
CONNECTOR_ENV = "CURIE_CALLER_PROXY_CONNECTOR"
GRANT_STORE_ENV = "CURIE_CALLER_PROXY_GRANT_STORE"
# The grant store password, delivered by secretKeyRef (#5550). The address in
# GRANT_STORE_ENV carries no credential; the URL is assembled in memory.
GRANT_STORE_PASSWORD_ENV = "CURIE_CALLER_PROXY_GRANT_STORE_PASSWORD"
ROUTES_ENV = "CURIE_CALLER_PROXY_ROUTES"
# ADR 0297 workload proof exchange configuration.
PROOF_REQUIRED_ENV = "CURIE_CALLER_PROXY_PROOF_REQUIRED"
PROOF_ISSUER_ENV = "CURIE_CALLER_PROXY_PROOF_ISSUER"
PROOF_AUDIENCE_ENV = "CURIE_CALLER_PROXY_PROOF_AUDIENCE"
PROOF_EXCHANGE_URL_ENV = "CURIE_CALLER_PROXY_PROOF_EXCHANGE_URL"
PROOF_CA_FILE_ENV = "CURIE_CALLER_PROXY_PROOF_CA_FILE"
PROOF_IDENTITY_FILE_ENV = "CURIE_CALLER_PROXY_PROOF_IDENTITY_FILE"
# ADR 0297 run 4: upstream tools whose approved calls carry an approval assertion.
PROOF_APPROVAL_TOOLS_ENV = "CURIE_CALLER_PROXY_PROOF_APPROVAL_TOOLS"
# ADR 0297 hosted peer calls: the connector URNs admitted to call this
# connector as a peer, and the agent URNs a peer token's originating agent must be.
PEER_CALLERS_ENV = "CURIE_CALLER_PROXY_PEER_CALLERS"
PEER_ADMITS_ENV = "CURIE_CALLER_PROXY_PEER_ADMITS"
# The only address a peer reaches on the main listener (ADR 0297 peer MCP URL).
PEER_MCP_PATH = "/mcp"
# ADR 0301: the loopback-only path the implementation reads an approval's decision on.
APPROVAL_STATUS_PATH = "/_curie/approval-status"
_APPROVAL_STATUS_MAX_BODY_BYTES = 1024
_APPROVAL_NONCE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_PROOF_ENV_NAMES = (
    PROOF_ISSUER_ENV,
    PROOF_AUDIENCE_ENV,
    PROOF_EXCHANGE_URL_ENV,
    PROOF_CA_FILE_ENV,
    PROOF_IDENTITY_FILE_ENV,
)

GRANT_HEADER = "X-Curie-Connector-Grant"
REFUSAL_STATUS = 403
_REFUSAL_CODE = -32000
_MAX_BODY_BYTES = 1024 * 1024
TOO_LARGE_STATUS = 413
# plugin_format.connectors.ROUTE_MAX_BODY_BYTES_CEILING, which this package
# cannot import. A render past it is refused at startup.
_ROUTE_MAX_BODY_BYTES_CEILING = 256 * 1024 * 1024
_ROUTE_METHODS = frozenset({"POST", "PUT"})
_RELAY_CHUNK_BYTES = 64 * 1024
# ADR 0297: a proof-required upload is spooled before it is hashed and
# forwarded; bodies past this size roll over from memory to a temporary file.
_UPLOAD_SPOOL_MEMORY_BYTES = 1024 * 1024
_REFUSAL_MESSAGES = {
    caller.MISSING: "no caller token was presented",
    caller.INVALID: "the caller token is not valid",
    caller.EXPIRED: "the caller token has expired",
    caller.NOT_ADMITTED: "this agent is not admitted by the connector",
    caller.GRANT_REQUIRED: "the connector tool call has no matching grant",
}
# RFC 9110 section 7.6.1, plus the caller header itself: the token stops here,
# so the connector server never sees one.
_NOT_FORWARDED = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        caller.HEADER.lower(),
        GRANT_HEADER.lower(),
        # Inbound copies are forged until decide() sets them from the token.
        caller.AGENT_HEADER.lower(),
        caller.RUN_HEADER.lower(),
        caller.WORK_ITEM_HEADER.lower(),
        # Inbound copies are forged, on cct and ccr paths alike, and all are
        # dropped. ADR 0270 decision 4: the proxy sets one from the verified
        # claim of an admitted cct, never on a route.
        caller.PRINCIPAL_HEADER.lower(),
        # ADR 0271 decision 7: likewise forged on every path. The proxy sets
        # one only for the grant this very request spent.
        caller.GRANT_VERIFIED_HEADER.lower(),
        # ADR 0297: inbound proof headers are never trusted from the caller;
        # the proxy strips them on every path and sets X-Curie-Workload itself.
        proof.WORKLOAD_HEADER.lower(),
        proof.APPROVAL_HEADER.lower(),
    }
)

logger = logging.getLogger("curie_connector_proxy")

# A caller token, and any run of base64url long enough to be a piece of one:
# aiohttp's parse-error log quotes the bytes it refused, which can be a token
# cut anywhere.
_TOKEN_TEXT = re.compile(
    rf"(?:{caller.PREFIX}|{caller.GRANT_PREFIX}|{caller.ROUTE_PREFIX}|{caller.UPLOAD_PREFIX})"
    r"\.[A-Za-z0-9_.-]*"
    r"|[A-Za-z0-9_-]{32,}"
)
_REDACTED = "<redacted>"


def _redact(text: str) -> str:
    return _TOKEN_TEXT.sub(_REDACTED, text)


class _RedactCallerTokens(logging.Filter):
    """Rewrite a record so nothing it prints carries a caller token."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = _redact(record.getMessage())
        record.args = None
        if record.exc_info:
            record.exc_text = logging.Formatter().formatException(record.exc_info)
            record.exc_info = None
        if record.exc_text:
            record.exc_text = _redact(record.exc_text)
        if record.stack_info:
            record.stack_info = _redact(record.stack_info)
        return True


def _redacting_logger(name: str) -> logging.Logger:
    named = logging.getLogger(name)
    if not any(isinstance(f, _RedactCallerTokens) for f in named.filters):
        named.addFilter(_RedactCallerTokens())
    return named


# What every connection this app serves is handled with, whoever starts it: a
# body is relayed as sent, never decoded, so the length and encoding forwarded
# with it stay true; and aiohttp's own error and access logs, which can quote a
# request's headers, go through loggers that redact a caller token.
_HANDLER_ARGS = {
    "auto_decompress": False,
    "logger": _redacting_logger("curie_connector_proxy.server"),
    "access_log": _redacting_logger("curie_connector_proxy.access"),
}


class _GrantSpender(Protocol):
    """Spend a grant id once. True only when this call stored it."""

    def spend(self, jti: str, ttl: int) -> bool: ...


def _resp(*parts: str) -> bytes:
    encoded = [part.encode("utf-8") for part in parts]
    head = f"*{len(encoded)}\r\n".encode("ascii")
    body = b"".join(f"${len(part)}\r\n".encode("ascii") + part + b"\r\n" for part in encoded)
    return head + body


def _set_nx_ex(url: str, key: str, ttl: int, *, ca_file: str | None = None) -> bytes:
    """The SET NX EX reply, preserving ACL refusal for the portable startup check.

    The proxy package cannot import the redis client. A missing store, a TLS
    failure, or any reply other than ``+OK`` is a failed spend.
    """

    import socket
    import ssl
    from urllib.parse import unquote, urlparse

    parsed = urlparse(url)
    host = parsed.hostname or ""
    if not host or parsed.scheme not in {"redis", "rediss"}:
        return b""
    port = parsed.port or 6379
    password = unquote(parsed.password) if parsed.password else ""
    username = unquote(parsed.username) if parsed.username else ""
    database = (parsed.path or "/0").lstrip("/") or "0"
    raw = socket.create_connection((host, port), timeout=2)
    conn: socket.socket = raw
    try:
        if parsed.scheme == "rediss":
            context = ssl.create_default_context(cafile=ca_file)
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            conn = context.wrap_socket(raw, server_hostname=host)

        def reply() -> bytes:
            line = b""
            while not line.endswith(b"\r\n"):
                chunk = conn.recv(1)
                if not chunk:
                    raise OSError("the grant store closed the connection")
                line += chunk
            return line[:-2]

        def command(*parts: str) -> bytes:
            conn.sendall(_resp(*parts))
            return reply()

        auth = (username, password) if username else (password,)
        if password:
            authenticated = command("AUTH", *auth)
            if authenticated != b"+OK":
                return authenticated
        if database != "0":
            selected = command("SELECT", database)
            if selected != b"+OK":
                return selected
        return command("SET", key, "1", "NX", "EX", str(ttl))
    finally:
        conn.close()
        raw.close()


class _ValkeyGrantStore:
    """SET ``connector-grant:<jti>`` NX EX without importing the redis client."""

    def __init__(
        self, url: str, *, ca_file: str | None = None, key_prefix: str = "connector-grant:"
    ) -> None:
        self._url = url
        self._ca_file = ca_file
        self._key_prefix = key_prefix

    def spend(self, jti: str, ttl: int) -> bool:
        try:
            return (
                _set_nx_ex(
                    self._url, f"{self._key_prefix}{jti}", max(ttl, 1), ca_file=self._ca_file
                )
                == b"+OK"
            )
        except Exception:  # noqa: BLE001 - existing broad catch retained
            logger.warning("connector grant spend failed")
            return False

    def require_scoped_acl(self) -> None:
        probe = uuid.uuid4().hex
        accepted = _set_nx_ex(
            self._url, f"{self._key_prefix}scope-probe-{probe}", 1, ca_file=self._ca_file
        )
        denied = _set_nx_ex(
            self._url, f"connector-grant:scope-probe:{probe}", 1, ca_file=self._ca_file
        )
        if accepted != b"+OK" or not denied.startswith(b"-NOPERM "):
            logger.error("grant store scope check failed")
            raise ValueError("grant store scope must permit own keys and refuse outside keys")


def _gated_tools(env: Mapping[str, str]) -> tuple[str, ...]:
    raw = env.get(GATED_TOOLS_ENV, "")
    if not raw:
        return ()
    try:
        parsed = json.loads(raw)
    except ValueError:
        raise ValueError(f"{GATED_TOOLS_ENV} must be a JSON list of strings") from None
    if not isinstance(parsed, list) or not all(isinstance(name, str) for name in parsed):
        raise ValueError(f"{GATED_TOOLS_ENV} must be a JSON list of strings")
    return tuple(parsed)


@dataclass(frozen=True)
class RouteConfig:
    """One declared route (ADR 0240 decision 3): matched exactly, never buffered."""

    path: str
    methods: frozenset[str]
    max_body_bytes: int


def _routes(env: Mapping[str, str]) -> tuple[RouteConfig, ...]:
    raw = env.get(ROUTES_ENV, "")
    if not raw:
        return ()
    problem = f"{ROUTES_ENV} must be a JSON list of {{path, methods, max_body_bytes}}"
    try:
        parsed = json.loads(raw)
    except ValueError:
        raise ValueError(problem) from None
    if not isinstance(parsed, list):
        raise ValueError(problem)
    routes: list[RouteConfig] = []
    for item in parsed:
        if not isinstance(item, dict) or set(item) != {"path", "methods", "max_body_bytes"}:
            raise ValueError(problem)
        path, methods, limit = item["path"], item["methods"], item["max_body_bytes"]
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or not isinstance(methods, list)
            or not methods
            or not all(method in _ROUTE_METHODS for method in methods)
            or type(limit) is not int
            or not 0 < limit <= _ROUTE_MAX_BODY_BYTES_CEILING
        ):
            raise ValueError(problem)
        routes.append(RouteConfig(path=path, methods=frozenset(methods), max_body_bytes=limit))
    if len({route.path for route in routes}) != len(routes):
        raise ValueError(f"{ROUTES_ENV} declares one path twice")
    return tuple(routes)


@dataclass(frozen=True)
class PeerConfig:
    """Who may call this connector as a peer (ADR 0297 hosted peer calls)."""

    callers: frozenset[str]
    admits: frozenset[str]
    verifier: Verifier


_UUID_TEXT = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"


def _urn_list(env: Mapping[str, str], name: str, kind: str, tenant: str) -> frozenset[str]:
    problem = f"{name} must be a JSON list of {kind} URNs in this connector's tenant"
    try:
        items = json.loads(env.get(name, ""))
    except ValueError:
        raise ValueError(problem) from None
    return _urns(items, name, kind, tenant)


def _urns(items: object, name: str, kind: str, tenant: str) -> frozenset[str]:
    problem = f"{name} must be a list of {kind} URNs in this connector's tenant"
    pattern = re.compile(rf"urn:curie:{kind}:{re.escape(tenant)}:{_UUID_TEXT}")
    if not isinstance(items, list) or not all(
        isinstance(item, str) and pattern.fullmatch(item) for item in items
    ):
        raise ValueError(problem)
    if len(set(items)) != len(items):
        raise ValueError(f"{name} names one URN twice")
    return frozenset(items)


def peer_from_lists(
    proof_config: proof.ProofProxyConfig,
    *,
    callers: object,
    admits: object,
    jwks_origin: str | None = None,
) -> PeerConfig:
    """Validate peer caller connector URNs and admitted agent URNs for this connector."""

    tenant = proof_config.tenant_id
    return peer_config(
        proof_config,
        callers=_urns(callers, "peer_callers", "connector", tenant),
        admits=_urns(admits, "peer_admits", "agent", tenant),
        jwks_origin=jwks_origin,
    )


def peer_config(
    proof_config: proof.ProofProxyConfig,
    *,
    callers: frozenset[str],
    admits: frozenset[str],
    jwks_origin: str | None = None,
) -> PeerConfig:
    """A peer verifier pinned to this connector's issuer, audience, key origin and CA.

    The key origin is the configured JWKS origin when there is one (a static
    host names it separately), otherwise the origin of the exchange URL.
    """

    if proof_config.audience in callers:
        raise ValueError("a connector cannot be its own peer caller")
    origin = jwks_origin or f"https://{urlsplit(proof_config.exchange_url).netloc}"
    verifier = Verifier(
        proof_config.issuer,
        proof_config.audience,
        OnlineKeys(origin, proof_config.ca_pem.encode("ascii")),
    )
    return PeerConfig(callers=callers, admits=admits, verifier=verifier)


def _peer_from_env(
    env: Mapping[str, str], proof_config: proof.ProofProxyConfig | None
) -> PeerConfig | None:
    present = [name for name in (PEER_CALLERS_ENV, PEER_ADMITS_ENV) if env.get(name, "").strip()]
    if not present:
        return None
    if proof_config is None:
        raise ValueError(f"{present[0]} requires {PROOF_REQUIRED_ENV}=true")
    if len(present) != 2:
        missing = PEER_ADMITS_ENV if present[0] == PEER_CALLERS_ENV else PEER_CALLERS_ENV
        raise ValueError(f"{missing} is required with {present[0]}")
    tenant = proof_config.tenant_id
    return peer_config(
        proof_config,
        callers=_urn_list(env, PEER_CALLERS_ENV, "connector", tenant),
        admits=_urn_list(env, PEER_ADMITS_ENV, "agent", tenant),
    )


@dataclass(frozen=True)
class ProxyConfig:
    listen_port: int
    upstream_port: int
    public_keys: tuple[VerifyKey, ...]
    admits: frozenset[str]
    gated_tools: tuple[str, ...] = ()
    connector: str = ""
    grant_store: _GrantSpender | None = None
    # ADR 0229: the Host presented on admitted requests. None forwards
    # the caller's Host unchanged.
    upstream_host: str | None = None
    # ADR 0240: the routes a ``ccr`` token is admitted on.
    routes: tuple[RouteConfig, ...] = ()
    upload_only: bool = False
    upload_path: str | None = None
    # ADR 0297: when present, every admitted MCP request requires workload
    # proof; on an upload-only listener, every upload does (run 2b).
    proof: proof.ProofProxyConfig | None = None
    # ADR 0297 run 4: gated upstream tools whose grant is redeemed at the API
    # for a signed approval assertion instead of being spent in the grant store.
    approval_tools: frozenset[str] = frozenset()
    # ADR 0297 hosted peer calls: present when peer connectors may call this one.
    peer: PeerConfig | None = None

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> ProxyConfig:
        """Read the render's env. Raises ``ValueError`` naming the variable."""

        def port(name: str) -> int:
            raw = env.get(name, "")
            # `str.isdigit()` accepts non-ASCII decimal digits (Arabic-Indic,
            # for one), and Python's own `int()` parses them, so an ASCII
            # check comes first: a strict digit check alone would admit a
            # port no socket call spells the same way.
            if not raw.isascii() or not raw.isdigit() or not 0 < int(raw) < 65536:
                raise ValueError(f"{name} must be a TCP port, got {raw!r}")
            return int(raw)

        texts = [text for text in env.get(PUBLIC_KEYS_ENV, "").split(",") if text.strip()]
        if not texts:
            raise ValueError(f"{PUBLIC_KEYS_ENV} names no public key")
        try:
            keys = tuple(caller.public_key(text) for text in texts)
        except ValueError as exc:
            raise ValueError(f"{PUBLIC_KEYS_ENV}: {exc}") from None
        try:
            admits = json.loads(env.get(ADMITS_ENV, ""))
        except ValueError:
            raise ValueError(f"{ADMITS_ENV} must be a JSON list of agent names") from None
        if not isinstance(admits, list) or not all(
            isinstance(name, str) and name for name in admits
        ):
            raise ValueError(f"{ADMITS_ENV} must be a JSON list of agent names")
        store_url = _grant_store_dsn(env)
        proof_config = _proof_from_env(env)
        upstream_host = env.get(UPSTREAM_HOST_ENV)
        if upstream_host is not None and not _is_loopback_host(upstream_host):
            raise ValueError(
                f"{UPSTREAM_HOST_ENV} must be localhost, an IPv4 loopback address or ::1, "
                f"got {upstream_host!r}"
            )
        config = cls(
            listen_port=port(LISTEN_PORT_ENV),
            upstream_port=port(UPSTREAM_PORT_ENV),
            public_keys=keys,
            admits=frozenset(admits),
            gated_tools=_gated_tools(env),
            connector=env.get(CONNECTOR_ENV, ""),
            grant_store=_ValkeyGrantStore(store_url) if store_url else None,
            upstream_host=upstream_host,
            routes=_routes(env),
            proof=proof_config,
            approval_tools=_approval_tools(env),
            peer=_peer_from_env(env, proof_config),
        )
        if config.approval_tools and config.proof is None:
            raise ValueError(f"{PROOF_APPROVAL_TOOLS_ENV} requires {PROOF_REQUIRED_ENV}=true")
        ungated = sorted(tool for tool in config.approval_tools if not _is_gated(config, tool))
        if ungated:
            raise ValueError(
                f"{PROOF_APPROVAL_TOOLS_ENV} names a tool no gate covers: {ungated[0]}"
            )
        return config


def _approval_tools(env: Mapping[str, str]) -> frozenset[str]:
    raw = env.get(PROOF_APPROVAL_TOOLS_ENV, "").strip()
    if not raw:
        return frozenset()
    try:
        tools = json.loads(raw)
    except ValueError:
        raise ValueError(f"{PROOF_APPROVAL_TOOLS_ENV} must be a JSON list of tool names") from None
    if (
        not isinstance(tools, list)
        or not all(isinstance(tool, str) and tool for tool in tools)
        or len(set(tools)) != len(tools)
    ):
        raise ValueError(f"{PROOF_APPROVAL_TOOLS_ENV} must be a JSON list of tool names")
    return frozenset(tools)


def _proof_from_env(env: Mapping[str, str]) -> proof.ProofProxyConfig | None:
    raw_flag = env.get(PROOF_REQUIRED_ENV, "").strip().lower()
    if raw_flag in ("", "false"):
        dangling = [name for name in _PROOF_ENV_NAMES if env.get(name, "").strip()]
        if dangling:
            raise ValueError(f"{dangling[0]} is set without {PROOF_REQUIRED_ENV}=true")
        return None
    if raw_flag != "true":
        raise ValueError(f"{PROOF_REQUIRED_ENV} must be 'true' or 'false'")
    missing = [name for name in _PROOF_ENV_NAMES if not env.get(name, "").strip()]
    if missing:
        raise ValueError(f"{missing[0]} is required when {PROOF_REQUIRED_ENV}=true")
    return proof.load_proof_config(
        issuer=env[PROOF_ISSUER_ENV],
        audience=env[PROOF_AUDIENCE_ENV],
        exchange_url=env[PROOF_EXCHANGE_URL_ENV],
        ca_file=env[PROOF_CA_FILE_ENV],
        identity_file=env[PROOF_IDENTITY_FILE_ENV],
    )


def _grant_store_dsn(env: Mapping[str, str]) -> str:
    """The grant store URL: the rendered address plus the Secret-delivered password.

    The address is refused when it carries a password of its own, since that
    password would then sit in the workload spec. The password is
    percent-encoded with nothing safe and set into the userinfo in front of
    the host, leaving scheme, host, port and path as rendered. No password
    leaves the address as it is, so no ``AUTH`` is sent. No message here
    echoes the address or the password.
    """

    address = env.get(GRANT_STORE_ENV, "").strip()
    if not address:
        return ""
    try:
        parts = urlsplit(address)
    except ValueError:
        raise ValueError(f"{GRANT_STORE_ENV} is not a parsable URL") from None
    if parts.password is not None:
        raise ValueError(
            f"{GRANT_STORE_ENV} carries a password; the password belongs in "
            f"{GRANT_STORE_PASSWORD_ENV}, delivered from a Secret"
        )
    password = env.get(GRANT_STORE_PASSWORD_ENV, "")
    if not password:
        return address
    username, at, hostport = parts.netloc.rpartition("@")
    userinfo = f"{username if at else ''}:{quote(password, safe='')}@"
    return parts._replace(netloc=f"{userinfo}{hostport}").geturl()


def _is_loopback_host(text: str) -> bool:
    """``plugin_format.connectors.is_loopback_upstream_host``, which this
    package cannot import: ``localhost`` or a canonical loopback address."""

    if text == "localhost":
        return True
    try:
        address = ipaddress.ip_address(text)
    except ValueError:
        return False
    return address.is_loopback and str(address) == text


def refusal_body(refusal: str) -> dict[str, object]:
    return {
        "jsonrpc": "2.0",
        "id": None,
        "error": {
            "code": _REFUSAL_CODE,
            "message": f"caller refused: {_REFUSAL_MESSAGES[refusal]}",
            "data": {"curie_caller": refusal},
        },
    }


_REQUIRE_ATTACHMENT_HEADER = "x-curie-require-attachment"

_PROOF_HEADER_CANONICAL = frozenset(
    {proof.WORKLOAD_HEADER.lower(), proof.APPROVAL_HEADER.lower(), _REQUIRE_ATTACHMENT_HEADER}
)


def _canonical_header_name(name: str) -> str:
    return name.lower().replace("_", "-")


def _is_proof_header(name: str) -> bool:
    return _canonical_header_name(name) in _PROOF_HEADER_CANONICAL


def _forwardable(headers: CIMultiDictProxy[str]) -> CIMultiDict[str]:
    # RFC 9110 7.6.1 lets a `Connection` header name additional hop-by-hop
    # headers, but `Host` is never one of them: a caller naming it there must
    # not strip the header the server's allowed-hosts check depends on.
    named = {
        token.strip().lower()
        for value in headers.getall("Connection", [])
        for token in value.split(",")
    } - {"host"}
    return CIMultiDict(
        (key, value)
        for key, value in headers.items()
        if key.lower() not in _NOT_FORWARDED
        and key.lower() not in named
        and not _is_proof_header(key)
    )


def proof_refusal_body(code: str) -> dict[str, object]:
    return {
        "jsonrpc": "2.0",
        "id": None,
        "error": {
            "code": _REFUSAL_CODE,
            "message": f"proof refused: {code}",
            "data": {"curie_proof": code},
        },
    }


def _has_ambiguous_proof_headers(headers: CIMultiDictProxy[str]) -> bool:
    """True when an inbound proof header is repeated or comma-joined (ADR 0297).

    Matches both hyphenated and underscore spellings (e.g. ``X-Curie-Workload``
    and ``X_Curie_Workload``) so CGI/WSGI-normalized variants cannot bypass
    ambiguity checks or smuggle a second value.
    """

    counts: dict[str, int] = {}
    for key, value in headers.items():
        if not _is_proof_header(key):
            continue
        if "," in value:
            return True
        canonical = _canonical_header_name(key)
        counts[canonical] = counts.get(canonical, 0) + 1
        if counts[canonical] > 1:
            return True
    return False


_CONFIG = web.AppKey("config", ProxyConfig)
_CLOCK: web.AppKey[Callable[[], float]] = web.AppKey("clock")
_UPSTREAM = web.AppKey("upstream", ClientSession)
_PROOF_CLIENT = web.AppKey("proof_client", ClientSession)


@dataclass(frozen=True)
class _ToolCall:
    name: str
    arguments: object


def _tool_call(parsed: object) -> _ToolCall | None:
    """One ``tools/call`` name and its arguments object, or None."""

    if not isinstance(parsed, dict) or parsed.get("method") != "tools/call":
        return None
    params = parsed.get("params")
    if not isinstance(params, dict):
        return None
    name = params.get("name")
    if not isinstance(name, str) or not name:
        return None
    if "arguments" in params:
        return _ToolCall(name=name, arguments=params["arguments"])
    return _ToolCall(name=name, arguments={})


@dataclass(frozen=True)
class _ToolCalls:
    """The tool calls one body carries, and whether it was a JSON-RPC batch."""

    calls: tuple[_ToolCall, ...]
    batch: bool


class _McpInspectionError(ValueError):
    """A fixed refusal reason safe to log."""


_MCP_PROTOCOL_KEYS = frozenset({"jsonrpc", "id", "method", "params", "name", "arguments", "_meta"})


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    folded_keys: set[str] = set()
    for key, value in pairs:
        folded = key.casefold()
        if folded in folded_keys:
            raise _McpInspectionError("duplicate_json_key")
        folded_keys.add(folded)
        result[key] = value
    return result


def _require_protocol_key_spelling(fields: Mapping[str, object]) -> None:
    if any(
        key.casefold() in _MCP_PROTOCOL_KEYS and key not in _MCP_PROTOCOL_KEYS for key in fields
    ):
        raise _McpInspectionError("protocol_key_spelling")


def _reject_json_constant(_: str) -> None:
    raise _McpInspectionError("invalid_json")


def _mcp_tool_call(message: object) -> _ToolCall | None:
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
        raise _McpInspectionError("unclassifiable_message")
    _require_protocol_key_spelling(message)

    method = message.get("method")
    if isinstance(method, str) and method and "result" not in message and "error" not in message:
        params = message.get("params")
        if method == "tools/call" and isinstance(params, dict):
            _require_protocol_key_spelling(params)
        call = _tool_call(message)
        if method != "tools/call" or call is not None:
            return call
    if (
        "method" not in message
        and "id" in message
        and ("result" in message) != ("error" in message)
    ):
        return None
    raise _McpInspectionError("unclassifiable_message")


def _tool_calls(body: bytes, *, inspect_mcp: bool) -> _ToolCalls:
    """Classify every message before applying grants on a gated connector."""

    if inspect_mcp:
        parsed = json.loads(
            body.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_json_constant,
        )
    else:
        parsed = json.loads(body)
    batch = isinstance(parsed, list)
    messages = parsed if batch else [parsed]
    if inspect_mcp and not messages:
        raise _McpInspectionError("unclassifiable_message")
    classify = _mcp_tool_call if inspect_mcp else _tool_call
    found = (classify(message) for message in messages)
    return _ToolCalls(calls=tuple(call for call in found if call is not None), batch=batch)


def _is_gated(config: ProxyConfig, name: str) -> bool:
    candidates = (f"{config.connector}/{name}", f"mcp__{config.connector}__{name}")
    return any(
        fnmatchcase(candidate, pattern)
        for pattern in config.gated_tools
        for candidate in candidates
    )


def _canonical_arguments(arguments: object) -> str | None:
    """The shared canonical text, or None when it has none. @spec ACTION-EXECUTOR-7."""

    try:
        return canonical_arguments(arguments)
    except (TypeError, ValueError):
        return None


# Why a gated call was refused, for the proxy's own log line only. The client
# still receives the one ``grant_required`` body: a sub-reason names a check,
# never a claim value, so it carries no grant, token or argument text.
GRANT_MULTIPLE_CALLS = "multiple_gated_calls"
GRANT_BATCHED_CALL = "batched_call"
GRANT_HEADER_MISSING = "header_missing"
GRANT_HEADER_REPEATED = "header_repeated"
GRANT_INVALID = "grant_invalid"
GRANT_EXPIRED = "grant_expired"
GRANT_AGENT_MISMATCH = "agent_mismatch"
GRANT_CONNECTOR_MISMATCH = "connector_mismatch"
GRANT_TOOL_MISMATCH = "tool_mismatch"
GRANT_ARGUMENTS_MISMATCH = "arguments_mismatch"
GRANT_NO_STORE = "no_grant_store"
GRANT_NOT_SPENT = "not_spent"


def _grant_spent(config: ProxyConfig, grant: caller.Grant, now: int) -> str | None:
    """Spend a grant that already matches; the refusal sub-reason, or None.

    A missing store never spends. A replay and a failed spend are one reason:
    the store's own warning tells them apart.
    """

    store = config.grant_store
    if store is None:
        return GRANT_NO_STORE
    try:
        spent = bool(store.spend(grant.jti, max(grant.exp - now, 1)))
    except Exception:  # noqa: BLE001 - existing broad catch retained
        logger.warning("connector grant spend failed")
        spent = False
    return None if spent else GRANT_NOT_SPENT


@dataclass(frozen=True)
class _GrantCheck:
    """What the grant checks decided for one admitted POST (ADR 0271 decision 7).

    ``refusal`` is the sub-reason of the check that failed. ``grant`` is the
    verified matching grant awaiting spend, and ``attested`` is the ``jti`` of
    the grant this request spent.
    """

    refusal: str | None = None
    attested: str | None = None
    grant: caller.Grant | None = None


def _unusable(grant: caller.Grant, agent: str, now: int) -> str | None:
    """Why a verified grant cannot be spent by ``agent`` at ``now``, or None.

    ADR 0271 decision 7: the attested ``jti`` is a canonical lowercase UUID,
    the one spelling the worker mints, so any other spelling is invalid.
    """

    if not caller.is_canonical_uuid(grant.jti):
        return GRANT_INVALID
    if grant.exp <= now:
        return GRANT_EXPIRED
    if grant.agent != agent:
        return GRANT_AGENT_MISMATCH
    return None


def _matching_grant(
    config: ProxyConfig, calls: tuple[_ToolCall, ...], presented: list[str]
) -> caller.Grant | None:
    """The first presented grant that verifies and names one of ``calls``, or None.

    A grant names a call when its connector is this connector, its tool is the
    call's tool and its arguments are the call's canonical arguments. The
    connector is part of the match because the runner sends its static grant
    header to every hosted connector, so another connector's same-named tool
    is unrelated.
    """

    if not calls:
        return None
    named = {(call.name, _canonical_arguments(call.arguments)) for call in calls}
    for text in presented:
        grant = caller.verify(config.public_keys, text)
        if (
            grant is not None
            and grant.connector == config.connector
            and (grant.tool, grant.args) in named
        ):
            return grant
    return None


def _grant_validated(request: web.Request, agent: str, body: bytes, now: int) -> _GrantCheck:
    """Inspect this admitted POST and validate any required or matching grant without spending."""

    config = request.app[_CONFIG]
    inspect_mcp = bool(config.gated_tools) or (config.proof is not None)
    try:
        found = _tool_calls(body, inspect_mcp=inspect_mcp)
    except _McpInspectionError as exc:
        return _GrantCheck(refusal=str(exc))
    except (ValueError, RecursionError):
        return _GrantCheck(refusal="invalid_json" if inspect_mcp else None)
    gated = [call for call in found.calls if _is_gated(config, call.name)]
    presented = request.headers.getall(GRANT_HEADER, [])
    if gated:
        if len(gated) > 1:
            return _GrantCheck(refusal=GRANT_MULTIPLE_CALLS)
        if found.batch:
            return _GrantCheck(refusal=GRANT_BATCHED_CALL)
        if not presented:
            return _GrantCheck(refusal=GRANT_HEADER_MISSING)
        if len(presented) != 1:
            return _GrantCheck(refusal=GRANT_HEADER_REPEATED)
        grant = caller.verify(config.public_keys, presented[0])
        if grant is None:
            return _GrantCheck(refusal=GRANT_INVALID)
        refusal = _unusable(grant, agent, now)
        if refusal is not None:
            return _GrantCheck(refusal=refusal)
        call = gated[0]
        if grant.connector != config.connector:
            return _GrantCheck(refusal=GRANT_CONNECTOR_MISMATCH)
        if grant.tool != call.name:
            return _GrantCheck(refusal=GRANT_TOOL_MISMATCH)
        canonical = _canonical_arguments(call.arguments)
        if canonical is None or grant.args != canonical:
            return _GrantCheck(refusal=GRANT_ARGUMENTS_MISMATCH)
    else:
        grant = _matching_grant(config, found.calls, presented)
        if grant is None:
            return _GrantCheck()
        if found.batch:
            return _GrantCheck(refusal=GRANT_BATCHED_CALL)
        if len(presented) != 1:
            return _GrantCheck(refusal=GRANT_HEADER_REPEATED)
        refusal = _unusable(grant, agent, now)
        if refusal is not None:
            return _GrantCheck(refusal=refusal)
    return _GrantCheck(grant=grant)


def _grant_refused(request: web.Request, agent: str, body: bytes, now: int) -> _GrantCheck:
    """Refuse, attest or forward the tools/call in this admitted POST (ADR 0271 decision 7)."""

    check = _grant_validated(request, agent, body, now)
    if check.refusal is not None or check.grant is None:
        return check
    refusal = _grant_spent(request.app[_CONFIG], check.grant, now)
    if refusal is not None:
        return _GrantCheck(refusal=refusal)
    return _GrantCheck(attested=check.grant.jti)


def _decide(request: web.Request) -> caller.Decision:
    config = request.app[_CONFIG]
    tokens = request.headers.getall(caller.HEADER, [])
    if len(tokens) > 1:
        return caller.Decision(agent=None, refusal=caller.INVALID)
    return caller.decide(
        config.public_keys,
        tokens[0] if tokens else None,
        admits=config.admits,
        now=int(request.app[_CLOCK]()),
    )


def _route(request: web.Request) -> RouteConfig | None:
    """The declared route this request is for. Exact on the raw path and the method."""

    path = request.rel_url.raw_path
    for route in request.app[_CONFIG].routes:
        if route.path == path and request.method in route.methods:
            return route
    return None


def _spelling(path: str) -> str:
    """A path decoded, stripped of path parameters, normalized and case folded."""

    decoded = re.sub(r";[^/]*", "", unquote(path))
    merged = re.sub(r"/+", "/", decoded)
    resolved = posixpath.normpath(merged) if merged else "/"
    return resolved.rstrip("/").casefold() or "/"


def _shadows_route(request: web.Request) -> bool:
    """Whether this path is another spelling of a declared route (ADR 0240 d3).

    A ``cct`` is refused on a route, so it is refused on any spelling a server
    could route to the same handler, too.
    """

    spelled = _spelling(request.rel_url.raw_path)
    return any(spelled == _spelling(route.path) for route in request.app[_CONFIG].routes)


_HEADER_REGISTRY = HeaderRegistry()


def _mcp_transport_refusal(request: web.Request, forwarded: CIMultiDict[str]) -> str | None:
    if request.method not in {"POST", "GET", "DELETE"}:
        return "unsupported_method"
    if "Content-Encoding" in request.headers:
        return "content_encoding"
    if request.method != "POST" and request.body_exists:
        return "session_body"

    json_post = request.method == "POST" and request.body_exists
    content_types = request.headers.getall("Content-Type", [])
    if not content_types:
        return "content_type" if json_post else None
    if len(content_types) > 1:
        return "content_type"
    try:
        content_type = _HEADER_REGISTRY("Content-Type", content_types[0])
    except RecursionError:
        return "content_type"
    if not isinstance(content_type, ContentTypeHeader) or content_type.defects:
        return "content_type"
    charset = content_type.params.get("charset")
    if charset is not None and charset.lower() != "utf-8":
        return "charset"
    if json_post and (
        content_type.content_type != "application/json" or "Content-Type" not in forwarded
    ):
        return "content_type"
    return None


class _BodyTooLarge(Exception):
    """A streamed body passed its limit while it was being relayed."""


class _CountedBody:
    """Relay a request body as it arrives, refusing it past ``limit`` bytes."""

    def __init__(self, request: web.Request, limit: int) -> None:
        self._request = request
        self._limit = limit
        self.exceeded = False

    async def chunks(self) -> AsyncIterator[bytes]:
        seen = 0
        async for chunk in self._request.content.iter_chunked(_RELAY_CHUNK_BYTES):
            seen += len(chunk)
            if seen > self._limit:
                self.exceeded = True
                raise _BodyTooLarge
            yield chunk


class _UploadSpool:
    """Hold one proof-required upload body so the hashed bytes are the bytes forwarded.

    ADR 0297: every HTTP content octet after transfer framing is removed is
    hashed in arrival order (multipart boundaries and a final newline
    included). The listener never decompresses (``auto_decompress`` is off) and
    refuses any content encoding other than identity, so content octets are the
    bytes the receiver reads. Caller-supplied digest headers play no part.
    """

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._file = tempfile.SpooledTemporaryFile(max_size=_UPLOAD_SPOOL_MEMORY_BYTES)  # noqa: SIM115
        self._hash = hashlib.sha256()
        self.size = 0

    @property
    def sha256(self) -> str:
        return self._hash.hexdigest()

    async def fill(self, request: web.Request) -> None:
        async for chunk in request.content.iter_chunked(_RELAY_CHUNK_BYTES):
            self.size += len(chunk)
            if self.size > self._limit:
                raise _BodyTooLarge
            self._hash.update(chunk)
            self._file.write(chunk)

    async def chunks(self) -> AsyncIterator[bytes]:
        self._file.seek(0)
        while chunk := self._file.read(_RELAY_CHUNK_BYTES):
            yield chunk

    def close(self) -> None:
        self._file.close()


def _identity_encoded(headers: CIMultiDictProxy[str]) -> bool:
    """True when the body carries no content coding other than ``identity``."""

    return all(
        token.strip().lower() == "identity"
        for value in headers.getall("Content-Encoding", [])
        for token in value.split(",")
    )


def _declared_too_large(request: web.Request, limit: int) -> bool:
    length = request.content_length
    return length is not None and length > limit


def _decide_route(request: web.Request, *, require_attachment: bool) -> caller.Decision:
    config = request.app[_CONFIG]
    tokens = request.headers.getall(caller.HEADER, [])
    if len(tokens) > 1:
        return caller.Decision(agent=None, refusal=caller.INVALID)
    token = tokens[0] if tokens else None
    now = int(request.app[_CLOCK]())
    if config.upload_only:
        return caller.decide_upload(
            config.public_keys,
            token,
            connector=config.connector,
            admits=config.admits,
            now=now,
            require_attachment=require_attachment,
        )
    return caller.decide_route(
        config.public_keys, token, connector=config.connector, admits=config.admits, now=now
    )


def _too_large(request: web.Request, agent: str | None, route: RouteConfig | None) -> web.Response:
    logger.info(
        "caller=%s outcome=too_large method=%s path=%r%s",
        agent or "-",
        request.method,
        request.path,
        f" route={route.path!r}" if route is not None else "",
    )
    if route is not None:
        return web.Response(status=TOO_LARGE_STATUS, text="the request body is too large\n")
    return web.Response(status=REFUSAL_STATUS, text="the request body is too large\n")


def _identity_headers(
    decision: caller.Decision, *, route: bool, attested: str | None
) -> list[tuple[str, str]]:
    """The verified identity an admitted request carries to the connector.

    Called only after every admission and grant check. ``X-Curie-Principal``
    is set once, from an admitted ``cct``'s principal (ADR 0270 decision 4); a
    route token carries no human. ``X-Curie-Grant-Verified`` is set once, to
    the ``jti`` of the grant this request spent (ADR 0271 decision 7); a route
    carries no tool call, so never one. Neither value is ever logged.
    """

    headers: list[tuple[str, str]] = []
    if decision.agent is not None:
        headers.append((caller.AGENT_HEADER, decision.agent))
    if decision.run is not None and decision.work_item is not None:
        headers.append((caller.RUN_HEADER, decision.run))
        headers.append((caller.WORK_ITEM_HEADER, decision.work_item))
    if not route and decision.principal is not None:
        headers.append((caller.PRINCIPAL_HEADER, caller.principal_header_value(decision.principal)))
    if not route and attested is not None:
        headers.append((caller.GRANT_VERIFIED_HEADER, attested))
    return headers


def _proof_refused(
    request: web.Request, agent: str | None, code: str, status: int, *, route: str | None = None
) -> web.Response:
    logger.info(
        "caller=%s outcome=proof_refused code=%s method=%s path=%r%s",
        agent or "-",
        code,
        request.method,
        request.path,
        f" route={route!r}" if route is not None else "",
    )
    return web.json_response(proof_refusal_body(code), status=status)


@web.middleware
async def _handle(request: web.Request, handler: Handler) -> web.StreamResponse:
    del handler  # Every request is decided and answered here; never delegated.
    spools: list[_UploadSpool] = []
    try:
        return await _decide_and_forward(request, spools)
    finally:
        for spool in spools:
            spool.close()


def _is_loopback_peer(request: web.Request) -> bool:
    """Whether the TCP peer is this pod's own loopback (ADR 0301).

    ``request.remote`` is the socket's peer address here: no middleware
    rewrites it from forwarding headers.
    """

    try:
        address = ipaddress.ip_address(request.remote or "")
    except ValueError:
        return False
    mapped = getattr(address, "ipv4_mapped", None)
    return (mapped or address).is_loopback


def _status_answer(status: int, body: dict[str, object]) -> web.Response:
    return web.json_response(body, status=status, headers={"Cache-Control": "no-store"})


async def _approval_status(request: web.Request) -> web.StreamResponse:
    """Answer the implementation's loopback approval status read (ADR 0301)."""

    config = request.app[_CONFIG]
    if not _is_loopback_peer(request) or config.upload_only:
        logger.info("caller=- outcome=approval_status_refused code=not_loopback")
        return _status_answer(404, {"detail": "not_found"})
    if request.method != "POST":
        return _status_answer(405, {"detail": "method_not_allowed"})
    if config.proof is None:
        return _status_answer(503, {"detail": "authority_unavailable"})
    if _declared_too_large(request, _APPROVAL_STATUS_MAX_BODY_BYTES):
        return _status_answer(422, {"detail": "malformed"})
    raw = bytearray()
    while len(raw) <= _APPROVAL_STATUS_MAX_BODY_BYTES:
        chunk = await request.content.read(_APPROVAL_STATUS_MAX_BODY_BYTES + 1 - len(raw))
        if not chunk:
            break
        raw += chunk
    nonce: object = None
    if len(raw) <= _APPROVAL_STATUS_MAX_BODY_BYTES:
        try:
            parsed = json.loads(
                raw.decode("utf-8"),
                object_pairs_hook=_unique_object,
                parse_constant=_reject_json_constant,
            )
        except (ValueError, UnicodeDecodeError):
            parsed = None
        if isinstance(parsed, dict) and set(parsed) == {"nonce"}:
            nonce = parsed["nonce"]
    if not isinstance(nonce, str) or not _APPROVAL_NONCE.fullmatch(nonce):
        return _status_answer(422, {"detail": "malformed"})
    try:
        answer = await proof.read_approval_status(
            request.app[_PROOF_CLIENT],
            config.proof,
            nonce=nonce,
            now=int(request.app[_CLOCK]()),
        )
    except proof.ProofExchangeError as exc:
        logger.info("caller=- outcome=approval_status_refused code=%s", exc.code)
        return _status_answer(exc.status, {"detail": exc.code})
    if answer is None:
        logger.info("caller=- outcome=approval_status code=approval_not_found")
        return _status_answer(404, {"detail": proof.APPROVAL_NOT_FOUND})
    logger.info("caller=- outcome=approval_status status=%s", answer["status"])
    return _status_answer(200, answer)


async def _decide_and_forward(
    request: web.Request, spools: list[_UploadSpool]
) -> web.StreamResponse:
    # A middleware, not a route: aiohttp's router unquotes a path before
    # matching it against a route's regex, and an unquoted embedded newline
    # (from `%0A`) fails `.*` (which does not match `\n`) even in a
    # catch-all, giving the router's own 404 -- a path the server was never
    # asked about answering as though it had been. A middleware runs around
    # routing's result either way, so every request, matched or not, is
    # decided and never silently let through to the router's default.
    if _spelling(request.rel_url.raw_path) == _spelling(APPROVAL_STATUS_PATH) and not any(
        _spelling(declared.path) == _spelling(APPROVAL_STATUS_PATH)
        for declared in request.app[_CONFIG].routes
    ):
        # A route a bundle already declared on this path keeps it (ADR 0301).
        return await _approval_status(request)
    route = _route(request)
    # ADR 0240 decision 3: a declared route admits only a ``ccr``, and every
    # other path only a ``cct``, so neither token reaches the other's paths.
    # Another spelling of a route is neither: it is refused outright.
    config = request.app[_CONFIG]
    attachment_headers = [
        value
        for name, value in request.headers.items()
        if _canonical_header_name(name) == _REQUIRE_ATTACHMENT_HEADER
    ]
    require_attachment = bool(attachment_headers)
    if require_attachment and (
        attachment_headers != ["1"]
        or not config.upload_only
        or config.proof is None
        or route is None
        or not request.headers.getall(caller.HEADER, [])
    ):
        return _proof_refused(request, None, "binding_mismatch", REFUSAL_STATUS)
    if config.proof is not None and _has_ambiguous_proof_headers(request.headers):
        return _proof_refused(request, None, "malformed", REFUSAL_STATUS)
    if (
        config.peer is not None
        and not request.headers.getall(caller.HEADER, [])
        and _peer_token(request.headers) is not None
    ):
        return await _peer_decide_and_forward(request, spools)
    if config.upload_path is not None and _spelling(request.rel_url.raw_path) == _spelling(
        config.upload_path
    ):
        decision = caller.Decision(agent=None, refusal=caller.INVALID)
    elif config.upload_only and (route is None or GRANT_HEADER in request.headers):
        decision = caller.Decision(agent=None, refusal=caller.INVALID)
    elif route is None and _shadows_route(request):
        decision = caller.Decision(agent=None, refusal=caller.INVALID)
    elif route is not None:
        decision = _decide_route(request, require_attachment=require_attachment)
    else:
        decision = _decide(request)
    refusal = decision.refusal
    forwarded = _forwardable(request.headers)
    grant_reason: str | None = None
    attested: str | None = None
    pending_grant: caller.Grant | None = None
    workload_token: str | None = None
    approval_token: str | None = None
    body: bytes | None = None
    counted: _CountedBody | None = None
    spool: _UploadSpool | None = None
    now = int(request.app[_CLOCK]())
    if refusal is None and route is not None and config.upload_only and config.proof is not None:
        # ADR 0297 run 2b: a proof-required upload is spooled within the
        # route's limit and hashed before the workload exchange, so the
        # signed body_sha256 covers exactly the bytes forwarded below.
        if not _identity_encoded(request.headers):
            return _proof_refused(
                request, decision.agent, "malformed", REFUSAL_STATUS, route=route.path
            )
        if _declared_too_large(request, route.max_body_bytes):
            return _too_large(request, decision.agent, route)
        spool = _UploadSpool(route.max_body_bytes)
        spools.append(spool)
        try:
            await spool.fill(request)
        except _BodyTooLarge:
            return _too_large(request, decision.agent, route)
        # A large upload can outlast the proxy authorization's lifetime, so
        # the exchange is signed at the time spooling finished.
        now = int(request.app[_CLOCK]())
    elif refusal is None and route is not None:
        if config.proof is not None:
            logger.info(
                "caller=%s outcome=proof_refused code=binding_mismatch method=%s path=%r route=%r",
                decision.agent or "-",
                request.method,
                request.path,
                route.path,
            )
            return web.json_response(proof_refusal_body("binding_mismatch"), status=REFUSAL_STATUS)
        # Never buffered: a declared route takes files, and the limit is its own.
        if _declared_too_large(request, route.max_body_bytes):
            return _too_large(request, decision.agent, route)
        if request.body_exists:
            counted = _CountedBody(request, route.max_body_bytes)
    elif refusal is None:
        inspect_mcp = bool(config.gated_tools) or (config.proof is not None)
        if inspect_mcp:
            grant_reason = _mcp_transport_refusal(request, forwarded)
        read_post = request.method == "POST" and (inspect_mcp or request.body_exists)
        if grant_reason is None and read_post:
            if _declared_too_large(request, _MAX_BODY_BYTES):
                return _too_large(request, decision.agent, None)
            try:
                body = await request.read()
            except web.HTTPRequestEntityTooLarge:
                return _too_large(request, decision.agent, None)
            if len(body) > _MAX_BODY_BYTES:
                return _too_large(request, decision.agent, None)
            if config.proof is not None:
                check = _grant_validated(request, decision.agent or "", body, now)
                grant_reason, pending_grant = check.refusal, check.grant
            else:
                check = _grant_refused(request, decision.agent or "", body, now)
                grant_reason, attested = check.refusal, check.attested
        elif grant_reason is None and request.body_exists:
            # ADR 0240 decision 3: other methods stream under the same 1 MiB limit.
            if _declared_too_large(request, _MAX_BODY_BYTES):
                return _too_large(request, decision.agent, None)
            counted = _CountedBody(request, _MAX_BODY_BYTES)
        if grant_reason is not None:
            refusal = caller.GRANT_REQUIRED
    if refusal is None and config.proof is not None:
        raw_tokens = request.headers.getall(caller.HEADER, [])
        if len(raw_tokens) != 1 or not raw_tokens[0]:
            return web.json_response(proof_refusal_body("missing"), status=REFUSAL_STATUS)
        try:
            workload_token = await proof.obtain_workload_proof(
                request.app[_PROOF_CLIENT],
                config.proof,
                caller_token=raw_tokens[0],
                now=now,
                body_sha256=spool.sha256 if spool is not None else None,
                require_attachment=require_attachment,
            )
        except proof.ProofExchangeError as exc:
            return _proof_refused(request, decision.agent, exc.code, exc.status)
        if pending_grant is not None and pending_grant.tool in config.approval_tools:
            # ADR 0297: the API spends this grant at redemption; the grant
            # store is not touched, so a lost answer can be retried.
            assert body is not None
            try:
                approval_token = await proof.redeem_approval_proof(
                    request.app[_PROOF_CLIENT],
                    config.proof,
                    grant=request.headers.getall(GRANT_HEADER)[0],
                    args_sha256=mcp_args_sha256(body),
                    now=now,
                )
            except ProofRefused as exc:
                return _proof_refused(request, decision.agent, exc.code, REFUSAL_STATUS)
            except proof.ProofExchangeError as exc:
                return _proof_refused(request, decision.agent, exc.code, exc.status)
            attested = pending_grant.jti
        elif pending_grant is not None:
            grant_reason = _grant_spent(config, pending_grant, now)
            if grant_reason is not None:
                refusal = caller.GRANT_REQUIRED
            else:
                attested = pending_grant.jti
    # The path is decoded, so it is quoted: an encoded newline in it stays
    # `\n` inside this line rather than starting a line of its own.
    # ``grant=`` names which grant check refused, from a fixed set, and is
    # absent otherwise; it is never a claim value. ``principal=`` says only
    # whether an admitted ``cct`` named a requester (ADR 0270 decision 2); a
    # refusal and a ``ccr`` carry none, and no principal value is ever logged.
    # ``attested=present`` appears only when this request spent a grant and
    # carries its attestation (ADR 0271 decision 7); the ``jti`` is never logged.
    principal = ""
    if refusal is None and route is None:
        principal = " principal=" + ("present" if decision.principal is not None else "absent")
    logger.info(
        "caller=%s outcome=%s method=%s path=%r%s%s%s%s",
        decision.agent or "-",
        refusal or "admitted",
        request.method,
        request.path,
        f" route={route.path!r}" if route is not None else "",
        f" grant={grant_reason}" if grant_reason is not None else "",
        principal,
        " attested=present" if attested is not None else "",
    )
    if refusal is not None:
        return web.json_response(refusal_body(refusal), status=REFUSAL_STATUS)
    # ADR 0178 decision 5. The token stays stripped. The connector sees the
    # verified claims as headers only this proxy can set.
    for name, value in _identity_headers(decision, route=route is not None, attested=attested):
        forwarded.add(name, value)
    if workload_token is not None:
        forwarded.add(proof.WORKLOAD_HEADER, workload_token)
    if approval_token is not None:
        forwarded.add(proof.APPROVAL_HEADER, approval_token)
    data: object
    if spool is not None:
        forwarded.popall("Content-Length", None)
        forwarded["Content-Length"] = str(spool.size)
        data = spool.chunks()
    elif body is not None:
        data = body
    elif counted is not None:
        data = counted.chunks()
    else:
        data = request.content if request.body_exists else None
    return await _relay(
        request, forwarded, data, route=route, counted=counted, agent=decision.agent
    )


def _peer_token(headers: CIMultiDictProxy[str]) -> str | None:
    """The one exactly spelled ``X-Curie-Workload`` value, or None.

    Only the hyphenated spelling marks a peer call: an underscore spelling
    never does, so it is stripped and the request falls to the caller path.
    """

    values = [
        value for name, value in headers.items() if name.lower() == proof.WORKLOAD_HEADER.lower()
    ]
    return values[0] if len(values) == 1 and values[0] else None


def _peer_refused(request: web.Request, code: str, status: int = REFUSAL_STATUS) -> web.Response:
    logger.info(
        "caller=peer outcome=proof_refused code=%s method=%s path=%r",
        code,
        request.method,
        request.path,
    )
    return web.json_response(proof_refusal_body(code), status=status)


async def _peer_decide_and_forward(
    request: web.Request, spools: list[_UploadSpool]
) -> web.StreamResponse:
    """Admit, refuse or forward one peer call (ADR 0297 hosted peer calls).

    A peer reaches only ``/mcp`` on the main listener and the upload path on the
    upload listener. A ``tools/call`` of any gated tool is refused
    ``peer_gated_tool`` before redemption or forwarding, whatever grant or
    approval header the request carries, since a peer cannot hold a grant
    bound to this connector in this version.
    """

    config = request.app[_CONFIG]
    peer = config.peer
    assert peer is not None
    token = _peer_token(request.headers)
    assert token is not None
    route = _route(request)
    forwarded = _forwardable(request.headers)
    body: bytes | None = None
    spool: _UploadSpool | None = None
    calls: tuple[_ToolCall, ...] = ()
    if config.upload_only:
        if route is None:
            return _peer_refused(request, "binding_mismatch")
        if not _identity_encoded(request.headers):
            return _peer_refused(request, "malformed")
        if _declared_too_large(request, route.max_body_bytes):
            return _too_large(request, None, route)
    else:
        upload = config.upload_path is not None and _spelling(
            request.rel_url.raw_path
        ) == _spelling(config.upload_path)
        if route is not None or _shadows_route(request) or upload:
            return _peer_refused(request, "binding_mismatch")
        # The peer MCP address is exactly ``/mcp``; nothing else on the server is a peer's.
        if request.rel_url.raw_path != PEER_MCP_PATH:
            return _peer_refused(request, "binding_mismatch")
        if _mcp_transport_refusal(request, forwarded) is not None:
            return _peer_refused(request, "malformed")
        # Every peer POST is read and inspected; one without a JSON-RPC body is malformed.
        if request.method == "POST":
            if _declared_too_large(request, _MAX_BODY_BYTES):
                return _too_large(request, None, None)
            try:
                body = await request.read()
            except web.HTTPRequestEntityTooLarge:
                return _too_large(request, None, None)
            if len(body) > _MAX_BODY_BYTES:
                return _too_large(request, None, None)
            try:
                calls = _tool_calls(body, inspect_mcp=True).calls
            except (ValueError, RecursionError):
                return _peer_refused(request, "malformed")
    workload_headers = [(proof.WORKLOAD_HEADER, token)]
    try:
        if config.upload_only:
            workload = await asyncio.to_thread(peer.verifier.verify_upload_token, workload_headers)
        else:
            workload = await asyncio.to_thread(
                peer.verifier.verify_workload, workload_headers, "mcp"
            )
        # A direct agent token reaches the server only through this proxy's own
        # exchange; presented here without a caller token it is no peer call.
        if (
            workload.act is None
            or workload.sub not in peer.callers
            or workload.act.sub not in peer.admits
        ):
            return _peer_refused(request, "binding_mismatch")
        if config.upload_only:
            assert route is not None
            spool = _UploadSpool(route.max_body_bytes)
            spools.append(spool)
            await spool.fill(request)
            # The token can expire during spooling, so reverify it with the body digest.
            await asyncio.to_thread(
                peer.verifier.verify_workload, workload_headers, "upload", spool.sha256
            )
    except _BodyTooLarge:
        return _too_large(request, None, route)
    except ProofRefused as exc:
        status = 503 if exc.code == "authority_unavailable" else REFUSAL_STATUS
        return _peer_refused(request, exc.code, status)
    if any(_is_gated(config, call.name) for call in calls):
        return _peer_refused(request, "peer_gated_tool")
    logger.info(
        "caller=peer outcome=admitted method=%s path=%r%s",
        request.method,
        request.path,
        f" route={route.path!r}" if route is not None else "",
    )
    forwarded.add(proof.WORKLOAD_HEADER, token)
    data: object
    if spool is not None:
        forwarded.popall("Content-Length", None)
        forwarded["Content-Length"] = str(spool.size)
        data = spool.chunks()
    elif body is not None:
        data = body
    else:
        data = None
    return await _relay(request, forwarded, data, route=route, counted=None, agent=None)


async def _relay(
    request: web.Request,
    forwarded: CIMultiDict[str],
    data: object,
    *,
    route: RouteConfig | None,
    counted: _CountedBody | None,
    agent: str | None,
) -> web.StreamResponse:
    """Forward an admitted request to the server on loopback and stream its answer back."""

    config = request.app[_CONFIG]
    target = URL.build(
        scheme="http",
        host="127.0.0.1",
        port=config.upstream_port,
        path=request.rel_url.raw_path,
        query_string=request.rel_url.raw_query_string,
        encoded=True,
    )
    # ADR 0229. Only here, after every admission check: a refused request
    # has already been answered, so the declared Host vouches only for callers
    # the proxy verified.
    if config.upstream_host is not None:
        host = config.upstream_host
        forwarded["Host"] = (
            f"[{host}]:{config.upstream_port}" if ":" in host else f"{host}:{config.upstream_port}"
        )
    try:
        answer = await request.app[_UPSTREAM].request(
            request.method,
            target,
            headers=forwarded,
            data=data,
            allow_redirects=False,
        )
    except _BodyTooLarge:
        return _too_large(request, agent, route)
    except ClientError:
        if counted is not None and counted.exceeded:
            return _too_large(request, agent, route)
        return web.Response(status=502, text="the connector server is unreachable\n")
    if counted is not None and counted.exceeded:
        # The server answered before the body ran past the limit. What it
        # answered was about a truncated body, so the caller never sees it.
        answer.release()
        return _too_large(request, agent, route)
    try:
        response = web.StreamResponse(
            status=answer.status, reason=answer.reason, headers=_forwardable(answer.headers)
        )
        await response.prepare(request)
        async for chunk in answer.content.iter_any():
            await response.write(chunk)
        await response.write_eof()
        return response
    finally:
        # Also on cancellation: a caller that hangs up closes the server's
        # stream with it.
        answer.release()


def make_app(config: ProxyConfig, *, clock: Callable[[], float] = time.time) -> web.Application:
    async def upstream(app: web.Application) -> AsyncIterator[None]:
        # No total timeout: an MCP GET stream stays open for the session.
        session = ClientSession(
            connector=TCPConnector(limit=0),
            timeout=ClientTimeout(total=None, sock_connect=5),
            auto_decompress=False,
            # The forwarding client must add nothing a caller did not send: a
            # caller that sent no Accept-Encoding must not get a compressed
            # body back because the proxy's own client asked for one.
            skip_auto_headers=("Accept", "Accept-Encoding", "User-Agent"),
        )
        app[_UPSTREAM] = session
        yield
        await session.close()

    async def proof_client(app: web.Application) -> AsyncIterator[None]:
        if config.proof is None:
            yield
            return
        session = ClientSession(
            connector=TCPConnector(ssl=config.proof.ssl_context(), limit=0),
            timeout=ClientTimeout(total=5, sock_connect=3),
        )
        app[_PROOF_CLIENT] = session
        yield
        await session.close()

    app = web.Application(middlewares=[_handle], handler_args=_HANDLER_ARGS)
    app[_CONFIG] = config
    app[_CLOCK] = clock
    app.cleanup_ctx.append(upstream)
    app.cleanup_ctx.append(proof_client)
    return app
