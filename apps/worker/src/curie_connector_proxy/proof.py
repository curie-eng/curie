"""Signed proxy-to-API workload proof exchange for ADR 0297."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import ssl
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from aiohttp import ClientError, ClientSession, ClientTimeout
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key

WORKLOAD_HEADER = "X-Curie-Workload"
APPROVAL_HEADER = "X-Curie-Approval"
PROXY_AUTH_HEADER = "X-Curie-Connector-Proxy-Auth"
PROXY_AUTH_TYP = "curie-connector-proxy-auth+jwt"
_PROXY_AUTH_LIFETIME_S = 60
_EXCHANGE_TIMEOUT_S = 5.0
_MAX_EXCHANGE_RESPONSE_BYTES = 64 * 1024
_JWS_SEGMENT = re.compile(r"^[A-Za-z0-9_-]+$")
_BOUNDED_REFUSALS = frozenset(
    {
        "missing",
        "malformed",
        "wrong_type",
        "bad_signature",
        "unknown_key",
        "future_iat",
        "expired",
        "bad_lifetime",
        "wrong_audience",
        "binding_mismatch",
        "digest_mismatch",
        "identity_policy",
        "source_ack_required",
        "peer_gated_tool",
        "replay",
        "authority_unavailable",
    }
)


def _b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _canonical_uuid(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("expected canonical UUID")
    parsed = UUID(value)
    if str(parsed) != value:
        raise ValueError("expected canonical lowercase hyphenated UUID")
    return value


def _parse_issuer(value: str) -> str:
    prefix = "urn:curie:installation:"
    if not value.startswith(prefix):
        raise ValueError("invalid installation issuer URN")
    _canonical_uuid(value.removeprefix(prefix))
    return value


def _parse_connector_audience(value: str) -> tuple[str, str]:
    prefix = "urn:curie:connector:"
    if not value.startswith(prefix):
        raise ValueError("invalid connector audience URN")
    tenant, separator, connector_id = value.removeprefix(prefix).partition(":")
    if not separator:
        raise ValueError("invalid connector audience URN")
    return _canonical_uuid(tenant), _canonical_uuid(connector_id)


def _validate_https_url(value: str, *, origin_only: bool = False) -> str:
    if not value or any(ch.isspace() or ord(ch) < 32 for ch in value):
        raise ValueError("invalid HTTPS URL")
    parts = urlsplit(value)
    _ = parts.port
    if (
        parts.scheme != "https"
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or "#" in value
    ):
        raise ValueError("expected an HTTPS URL with no credentials or fragment")
    if origin_only and (parts.path not in ("", "/") or "?" in value):
        raise ValueError("expected an HTTPS origin without path or query")
    return value


def _jwk_thumbprint(public_key: Ed25519PublicKey) -> str:
    thumbprint = {
        "crv": "Ed25519",
        "kty": "OKP",
        "x": _b64encode(public_key.public_bytes_raw()),
    }
    canonical = json.dumps(thumbprint, separators=(",", ":"), sort_keys=True).encode("ascii")
    return _b64encode(hashlib.sha256(canonical).digest())


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


@dataclass(frozen=True)
class ProofProxyConfig:
    """Validated configuration for obtaining workload proofs from the API exchange."""

    issuer: str
    audience: str
    exchange_url: str
    ca_pem: str
    signer: Ed25519PrivateKey
    proxy_kid: str
    tenant_id: str
    connector_id: str
    exchange_audience: str

    def ssl_context(self) -> ssl.SSLContext:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.verify_flags |= ssl.VERIFY_X509_STRICT
        context.load_verify_locations(cadata=self.ca_pem)
        return context


def load_proof_config(
    *,
    issuer: str,
    audience: str,
    exchange_url: str,
    ca_file: str,
    identity_file: str,
) -> ProofProxyConfig:
    """Load and validate proxy proof credentials and pinned TLS CA eagerly at startup."""

    parsed_issuer = _parse_issuer(issuer.strip())
    tenant_id, connector_id = _parse_connector_audience(audience.strip())
    validated_url = _validate_https_url(exchange_url.strip())
    ca_path = Path(ca_file)
    identity_path = Path(identity_file)
    if not ca_path.is_absolute():
        raise ValueError("proof CA file must be an absolute path")
    if not identity_path.is_absolute():
        raise ValueError("proxy identity file must be an absolute path")
    try:
        ca_pem = ca_path.read_text(encoding="ascii")
    except (OSError, UnicodeDecodeError):
        raise ValueError("proof CA file could not be read as ASCII PEM") from None
    try:
        probe_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        probe_ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        probe_ctx.verify_flags |= ssl.VERIFY_X509_STRICT
        probe_ctx.load_verify_locations(cadata=ca_pem)
    except ssl.SSLError:
        raise ValueError("proof CA file is not a valid PEM bundle") from None

    try:
        raw_identity = identity_path.read_bytes()
        document = json.loads(raw_identity.decode("utf-8"), object_pairs_hook=_unique_object)
    except (OSError, ValueError, UnicodeDecodeError):
        raise ValueError("proxy identity file is unreadable or malformed") from None

    expected_keys = {
        "version",
        "connector_id",
        "tenant_id",
        "audience",
        "issuer",
        "exchange_audience",
        "kid",
        "private_key_pem",
    }
    if not isinstance(document, dict) or set(document) != expected_keys:
        raise ValueError("proxy identity document does not match expected schema")
    if type(document["version"]) is not int or document["version"] != 1:
        raise ValueError("unsupported proxy identity document version")
    expected_exchange_aud = f"{parsed_issuer}:connector-proof-exchange"
    if (
        document["connector_id"] != connector_id
        or document["tenant_id"] != tenant_id
        or document["audience"] != audience.strip()
        or document["issuer"] != parsed_issuer
        or document["exchange_audience"] != expected_exchange_aud
    ):
        raise ValueError("proxy identity document does not match configured connector identity")
    pem_text = document["private_key_pem"]
    if not isinstance(pem_text, str) or not pem_text.strip():
        raise ValueError("proxy identity private key is missing")
    try:
        loaded_key = load_pem_private_key(pem_text.encode("ascii"), password=None)
    except (ValueError, TypeError, UnsupportedAlgorithm, UnicodeEncodeError):
        raise ValueError("proxy identity private key is invalid") from None
    if not isinstance(loaded_key, Ed25519PrivateKey):
        raise ValueError("proxy identity private key must be Ed25519")
    expected_kid = _jwk_thumbprint(loaded_key.public_key())
    if document["kid"] != expected_kid:
        raise ValueError("proxy identity key thumbprint mismatch")

    return ProofProxyConfig(
        issuer=parsed_issuer,
        audience=audience.strip(),
        exchange_url=validated_url,
        ca_pem=ca_pem,
        signer=loaded_key,
        proxy_kid=expected_kid,
        tenant_id=tenant_id,
        connector_id=connector_id,
        exchange_audience=expected_exchange_aud,
    )


def sign_proxy_auth(config: ProofProxyConfig, *, now: int) -> str:
    """Mint a short-lived, audience-bound Ed25519 JWS authenticating this connector's proxy."""

    header = {"alg": "EdDSA", "typ": PROXY_AUTH_TYP, "kid": config.proxy_kid}
    payload = {
        "iss": config.audience,
        "sub": config.audience,
        "aud": config.exchange_audience,
        "role": "proxy",
        "tenant_id": config.tenant_id,
        "connector_id": config.connector_id,
        "iat": now,
        "exp": now + _PROXY_AUTH_LIFETIME_S,
        "jti": str(uuid4()),
    }
    encoded_header = _b64encode(json.dumps(header, separators=(",", ":")).encode("utf-8"))
    encoded_payload = _b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signing_input = f"{encoded_header}.{encoded_payload}"
    signature = _b64encode(config.signer.sign(signing_input.encode("ascii")))
    return f"{signing_input}.{signature}"


_EXCHANGE_PATH = "/v1/connector-proofs/exchange"
_REDEMPTION_PATH = "/v1/connector-proofs/approval-redemption"
_STATUS_PATH = "/v1/connector-proofs/approval-status"


def _beside_exchange(config: ProofProxyConfig, path: str) -> str:
    parts = urlsplit(config.exchange_url)
    if not parts.path.endswith(_EXCHANGE_PATH):
        raise ProofExchangeError(503, "authority_unavailable")
    joined = parts.path.removesuffix(_EXCHANGE_PATH) + path
    return parts._replace(path=joined, query="", fragment="").geturl()


def redemption_url(config: ProofProxyConfig) -> str:
    """The API approval redemption endpoint beside the configured exchange."""

    return _beside_exchange(config, _REDEMPTION_PATH)


def approval_status_url(config: ProofProxyConfig) -> str:
    """The API approval status endpoint beside the configured exchange (ADR 0301)."""

    return _beside_exchange(config, _STATUS_PATH)


def _valid_compact_jws(value: object) -> str | None:
    if not isinstance(value, str) or not value or "," in value:
        return None
    parts = value.split(".")
    if len(parts) != 3 or not all(_JWS_SEGMENT.fullmatch(part) for part in parts):
        return None
    return value


class ProofExchangeError(Exception):
    """A bounded refusal from the proof exchange boundary (never carries secret material)."""

    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


async def _post_proof_api(
    session: ClientSession,
    config: ProofProxyConfig,
    url: str,
    payload: dict[str, str],
    *,
    field: str,
    now: int,
) -> str:
    """POST to a proxy-authenticated proof endpoint and return its one token field."""

    proxy_auth = sign_proxy_auth(config, now=now)
    try:
        async with session.post(
            url,
            headers={
                PROXY_AUTH_HEADER: proxy_auth,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            json=payload,
            allow_redirects=False,
            timeout=ClientTimeout(total=_EXCHANGE_TIMEOUT_S, sock_connect=3.0),
        ) as response:
            raw = await response.content.read(_MAX_EXCHANGE_RESPONSE_BYTES + 1)
            if len(raw) > _MAX_EXCHANGE_RESPONSE_BYTES:
                raise ProofExchangeError(503, "authority_unavailable")
            if response.status == 200:
                try:
                    body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
                except (ValueError, UnicodeDecodeError):
                    raise ProofExchangeError(503, "authority_unavailable") from None
                if not isinstance(body, dict) or set(body) != {field}:
                    raise ProofExchangeError(503, "authority_unavailable")
                token = _valid_compact_jws(body[field])
                if token is None:
                    raise ProofExchangeError(503, "authority_unavailable")
                return token
            if response.status in (401, 403):
                code = "binding_mismatch"
                try:
                    err_body = json.loads(raw.decode("utf-8"))
                    detail = err_body.get("detail") if isinstance(err_body, dict) else None
                    if isinstance(detail, str) and detail in _BOUNDED_REFUSALS:
                        code = detail
                except (ValueError, UnicodeDecodeError):
                    pass
                if code == "authority_unavailable":
                    raise ProofExchangeError(503, code)
                raise ProofExchangeError(403, code)
            raise ProofExchangeError(503, "authority_unavailable")
    except ProofExchangeError:
        raise
    except (ClientError, TimeoutError, OSError, ssl.SSLError):
        raise ProofExchangeError(503, "authority_unavailable") from None


async def redeem_approval_proof(
    session: ClientSession,
    config: ProofProxyConfig,
    *,
    grant: str,
    args_sha256: str,
    now: int,
) -> str:
    """Present the verified matching grant and inspected digest; return the assertion.

    The API spends the grant at redemption. A lost response is retried with
    the same grant, and an identical retry before expiry returns the same bytes.
    """

    return await _post_proof_api(
        session,
        config,
        redemption_url(config),
        {"grant": grant, "args_sha256": args_sha256},
        field="approval_token",
        now=now,
    )


async def obtain_workload_proof(
    session: ClientSession,
    config: ProofProxyConfig,
    *,
    caller_token: str,
    now: int,
    body_sha256: str | None = None,
    require_attachment: bool = False,
) -> str:
    """Exchange an authenticated caller token for an audience-bound workload JWS.

    Without ``body_sha256`` this asks for an MCP token from a ``cct``. With it,
    the caller token is the upload listener's ``ccu`` and the API signs an
    upload token bound to that digest of the spooled body (ADR 0297).
    """

    proxy_auth = sign_proxy_auth(config, now=now)
    scope = "mcp" if body_sha256 is None else "upload"
    if require_attachment:
        scope = "attachment_upload"
    payload = {
        "caller_token": caller_token,
        "scope": scope,
        "aud": config.audience,
    }
    if body_sha256 is not None:
        payload["body_sha256"] = body_sha256
    try:
        async with session.post(
            config.exchange_url,
            headers={
                PROXY_AUTH_HEADER: proxy_auth,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            json=payload,
            allow_redirects=False,
            timeout=ClientTimeout(total=_EXCHANGE_TIMEOUT_S, sock_connect=3.0),
        ) as response:
            raw = await response.content.read(_MAX_EXCHANGE_RESPONSE_BYTES + 1)
            if len(raw) > _MAX_EXCHANGE_RESPONSE_BYTES:
                raise ProofExchangeError(503, "authority_unavailable")
            if response.status == 200:
                try:
                    body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
                except (ValueError, UnicodeDecodeError):
                    raise ProofExchangeError(503, "authority_unavailable") from None
                if not isinstance(body, dict) or set(body) != {"workload_token"}:
                    raise ProofExchangeError(503, "authority_unavailable")
                token = _valid_compact_jws(body["workload_token"])
                if token is None:
                    raise ProofExchangeError(503, "authority_unavailable")
                return token
            if response.status in (401, 403):
                code = "binding_mismatch"
                try:
                    err_body = json.loads(raw.decode("utf-8"))
                    detail = err_body.get("detail") if isinstance(err_body, dict) else None
                    if isinstance(detail, str) and detail in _BOUNDED_REFUSALS:
                        code = detail
                except (ValueError, UnicodeDecodeError):
                    pass
                raise ProofExchangeError(403, code)
            raise ProofExchangeError(503, "authority_unavailable")
    except ProofExchangeError:
        raise
    except (ClientError, TimeoutError, OSError, ssl.SSLError):
        raise ProofExchangeError(503, "authority_unavailable") from None


APPROVAL_STATUSES = frozenset({"pending", "approved", "rejected", "expired", "withdrawn"})
APPROVAL_NOT_FOUND = "approval_not_found"
_RESOLVED_AT = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)$")


def _status_body(raw: bytes) -> dict[str, object]:
    """The API's closed status answer, re-checked so nothing else passes through."""

    try:
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    except (ValueError, UnicodeDecodeError):
        raise ProofExchangeError(503, "authority_unavailable") from None
    if not isinstance(body, dict) or set(body) != {"status", "terminal", "resolved_at"}:
        raise ProofExchangeError(503, "authority_unavailable")
    state, terminal, resolved_at = body["status"], body["terminal"], body["resolved_at"]
    if not isinstance(state, str) or state not in APPROVAL_STATUSES:
        raise ProofExchangeError(503, "authority_unavailable")
    if type(terminal) is not bool or terminal != (state != "pending"):
        raise ProofExchangeError(503, "authority_unavailable")
    if resolved_at is not None and not (terminal and _utc_timestamp(resolved_at)):
        raise ProofExchangeError(503, "authority_unavailable")
    return {"status": state, "terminal": terminal, "resolved_at": resolved_at}


def _utc_timestamp(value: object) -> bool:
    """An ISO 8601 UTC instant that names a real calendar time."""

    if not isinstance(value, str) or not _RESOLVED_AT.fullmatch(value):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


async def _read_to_eof(stream: Any, limit: int) -> bytes:
    """The whole body, or ``limit + 1`` bytes once it runs past ``limit``."""

    raw = bytearray()
    while len(raw) <= limit:
        chunk = await stream.read(limit + 1 - len(raw))
        if not chunk:
            break
        raw += chunk
    return bytes(raw)


async def read_approval_status(
    session: ClientSession,
    config: ProofProxyConfig,
    *,
    nonce: str,
    now: int,
) -> dict[str, object] | None:
    """Ask the API for the decision of the approval this connector's ticket ``nonce`` created.

    Returns the closed ``{status, terminal, resolved_at}`` answer, or None when
    the API knows no such approval for this connector. Any other outcome is a
    bounded ``ProofExchangeError``; the signed proxy authorization never leaves
    this call.
    """

    proxy_auth = sign_proxy_auth(config, now=now)
    try:
        async with session.post(
            approval_status_url(config),
            headers={
                PROXY_AUTH_HEADER: proxy_auth,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            json={"nonce": nonce},
            allow_redirects=False,
            timeout=ClientTimeout(total=_EXCHANGE_TIMEOUT_S, sock_connect=3.0),
        ) as response:
            raw = await _read_to_eof(response.content, _MAX_EXCHANGE_RESPONSE_BYTES)
            if len(raw) > _MAX_EXCHANGE_RESPONSE_BYTES:
                raise ProofExchangeError(503, "authority_unavailable")
            if response.status == 200:
                return _status_body(raw)
            if response.status == 404:
                try:
                    detail = json.loads(raw.decode("utf-8")).get("detail")
                except (ValueError, UnicodeDecodeError, AttributeError):
                    detail = None
                if detail == APPROVAL_NOT_FOUND:
                    return None
                # An API that predates the endpoint answers its own 404.
                raise ProofExchangeError(503, "authority_unavailable")
            if response.status in (401, 403):
                raise ProofExchangeError(403, "binding_mismatch")
            raise ProofExchangeError(503, "authority_unavailable")
    except ProofExchangeError:
        raise
    except (ClientError, TimeoutError, OSError, ssl.SSLError):
        raise ProofExchangeError(503, "authority_unavailable") from None
