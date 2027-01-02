"""Stdlib-only client for a hosted connector's isolated Curie state namespace (ADR 0311).

Zero runtime dependencies beyond the Python standard library. Supports three
credential modes:

1. A static ``state.connector`` token (``token``).
2. A mounted token file (``token_file``), reloaded once on HTTP 401, and on HTTP 403
   when the file holds another token by then.
3. Self-refresh via the connector's ADR 0297 peer credential file
   (``peer_credential_file``) against the API's HTTPS ``/v1/connector-proofs/state-token``
   endpoint (``state_token_url``), with optional custom CA pinning.
"""

from __future__ import annotations

import http.client
import json
import os
import ssl
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import quote, urlencode, urlsplit

CONNECTOR_NAMESPACE_PREFIX = "connector:"
_DEFAULT_TIMEOUT_S = 15.0
_DEFAULT_REFRESH_MARGIN_S = 60.0
_MAX_RESPONSE_BYTES = 20 * 1024 * 1024
_MAX_ERROR_DETAIL_CHARS = 200


@dataclass(frozen=True, slots=True)
class StateEntry:
    """One entry stored in a hosted connector's durable state namespace."""

    namespace: str
    key: str
    value: Any
    version: int
    updated_at: str | None = None


class StateError(RuntimeError):
    """Base error raised when a connector state request fails."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class StateConflictError(StateError):
    """Compare-and-set version conflict or append to a non-array entry (HTTP 409)."""


class StateAuthError(StateError):
    """Authentication, authorization, revocation, or token-refresh failure (HTTP 401/403)."""


class StateCapacityError(StateError):
    """Value or connector namespace byte limit exceeded (HTTP 413)."""


class StateRateLimitError(StateError):
    """Per-registration state request rate limit exceeded (HTTP 429)."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = 429,
        retry_after: int | None = None,
    ) -> None:
        super().__init__(message, status_code=status_code)
        self.retry_after = retry_after


class StateTransport(Protocol):
    """Minimal HTTP transport abstraction so tests can inject an in-process stub."""

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes | None,
        timeout: float,
    ) -> tuple[int, Mapping[str, str], bytes]: ...


class _StdlibTransport:
    """HTTP/HTTPS transport built on stdlib ``http.client`` with optional CA pinning."""

    def __init__(self, *, ca_pem: bytes | None = None, ca_file: str | Path | None = None) -> None:
        self._tls: ssl.SSLContext | None = None
        if ca_pem is not None or ca_file is not None:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.verify_flags |= ssl.VERIFY_X509_STRICT
            if ca_pem is not None:
                ctx.load_verify_locations(cadata=ca_pem.decode("ascii"))
            if ca_file is not None:
                ctx.load_verify_locations(cafile=str(ca_file))
            self._tls = ctx

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str],
        body: bytes | None,
        timeout: float,
    ) -> tuple[int, Mapping[str, str], bytes]:
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise StateError("invalid state request URL")
        target = parts.path or "/"
        if parts.query:
            target = f"{target}?{parts.query}"
        conn: http.client.HTTPConnection
        if parts.scheme == "https":
            ctx = self._tls
            if ctx is None:
                ctx = ssl.create_default_context()
                ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            conn = http.client.HTTPSConnection(
                parts.hostname, parts.port, context=ctx, timeout=timeout
            )
        else:
            conn = http.client.HTTPConnection(parts.hostname, parts.port, timeout=timeout)
        try:
            conn.request(method, target, body=body, headers=dict(headers))
            with conn.getresponse() as resp:
                raw = resp.read(_MAX_RESPONSE_BYTES + 1)
                if len(raw) > _MAX_RESPONSE_BYTES:
                    raise StateError("state response exceeded maximum supported size")
                resp_headers = {k.lower(): v for k, v in resp.getheaders()}
                return resp.status, resp_headers, raw
        except (OSError, http.client.HTTPException) as exc:
            raise StateError(f"state transport error: {type(exc).__name__}") from None
        finally:
            conn.close()


def _validate_url(url: str, *, require_https: bool, label: str) -> str:
    cleaned = url.strip().rstrip("/")
    parts = urlsplit(cleaned)
    allowed = ("https",) if require_https else ("http", "https")
    if (
        parts.scheme not in allowed
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or "?" in cleaned
        or "#" in cleaned
        or any(ch.isspace() or ord(ch) < 32 for ch in cleaned)
    ):
        expected = "an HTTPS URL" if require_https else "an http(s) URL"
        raise ValueError(f"{label} must be {expected}")
    return cleaned


def _validate_key(key: str) -> str:
    if not key:
        raise ValueError("state key must be non-empty")
    if "/" in key:
        raise ValueError("state key must be a single URL segment and may not contain '/'")
    return key


def _parse_entry(payload: Any) -> StateEntry:
    if not isinstance(payload, Mapping):
        raise StateError("unexpected state entry response shape")
    namespace = payload.get("namespace")
    key = payload.get("key")
    version = payload.get("version")
    updated_at = payload.get("updated_at")
    if (
        not isinstance(namespace, str)
        or not isinstance(key, str)
        or not isinstance(version, int)
        or isinstance(version, bool)
    ):
        raise StateError("malformed state entry in API response")
    return StateEntry(
        namespace=namespace,
        key=key,
        value=payload.get("value"),
        version=version,
        updated_at=updated_at if isinstance(updated_at, str) else None,
    )


def _extract_error_detail(raw: bytes, *, secrets: tuple[str, ...] = ()) -> str:
    detail = ""
    try:
        parsed = json.loads(raw.decode("utf-8", errors="replace"))
        if isinstance(parsed, Mapping) and "detail" in parsed:
            val = parsed["detail"]
            detail = val if isinstance(val, str) else json.dumps(val, separators=(",", ":"))
    except ValueError:
        detail = raw.decode("utf-8", errors="replace").strip()
    for secret in secrets:
        if secret:
            detail = detail.replace(secret, "[redacted]")
    return detail[:_MAX_ERROR_DETAIL_CHARS]


def _parse_retry_after(headers: Mapping[str, str]) -> int | None:
    for name, value in headers.items():
        if name.lower() == "retry-after":
            try:
                parsed = int(value.strip())
                return parsed if parsed >= 0 else None
            except ValueError:
                return None
    return None


def _parse_expiry_monotonic(expires_at: object) -> float:
    if isinstance(expires_at, str):
        text = expires_at.strip()
        if text.endswith("Z"):
            text = f"{text[:-1]}+00:00"
        dt = datetime.fromisoformat(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        remaining = dt.timestamp() - time.time()
        return time.monotonic() + max(0.0, remaining)
    raise ValueError("missing or invalid expires_at")


class ConnectorStateClient:
    """Synchronous client for one hosted connector's durable Curie state namespace."""

    def __init__(
        self,
        base_url: str,
        namespace: str,
        *,
        token: str | None = None,
        token_file: str | Path | None = None,
        peer_credential_file: str | Path | None = None,
        state_token_url: str | None = None,
        ca_pem: bytes | None = None,
        ca_file: str | Path | None = None,
        timeout: float = _DEFAULT_TIMEOUT_S,
        refresh_margin_seconds: float = _DEFAULT_REFRESH_MARGIN_S,
        transport: StateTransport | None = None,
    ) -> None:
        self._base_url = _validate_url(base_url, require_https=False, label="base_url")
        if not namespace or not namespace.startswith(CONNECTOR_NAMESPACE_PREFIX):
            raise ValueError(f"namespace must start with {CONNECTOR_NAMESPACE_PREFIX!r}")
        if "/" in namespace:
            raise ValueError("namespace may not contain '/'")
        self._namespace = namespace
        if timeout <= 0:
            raise ValueError("timeout must be positive")
        self._timeout = float(timeout)
        self._refresh_margin = max(0.0, float(refresh_margin_seconds))

        self._static_token = token.strip() if token is not None else None
        if self._static_token == "":
            self._static_token = None
        self._token_file = Path(token_file) if token_file is not None else None
        self._peer_credential_file = (
            Path(peer_credential_file) if peer_credential_file is not None else None
        )
        self._state_token_url: str | None = None
        if state_token_url is not None and state_token_url.strip():
            self._state_token_url = _validate_url(
                state_token_url, require_https=True, label="state_token_url"
            )

        if self._peer_credential_file is not None and self._state_token_url is None:
            raise ValueError("peer_credential_file requires state_token_url")
        if (
            self._static_token is None
            and self._token_file is None
            and self._peer_credential_file is None
        ):
            raise ValueError(
                "provide one of token, token_file, or peer_credential_file with state_token_url"
            )

        self._transport: StateTransport = (
            transport if transport is not None else _StdlibTransport(ca_pem=ca_pem, ca_file=ca_file)
        )
        self._lock = threading.Lock()
        self._cached_token: str | None = self._static_token
        self._cached_expires_at: float | None = None

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        transport: StateTransport | None = None,
    ) -> ConnectorStateClient:
        """Build a client from the hosted connector state environment variables (ADR 0311).

        Reads ``CURIE_CONNECTOR_STATE_URL`` (full namespace URL ending in
        ``/connector:<name>``), static/file token variables
        (``CURIE_CONNECTOR_STATE_TOKEN``, ``CURIE_CONNECTOR_STATE_TOKEN_FILE``),
        and self-refresh variables (``CURIE_CONNECTOR_PEER_CREDENTIAL_FILE``,
        ``CURIE_CONNECTOR_STATE_TOKEN_URL``, and ``CURIE_CONNECTOR_PROOF_CA_FILE``).
        """
        source = os.environ if env is None else env
        raw_url = source.get("CURIE_CONNECTOR_STATE_URL", "").strip()
        if not raw_url:
            raise ValueError("CURIE_CONNECTOR_STATE_URL is required")
        normalized = _validate_url(
            raw_url, require_https=False, label="CURIE_CONNECTOR_STATE_URL"
        )
        base_url, sep, namespace = normalized.rpartition("/")
        if (
            sep != "/"
            or not base_url
            or not namespace.startswith(CONNECTOR_NAMESPACE_PREFIX)
            or len(namespace) <= len(CONNECTOR_NAMESPACE_PREFIX)
        ):
            raise ValueError(
                "CURIE_CONNECTOR_STATE_URL must end with '/connector:<name>'"
            )
        token = source.get("CURIE_CONNECTOR_STATE_TOKEN") or None
        token_file = source.get("CURIE_CONNECTOR_STATE_TOKEN_FILE") or None
        peer_file = source.get("CURIE_CONNECTOR_PEER_CREDENTIAL_FILE") or None
        token_url = source.get("CURIE_CONNECTOR_STATE_TOKEN_URL") or None
        ca_file = source.get("CURIE_CONNECTOR_PROOF_CA_FILE") or None
        return cls(
            base_url,
            namespace,
            token=token,
            token_file=token_file,
            peer_credential_file=peer_file,
            state_token_url=token_url,
            ca_file=ca_file,
            transport=transport,
        )

    @property
    def namespace(self) -> str:
        return self._namespace

    def _namespace_url(self) -> str:
        return f"{self._base_url}/{quote(self._namespace, safe='')}"

    def _key_url(self, key: str) -> str:
        validated = _validate_key(key)
        return f"{self._namespace_url()}/{quote(validated, safe='')}"

    def _can_refresh(self) -> bool:
        return self._peer_credential_file is not None or self._token_file is not None

    def _reloads_from_file(self) -> bool:
        return self._peer_credential_file is None and self._token_file is not None

    def _read_token_file(self) -> str:
        assert self._token_file is not None
        try:
            value = self._token_file.read_text(encoding="utf-8").strip()
        except OSError:
            raise StateAuthError("could not read connector state token file") from None
        if not value:
            raise StateAuthError("connector state token file is empty")
        return value

    def _refresh_via_peer_credential(self) -> tuple[str, float]:
        assert self._peer_credential_file is not None
        assert self._state_token_url is not None
        try:
            peer_cred = self._peer_credential_file.read_text(encoding="utf-8").strip()
        except OSError:
            raise StateAuthError("could not read connector peer credential file") from None
        if not peer_cred:
            raise StateAuthError("connector peer credential file is empty")
        try:
            status_code, _headers, raw = self._transport.request(
                "POST",
                self._state_token_url,
                headers={
                    "Authorization": f"Bearer {peer_cred}",
                    "Accept": "application/json",
                },
                body=b"",
                timeout=self._timeout,
            )
        except StateError:
            raise StateAuthError("state token refresh transport failed") from None
        if status_code != 200:
            detail = _extract_error_detail(raw, secrets=(peer_cred,))
            raise StateAuthError(
                f"state token refresh failed ({status_code}): {detail or 'rejected'}",
                status_code=status_code,
            )
        try:
            payload = json.loads(raw.decode("utf-8"))
            new_token = payload.get("token") if isinstance(payload, Mapping) else None
            if not isinstance(new_token, str) or not new_token:
                raise ValueError("missing token")
            expires_mono = _parse_expiry_monotonic(payload.get("expires_at"))
        except (ValueError, UnicodeDecodeError):
            raise StateAuthError("state token refresh returned a malformed response") from None
        return new_token, expires_mono

    def _get_token(self, *, force_refresh: bool = False) -> str:
        with self._lock:
            now = time.monotonic()
            if not force_refresh and self._cached_token is not None:
                if (
                    self._cached_expires_at is None
                    or now < self._cached_expires_at - self._refresh_margin
                ):
                    return self._cached_token
            if self._peer_credential_file is not None:
                token, expires_at = self._refresh_via_peer_credential()
                self._cached_token = token
                self._cached_expires_at = expires_at
                return token
            if self._token_file is not None:
                token = self._read_token_file()
                self._cached_token = token
                self._cached_expires_at = None
                return token
            assert self._static_token is not None
            return self._static_token

    def _request_with_retry(
        self,
        method: str,
        url: str,
        *,
        body: bytes | None = None,
        json_body: bool = False,
    ) -> tuple[int, Mapping[str, str], bytes, str]:
        token = self._get_token(force_refresh=False)
        for attempt in range(2):
            headers: dict[str, str] = {
                "X-API-Key": token,
                "Accept": "application/json",
            }
            if json_body:
                headers["Content-Type"] = "application/json"
            status_code, resp_headers, raw = self._transport.request(
                method, url, headers=headers, body=body, timeout=self._timeout
            )
            if status_code == 401 and attempt == 0 and self._can_refresh():
                token = self._get_token(force_refresh=True)
                continue
            # A single revoked token answers 403. Its replacement may already be in
            # the mounted file, so try that one, but never the same token again.
            if status_code == 403 and attempt == 0 and self._reloads_from_file():
                replacement = self._get_token(force_refresh=True)
                if replacement != token:
                    token = replacement
                    continue
            return status_code, resp_headers, raw, token
        raise AssertionError("unreachable")  # pragma: no cover

    def _raise_for_status(
        self,
        op: str,
        status_code: int,
        headers: Mapping[str, str],
        raw: bytes,
        token: str,
    ) -> None:
        detail = _extract_error_detail(raw, secrets=(token,))
        message = f"state {op} failed ({status_code}): {detail or 'error'}"
        if status_code in (401, 403):
            raise StateAuthError(message, status_code=status_code)
        if status_code == 409:
            raise StateConflictError(message, status_code=status_code)
        if status_code == 413:
            raise StateCapacityError(message, status_code=status_code)
        if status_code == 429:
            raise StateRateLimitError(
                message,
                status_code=status_code,
                retry_after=_parse_retry_after(headers),
            )
        raise StateError(message, status_code=status_code)

    def get(self, key: str) -> StateEntry | None:
        """Read ``key`` from this connector's namespace, or return ``None`` if absent."""
        status_code, headers, raw, token = self._request_with_retry("GET", self._key_url(key))
        if status_code == 404:
            return None
        if status_code != 200:
            self._raise_for_status("get", status_code, headers, raw, token)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise StateError("state get returned invalid JSON", status_code=status_code) from None
        return _parse_entry(payload)

    def put(
        self,
        key: str,
        value: Any,
        *,
        expected_version: int | None = None,
    ) -> StateEntry:
        """Write ``value`` at ``key``, optionally guarded by CAS ``expected_version``."""
        body_obj: dict[str, Any] = {"value": value}
        if expected_version is not None:
            body_obj["expected_version"] = expected_version
        body = json.dumps(body_obj, separators=(",", ":")).encode("utf-8")
        status_code, headers, raw, token = self._request_with_retry(
            "PUT", self._key_url(key), body=body, json_body=True
        )
        if status_code not in (200, 201):
            self._raise_for_status("put", status_code, headers, raw, token)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise StateError("state put returned invalid JSON", status_code=status_code) from None
        return _parse_entry(payload)

    def append(self, key: str, item: Any) -> StateEntry:
        """Append ``item`` to a JSON-array entry at ``key`` (creating ``[item]`` if absent)."""
        body = json.dumps({"item": item}, separators=(",", ":")).encode("utf-8")
        status_code, headers, raw, token = self._request_with_retry(
            "POST", f"{self._key_url(key)}/append", body=body, json_body=True
        )
        if status_code not in (200, 201):
            self._raise_for_status("append", status_code, headers, raw, token)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise StateError(
                "state append returned invalid JSON", status_code=status_code
            ) from None
        return _parse_entry(payload)

    def list(self) -> list[StateEntry]:
        """List every entry in this connector's namespace, ordered by key."""
        status_code, headers, raw, token = self._request_with_retry("GET", self._namespace_url())
        if status_code != 200:
            self._raise_for_status("list", status_code, headers, raw, token)
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            raise StateError("state list returned invalid JSON", status_code=status_code) from None
        if not isinstance(payload, list):
            raise StateError("state list did not return a JSON array", status_code=status_code)
        return [_parse_entry(item) for item in payload]

    def delete(self, key: str, *, expected_version: int | None = None) -> None:
        """Delete ``key`` (idempotent without ``expected_version``; CAS 409 when supplied)."""
        url = self._key_url(key)
        if expected_version is not None:
            url = f"{url}?{urlencode({'expected_version': expected_version})}"
        status_code, headers, raw, token = self._request_with_retry("DELETE", url)
        if status_code not in (200, 204):
            self._raise_for_status("delete", status_code, headers, raw, token)
