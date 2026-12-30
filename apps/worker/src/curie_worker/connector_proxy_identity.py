"""Local Ed25519 keypair provisioning for hosted connector caller proxies (ADR 0297).

Proxy private keys are generated where their Kubernetes Secret is written and
never travel through any platform API response. Only the unpadded base64url
32-byte Ed25519 public key is registered back to the API for exchange verification.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import secrets
from dataclasses import dataclass, field
from typing import Any

from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_private_key,
)
from plugin_format.connector_render import (
    CONNECTOR_PEER_CREDENTIAL_KEY,
    PROXY_KEY_GENERATION_ANNOTATION,
)

PEER_CREDENTIAL_BYTES = 32


@dataclass(frozen=True, slots=True)
class ProxyIdentitySpec:
    """Public metadata rendered by the API for one proof-required hosted connector."""

    connector: str
    registration_id: str
    tenant_id: str
    audience: str
    issuer: str
    exchange_audience: str
    secret_name: str
    labels: dict[str, str] = field(default_factory=dict)
    key_generation: int = 1
    registered_public_key: str | None = None
    # ADR 0297 hosted peer calls: the Secret holding this connector's opaque
    # peer-exchange credential, and the SHA-256 the API has registered for it.
    peer_credential_secret_name: str | None = None
    registered_peer_credential_sha256: str | None = None

    @classmethod
    def from_api(cls, raw: dict[str, Any]) -> ProxyIdentitySpec:
        return cls(
            connector=str(raw["connector"]),
            registration_id=str(raw["registration_id"]),
            tenant_id=str(raw["tenant_id"]),
            audience=str(raw["audience"]),
            issuer=str(raw["issuer"]),
            exchange_audience=str(raw["exchange_audience"]),
            secret_name=str(raw["secret_name"]),
            labels={str(k): str(v) for k, v in dict(raw.get("labels") or {}).items()},
            key_generation=int(raw["key_generation"]),
            registered_public_key=(
                str(raw["registered_public_key"])
                if raw.get("registered_public_key") is not None
                else None
            ),
            peer_credential_secret_name=(
                str(raw["peer_credential_secret_name"])
                if raw.get("peer_credential_secret_name") is not None
                else None
            ),
            registered_peer_credential_sha256=(
                str(raw["registered_peer_credential_sha256"])
                if raw.get("registered_peer_credential_sha256") is not None
                else None
            ),
        )


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _public_key_and_kid(public_key: Ed25519PublicKey) -> tuple[str, str]:
    raw_pub = public_key.public_bytes_raw()
    pub_b64 = _b64url_encode(raw_pub)
    canonical = json.dumps(
        {"crv": "Ed25519", "kty": "OKP", "x": pub_b64},
        separators=(",", ":"),
        sort_keys=True,
    ).encode("ascii")
    kid = _b64url_encode(hashlib.sha256(canonical).digest())
    return pub_b64, kid


def generate_proxy_identity(spec: ProxyIdentitySpec) -> tuple[dict[str, Any], str]:
    """Generate a fresh Ed25519 keypair, returning ``(k8s_secret, public_key_b64url)``."""

    signing_key = Ed25519PrivateKey.generate()
    pub_b64, kid = _public_key_and_kid(signing_key.public_key())
    pem = signing_key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()).decode(
        "ascii"
    )
    document = {
        "version": 1,
        "connector_id": spec.registration_id,
        "tenant_id": spec.tenant_id,
        "audience": spec.audience,
        "issuer": spec.issuer,
        "exchange_audience": spec.exchange_audience,
        "kid": kid,
        "private_key_pem": pem,
    }
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {
            "name": spec.secret_name,
            "labels": dict(spec.labels),
            "annotations": {PROXY_KEY_GENERATION_ANNOTATION: str(spec.key_generation)},
        },
        "stringData": {
            "identity.json": json.dumps(document, separators=(",", ":"), sort_keys=True)
        },
    }
    return secret, pub_b64


def extract_live_public_key(secret_obj: dict[str, Any], spec: ProxyIdentitySpec) -> str | None:
    """Return the base64url public key from ``secret_obj`` if valid for ``spec``, else None."""

    annotations = (secret_obj.get("metadata") or {}).get("annotations") or {}
    if annotations.get(PROXY_KEY_GENERATION_ANNOTATION) != str(spec.key_generation):
        return None

    raw_text: str | None = None
    data = secret_obj.get("data")
    if isinstance(data, dict) and isinstance(data.get("identity.json"), str):
        try:
            raw_text = base64.b64decode(data["identity.json"]).decode("utf-8")
        except (binascii.Error, UnicodeDecodeError, ValueError):
            return None
    else:
        string_data = secret_obj.get("stringData")
        if isinstance(string_data, dict) and isinstance(string_data.get("identity.json"), str):
            raw_text = string_data["identity.json"]
    if not raw_text:
        return None

    try:
        doc = json.loads(raw_text)
    except ValueError:
        return None
    if not isinstance(doc, dict):
        return None
    if (
        doc.get("version") != 1
        or doc.get("connector_id") != spec.registration_id
        or doc.get("tenant_id") != spec.tenant_id
        or doc.get("audience") != spec.audience
        or doc.get("issuer") != spec.issuer
        or doc.get("exchange_audience") != spec.exchange_audience
        or not isinstance(doc.get("private_key_pem"), str)
        or not isinstance(doc.get("kid"), str)
    ):
        return None

    try:
        key = load_pem_private_key(doc["private_key_pem"].encode("ascii"), password=None)
    except (UnicodeEncodeError, ValueError, TypeError):
        return None
    if not isinstance(key, Ed25519PrivateKey):
        return None
    pub_b64, expected_kid = _public_key_and_kid(key.public_key())
    if doc["kid"] != expected_kid:
        return None
    return pub_b64


def generate_peer_credential(spec: ProxyIdentitySpec) -> tuple[dict[str, Any], str]:
    """Generate a fresh 32-byte peer credential: ``(k8s_secret, sha256_hex)``.

    ADR 0297 hosted peer calls: the Secret carries the unpadded base64url text
    the implementation presents as its bearer; only the SHA-256 of the raw
    bytes is registered with the API.
    """

    assert spec.peer_credential_secret_name is not None
    raw = secrets.token_bytes(PEER_CREDENTIAL_BYTES)
    secret = {
        "apiVersion": "v1",
        "kind": "Secret",
        "type": "Opaque",
        "metadata": {"name": spec.peer_credential_secret_name, "labels": dict(spec.labels)},
        "stringData": {CONNECTOR_PEER_CREDENTIAL_KEY: _b64url_encode(raw)},
    }
    return secret, hashlib.sha256(raw).hexdigest()


def extract_live_peer_credential_sha256(secret_obj: dict[str, Any]) -> str | None:
    """The SHA-256 of a live peer credential Secret's bytes, or None when unusable."""

    text: str | None = None
    data = secret_obj.get("data")
    if isinstance(data, dict) and isinstance(data.get(CONNECTOR_PEER_CREDENTIAL_KEY), str):
        try:
            text = base64.b64decode(data[CONNECTOR_PEER_CREDENTIAL_KEY]).decode("ascii")
        except (binascii.Error, UnicodeDecodeError, ValueError):
            return None
    else:
        string_data = secret_obj.get("stringData")
        if isinstance(string_data, dict) and isinstance(
            string_data.get(CONNECTOR_PEER_CREDENTIAL_KEY), str
        ):
            text = string_data[CONNECTOR_PEER_CREDENTIAL_KEY]
    if text is None or len(text) != 43:
        return None
    try:
        raw = base64.urlsafe_b64decode(text + "=")
    except (binascii.Error, ValueError):
        return None
    if len(raw) != PEER_CREDENTIAL_BYTES or _b64url_encode(raw) != text:
        return None
    return hashlib.sha256(raw).hexdigest()
