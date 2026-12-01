"""Internal signer, proxy identity derivation, and token verification for ADR 0297."""

from __future__ import annotations

import base64
import binascii
import json
import math
import re
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_private_key,
)
from curie_connector_auth import ProofRefused
from curie_connector_auth._json import decode_object
from curie_connector_auth._wire import (
    MAX_LIFETIME,
    TYPES,
    Principal,
    Profile,
    Scope,
    b64decode,
    b64encode,
    members,
    parse_approval,
    parse_workload,
    public_jwk,
    text,
    urn,
)

from .config import Settings

PROXY_AUTH_HEADER = "X-Curie-Connector-Proxy-Auth"
PROXY_AUTH_TYP = "curie-connector-proxy-auth+jwt"
PROXY_AUTH_MAX_LIFETIME_S = 60
PROXY_AUTH_CLOCK_SKEW_S = 30
_PROXY_IDENTITY_HKDF_SALT = b"curie-connector-proxy-identity-v1"
_MAX_CALLER_TOKEN_CHARS = 4096
_UUID_RE = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_CALLER_CLAIMS = frozenset({"agent", "exp"})
_RUN_CLAIMS = frozenset({"run", "work_item"})
_CALLER_CLAIM_SETS = frozenset(
    {
        _CALLER_CLAIMS,
        _CALLER_CLAIMS | _RUN_CLAIMS,
        _CALLER_CLAIMS | {"principal"},
        _CALLER_CLAIMS | _RUN_CLAIMS | {"principal"},
    }
)
_PRINCIPAL_FIELDS = frozenset({"tenant_id", "issuer", "subject"})
_ISSUER_MAX_CHARS = 2048
_SUBJECT_MAX_CHARS = 256
_WRONG_CALLER_PREFIXES = frozenset({"ccr", "ccu", "ccg"})


@dataclass(frozen=True, slots=True)
class SignedProof:
    token: str
    nonce: UUID
    expires_at: int


@dataclass(frozen=True, slots=True)
class _KeySet:
    active: Ed25519PrivateKey
    keys: list[dict[str, str]]


@dataclass(frozen=True, slots=True)
class ProxyAuthClaims:
    tenant_id: UUID
    connector_id: UUID
    audience: str
    kid: str
    jti: UUID
    header_raw: str
    payload_raw: str
    signature_raw: bytes


@dataclass(frozen=True, slots=True)
class VerifiedCallerToken:
    agent: str
    exp: int


def connector_proof_issuer(installation_id: str) -> str:
    """Give the existing, persisted installation identifier a canonical UUID."""
    if not installation_id.strip():
        raise ProofRefused("authority_unavailable")
    identifier = uuid5(NAMESPACE_URL, f"urn:curie:installation-id:{installation_id}")
    return f"urn:curie:installation:{identifier}"


def connector_audience(tenant_id: UUID, connector_id: UUID) -> str:
    return f"urn:curie:connector:{tenant_id}:{connector_id}"


def agent_subject(tenant_id: UUID, agent_id: UUID) -> str:
    return f"urn:curie:agent:{tenant_id}:{agent_id}"


def exchange_audience(issuer: str) -> str:
    return f"{issuer}:connector-proof-exchange"


def load_proxy_identity_seed(path_str: str) -> bytes:
    """Read the installation-provisioned base64 seed file (>= 32 bytes)."""
    cleaned = path_str.strip()
    if not cleaned:
        raise ValueError("CURIE_CONNECTOR_PROXY_IDENTITY_SEED_FILE is not configured")
    path = Path(cleaned)
    if not path.is_absolute():
        raise ValueError("CURIE_CONNECTOR_PROXY_IDENTITY_SEED_FILE must be an absolute path")
    try:
        raw_text = path.read_text(encoding="ascii").strip()
        decoded = base64.b64decode(raw_text, validate=True)
    except (OSError, UnicodeDecodeError, binascii.Error, ValueError):
        raise ValueError("connector proxy identity seed file is unreadable or invalid") from None
    if len(decoded) < 32:
        raise ValueError("connector proxy identity seed must decode to at least 32 bytes")
    return decoded


def derive_proxy_keypair(
    seed: bytes, *, tenant_id: UUID, connector_id: UUID, generation: int
) -> tuple[Ed25519PrivateKey, str]:
    """Derive a unique per-connector Ed25519 keypair via HKDF-SHA256."""
    if generation < 1:
        raise ValueError("proxy key generation must be >= 1")
    info = f"{tenant_id}:{connector_id}:{generation}".encode("ascii")
    derived = HKDF(
        algorithm=hashes.SHA256(),
        length=32,
        salt=_PROXY_IDENTITY_HKDF_SALT,
        info=info,
    ).derive(seed)
    signing_key = Ed25519PrivateKey.from_private_bytes(derived)
    public_b64 = b64encode(signing_key.public_key().public_bytes_raw())
    return signing_key, public_b64


def validate_proxy_public_key(encoded: str) -> Ed25519PublicKey:
    """Decode and validate an unpadded base64url 32-byte raw Ed25519 public key."""
    if not isinstance(encoded, str) or not encoded:
        raise ValueError("proxy public key must be a nonempty string")
    raw = b64decode(encoded, size=32)
    try:
        return Ed25519PublicKey.from_public_bytes(raw)
    except ValueError:
        raise ValueError("invalid Ed25519 proxy public key") from None


def proxy_identity_json(
    *,
    issuer: str,
    tenant_id: UUID,
    connector_id: UUID,
    signing_key: Ed25519PrivateKey,
) -> str:
    """Render the v1 proxy identity Secret JSON consumed by ``curie_connector_proxy.proof``."""
    aud = connector_audience(tenant_id, connector_id)
    jwk = public_jwk(signing_key.public_key())
    pem = signing_key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()).decode(
        "ascii"
    )
    document = {
        "version": 1,
        "connector_id": str(connector_id),
        "tenant_id": str(tenant_id),
        "audience": aud,
        "issuer": issuer,
        "exchange_audience": exchange_audience(issuer),
        "kid": jwk["kid"],
        "private_key_pem": pem,
    }
    return json.dumps(document, separators=(",", ":"), sort_keys=True)


def _canonical_uuid(value: object) -> UUID:
    if not isinstance(value, str) or _UUID_RE.fullmatch(value) is None:
        raise ValueError("expected canonical lowercase hyphenated UUID")
    return UUID(value)


def parse_proxy_auth_unverified(
    token: str, *, expected_exchange_audience: str, now: int
) -> ProxyAuthClaims:
    """Strictly parse and validate claims of ``X-Curie-Connector-Proxy-Auth`` before lookup."""
    if not token or "," in token or len(token) > 4096 or not token.isascii():
        raise ValueError("malformed proxy auth header")
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("proxy auth must be a compact JWS")
    header_raw, payload_raw, sig_raw = parts
    header = members(decode_object(b64decode(header_raw)), {"alg", "typ", "kid"})
    if header["alg"] != "EdDSA" or header["typ"] != PROXY_AUTH_TYP:
        raise ValueError("invalid proxy auth header")
    kid = text(header["kid"])
    signature = b64decode(sig_raw, size=64)

    payload = members(
        decode_object(b64decode(payload_raw)),
        {"iss", "sub", "aud", "role", "tenant_id", "connector_id", "iat", "exp", "jti"},
    )
    if payload["role"] != "proxy":
        raise ValueError("proxy auth role must be proxy")
    tenant_id = _canonical_uuid(payload["tenant_id"])
    connector_id = _canonical_uuid(payload["connector_id"])
    jti = _canonical_uuid(payload["jti"])
    expected_subject = connector_audience(tenant_id, connector_id)
    if payload["iss"] != expected_subject or payload["sub"] != expected_subject:
        raise ValueError("proxy auth subject mismatch")
    if payload["aud"] != expected_exchange_audience:
        raise ValueError("proxy auth audience mismatch")
    iat = payload["iat"]
    exp = payload["exp"]
    if type(iat) is not int or type(exp) is not int:
        raise ValueError("proxy auth timestamps must be integers")
    if exp <= iat or exp - iat > PROXY_AUTH_MAX_LIFETIME_S:
        raise ValueError("proxy auth lifetime out of bounds")
    if iat > now + PROXY_AUTH_CLOCK_SKEW_S:
        raise ValueError("proxy auth issued in the future")
    if exp <= now:
        raise ValueError("proxy auth expired")

    return ProxyAuthClaims(
        tenant_id=tenant_id,
        connector_id=connector_id,
        audience=expected_subject,
        kid=kid,
        jti=jti,
        header_raw=header_raw,
        payload_raw=payload_raw,
        signature_raw=signature,
    )


def verify_proxy_auth_signature(claims: ProxyAuthClaims, public_key_b64: str) -> None:
    """Verify Ed25519 signature and JWK thumbprint against the connector's registered key."""
    pub = validate_proxy_public_key(public_key_b64)
    if public_jwk(pub)["kid"] != claims.kid:
        raise ValueError("proxy auth kid mismatch")
    signing_input = f"{claims.header_raw}.{claims.payload_raw}".encode("ascii")
    try:
        pub.verify(claims.signature_raw, signing_input)
    except InvalidSignature:
        raise ValueError("invalid proxy auth signature") from None


def _decode_caller_public_keys(encoded_keys: Sequence[str]) -> tuple[Ed25519PublicKey, ...]:
    keys: list[Ed25519PublicKey] = []
    for encoded in encoded_keys:
        try:
            raw = base64.b64decode(encoded.strip(), validate=True)
            if len(raw) != 32:
                raise ValueError("expected 32-byte Ed25519 public key")
            keys.append(Ed25519PublicKey.from_public_bytes(raw))
        except (binascii.Error, ValueError):
            raise ProofRefused("authority_unavailable") from None
    if not keys:
        raise ProofRefused("authority_unavailable")
    return tuple(keys)


def _valid_bounded_utf8(value: object, max_chars: int) -> bool:
    if not isinstance(value, str) or not 1 <= len(value) <= max_chars:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _validate_caller_principal(value: object) -> bool:
    if not isinstance(value, dict) or set(value) != _PRINCIPAL_FIELDS:
        return False
    tenant_id = value["tenant_id"]
    if not isinstance(tenant_id, str) or _UUID_RE.fullmatch(tenant_id) is None:
        return False
    return _valid_bounded_utf8(value["issuer"], _ISSUER_MAX_CHARS) and _valid_bounded_utf8(
        value["subject"], _SUBJECT_MAX_CHARS
    )


def verify_caller_token(
    public_keys: Sequence[str], token: str, *, now: int
) -> VerifiedCallerToken:
    """Verify a worker-minted ``cct`` caller token matching the shared vector corpus."""
    keys = _decode_caller_public_keys(public_keys)
    if not isinstance(token, str) or not token or len(token) > _MAX_CALLER_TOKEN_CHARS:
        raise ProofRefused("malformed")
    if not token.isascii():
        raise ProofRefused("malformed")
    parts = token.split(".")
    if len(parts) != 3:
        raise ProofRefused("malformed")
    prefix, payload_part, sig_part = parts
    if prefix in _WRONG_CALLER_PREFIXES:
        raise ProofRefused("wrong_type")
    if prefix != "cct":
        raise ProofRefused("malformed")
    try:
        payload_bytes = b64decode(payload_part)
        signature = b64decode(sig_part, size=64)
    except ValueError:
        raise ProofRefused("malformed") from None

    signing_input = f"{prefix}.{payload_part}".encode("ascii")
    verified = False
    for key in keys:
        try:
            key.verify(signature, signing_input)
        except InvalidSignature:
            continue
        verified = True
        break
    if not verified:
        raise ProofRefused("bad_signature")

    try:
        parsed = decode_object(payload_bytes)
    except ValueError:
        raise ProofRefused("malformed") from None

    if frozenset(parsed) not in _CALLER_CLAIM_SETS:
        raise ProofRefused("malformed")
    agent = parsed["agent"]
    exp = parsed["exp"]
    if not isinstance(agent, str) or not agent or type(exp) is not int:
        raise ProofRefused("malformed")
    if "run" in parsed:
        run_value = parsed["run"]
        work_value = parsed["work_item"]
        if (
            not isinstance(run_value, str)
            or _UUID_RE.fullmatch(run_value) is None
            or not isinstance(work_value, str)
            or _UUID_RE.fullmatch(work_value) is None
        ):
            raise ProofRefused("malformed")
    if "principal" in parsed and not _validate_caller_principal(parsed["principal"]):
        raise ProofRefused("malformed")
    if exp <= now:
        raise ProofRefused("expired")
    return VerifiedCallerToken(agent=agent, exp=exp)


def _read_keyset(path: Path) -> _KeySet:
    record = members(
        decode_object(path.read_bytes()), {"active_private_key_pem", "overlap_public_keys"}
    )
    active = load_pem_private_key(text(record["active_private_key_pem"]).encode(), password=None)
    overlap = record["overlap_public_keys"]
    if not isinstance(active, Ed25519PrivateKey) or not isinstance(overlap, list):
        raise ValueError("invalid connector signing keyset")
    keys = [public_jwk(active.public_key())]
    for encoded in overlap:
        pub = Ed25519PublicKey.from_public_bytes(b64decode(encoded, size=32))
        keys.append(public_jwk(pub))
    if len({key["kid"] for key in keys}) != len(keys):
        raise ValueError("duplicate connector signing key")
    return _KeySet(active=active, keys=keys)


class ConnectorProofSigner:
    def __init__(self, settings: Settings) -> None:
        self._directory = settings.connector_proof_key_dir
        self._installation = settings.installation_id

    @property
    def issuer(self) -> str:
        return connector_proof_issuer(self._installation)

    def _keysets(self) -> dict[Profile, _KeySet]:
        try:
            workload = _read_keyset(self._directory / "workload" / "keyset.json")
            approval = _read_keyset(self._directory / "approval" / "keyset.json")
            if {key["kid"] for key in workload.keys}.intersection(
                key["kid"] for key in approval.keys
            ):
                raise ValueError("connector signing purposes share a key")
        except (OSError, ValueError, TypeError, UnsupportedAlgorithm, RecursionError):
            raise ProofRefused("authority_unavailable") from None
        return {"workload": workload, "approval": approval}

    def jwks(self, profile: Profile) -> dict[str, list[dict[str, str]]]:
        return {"keys": self._keysets()[profile].keys}

    def _mint(
        self,
        profile: Profile,
        *,
        tenant_id: UUID,
        audience: str,
        subject: str,
        origin_agent: str | None,
        scope: Scope,
        fields: dict[str, Any],
        parent_exp: int | None,
    ) -> SignedProof:
        now = math.floor(time.time())
        expires = now + MAX_LIFETIME[profile]
        if parent_exp is not None:
            expires = min(expires, parent_exp)
        if expires <= now:
            raise ValueError("expired parent proof")
        nonce = uuid4()
        claims = {
            "iss": self.issuer,
            "tenant_id": str(tenant_id),
            "aud": audience,
            "sub": subject,
            "act": {"sub": origin_agent} if origin_agent is not None else None,
            "iat": now,
            "exp": expires,
            "jti": str(nonce),
            "scope": scope,
            **fields,
        }
        proof = parse_workload(claims) if profile == "workload" else parse_approval(claims)
        if (
            urn(proof.aud, "connector") != proof.tenant_id
            or urn(proof.sub, "connector" if proof.act else "agent") != proof.tenant_id
            or (proof.act and urn(proof.act.sub, "agent") != proof.tenant_id)
        ):
            raise ValueError("connector proof tenant mismatch")

        keyset = self._keysets()[profile]
        header = {"alg": "EdDSA", "typ": TYPES[profile], "kid": keyset.keys[0]["kid"]}
        encoded_header = b64encode(json.dumps(header, separators=(",", ":")).encode())
        encoded_claims = b64encode(json.dumps(claims, separators=(",", ":")).encode())
        signed = f"{encoded_header}.{encoded_claims}"
        signature = b64encode(keyset.active.sign(signed.encode("ascii")))
        return SignedProof(f"{signed}.{signature}", nonce, expires)

    def mint_workload(
        self,
        *,
        tenant_id: UUID,
        audience: str,
        subject: str,
        scope: Scope,
        origin_agent: str | None = None,
        body_sha256: str | None = None,
        parent_exp: int | None = None,
    ) -> SignedProof:
        return self._mint(
            "workload",
            tenant_id=tenant_id,
            audience=audience,
            subject=subject,
            origin_agent=origin_agent,
            scope=scope,
            fields={"body_sha256": body_sha256} if body_sha256 is not None else {},
            parent_exp=parent_exp,
        )

    def mint_approval(
        self,
        *,
        tenant_id: UUID,
        audience: str,
        subject: str,
        approval_id: UUID,
        approved_at: int,
        tool: str,
        args_sha256: str,
        approver: Principal,
        requester: Principal,
        source_revision: str | None,
    ) -> SignedProof:
        fields = {
            "approval_id": str(approval_id),
            "approved_at": approved_at,
            "tool": tool,
            "args_sha256": args_sha256,
            "approver": {
                "kind": approver.kind,
                "issuer": approver.issuer,
                "subject": approver.subject,
            },
            "requester": {
                "kind": requester.kind,
                "issuer": requester.issuer,
                "subject": requester.subject,
            },
            "source_ack": {"source_revision": source_revision}
            if source_revision is not None
            else None,
        }
        return self._mint(
            "approval",
            tenant_id=tenant_id,
            audience=audience,
            subject=subject,
            origin_agent=None,
            scope="mcp",
            fields=fields,
            parent_exp=None,
        )
