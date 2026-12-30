import base64
import binascii
import hashlib
import json
import re
from dataclasses import dataclass
from typing import Any, Literal, cast
from uuid import UUID

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from ._digest import MAX_INTEGER
from ._json import decode_object

Profile = Literal["workload", "approval"]
Scope = Literal["mcp", "upload", "attachment_upload"]
Kind = Literal["slack", "oidc", "operator"]
KINDS = frozenset({"slack", "oidc", "operator"})
TYPES = {"workload": "curie-workload+jwt", "approval": "curie-approval+jwt"}
PATHS = {profile: f"/.well-known/curie/{profile}/jwks.json" for profile in TYPES}
MAX_LIFETIME = {"workload": 300, "approval": 60}
EXPIRY_LEEWAY = 5
_BASE_CLAIMS = frozenset({"iss", "tenant_id", "aud", "sub", "act", "iat", "exp", "jti", "scope"})
_APPROVAL_CLAIMS = frozenset(
    {"approval_id", "approved_at", "tool", "args_sha256", "approver", "requester", "source_ack"}
)


@dataclass(frozen=True, slots=True)
class Actor:
    sub: str


@dataclass(frozen=True, slots=True)
class Principal:
    kind: Kind
    issuer: str
    subject: str


@dataclass(frozen=True, slots=True)
class SourceAck:
    source_revision: str


@dataclass(frozen=True, slots=True)
class Workload:
    iss: str
    tenant_id: str
    aud: str
    sub: str
    act: Actor | None
    iat: int
    exp: int
    jti: str
    scope: Scope
    body_sha256: str | None = None


@dataclass(frozen=True, slots=True)
class Approval:
    iss: str
    tenant_id: str
    aud: str
    sub: str
    act: None
    iat: int
    exp: int
    jti: str
    scope: Literal["mcp"]
    approval_id: str
    approved_at: int
    tool: str
    args_sha256: str
    approver: Principal
    requester: Principal
    source_ack: SourceAck | None


def b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def b64decode(encoded: str, *, size: int | None = None) -> bytes:
    if not isinstance(encoded, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", encoded):
        raise ValueError("invalid base64url")
    try:
        raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
    except binascii.Error:
        raise ValueError("invalid base64url") from None
    if (size is not None and len(raw) != size) or b64encode(raw) != encoded:
        raise ValueError("noncanonical base64url")
    return raw


def members(obj: Any, names: frozenset[str] | set[str]) -> dict[str, Any]:
    if not isinstance(obj, dict) or obj.keys() != names:
        raise ValueError("unexpected JSON members")
    return obj


def text(value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("expected nonempty text")
    value.encode("utf-8")
    return value


def canonical_uuid(value: Any, *, version: int | None = None) -> str:
    spelling = text(value)
    parsed = UUID(spelling)
    if spelling != str(parsed) or (version is not None and parsed.version != version):
        raise ValueError("noncanonical UUID")
    return spelling


def issuer_uuid(value: Any) -> str:
    prefix = "urn:curie:installation:"
    value = text(value)
    if not value.startswith(prefix):
        raise ValueError("invalid issuer URN")
    return canonical_uuid(value.removeprefix(prefix))


def urn(value: Any, kind: Literal["agent", "connector"]) -> str:
    prefix = f"urn:curie:{kind}:"
    value = text(value)
    if not value.startswith(prefix):
        raise ValueError("invalid principal URN")
    tenant, _, principal = value.removeprefix(prefix).partition(":")
    canonical_uuid(principal)
    return canonical_uuid(tenant)


def timestamp(value: Any) -> int:
    if type(value) is not int or not 0 <= value <= MAX_INTEGER:
        raise ValueError("invalid timestamp")
    return value


def digest_string(value: Any) -> str:
    digest = text(value)
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid digest")
    return digest


def _principal(value: Any) -> Principal:
    principal = members(value, {"kind", "issuer", "subject"})
    kind = text(principal["kind"])
    if kind not in KINDS:
        raise ValueError("invalid principal kind")
    return Principal(cast(Kind, kind), text(principal["issuer"]), text(principal["subject"]))


def _common(payload: dict[str, Any]) -> tuple[str, str, str, str, int, int, str]:
    issuer = text(payload["iss"])
    tenant = canonical_uuid(payload["tenant_id"])
    audience = text(payload["aud"])
    subject = text(payload["sub"])
    issuer_uuid(issuer)
    urn(audience, "connector")
    return (
        issuer,
        tenant,
        audience,
        subject,
        timestamp(payload["iat"]),
        timestamp(payload["exp"]),
        canonical_uuid(payload["jti"], version=4),
    )


def parse_workload(payload: dict[str, Any]) -> Workload:
    scope = payload.get("scope")
    if scope not in ("mcp", "upload", "attachment_upload"):
        raise ValueError("invalid scope")
    names = _BASE_CLAIMS | {"body_sha256"} if scope != "mcp" else _BASE_CLAIMS
    members(payload, names)
    issuer, tenant, audience, subject, issued, expires, nonce = _common(payload)
    actor = None
    if payload["act"] is not None:
        if scope == "attachment_upload":
            raise ValueError("attachment uploads require a direct agent")
        actor = Actor(text(members(payload["act"], {"sub"})["sub"]))
        urn(actor.sub, "agent")
    urn(subject, "connector" if actor else "agent")
    body = digest_string(payload["body_sha256"]) if scope != "mcp" else None
    return Workload(issuer, tenant, audience, subject, actor, issued, expires, nonce, scope, body)


def parse_approval(payload: dict[str, Any]) -> Approval:
    members(payload, _BASE_CLAIMS | _APPROVAL_CLAIMS)
    issuer, tenant, audience, subject, issued, expires, nonce = _common(payload)
    urn(subject, "agent")
    approved_at = timestamp(payload["approved_at"])
    if payload["act"] is not None or payload["scope"] != "mcp" or approved_at > issued:
        raise ValueError("invalid approval claim")
    ack = payload["source_ack"]
    return Approval(
        issuer,
        tenant,
        audience,
        subject,
        None,
        issued,
        expires,
        nonce,
        "mcp",
        canonical_uuid(payload["approval_id"]),
        approved_at,
        text(payload["tool"]),
        digest_string(payload["args_sha256"]),
        _principal(payload["approver"]),
        _principal(payload["requester"]),
        None
        if ack is None
        else SourceAck(text(members(ack, {"source_revision"})["source_revision"])),
    )


def public_jwk(key: Ed25519PublicKey) -> dict[str, str]:
    thumbprint = {"crv": "Ed25519", "kty": "OKP", "x": b64encode(key.public_bytes_raw())}
    canonical = json.dumps(thumbprint, separators=(",", ":"), sort_keys=True).encode("ascii")
    kid = b64encode(hashlib.sha256(canonical).digest())
    return {**thumbprint, "alg": "EdDSA", "use": "sig", "kid": kid}


def parse_jwks(raw: bytes) -> dict[str, Ed25519PublicKey]:
    keys = members(decode_object(raw), {"keys"})["keys"]
    if not isinstance(keys, list) or not keys:
        raise ValueError("empty or invalid JWKS")
    result: dict[str, Ed25519PublicKey] = {}
    for key in keys:
        key = members(key, {"kty", "crv", "alg", "use", "kid", "x"})
        pub = Ed25519PublicKey.from_public_bytes(b64decode(key["x"], size=32))
        expected = public_jwk(pub)
        kid = expected["kid"]
        if key != expected or kid in result:
            raise ValueError("invalid or repeated JWK")
        result[kid] = pub
    return result
