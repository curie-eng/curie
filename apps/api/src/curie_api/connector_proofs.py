"""Internal signer for authenticated workload exchange and approval redemption."""

import json
import math
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import load_pem_private_key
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


@dataclass(frozen=True, slots=True)
class SignedProof:
    token: str
    nonce: UUID
    expires_at: int


@dataclass(frozen=True, slots=True)
class _KeySet:
    active: Ed25519PrivateKey
    keys: list[dict[str, str]]


def connector_proof_issuer(installation_id: str) -> str:
    """Give the existing, persisted installation identifier a canonical UUID."""
    if not installation_id:
        raise ValueError("installation identity is required")
    identifier = uuid5(NAMESPACE_URL, f"urn:curie:installation-id:{installation_id}")
    return f"urn:curie:installation:{identifier}"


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
