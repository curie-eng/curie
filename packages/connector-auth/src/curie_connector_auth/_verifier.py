import logging
import math
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from uuid import UUID, uuid4

from cryptography.exceptions import InvalidSignature

from ._errors import ProofRefused
from ._json import decode_object
from ._keys import KeySets, TrustedKeySets
from ._wire import (
    EXPIRY_LEEWAY,
    MAX_LIFETIME,
    TYPES,
    Approval,
    Kind,
    Profile,
    Scope,
    Workload,
    b64decode,
    issuer_uuid,
    members,
    parse_approval,
    parse_workload,
    urn,
)
from .replay import ReplayStore

logger = logging.getLogger("curie_connector_auth")
_HEADERS = {"workload": "x-curie-workload", "approval": "x-curie-approval"}


@dataclass(frozen=True, slots=True)
class Policy:
    allowed_approver_kinds: frozenset[Kind]
    distinct_people: bool
    required_source_revision: str | None


@contextmanager
def _ingress(profile: Profile) -> Iterator[None]:
    try:
        yield
    except ProofRefused as refusal:
        logger.warning(
            "connector_proof_refused",
            extra={"code": refusal.code, "expected_profile": profile, "request_id": str(uuid4())},
        )
        raise


def _token(headers: Sequence[tuple[str, str]], profile: Profile) -> str:
    found: dict[str, str] = {}
    for name, value in headers:
        name = name.lower()
        if name not in _HEADERS.values():
            continue
        if name in found or "," in value:
            raise ProofRefused("malformed")
        found[name] = value
    try:
        return found[_HEADERS[profile]]
    except KeyError:
        raise ProofRefused("missing") from None


def _valid_time(proof: Workload | Approval, profile: Profile, now: int) -> None:
    if not 0 < proof.exp - proof.iat <= MAX_LIFETIME[profile]:
        raise ProofRefused("bad_lifetime")
    if proof.iat > now:
        raise ProofRefused("future_iat")
    if now >= proof.exp + EXPIRY_LEEWAY:
        raise ProofRefused("expired")


class Verifier:
    def __init__(self, issuer: str, audience: str, keys: TrustedKeySets) -> None:
        issuer_uuid(issuer)
        self._tenant = urn(audience, "connector")
        self._issuer = issuer
        self._audience = audience
        self._keys = KeySets(keys)

    def _decode(
        self, headers: Sequence[tuple[str, str]], profile: Profile, now: int
    ) -> Workload | Approval:
        compact = _token(headers, profile)
        try:
            header64, payload64, signature64 = compact.split(".")
            header = members(decode_object(b64decode(header64)), {"alg", "typ", "kid"})
            alg, typ, kid = header["alg"], header["typ"], header["kid"]
            if alg != "EdDSA" or not isinstance(typ, str):
                raise ValueError("invalid protected header")
            b64decode(kid, size=32)
            if typ != TYPES[profile]:
                raise ProofRefused("wrong_type")
            payload_raw = b64decode(payload64)
            signature = b64decode(signature64, size=64)
        except (ValueError, RecursionError):
            raise ProofRefused("malformed") from None
        key = self._keys.get(profile, kid)
        try:
            key.verify(signature, f"{header64}.{payload64}".encode("ascii"))
        except InvalidSignature:
            raise ProofRefused("bad_signature") from None
        try:
            payload = decode_object(payload_raw)
            proof = parse_workload(payload) if profile == "workload" else parse_approval(payload)
        except (ValueError, RecursionError):
            raise ProofRefused("malformed") from None
        _valid_time(proof, profile, now)
        if proof.aud != self._audience:
            raise ProofRefused("wrong_audience")
        if proof.iss != self._issuer or proof.tenant_id != self._tenant:
            raise ProofRefused("binding_mismatch")
        subject_tenant = urn(proof.sub, "connector" if proof.act else "agent")
        if subject_tenant != self._tenant or (
            proof.act is not None and urn(proof.act.sub, "agent") != self._tenant
        ):
            raise ProofRefused("binding_mismatch")
        return proof

    def _workload_claims(self, headers: Sequence[tuple[str, str]], scope: Scope) -> Workload:
        proof = self._decode(headers, "workload", math.floor(time.time()))
        assert isinstance(proof, Workload)
        if scope != proof.scope:
            raise ProofRefused("binding_mismatch")
        return proof

    def verify_upload_token(self, headers: Sequence[tuple[str, str]]) -> Workload:
        """Verify upload token claims before reading the body.

        A receiver must still call verify_workload with the digest of the received body.
        """
        with _ingress("workload"):
            return self._workload_claims(headers, "upload")

    def verify_workload(
        self, headers: Sequence[tuple[str, str]], scope: Scope, body_sha256: str | None = None
    ) -> Workload:
        with _ingress("workload"):
            proof = self._workload_claims(headers, scope)
            if body_sha256 != proof.body_sha256:
                raise ProofRefused("digest_mismatch")
            return proof

    def consume_approval(
        self,
        headers: Sequence[tuple[str, str]],
        workload: Workload,
        tool: str,
        digest: str,
        policy: Policy,
        replay: ReplayStore,
    ) -> Approval:
        with _ingress("approval"):
            if workload.act is not None:
                raise ProofRefused("peer_gated_tool")
            now = math.floor(time.time())
            proof = self._decode(headers, "approval", now)
            assert isinstance(proof, Approval)
            _valid_time(workload, "workload", now)
            if (
                proof.iss != workload.iss
                or proof.tenant_id != workload.tenant_id
                or proof.aud != workload.aud
                or proof.sub != workload.sub
                or proof.scope != workload.scope
                or proof.tool != tool
            ):
                raise ProofRefused("binding_mismatch")
            if proof.args_sha256 != digest:
                raise ProofRefused("digest_mismatch")
            if proof.approver.kind not in policy.allowed_approver_kinds or (
                policy.distinct_people
                and (
                    proof.approver.issuer != proof.requester.issuer
                    or proof.approver.subject == proof.requester.subject
                )
            ):
                raise ProofRefused("identity_policy")
            if policy.required_source_revision is not None and (
                proof.source_ack is None
                or proof.source_ack.source_revision != policy.required_source_revision
            ):
                raise ProofRefused("source_ack_required")
            try:
                reserved = replay.reserve(proof.iss, proof.aud, UUID(proof.jti), proof.exp + 6)
            except Exception:  # noqa: BLE001 - a receiver-supplied replay adapter can fail
                raise ProofRefused("authority_unavailable") from None
            if not reserved:
                raise ProofRefused("replay")
            return proof
