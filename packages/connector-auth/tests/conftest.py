import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from curie_connector_auth import PinnedKeys, Policy, Verifier
from curie_connector_auth._wire import b64encode, public_jwk
from curie_connector_auth.replay import InMemoryReplayStore


class Proofs:
    issuer = "urn:curie:installation:11111111-1111-4111-8111-111111111111"
    tenant = "22222222-2222-4222-8222-222222222222"
    audience = f"urn:curie:connector:{tenant}:33333333-3333-4333-8333-333333333333"
    subject = f"urn:curie:agent:{tenant}:44444444-4444-4444-8444-444444444444"
    digest = "a" * 64

    def __init__(self):
        self.now = 2_000_000_000
        self.keys = {profile: Ed25519PrivateKey.generate() for profile in ("workload", "approval")}

    def kid(self, profile):
        return public_jwk(self.keys[profile].public_key())["kid"]

    def jwks(self, profile, *more_keys):
        public = [public_jwk(key.public_key()) for key in (self.keys[profile], *more_keys)]
        return json.dumps({"keys": public}).encode()

    def verifier(self, keys=None):
        if keys is None:
            keys = PinnedKeys(self.jwks("workload"), self.jwks("approval"))
        return Verifier(self.issuer, self.audience, keys)

    def headers(self, profile, *, protected=None, signer=None, **changes):
        key = self.keys[profile]
        header = {"typ": f"curie-{profile}+jwt", "alg": "EdDSA", "kid": self.kid(profile)}
        if protected is not None:
            header.update(protected)
        claims = {
            "iss": self.issuer,
            "aud": self.audience,
            "tenant_id": self.tenant,
            "sub": self.subject,
            "act": None,
            "scope": "mcp",
            "iat": self.now - 20,
            "exp": self.now + 20,
            "jti": str(uuid4()),
        }
        if profile == "approval":
            claims.update(
                approval_id=str(uuid4()),
                approved_at=self.now - 25,
                tool="write",
                args_sha256=self.digest,
                approver={"issuer": "https://id.example.com", "kind": "oidc", "subject": "member"},
                requester={
                    "issuer": "https://id.example.com",
                    "kind": "slack",
                    "subject": "caller",
                },
                source_ack={"source_revision": "v1"},
            )
        claims.update(changes)
        compact = ".".join(b64encode(json.dumps(part).encode()) for part in (header, claims))
        signature = (signer or key).sign(compact.encode("ascii"))
        return [(f"X-Curie-{profile}", f"{compact}.{b64encode(signature)}")]

    def consume(self, verifier, headers, *, workload=None, policy=None, store=None, **call):
        if workload is None:
            workload = verifier.verify_workload(self.headers("workload"), "mcp")
        if policy is None:
            policy = Policy(frozenset({"oidc"}), True, "v1")
        if store is None:
            store = InMemoryReplayStore()
        arguments = {"tool": "write", "digest": self.digest, **call}
        return verifier.consume_approval(
            headers, workload, policy=policy, replay=store, **arguments
        )


@pytest.fixture
def proofs(monkeypatch):
    fixture = Proofs()
    clock = SimpleNamespace(time=lambda: fixture.now)
    monkeypatch.setattr("curie_connector_auth._verifier.time", clock)
    monkeypatch.setattr("curie_connector_auth.replay.time", clock)
    return fixture
