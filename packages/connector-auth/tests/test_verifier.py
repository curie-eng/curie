from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from curie_connector_auth import Policy, ProofRefused
from curie_connector_auth.replay import InMemoryReplayStore

OTHER_ID = "55555555-5555-4555-8555-555555555555"


@pytest.mark.parametrize(("profile", "maximum"), [("workload", 300), ("approval", 60)])
def test_token_time_window(proofs, profile, maximum):
    verifier = proofs.verifier()
    workload = verifier.verify_workload(proofs.headers("workload"), "mcp")
    now = proofs.now

    def verify(**claims):
        headers = (
            proofs.headers(profile, approved_at=now - maximum, **claims)
            if (profile == "approval")
            else proofs.headers(profile, **claims)
        )
        if profile == "approval":
            return proofs.consume(verifier, headers, workload=workload)
        return verifier.verify_workload(headers, "mcp")

    verify(iat=now - maximum, exp=now)
    verify(iat=now - 10, exp=now - 4)
    for code, iat, exp in [
        ("expired", now - 10, now - 5),
        ("future_iat", now + 1, now + 2),
        ("bad_lifetime", now - maximum, now + 1),
        ("bad_lifetime", now, now),
    ]:
        with pytest.raises(ProofRefused, match=f"^{code}$"):
            verify(iat=iat, exp=exp)


@pytest.mark.parametrize(
    ("header", "code"),
    [
        ({"alg": "none"}, "malformed"),
        ({"alg": "RS256"}, "malformed"),
        ({"typ": "curie-approval+jwt"}, "wrong_type"),
        ({"jku": "https://key.example.com/keys"}, "malformed"),
    ],
)
def test_protected_header_contract(proofs, header, code):
    with pytest.raises(ProofRefused, match=f"^{code}$"):
        proofs.verifier().verify_workload(proofs.headers("workload", protected=header), "mcp")


def test_signature_and_purpose_key_binding(proofs):
    verifier = proofs.verifier()
    wrong_signer = proofs.headers("workload", signer=Ed25519PrivateKey.generate())
    with pytest.raises(ProofRefused, match="^bad_signature$"):
        verifier.verify_workload(wrong_signer, "mcp")
    foreign_kid = proofs.headers("workload", protected={"kid": proofs.kid("approval")})
    with pytest.raises(ProofRefused, match="^unknown_key$"):
        verifier.verify_workload(foreign_kid, "mcp")
    assert verifier.verify_workload(proofs.headers("workload"), "mcp").sub == proofs.subject


@pytest.mark.parametrize(
    ("field", "value", "code"),
    [
        ("issuer", None, "malformed"),
        ("iat", True, "malformed"),
        ("jti", "bad-nonce", "malformed"),
        ("iss", f"urn:curie:installation:{OTHER_ID}", "binding_mismatch"),
        ("tenant_id", OTHER_ID, "binding_mismatch"),
        ("sub", f"urn:curie:agent:{OTHER_ID}:{OTHER_ID}", "binding_mismatch"),
    ],
)
def test_signed_claims_are_strict_and_bound(proofs, field, value, code):
    with pytest.raises(ProofRefused, match=f"^{code}$"):
        proofs.verifier().verify_workload(proofs.headers("workload", **{field: value}), "mcp")


def test_audience_scope_and_upload_digest(proofs):
    verifier = proofs.verifier()
    other = proofs.headers("workload", aud=f"urn:curie:connector:{proofs.tenant}:{uuid4()}")
    with pytest.raises(ProofRefused, match="^wrong_audience$"):
        verifier.verify_workload(other, "mcp")
    upload = proofs.headers("workload", scope="upload", body_sha256=proofs.digest)
    with pytest.raises(ProofRefused, match="^binding_mismatch$"):
        verifier.verify_workload(upload, "mcp")
    with pytest.raises(ProofRefused, match="^digest_mismatch$"):
        verifier.verify_workload(upload, "upload", "b" * 64)
    assert verifier.verify_workload(upload, "upload", proofs.digest).body_sha256 == proofs.digest


def test_approval_call_bindings_and_policy_do_not_consume_nonce(proofs):
    verifier = proofs.verifier()
    approval = proofs.headers("approval")
    store = InMemoryReplayStore()
    workload = verifier.verify_workload(
        proofs.headers("workload", sub=f"urn:curie:agent:{proofs.tenant}:{uuid4()}"), "mcp"
    )
    for code, overrides in [
        ("binding_mismatch", {"workload": workload}),
        ("binding_mismatch", {"tool": "read"}),
        ("digest_mismatch", {"digest": "b" * 64}),
        ("identity_policy", {"policy": Policy(frozenset({"slack"}), True, "v1")}),
        ("source_ack_required", {"policy": Policy(frozenset({"oidc"}), True, "v2")}),
    ]:
        with pytest.raises(ProofRefused, match=f"^{code}$"):
            proofs.consume(verifier, approval, store=store, **overrides)

    verified = proofs.consume(verifier, approval, store=store)
    assert verified.source_ack.source_revision == "v1"
    with pytest.raises(ProofRefused, match="^replay$"):
        proofs.consume(verifier, approval, store=store)


@pytest.mark.parametrize(
    ("issuer", "subject"),
    [("https://id.example.com", "member"), ("https://other.example.com", "caller")],
)
def test_distinct_people_requires_matching_issuers_and_distinct_subjects(proofs, issuer, subject):
    verifier = proofs.verifier()
    requester = {"issuer": issuer, "kind": "slack", "subject": subject}
    headers = proofs.headers("approval", requester=requester)
    with pytest.raises(ProofRefused, match="^identity_policy$"):
        proofs.consume(verifier, headers)
    policy = Policy(frozenset({"oidc"}), False, "v1")
    assert proofs.consume(verifier, headers, policy=policy).requester.subject == subject


def test_peer_workload_cannot_authorize_a_gated_call(proofs):
    verifier = proofs.verifier()
    headers = proofs.headers("workload", sub=proofs.audience, act={"sub": proofs.subject})
    peer = verifier.verify_workload(headers, "mcp")
    approval = proofs.headers("approval")
    with pytest.raises(ProofRefused, match="^peer_gated_tool$"):
        proofs.consume(verifier, approval, workload=peer)


def test_approval_cannot_outlive_its_workload(proofs):
    verifier = proofs.verifier()
    workload = verifier.verify_workload(proofs.headers("workload"), "mcp")
    proofs.now = workload.exp + 5
    with pytest.raises(ProofRefused, match="^expired$"):
        proofs.consume(verifier, proofs.headers("approval"), workload=workload)
