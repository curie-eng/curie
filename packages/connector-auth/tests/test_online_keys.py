import io
import ssl
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding
from cryptography.x509.oid import NameOID
from curie_connector_auth import OnlineKeys, ProofRefused
from curie_connector_auth._wire import public_jwk

ORIGIN = "https://keys.example.com:8443"
PATHS = {name: f"/.well-known/curie/{name}/jwks.json" for name in ("workload", "approval")}


@pytest.fixture(scope="module")
def ca_pem():
    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "Connector test CA")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(key, hashes.SHA256())
    )
    return cert.public_bytes(Encoding.PEM)


class KeyService:
    def __init__(self, proofs):
        self.documents = {path: proofs.jwks(name) for name, path in PATHS.items()}
        self.requests = []
        self.clock = 1000.0
        self.reply_status = 200
        self.unavailable = False

    def connection(self, host, port, *, context, timeout):
        service = self

        class Connection:
            def request(self, method, path, *, headers):
                self.path = path
                service.requests.append((host, port, method, path, headers, context))

            def getresponse(self):
                if service.unavailable:
                    raise TimeoutError("key service unavailable")
                response = io.BytesIO(service.documents[self.path])
                response.status = service.reply_status
                response.headers = {"Location": "https://elsewhere.example.com/keys"}
                return response

            def close(self):
                pass

        return Connection()


@pytest.fixture
def key_service(proofs, monkeypatch):
    service = KeyService(proofs)
    monkeypatch.setattr(
        "curie_connector_auth._keys.http.client.HTTPSConnection", service.connection
    )
    monkeypatch.setattr(
        "curie_connector_auth._keys.time", SimpleNamespace(monotonic=lambda: service.clock)
    )
    return service


def test_jwks_requests_use_the_pinned_origin_and_strict_tls(proofs, ca_pem, key_service):
    verifier = proofs.verifier(OnlineKeys(ORIGIN, ca_pem))
    assert verifier.verify_workload(proofs.headers("workload"), "mcp").sub == proofs.subject
    assert [request[3] for request in key_service.requests] == list(PATHS.values())
    for host, port, method, _, headers, context in key_service.requests:
        assert (host, port, method, headers) == (
            "keys.example.com",
            8443,
            "GET",
            {"Accept": "application/json"},
        )
        assert context.minimum_version == ssl.TLSVersion.TLSv1_2
        assert context.verify_mode == ssl.CERT_REQUIRED
        assert context.check_hostname
        assert context.verify_flags & ssl.VERIFY_X509_STRICT
        assert not context.verify_flags & ssl.VERIFY_X509_PARTIAL_CHAIN


@pytest.mark.parametrize(
    "origin",
    [
        "http://keys.example.com",
        "https://user@keys.example.com",
        "https://keys.example.com/other",
        "https://keys.example.com/?query=1",
        "https://keys.example.com/#fragment",
        " https://keys.example.com",
    ],
)
def test_online_keys_require_a_bare_https_origin(proofs, ca_pem, origin):
    with pytest.raises(ValueError, match="HTTPS origin"):
        proofs.verifier(OnlineKeys(origin, ca_pem))


def test_token_cannot_select_an_online_key_location(proofs, ca_pem, key_service):
    verifier = proofs.verifier(OnlineKeys(ORIGIN, ca_pem))
    headers = proofs.headers("workload", protected={"jku": "https://elsewhere.example.com/keys"})
    with pytest.raises(ProofRefused, match="^malformed$"):
        verifier.verify_workload(headers, "mcp")
    assert key_service.requests == []


def test_redirect_is_refused_without_another_request(proofs, ca_pem, key_service):
    key_service.reply_status = 302
    verifier = proofs.verifier(OnlineKeys(ORIGIN, ca_pem))
    with pytest.raises(ProofRefused, match="^authority_unavailable$"):
        verifier.verify_workload(proofs.headers("workload"), "mcp")
    assert [request[3] for request in key_service.requests] == [PATHS["workload"]]


@pytest.mark.parametrize("extra", [0, 1])
def test_keyset_response_size_boundary(proofs, ca_pem, key_service, extra):
    path = PATHS["workload"]
    key_service.documents[path] = key_service.documents[path].ljust(64 * 1024 + extra, b" ")
    verifier = proofs.verifier(OnlineKeys(ORIGIN, ca_pem))
    headers = proofs.headers("workload")
    if extra:
        with pytest.raises(ProofRefused, match="^authority_unavailable$"):
            verifier.verify_workload(headers, "mcp")
    else:
        assert verifier.verify_workload(headers, "mcp").sub == proofs.subject


def test_new_key_refreshes_once_and_stale_keys_fail_closed(proofs, ca_pem, key_service):
    verifier = proofs.verifier(OnlineKeys(ORIGIN, ca_pem))
    headers = proofs.headers("workload")
    verifier.verify_workload(headers, "mcp")
    verifier.verify_workload(headers, "mcp")
    assert len(key_service.requests) == 2

    next_key = Ed25519PrivateKey.generate()
    key_service.documents[PATHS["workload"]] = proofs.jwks("workload", next_key)
    next_kid = public_jwk(next_key.public_key())["kid"]
    next_proof = proofs.headers("workload", protected={"kid": next_kid}, signer=next_key)
    assert verifier.verify_workload(next_proof, "mcp").sub == proofs.subject
    unknown = proofs.headers("workload", protected={"kid": proofs.kid("approval")})
    for _ in range(2):
        with pytest.raises(ProofRefused, match="^unknown_key$"):
            verifier.verify_workload(unknown, "mcp")
    assert [request[3] for request in key_service.requests] == [
        PATHS["workload"],
        PATHS["approval"],
        PATHS["workload"],
    ]

    key_service.unavailable = True
    key_service.clock += 59
    assert verifier.verify_workload(next_proof, "mcp").sub == proofs.subject
    key_service.clock += 1
    with pytest.raises(ProofRefused, match="^authority_unavailable$"):
        verifier.verify_workload(next_proof, "mcp")
    key_service.unavailable = False
    assert verifier.verify_workload(next_proof, "mcp").sub == proofs.subject
