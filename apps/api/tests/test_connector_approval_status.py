"""Draft ADR 0301: the owning connector reads its approval's decision by ticket nonce.

@spec CONNECTOR-APPROVAL-STATUS-1 CONNECTOR-APPROVAL-STATUS-2 CONNECTOR-APPROVAL-STATUS-3.

Every approval is created through the real HTTP creation owner from a signed
approver ticket and answered through the real ``POST /approvals/{id}/resolve``
(``approval_answer_support``), against Postgres and Valkey. The connector side
signs ``X-Curie-Connector-Proxy-Auth`` exactly as its proxy does, with a key
whose public half is registered for that agent and connector. Synthetic,
reserved example values only.
"""

from __future__ import annotations

import asyncio
import base64
import json
import socket
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import aiohttp
import pytest
from _migration_support import sql_rows
from aiohttp import web
from aiohttp.test_utils import TestServer
from approval_answer_support import (
    NATIVE_A,
    SELECTION_FIELDS,
    answered,
    approval_row,
    configured,
    dynamic,
)
from approval_answer_support import selection_case as selection_case
from approval_answer_support import synthetic_provider as synthetic_provider
from approver_ticket_support import APPROVER_A, CONNECTOR, OTHER_CONNECTOR
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_private_key,
)
from curie_api.config import get_settings
from curie_api.connector_proofs import ConnectorProofSigner, connector_audience
from curie_api.crud import hosted_connectors
from curie_api.identity.http_approval import http_expiry_owner
from curie_api.main import create_app
from curie_api.models import Agent
from curie_connector_proxy import server as proxy_server
from curie_worker.connector_proxy_identity import ProxyIdentitySpec, generate_proxy_identity
from nacl.signing import SigningKey
from role_policy_support import run
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from apps.api.tests.test_connector_workload_exchange import _make_tls_bundle, _sign_proxy_auth
from apps.api.tests.test_http_approval_creation import RECORD_FIELDS, canonical, digest, opened

STATUS_URL = "https://testserver/v1/connector-proofs/approval-status"
WITHDRAWAL_URL = "https://testserver/v1/connector-proofs/approval-withdrawal"
INSTALLATION_ISSUER = "urn:curie:installation:3f0c1f8e-5a8b-4d61-9d0e-0c6d2b7a9e14"
PROXY_AUTH = "X-Curie-Connector-Proxy-Auth"
ANSWER_FIELDS = {"status", "terminal", "resolved_at"}
NOT_FOUND = {"detail": "approval_not_found"}
# The caller proxy needs some caller key to start; no caller token is used here.
_CALLER_PUBLIC = base64.b64encode(bytes(SigningKey(bytes(range(32))).verify_key)).decode("ascii")


def _keyset(root: Path, profile: str) -> None:
    directory = root / profile
    directory.mkdir(parents=True)
    pem = Ed25519PrivateKey.generate().private_bytes(
        Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
    )
    (directory / "keyset.json").write_text(
        json.dumps({"active_private_key_pem": pem.decode("ascii"), "overlap_public_keys": []})
    )


def _register(agent_id: uuid.UUID, connector: str, issuer: str) -> SimpleNamespace:
    """Allocate the registration and give its proxy an identity, as the reconciler does.

    The identity document is the production one, so the round trip below can
    hand it to a real proxy.
    """
    out: dict[str, Any] = {}

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            agent = await session.get(Agent, agent_id)
            assert agent is not None
            row = await hosted_connectors.ensure_registration(
                session, tenant_id=agent.tenant_id, agent_id=agent.id, connector=connector
            )
            spec = ProxyIdentitySpec(
                connector=connector,
                registration_id=str(row.id),
                tenant_id=str(row.tenant_id),
                audience=connector_audience(row.tenant_id, row.id),
                issuer=issuer,
                exchange_audience=f"{issuer}:connector-proof-exchange",
                secret_name=f"example-{connector}-proxy-identity",
                key_generation=row.proxy_key_generation,
            )
            secret, public_key = generate_proxy_identity(spec)
            registered = await hosted_connectors.register_proxy_public_key(
                session,
                agent_id=agent.id,
                connector=connector,
                key_generation=row.proxy_key_generation,
                proxy_public_key=public_key,
            )
            assert registered is not None
            identity = json.loads(secret["stringData"]["identity.json"])
            key = load_pem_private_key(identity["private_key_pem"].encode("ascii"), None)
            assert isinstance(key, Ed25519PrivateKey)
            out.update(
                tenant_id=str(row.tenant_id),
                connector_id=str(row.id),
                audience=spec.audience,
                identity=identity,
                key=key,
            )

    run(body)
    return SimpleNamespace(**out)


def _second_agent(agent_id: uuid.UUID) -> uuid.UUID:
    """Another agent of the same tenant."""
    other = uuid.uuid4()

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            agent = await session.get(Agent, agent_id)
            assert agent is not None
            await session.execute(
                text("INSERT INTO curie.agents (id, tenant_id, name) VALUES (:id, :t, :n)"),
                {"id": other, "t": agent.tenant_id, "n": f"status-other-{other.hex[:8]}"},
            )

    run(body)
    return other


@pytest.fixture
def status_case(
    selection_case: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[SimpleNamespace]:
    """One dynamic route, the ticket's connector registered, plus two strangers.

    ``owner`` is the registration of the connector the ticket names; ``sibling``
    is another connector of the same agent; ``foreign`` is the same connector
    name registered for another agent of the tenant.
    """
    case = selection_case
    _keyset(tmp_path, "workload")
    _keyset(tmp_path, "approval")
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_KEY_DIR", str(tmp_path))
    get_settings.cache_clear()
    configured(case)
    agent_id = uuid.UUID(case.scope["agent"])
    case.issuer = ConnectorProofSigner(get_settings()).issuer
    case.owner = _register(agent_id, CONNECTOR, case.issuer)
    case.sibling = _register(agent_id, OTHER_CONNECTOR, case.issuer)
    case.foreign = _register(_second_agent(agent_id), CONNECTOR, case.issuer)
    try:
        yield case
    finally:
        get_settings.cache_clear()


def _auth(registration: SimpleNamespace, issuer: str, **overrides: Any) -> str:
    return _sign_proxy_auth(
        registration.key,
        issuer=issuer,
        tenant_id=registration.tenant_id,
        connector_id=registration.connector_id,
        **overrides,
    )


def _ask(
    case: SimpleNamespace,
    registration: SimpleNamespace,
    nonce: str,
    *,
    url: str = STATUS_URL,
    body: Any = None,
) -> Any:
    return case.client.post(
        url,
        json={"nonce": nonce} if body is None else body,
        headers={PROXY_AUTH: _auth(registration, case.issuer)},
    )


def _status(case: SimpleNamespace, nonce: str) -> dict[str, Any]:
    """The owner's answer: 200, closed, never cached."""
    response = _ask(case, case.owner, nonce)
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    answer = response.json()
    assert set(answer) == ANSWER_FIELDS, answer
    return dict(answer)


def _utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    assert parsed.utcoffset() == timedelta(0), value
    return parsed


def _settled_at(row: dict[str, Any]) -> datetime:
    stored = row["resolved_at"]
    assert isinstance(stored, datetime)
    return stored.replace(tzinfo=UTC)


def _lapse(case: SimpleNamespace, approval_id: Any) -> None:
    """Move the deadline into the past and reseal, as ``store_snapshot`` does.

    The sealing owner digests ``expires_at``, so the row stays one the HTTP
    expiry owner will settle.
    """
    identifier = uuid.UUID(str(approval_id))
    sql_rows(
        "UPDATE curie.approvals SET expires_at = :at WHERE id = :id",
        {"at": datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1), "id": identifier},
    )
    row = approval_row(identifier)
    module, ring, capsule = opened(case, row)
    data = capsule.model_dump(mode="json")
    data["approval_record_sha256"] = digest(
        canonical({key: row[key] for key in RECORD_FIELDS + SELECTION_FIELDS})
    )
    token = module.seal_approval_context(module.ApprovalContextV1.model_validate(data), ring)
    sql_rows(
        "UPDATE curie.approvals SET identity_context = :token WHERE id = :id",
        {"token": token, "id": identifier},
    )


def test_owner_reads_pending_then_approved(status_case: SimpleNamespace) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-1."""
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    nonce = row["selection_nonce"]
    assert _status(case, nonce) == {"status": "pending", "terminal": False, "resolved_at": None}
    answered(case, row, NATIVE_A)
    answer = _status(case, nonce)
    assert (answer["status"], answer["terminal"]) == ("approved", True)
    assert _utc(answer["resolved_at"]) == _settled_at(approval_row(row["id"]))


def test_owner_reads_a_rejection(status_case: SimpleNamespace) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-1: a rejected request never reads as pending."""
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    nonce = row["selection_nonce"]
    assert _status(case, nonce)["status"] == "pending"
    answered(case, row, NATIVE_A, decision="rejected")
    answer = _status(case, nonce)
    assert (answer["status"], answer["terminal"]) == ("rejected", True)
    assert _utc(answer["resolved_at"]) == _settled_at(approval_row(row["id"]))


def test_owner_reads_expiry_before_and_after_it_is_stored(status_case: SimpleNamespace) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-1.

    A pending row past its deadline already reads as expired, and the read
    itself writes nothing; the HTTP expiry owner later stores the expiry.
    """
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    nonce = row["selection_nonce"]
    _lapse(case, row["id"])
    assert _status(case, nonce) == {"status": "expired", "terminal": True, "resolved_at": None}
    assert approval_row(row["id"])["status"] == "pending"
    stored = case.client.portal.call(http_expiry_owner(case.client.app.state), row["id"])
    assert stored is not None
    assert approval_row(row["id"])["status"] == "expired"
    answer = _status(case, nonce)
    assert (answer["status"], answer["terminal"]) == ("expired", True)
    assert _utc(answer["resolved_at"]) == _settled_at(approval_row(row["id"]))


def test_owner_reads_its_own_withdrawal(status_case: SimpleNamespace) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-1: a withdrawn request reads as final."""
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    nonce = row["selection_nonce"]
    assert _status(case, nonce)["status"] == "pending"
    response = _ask(
        case,
        case.owner,
        nonce,
        url=WITHDRAWAL_URL,
        body={
            "tenant_id": case.owner.tenant_id,
            "agent_id": case.scope["agent"],
            "connector": CONNECTOR,
            "nonce": nonce,
        },
    )
    assert response.status_code == 200, response.text
    answer = _status(case, nonce)
    assert (answer["status"], answer["terminal"]) == ("withdrawn", True)
    assert _utc(answer["resolved_at"]) == _settled_at(approval_row(row["id"]))


def test_only_the_owning_connector_of_the_owning_agent_learns_anything(
    status_case: SimpleNamespace,
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-2.

    Another connector of the same agent, the same connector name on another
    agent and an unknown nonce all get the same 404, before and after the
    decision, so the answer is no oracle for another connector's approvals.
    """
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    nonce = row["selection_nonce"]
    unknown = base64.urlsafe_b64encode(uuid.uuid4().bytes * 2).decode("ascii").rstrip("=")

    def strangers_refused() -> None:
        for registration, asked in (
            (case.sibling, nonce),
            (case.foreign, nonce),
            (case.owner, unknown),
        ):
            response = _ask(case, registration, asked)
            assert response.status_code == 404, response.text
            assert response.json() == NOT_FOUND
            assert response.headers["cache-control"] == "no-store"

    strangers_refused()
    assert _status(case, nonce)["status"] == "pending"
    answered(case, row, NATIVE_A, decision="rejected")
    strangers_refused()
    assert _status(case, nonce)["status"] == "rejected"


def test_proxy_authentication_is_required_before_any_field_is_looked_up(
    status_case: SimpleNamespace,
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-2.

    Without valid proxy authorization nothing about the approval comes back,
    whatever the body. Unparseable JSON is refused by the framework before
    authentication, as on the other proof endpoints, and says nothing either.
    """
    case = status_case
    nonce = dynamic(case, (APPROVER_A,))["selection_nonce"]
    good = {PROXY_AUTH: _auth(case.owner, case.issuer)}
    cleartext = case.client.post(
        "/v1/connector-proofs/approval-status",
        json={"nonce": nonce},
        headers={**good, "X-Forwarded-Proto": "https", "Forwarded": "proto=https"},
    )
    assert cleartext.status_code == 403, cleartext.text
    assert cleartext.json() == {"detail": "https_required"}
    impostor = SimpleNamespace(**{**vars(case.owner), "key": Ed25519PrivateKey.generate()})
    refusals: tuple[dict[str, str], ...] = (
        {},
        {"X-API-Key": get_settings().api_key},
        {PROXY_AUTH: _auth(impostor, case.issuer)},
        {PROXY_AUTH: _auth(case.owner, case.issuer, now=int(time.time()) - 600)},
        {PROXY_AUTH: _auth(case.owner, case.issuer, aud_override="urn:example:elsewhere")},
        {PROXY_AUTH: f"{good[PROXY_AUTH]},{good[PROXY_AUTH]}"},
    )
    for headers in refusals:
        for body in ({"nonce": nonce}, {"nonce": nonce, "extra": 1}):
            response = case.client.post(STATUS_URL, json=body, headers=headers)
            assert response.status_code == 401, (headers.keys(), response.text)
            assert response.json() == {"detail": "invalid_proxy_auth"}
        broken = case.client.post(
            STATUS_URL,
            content=b'{"nonce": "' + nonce.encode() + b'"',
            headers={**headers, "Content-Type": "application/json"},
        )
        assert broken.status_code in (401, 422), broken.text
        assert "pending" not in broken.text and nonce not in broken.text


@pytest.mark.parametrize(
    "body",
    [
        {"nonce": "a", "extra": True},
        {"nonce": 7},
        {"nonce": ""},
        {"nonce": "x" * 129},
        {"nonce": "has space"},
        {"nonce": "a/b"},
        {},
        ["nonce"],
        {"approval_id": str(uuid.uuid4())},
    ],
)
def test_malformed_bodies_are_refused(status_case: SimpleNamespace, body: Any) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-3."""
    case = status_case
    response = _ask(case, case.owner, "", body=body)
    assert response.status_code == 422, response.text


def test_the_answer_carries_no_approver_note_or_conversation(status_case: SimpleNamespace) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-3."""
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    answered(case, row, NATIVE_A, decision="rejected")
    sql_rows(
        "UPDATE curie.approvals SET resolution_note = :note WHERE id = :id",
        {"note": "synthetic-note-marker", "id": row["id"]},
    )
    response = _ask(case, case.owner, row["selection_nonce"])
    assert response.status_code == 200, response.text
    assert set(response.json()) == ANSWER_FIELDS
    stored = approval_row(row["id"])
    for private in (
        stored["resolved_by"],
        stored["author"],
        stored["conversation_id"],
        stored["reply_channel"],
        stored["card_channel"],
        str(stored["id"]),
        "synthetic-note-marker",
    ):
        if private:
            assert str(private) not in response.text, private


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_the_connector_reads_its_decision_through_its_own_proxy(
    status_case: SimpleNamespace, tmp_path: Path
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-4.

    The real proxy, holding the owner's production identity document, reads
    from the real API on its strict HTTPS listener. The implementation behind
    the proxy is never asked, and the answer is the API's closed one.
    """
    from curie_api.__main__ import serve_dual

    case = status_case
    row = dynamic(case, (APPROVER_A,))
    answered(case, row, NATIVE_A, decision="rejected")
    tls_dir = tmp_path / "tls"
    tls_dir.mkdir()
    ca_file, cert_file, key_file = _make_tls_bundle(tls_dir)
    identity_file = tmp_path / "identity.json"
    identity_file.write_text(json.dumps(case.owner.identity), encoding="utf-8")
    expected = _status(case, row["selection_nonce"])
    assert expected["status"] == "rejected"

    async def round_trip() -> list[tuple[int, Any]]:
        http_port, https_port = _free_port(), _free_port()
        stop, ready = asyncio.Event(), asyncio.Event()
        api = asyncio.create_task(
            serve_dual(
                create_app(),
                host="127.0.0.1",
                port=http_port,
                tls_port=https_port,
                tls_certfile=str(cert_file),
                tls_keyfile=str(key_file),
                stop_event=stop,
                ready_event=ready,
            )
        )
        implementation_hits: list[str] = []

        async def implementation(request: web.Request) -> web.Response:
            implementation_hits.append(request.path)
            return web.json_response({"from": "implementation"})

        upstream = web.Application()
        upstream.router.add_route("*", "/{tail:.*}", implementation)
        answers: list[tuple[int, Any]] = []
        try:
            await asyncio.wait_for(ready.wait(), timeout=10.0)
            async with TestServer(upstream) as upstream_srv:
                config = proxy_server.ProxyConfig.from_env(
                    {
                        proxy_server.LISTEN_PORT_ENV: "8480",
                        proxy_server.UPSTREAM_PORT_ENV: str(upstream_srv.port),
                        proxy_server.PUBLIC_KEYS_ENV: _CALLER_PUBLIC,
                        proxy_server.ADMITS_ENV: '["example-agent"]',
                        proxy_server.CONNECTOR_ENV: CONNECTOR,
                        proxy_server.PROOF_REQUIRED_ENV: "true",
                        proxy_server.PROOF_ISSUER_ENV: case.issuer,
                        proxy_server.PROOF_AUDIENCE_ENV: case.owner.audience,
                        proxy_server.PROOF_EXCHANGE_URL_ENV: (
                            f"https://localhost:{https_port}/v1/connector-proofs/exchange"
                        ),
                        proxy_server.PROOF_CA_FILE_ENV: str(ca_file),
                        proxy_server.PROOF_IDENTITY_FILE_ENV: str(identity_file),
                    }
                )
                async with (
                    TestServer(proxy_server.make_app(config), host="127.0.0.1") as proxy_srv,
                    aiohttp.ClientSession() as client,
                ):
                    for nonce in (row["selection_nonce"], "unknown-example-nonce"):
                        async with client.post(
                            proxy_srv.make_url(proxy_server.APPROVAL_STATUS_PATH),
                            json={"nonce": nonce},
                        ) as resp:
                            assert resp.headers["Cache-Control"] == "no-store"
                            assert PROXY_AUTH not in resp.headers
                            answers.append((resp.status, await resp.json()))
        finally:
            stop.set()
            await asyncio.wait_for(api, timeout=10)
        assert implementation_hits == []
        return answers

    assert asyncio.run(round_trip()) == [(200, expected), (404, NOT_FOUND)]


def test_a_read_waits_for_an_answer_that_already_holds_the_row(
    status_case: SimpleNamespace,
) -> None:
    """@spec CONNECTOR-APPROVAL-STATUS-1.

    The answer owner checks the deadline under its row lock and can commit
    after the deadline. Here a transaction holds that lock, the deadline
    passes, and the row commits as rejected: the read must wait and say
    rejected, never expired (which a connector would escalate).
    """
    case = status_case
    row = dynamic(case, (APPROVER_A,))
    nonce = row["selection_nonce"]
    past = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
    # The deadline has passed in committed state; only the answer is in flight.
    sql_rows(
        "UPDATE curie.approvals SET expires_at = :past WHERE id = :id",
        {"past": past, "id": row["id"]},
    )

    async def scenario() -> Any:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as answer, engine.connect() as observer:
                transaction = await answer.begin()
                await answer.execute(
                    text("SELECT id FROM curie.approvals WHERE id = :id FOR UPDATE"),
                    {"id": row["id"]},
                )
                await answer.execute(
                    text(
                        "UPDATE curie.approvals SET status = 'rejected', resolved_at = :past "
                        "WHERE id = :id"
                    ),
                    {"past": past, "id": row["id"]},
                )
                answer_pid = await answer.scalar(text("SELECT pg_backend_pid()"))
                reader = asyncio.create_task(asyncio.to_thread(_ask, case, case.owner, nonce))
                deadline = time.monotonic() + 20
                while True:
                    # The read is queued behind this answer's row lock, not answered.
                    # A fresh transaction per poll, so the activity view is current.
                    blocked = await observer.scalar(
                        text(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE :answer = ANY(pg_blocking_pids(pid))"
                        ),
                        {"answer": answer_pid},
                    )
                    await observer.rollback()
                    if blocked:
                        break
                    assert not reader.done(), reader.result().text
                    assert time.monotonic() < deadline, "the read never waited for the row"
                assert not reader.done()
                await transaction.commit()
                return await reader
        finally:
            await engine.dispose()

    response = asyncio.run(scenario())
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "rejected"
