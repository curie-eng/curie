"""ADR 0297 run 4: grant registration and approval assertion redemption."""

import asyncio
import base64
import hashlib
import json
import time
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest
import redis
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)
from curie_api import connector_redemption
from curie_api.config import get_settings
from curie_api.connector_proofs import ConnectorProofSigner, agent_subject, connector_audience
from curie_api.crud import hosted_connectors
from curie_api.models import (
    Agent,
    Approval,
    ConnectorApprovalRedemption,
    HostedConnectorRegistration,
)
from curie_connector_auth import PinnedKeys, Policy, ProofRefused, Verifier
from curie_connector_auth.replay import InMemoryReplayStore
from curie_worker import connector_grant
from nacl.signing import SigningKey
from role_policy_support import run
from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.api.tests.test_connector_decision_answers import OPERATOR, configure
from apps.api.tests.test_connector_workload_exchange import _sign_proxy_auth
from apps.api.tests.test_http_approval_creation import creation_case as creation_case
from apps.api.tests.test_http_approval_creation import post, rows
from apps.api.tests.test_http_approval_legacy_writers import operator_headers
from apps.api.tests.test_http_requester_projection import synthetic_provider as synthetic_provider

INSTALLATION_ISSUER = "urn:curie:installation:77e53a16-9c60-4abe-8e71-55d0aff41a57"
_CALLER_SEED = base64.b64encode(bytes(range(32))).decode("ascii")
_CALLER_PUBLIC = base64.b64encode(bytes(SigningKey(bytes(range(32))).verify_key)).decode("ascii")
_ARGS = '{"n":1}'


def _keyset(root: Path, profile: str) -> None:
    directory = root / profile
    directory.mkdir(parents=True)
    pem = Ed25519PrivateKey.generate().private_bytes(
        Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()
    )
    (directory / "keyset.json").write_text(
        json.dumps({"active_private_key_pem": pem.decode("ascii"), "overlap_public_keys": []})
    )


@pytest.fixture
def approved(
    creation_case: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[SimpleNamespace]:
    """An operator-approved, proof-required approval whose connector is registered."""
    case = creation_case
    _keyset(tmp_path, "workload")
    _keyset(tmp_path, "approval")
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_KEY_DIR", str(tmp_path))
    monkeypatch.setenv("CURIE_CONNECTOR_CALLER_PUBLIC_KEY", _CALLER_PUBLIC)
    monkeypatch.setenv("CURIE_CONNECTOR_PROXY_IMAGE", "ghcr.io/curie-eng/curie-worker:0.0.0")
    monkeypatch.setenv("CURIE_CONNECTOR_GRANT_STORE_SECRET_NAME", "curie-valkey-auth")
    get_settings.cache_clear()
    configure(case, {"users": [OPERATOR]})
    agent_id = UUID(case.scope["agent"])
    registrations: dict[str, Any] = {}

    async def register(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            agent = await session.get(Agent, agent_id)
            assert agent is not None
            registrations["name"] = agent.name
            for connector in ("acme", "other"):
                row = await hosted_connectors.ensure_registration(
                    session, tenant_id=agent.tenant_id, agent_id=agent.id, connector=connector
                )
                registrations[connector] = row

    run(register)
    before = {entry_id for entry_id, _ in valkey.xrange(runs_stream)}
    created = post(case)
    assert created.status_code == 201, created.text
    approval_id = UUID(created.json()["id"])
    resolved = case.client.post(
        f"/approvals/{approval_id}/resolve",
        json={"decision": "approved"},
        headers=operator_headers(),
    )
    assert resolved.status_code == 200, resolved.text
    acme = registrations["acme"]
    row = rows(case.request["approval"]["dedupe_key"])[0]
    assert row["proof_destination_audience"] == connector_audience(acme.tenant_id, acme.id)
    try:
        yield SimpleNamespace(
            case=case,
            approval_id=approval_id,
            agent=registrations["name"],
            agent_id=agent_id,
            tenant_id=acme.tenant_id,
            acme=acme,
            other=registrations["other"],
            runtime=case.client.app.state.http_identity_runtime,
        )
    finally:
        for entry_id, _ in valkey.xrange(runs_stream):
            if entry_id not in before:
                valkey.xdel(runs_stream, entry_id)
        get_settings.cache_clear()


def _grant(agent: str, *, tool: str = "write", args: str = _ARGS, exp_in: int = 600) -> str:
    return connector_grant.mint(
        _CALLER_SEED,
        agent=agent,
        connector="acme",
        tool=tool,
        args=args,
        exp=int(time.time()) + exp_in,
        jti=str(uuid4()),
    )


def _digest(args: str = _ARGS) -> str:
    return hashlib.sha256(args.encode()).hexdigest()


def _register(ctx: SimpleNamespace, grant: str) -> bool:
    out: list[bool] = []

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            out.append(
                await connector_redemption.register_grant(
                    session, ctx.runtime, get_settings(), approval_id=ctx.approval_id, token=grant
                )
            )

    run(body)
    return out[0]


def _redeem(
    ctx: SimpleNamespace,
    grant: str,
    *,
    destination: Any = None,
    args_sha256: str | None = None,
    now: int | None = None,
) -> str:
    out: list[str] = []
    settings = get_settings()

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            out.append(
                await connector_redemption.redeem(
                    session,
                    ctx.runtime,
                    settings,
                    ConnectorProofSigner(settings),
                    destination if destination is not None else ctx.acme,
                    token=grant,
                    args_sha256=args_sha256 or _digest(),
                    now=now,
                )
            )

    run(body)
    return out[0]


def _refusal(call: Any) -> str:
    with pytest.raises(ProofRefused) as refused:
        call()
    return refused.value.code


def _stored(ctx: SimpleNamespace) -> ConnectorApprovalRedemption | None:
    out: list[ConnectorApprovalRedemption | None] = []

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            out.append(await session.get(ConnectorApprovalRedemption, ctx.approval_id))

    run(body)
    return out[0]


def _verifier(ctx: SimpleNamespace) -> tuple[Verifier, list[tuple[str, str]]]:
    signer = ConnectorProofSigner(get_settings())
    audience = connector_audience(ctx.tenant_id, ctx.acme.id)
    keys = PinnedKeys(
        workload_jwks=json.dumps(signer.jwks("workload")).encode(),
        approval_jwks=json.dumps(signer.jwks("approval")).encode(),
    )
    workload = signer.mint_workload(
        tenant_id=ctx.tenant_id,
        audience=audience,
        subject=agent_subject(ctx.tenant_id, ctx.agent_id),
        scope="mcp",
    )
    return Verifier(signer.issuer, audience, keys), [("X-Curie-Workload", workload.token)]


def test_redemption_spends_the_registered_grant_once_and_replays_identical_bytes(
    approved: SimpleNamespace,
) -> None:
    ctx = approved
    grant = _grant(ctx.agent)
    assert _register(ctx, grant) is True
    token = _redeem(ctx, grant)
    assert _redeem(ctx, grant) == token
    stored = _stored(ctx)
    assert stored is not None and stored.assertion == token and stored.nonce is not None

    verifier, headers = _verifier(ctx)
    workload = verifier.verify_workload(headers, "mcp")
    replay = InMemoryReplayStore()
    policy = Policy(frozenset({"operator"}), distinct_people=False, required_source_revision=None)
    approval = verifier.consume_approval(
        [*headers, ("X-Curie-Approval", token)], workload, "write", _digest(), policy, replay
    )
    assert approval.approval_id == str(ctx.approval_id)
    assert approval.approver.kind == "operator" and approval.approver.subject == OPERATOR
    assert approval.approver.issuer == f"{INSTALLATION_ISSUER}:operator"
    assert approval.requester.kind == "slack"
    assert approval.exp - approval.iat == 60
    assert str(stored.nonce) == approval.jti
    # The identical retry carries the same nonce, so the receiver refuses it.
    assert (
        _refusal(
            lambda: verifier.consume_approval(
                [*headers, ("X-Curie-Approval", token)],
                workload,
                "write",
                _digest(),
                policy,
                replay,
            )
        )
        == "replay"
    )
    human = Policy(
        frozenset({"slack", "oidc"}), distinct_people=False, required_source_revision=None
    )
    assert (
        _refusal(
            lambda: verifier.consume_approval(
                [*headers, ("X-Curie-Approval", token)],
                workload,
                "write",
                _digest(),
                human,
                InMemoryReplayStore(),
            )
        )
        == "identity_policy"
    )


def test_redemption_refuses_every_other_binding_without_spending(
    approved: SimpleNamespace,
) -> None:
    ctx = approved
    grant = _grant(ctx.agent)
    _register(ctx, grant)
    other_args = '{"n":2}'
    assert _refusal(lambda: _redeem(ctx, grant, args_sha256=_digest(other_args))) == (
        "digest_mismatch"
    )
    assert _refusal(lambda: _redeem(ctx, _grant(ctx.agent, args=other_args))) == ("digest_mismatch")
    assert (
        _refusal(
            lambda: _redeem(
                ctx, _grant(ctx.agent, args=other_args), args_sha256=_digest(other_args)
            )
        )
        == "binding_mismatch"
    )
    assert _refusal(lambda: _redeem(ctx, _grant(ctx.agent))) == "binding_mismatch"
    assert _refusal(lambda: _redeem(ctx, grant, destination=ctx.other)) == "binding_mismatch"
    assert _refusal(lambda: _redeem(ctx, _grant("someone-else"))) == "binding_mismatch"
    stored = _stored(ctx)
    assert stored is not None and stored.redeemed_at is None
    token = _redeem(ctx, grant)
    expires = _stored(ctx).expires_at  # type: ignore[union-attr]
    assert _refusal(lambda: _redeem(ctx, grant, now=expires)) == "expired"
    assert _redeem(ctx, grant, now=expires - 1) == token
    # A redeemed row takes no other grant.
    assert _refusal(lambda: _register(ctx, _grant(ctx.agent))) == "replay"


def test_registration_replaces_an_unredeemed_grant_and_needs_proof_facts(
    approved: SimpleNamespace,
) -> None:
    ctx = approved
    first, second = _grant(ctx.agent), _grant(ctx.agent)
    _register(ctx, first)
    _register(ctx, second)
    assert _refusal(lambda: _redeem(ctx, first)) == "binding_mismatch"
    assert _redeem(ctx, second)
    assert _refusal(lambda: _register(ctx, _grant(ctx.agent, tool="read"))) == "binding_mismatch"
    assert _refusal(lambda: _register(ctx, _grant(ctx.agent, exp_in=-1))) == "expired"
    forged = connector_grant.mint(
        base64.b64encode(bytes(range(32, 64))).decode("ascii"),
        agent=ctx.agent,
        connector="acme",
        tool="write",
        args=_ARGS,
        exp=int(time.time()) + 600,
        jti=str(uuid4()),
    )
    assert _refusal(lambda: _register(ctx, forged)) == "bad_signature"


def test_internal_registration_route_needs_the_worker_token(approved: SimpleNamespace) -> None:
    ctx = approved
    body = {"approval_id": str(ctx.approval_id), "grant": _grant(ctx.agent)}
    denied = ctx.case.client.post("/v1/internal/connector-proofs/approval-grants", json=body)
    assert denied.status_code == 401
    accepted = ctx.case.client.post(
        "/v1/internal/connector-proofs/approval-grants",
        json=body,
        headers={"X-Curie-Worker-Token": get_settings().internal_worker_token},
    )
    assert accepted.status_code == 200, accepted.text
    assert accepted.json() == {"status": "registered"}
    assert accepted.headers["cache-control"] == "no-store"


def test_a_row_edited_outside_its_seal_is_no_decision(approved: SimpleNamespace) -> None:
    ctx = approved
    grant = _grant(ctx.agent)
    _register(ctx, grant)

    async def tamper(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            row = await session.scalar(select(Approval).where(Approval.id == ctx.approval_id))
            assert row is not None
            await session.execute(
                update(Approval)
                .where(Approval.id == ctx.approval_id)
                .values(proof_approver={**row.proof_approver, "subject": "U0SOMEONEELSE"})
            )

    run(tamper)
    assert _refusal(lambda: _redeem(ctx, grant)) == "binding_mismatch"
    stored = _stored(ctx)
    assert stored is not None and stored.redeemed_at is None


def test_identical_creation_retry_of_a_row_without_proof_facts_is_refused(
    creation_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = creation_case
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    get_settings.cache_clear()
    configure(case, {"users": [OPERATOR]})
    agent_id = UUID(case.scope["agent"])

    async def flag(factory: async_sessionmaker[AsyncSession], enabled: bool) -> None:
        async with factory() as session, session.begin():
            agent = await session.get(Agent, agent_id)
            assert agent is not None
            routes = json.loads(json.dumps(agent.approval_routes))
            binding = routes["connector-decision"]
            if enabled:
                binding["proof_required_tools"] = ["mcp__acme__write"]
            else:
                binding.pop("proof_required_tools", None)
            agent.approval_routes = routes

    run(lambda factory: flag(factory, False))
    created = post(case)
    assert created.status_code == 201, created.text
    row = rows(case.request["approval"]["dedupe_key"])[0]
    assert row["proof_request"] is None
    assert post(case).status_code == 200
    run(lambda factory: flag(factory, True))
    retried = post(case)
    assert (retried.status_code, retried.json()) == (
        409,
        {"detail": "approval_provenance_conflict"},
    )

    async def count(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            total = await session.scalar(
                text("SELECT count(*) FROM curie.approvals WHERE dedupe_key = :d"),
                {"d": case.request["approval"]["dedupe_key"]},
            )
            assert total == 1

    run(count)
    get_settings.cache_clear()


def _set_registration(ctx: SimpleNamespace, **values: Any) -> None:
    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            await session.execute(
                update(HostedConnectorRegistration)
                .where(HostedConnectorRegistration.id == ctx.acme.id)
                .values(**values)
            )

    run(body)


def _set_agent_status(ctx: SimpleNamespace, value: str) -> None:
    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            await session.execute(
                update(Agent).where(Agent.id == ctx.agent_id).values(status=value)
            )

    run(body)


def test_redemption_route_is_https_proxy_authenticated_and_proof_gated(
    approved: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    ctx = approved
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_REQUIRED", "false")
    get_settings.cache_clear()
    proxy_key = Ed25519PrivateKey.generate()
    raw = proxy_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    _set_registration(
        ctx,
        proxy_public_key=base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii"),
        proof_required=False,
    )
    grant = _grant(ctx.agent)
    assert _register(ctx, grant) is True
    auth = {
        "X-Curie-Connector-Proxy-Auth": _sign_proxy_auth(
            proxy_key,
            issuer=INSTALLATION_ISSUER,
            tenant_id=str(ctx.tenant_id),
            connector_id=str(ctx.acme.id),
        )
    }
    body = {"grant": grant, "args_sha256": _digest()}
    path = "/v1/connector-proofs/approval-redemption"
    client = ctx.case.client
    plain = client.post(path, json=body, headers=auth)
    assert (plain.status_code, plain.json()) == (403, {"detail": "https_required"})
    url = f"https://testserver{path}"
    assert client.post(url, json=body).status_code == 401
    ungated = client.post(url, json=body, headers=auth)
    assert (ungated.status_code, ungated.json()) == (403, {"detail": "binding_mismatch"})
    assert _stored(ctx).redeemed_at is None  # type: ignore[union-attr]

    _set_registration(ctx, proof_required=True)
    other = client.post(url, json={**body, "args_sha256": _digest('{"n":2}')}, headers=auth)
    assert (other.status_code, other.json()) == (403, {"detail": "digest_mismatch"})
    assert other.headers["cache-control"] == "no-store"
    redeemed = client.post(url, json=body, headers=auth)
    assert redeemed.status_code == 200, redeemed.text
    assert redeemed.headers["cache-control"] == "no-store"
    token = redeemed.json()["approval_token"]
    assert _stored(ctx).assertion == token  # type: ignore[union-attr]
    again = client.post(url, json=body, headers=auth)
    assert again.status_code == 200 and again.json()["approval_token"] == token


def test_redemption_refuses_an_agent_that_is_no_longer_active(
    approved: SimpleNamespace,
) -> None:
    ctx = approved
    grant = _grant(ctx.agent)
    _register(ctx, grant)
    _set_agent_status(ctx, "paused")
    assert _refusal(lambda: _redeem(ctx, grant)) == "binding_mismatch"
    assert _stored(ctx).redeemed_at is None  # type: ignore[union-attr]
    _set_agent_status(ctx, "active")
    assert _redeem(ctx, grant)


def test_registration_without_identity_authority_is_unavailable(
    approved: SimpleNamespace,
) -> None:
    ctx = approved
    unavailable = SimpleNamespace(**{**vars(ctx), "runtime": None})
    assert _refusal(lambda: _register(unavailable, _grant(ctx.agent))) == ("authority_unavailable")
    assert _stored(ctx) is None


@pytest.mark.parametrize(
    ("fault", "status", "code"),
    [
        (IntegrityError("insert", {}, Exception("grant_jti")), 403, "replay"),
        (ValueError("stored approval caller mismatch"), 503, "authority_unavailable"),
    ],
)
def test_internal_registration_route_maps_store_faults_to_refusals(
    approved: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    fault: Exception,
    status: int,
    code: str,
) -> None:
    ctx = approved

    async def faulty(*_args: Any, **_kwargs: Any) -> bool:
        raise fault

    monkeypatch.setattr(connector_redemption, "register_grant", faulty)
    refused = ctx.case.client.post(
        "/v1/internal/connector-proofs/approval-grants",
        json={"approval_id": str(ctx.approval_id), "grant": _grant(ctx.agent)},
        headers={"X-Curie-Worker-Token": get_settings().internal_worker_token},
    )
    assert (refused.status_code, refused.json()) == (status, {"detail": code})
    assert refused.headers["cache-control"] == "no-store"


def test_identical_creation_retry_of_a_proof_row_without_destination_is_refused(
    creation_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = creation_case
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", INSTALLATION_ISSUER)
    get_settings.cache_clear()
    configure(case, {"users": [OPERATOR]})
    created = post(case)
    assert created.status_code == 201, created.text
    row = rows(case.request["approval"]["dedupe_key"])[0]
    assert row["proof_request"] is not None and row["proof_destination_audience"] is None
    retried = post(case)
    assert (retried.status_code, retried.json()) == (
        409,
        {"detail": "approval_provenance_conflict"},
    )
    get_settings.cache_clear()


def test_redemption_takes_the_approval_lock_before_the_redemption_lock(
    approved: SimpleNamespace,
) -> None:
    """A registration holding the approval row can still take the redemption row.

    Both paths lock the approval row first, so a redemption waiting on the
    approval row holds no redemption lock and the two never deadlock.
    """
    ctx = approved
    grant = _grant(ctx.agent)
    _register(ctx, grant)
    settings = get_settings()
    outcome: dict[str, Any] = {}

    async def redeem_later(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            outcome["token"] = await connector_redemption.redeem(
                session,
                ctx.runtime,
                settings,
                ConnectorProofSigner(settings),
                ctx.acme,
                token=grant,
                args_sha256=_digest(),
            )

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as holder:
            await holder.begin()
            await holder.execute(
                select(Approval.id).where(Approval.id == ctx.approval_id).with_for_update()
            )
            holder_pid = await holder.scalar(text("SELECT pg_backend_pid()"))
            redeeming = asyncio.create_task(redeem_later(factory))
            deadline = time.monotonic() + 30
            async with factory() as observer:
                while True:
                    waiting = await observer.scalar(
                        text(
                            "SELECT count(*) FROM pg_stat_activity "
                            "WHERE wait_event_type = 'Lock' AND pid <> :holder "
                            "AND datname = current_database()"
                        ),
                        {"holder": holder_pid},
                    )
                    if waiting:
                        break
                    assert not redeeming.done() and time.monotonic() < deadline
                    await observer.rollback()
                    await asyncio.sleep(0)
            try:
                await holder.execute(
                    select(ConnectorApprovalRedemption.approval_id)
                    .where(ConnectorApprovalRedemption.approval_id == ctx.approval_id)
                    .with_for_update(nowait=True)
                )
                outcome["second_lock"] = True
            except DBAPIError:
                outcome["second_lock"] = False
            await holder.rollback()
            await redeeming

    run(body)
    assert outcome["second_lock"] is True
    assert outcome["token"] == _stored(ctx).assertion  # type: ignore[union-attr]


def test_withdrawal_route_shares_the_redemption_proxy_authentication(
    approved: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#6310: withdrawal takes only the registered proxy assertion, over HTTPS.

    The approved row is never named by a ticket, so no proxy can withdraw it,
    and a foreign registration cannot speak for another connector. Each
    refusal leaves the approved decision and its registered grant untouched.
    """
    ctx = approved
    proxy_key = Ed25519PrivateKey.generate()
    raw = proxy_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    _set_registration(
        ctx, proxy_public_key=base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii"),
    )
    grant = _grant(ctx.agent)
    assert _register(ctx, grant) is True

    def auth(connector_id: UUID) -> dict[str, str]:
        return {
            "X-Curie-Connector-Proxy-Auth": _sign_proxy_auth(
                proxy_key, issuer=INSTALLATION_ISSUER,
                tenant_id=str(ctx.tenant_id), connector_id=str(connector_id),
            )
        }

    client = ctx.case.client
    path = "/v1/connector-proofs/approval-withdrawal"
    body = {
        "tenant_id": str(ctx.tenant_id), "agent_id": str(ctx.agent_id),
        "connector": "acme", "nonce": "B" * 43,
    }
    refusals = [
        (client.post(f"http://testserver{path}", json=body, headers=auth(ctx.acme.id)), 403,
         "https_required"),
        (client.post(f"https://testserver{path}", json=body), 401, "invalid_proxy_auth"),
        # ``other`` has no proxy key: its assertion cannot authenticate.
        (client.post(f"https://testserver{path}", json=body, headers=auth(ctx.other.id)), 401,
         "invalid_proxy_auth"),
        (client.post(f"https://testserver{path}", json=body, headers=auth(ctx.acme.id)), 404,
         "approval_not_found"),
    ]
    for response, code, detail in refusals:
        assert (response.status_code, response.json()) == (code, {"detail": detail})
        stored = _stored(ctx)
        assert stored is not None and stored.redeemed_at is None
    assert rows(ctx.case.request["approval"]["dedupe_key"])[0]["status"] == "approved"
    assert _redeem(ctx, grant)
