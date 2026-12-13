"""External source admission through the real channel and worker HTTP boundaries."""

import asyncio
import hashlib
import hmac
import json
import logging
import sys
import uuid
from collections.abc import Iterator
from contextlib import asynccontextmanager
from importlib import metadata
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import redis
from aci_protocol import STREAM_PAYLOAD_FIELD, QueuedTurn
from approval_answer_support import without_http_selection
from curie_api import agent_role_policy, channel_token
from curie_api.config import get_settings
from curie_api.identity import http_invocation
from curie_api.identity.http_credential_registry import build_provider_credential_registry
from curie_api.identity.http_invocation import build_http_invocation_runtime
from curie_api.identity.http_transport import HttpIdentityClient, ProviderBearer
from curie_api.identity.source_authenticator import SourceAttestationV1, SourceRegistrationV1
from curie_api.main import create_app
from curie_api.models import AgentChannel, ConsoleSession, IdentityAuditEvent, Principal
from curie_internal.identity_authority import (
    TurnAuthorityRequestV1,
    TurnAuthorityResponseV1,
    TurnAuthorityResponseV2,
    TurnAuthorityScopeV1,
)
from curie_internal.identity_context import ContextNamespaceV1
from curie_worker.binding import BindingResolver
from curie_worker.config import WorkerConfig
from curie_worker.identity_authority import HttpTurnAuthorityClient
from fastapi import FastAPI
from fastapi.testclient import TestClient
from principal_adoption_support import ISSUER, cookie
from pydantic import ValidationError
from role_policy_support import change, run
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from apps.api.tests import test_http_invocation_membership as membership
from apps.api.tests.test_http_invocation_membership import synthetic_provider as synthetic_provider

KIND = "acme-events"
ADAPTER = "acme-receiver"
ENDPOINT = "https://replies.example.com/turns"
TEST_KEY = b"s" * 32


async def verify_example_proof(proof: str) -> SourceAttestationV1 | None:
    signature, separator, claims = proof.partition(".")
    if not separator or not hmac.compare_digest(
        signature, hmac.digest(TEST_KEY, claims.encode(), "sha256").hex(),
    ):
        return None
    try:
        return SourceAttestationV1.model_validate_json(claims)
    except ValidationError:
        # A model that does not know expected_identity still accepts the same
        # signed delivery. The field stays in the signature and is kept when
        # the model declares it.
        data = json.loads(claims)
        if not isinstance(data, dict):
            return None
        allowed = set(SourceAttestationV1.model_fields)
        try:
            return SourceAttestationV1.model_validate(
                {key: value for key, value in data.items() if key in allowed},
            )
        except ValidationError:
            return None


def signed(body: bytes, registration: SourceRegistrationV1, generation: int, **changes: Any) -> str:
    parsed = json.loads(body)
    claims = json.dumps({
        "schema_version": 1,
        "receiver_id": registration.receiver_id,
        "receiver_generation": registration.generation,
        "binding_id": registration.binding_id,
        "binding_generation": generation,
        "body_sha256": hashlib.sha256(body).hexdigest(),
        "delivery_id": parsed["delivery_id"],
        "issuer": registration.issuer,
        "subject": membership.SUBJECT,
        **changes,
    })
    return hmac.digest(TEST_KEY, claims.encode(), "sha256").hex() + "." + claims


@pytest.fixture
def external_source(
    clean_db: None,
    valkey: redis.Redis,
    synthetic_provider: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[SimpleNamespace]:
    scope = membership._scope(
        synthetic_provider.url, migrate_invocation=False, allowed_callers=[membership.SENDER],
    )
    address = "acme-" + uuid.uuid4().hex
    binding_id = uuid.uuid4()
    binding = str(binding_id)

    async def bind(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            session.add(AgentChannel(
                id=binding_id, tenant_id=uuid.UUID(scope["tenant"]),
                agent_id=uuid.UUID(scope["agent"]), kind=KIND, address=address,
                adapter=ADAPTER, endpoint=ENDPOINT, allowed_callers=[membership.SUBJECT],
            ))

    run(bind)
    registration = SourceRegistrationV1(
        schema_version=1,
        receiver_id=str(uuid.uuid4()),
        generation=1,
        tenant_id=scope["tenant"],
        channel_identity_id=str(uuid.uuid4()),
        provider_installation_id=str(uuid.uuid4()),
        binding_id=binding,
        kind=KIND,
        namespace=ContextNamespaceV1(
            id=str(uuid.uuid4()), authority="", kind="account", key="acme",
        ),
        issuer=ISSUER,
        authenticator=ADAPTER,
    )
    entry = metadata.EntryPoint(
        name=ADAPTER, value=f"{__name__}:verify_example_proof",
        group="curie.channel_source_authenticator.v1",
    )
    monkeypatch.setattr(
        metadata, "entry_points", lambda **selection: metadata.EntryPoints((entry,)).select(
            **selection,
        ),
    )
    providers = build_provider_credential_registry(
        ((scope["configuration"], ProviderBearer(membership.BEARER)),),
    )

    def app_for(
        selected: SourceRegistrationV1 = registration, *, include_slack: bool = False,
    ) -> FastAPI:
        if include_slack:
            runtime = membership._runtime(
                membership._runtime_api(), scope, source_authenticators=(selected,),
            )
        else:
            runtime = build_http_invocation_runtime(
                providers,
                (),
                (("synthetic-context", 1, scope["context_key"]),),
                signing_key=("synthetic-context", 1),
                source_authenticators=(selected,),
            )
        return create_app(
            http_identity_runtime=runtime,
            http_identity_client=HttpIdentityClient(tls_context=synthetic_provider.tls),
        )

    route = {"kind": KIND, "address": address, "adapter": ADAPTER}
    body = json.dumps({
        **route, "endpoint": "https://ignored.example.com/", "authenticator": "unselected",
        "delivery_id": "acme-delivery", "conversation_id": "acme-thread",
        "author": membership.SUBJECT, "text": "Original request", "reply_ref": "acme-reply",
    }).encode()
    try:
        yield SimpleNamespace(
            scope=scope, binding=binding, registration=registration, route=route, body=body,
            app_for=app_for, operator={"X-API-Key": get_settings().api_key},
        )
    finally:
        keys = membership._keys(valkey, binding)
        if keys:
            valkey.delete(*keys)


def mint(client: TestClient, case: SimpleNamespace) -> tuple[str, int]:
    issued = client.post("/channels/token", headers=case.operator, json=case.route)
    assert issued.status_code == 200, issued.text
    token = issued.json()["token"]
    claims = channel_token.verify_claims(
        token, get_settings().api_key, scope=channel_token.CHANNEL_ENQUEUE_SCOPE,
    )
    assert claims is not None and claims.channel_id == case.binding
    return token, claims.generation


def queued_authority(
    valkey: redis.Redis, stream: str, case: SimpleNamespace, generation: int,
) -> tuple[str, QueuedTurn, TurnAuthorityRequestV1]:
    [(stream_id, fields)] = valkey.xrange(stream)
    payload = fields[STREAM_PAYLOAD_FIELD]
    turn = QueuedTurn.model_validate_json(payload)
    return stream_id, turn, TurnAuthorityRequestV1(
        schema_version=1, request_id=str(uuid.uuid4()), stage="start",
        context=fields["curie_identity_context_v1"],
        payload_sha256=hashlib.sha256(payload.encode()).hexdigest(),
        event_id=turn.event_id, approval_id=None,
        scope=TurnAuthorityScopeV1(
            tenant_id=case.scope["tenant"], agent_id=case.scope["agent"], binding_id=case.binding,
            binding_generation=generation,
        ),
    )


def worker_for(transport: httpx.AsyncClient) -> HttpTurnAuthorityClient:
    return HttpTurnAuthorityClient(
        api_base_url="http://curie.example.com", worker_token=get_settings().internal_worker_token,
        client=transport,
    )


def worker_check(
    app: TestClient, request: TurnAuthorityRequestV1,
) -> TurnAuthorityResponseV1 | TurnAuthorityResponseV2:
    async def revalidate() -> TurnAuthorityResponseV1 | TurnAuthorityResponseV2:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app.app)) as transport:
            return await worker_for(transport).check(request)

    assert app.portal is not None
    return app.portal.call(revalidate)


def decision(app: TestClient, request: TurnAuthorityRequestV1) -> tuple[str, str]:
    response = worker_check(app, request)
    return response.decision, response.reason


def test_external_source_enqueues_only_the_live_authorized_requester(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-33."""
    case = external_source
    body, registration = case.body, case.registration
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(body, registration, generation)
        spoofed = body.replace(membership.SUBJECT.encode(), b"SyntheticOtherSubject")
        _, separator, attested_claims = proof.partition(".")
        forged = ("0" * 64) + separator + attested_claims
        assert forged != proof
        for candidate_body, candidate_proof in (
            (body, ""),
            (body, forged),
            (body, signed(body, registration, generation, issuer="https://other.example.com")),
            (body.replace(b"Original", b"Modified"), proof),
            (body, signed(body, registration, generation, delivery_id="other")),
            (body, signed(body, registration, generation, binding_generation=generation + 1)),
            (body, signed(body, registration, generation, binding_id=str(uuid.uuid4()))),
            (spoofed, signed(spoofed, registration, generation)),
        ):
            refused = membership._post(client, token, candidate_body, candidate_proof)
            assert refused.status_code == 401 and refused.json() == {
                "detail": "invalid_http_receiver",
            }
        assert synthetic_provider.requests == []
        assert valkey.xlen(runs_stream) == 0 and not membership._keys(valkey, case.binding)

        synthetic_provider.subject = "SyntheticOtherSubject"
        mismatch = membership._post(client, token, body, proof)
        assert mismatch.status_code == 403 and mismatch.json()["detail"] == "caller_not_allowed"
        assert valkey.xlen(runs_stream) == 0 and not membership._keys(valkey, case.binding)
        synthetic_provider.subject = membership.SUBJECT

        accepted = membership._post(client, token, body, proof)
        assert accepted.status_code == 200, accepted.text
        stream_id, turn, check = queued_authority(valkey, runs_stream, case, generation)
        assert accepted.json()["stream_id"] == stream_id
        assert turn.author == membership.SUBJECT and turn.author_principal is not None
        assert turn.reply_handle is not None and turn.reply_handle.endpoint == ENDPOINT
        assert turn.reply_handle.adapter == ADAPTER
        assert turn.reply_handle.placeholder == "acme-reply"
        sender = synthetic_provider.requests[-1]["scope"]["sender"]
        assert sender["native_id"] == membership.SUBJECT
        retry = membership._post(client, token, body, proof)
        assert retry.status_code == 200 and retry.json()["duplicate"] is True
        modified = body.replace(b"Original", b"Modified")
        conflict = membership._post(
            client, token, modified, signed(modified, registration, generation),
        )
        assert conflict.status_code == 409
        assert conflict.json()["detail"] == "delivery_intent_conflict"

        assert decision(client, check) == ("continue", "current_authority")
        agent_path = f"/agents/{case.scope['agent']}"
        current = client.get(agent_path, headers=case.operator).raise_for_status().json()
        opted_in = client.patch(
            agent_path, headers=case.operator,
            json={
                "connector_requester_identity": True,
                "connector_requester_identity_expected_version": current[
                    "connector_requester_identity_version"
                ],
            },
        )
        assert opted_in.status_code == 200, opted_in.text
        projected = worker_check(client, check)
        assert isinstance(projected, TurnAuthorityResponseV2) and projected.requester is not None
        assert projected.requester.issuer == ISSUER
        assert projected.requester.subject == membership.SUBJECT

        callers = f"/agents/{case.scope['agent']}/channels/callers"
        excluded = client.put(
            callers, headers=case.operator, params=case.route,
            json={"allowed_callers": ["SyntheticOtherSubject"]},
        )
        assert excluded.status_code == 200, excluded.text
        assert decision(client, check) == ("refuse", "caller_not_allowed")
        assert membership._post(client, token, body, proof).status_code == 403
        restored = client.put(
            callers, headers=case.operator, params=case.route,
            json={"allowed_callers": [membership.SUBJECT]},
        )
        assert restored.status_code == 200, restored.text
        assert decision(client, check) == ("continue", "current_authority")

        role_path = f"/identity/roles/{case.scope['tenant']}/{case.scope['agent']}/invocation"
        changed_role = client.put(
            role_path, headers=case.operator,
            json={
                "request_id": str(uuid.uuid4()), "expected_version": case.scope["role_version"],
                "groups": [{"issuer": ISSUER, "id": "UnmatchedGroup"}],
            },
        )
        assert changed_role.status_code == 200, changed_role.text
        assert decision(client, check) == ("refuse", "caller_not_allowed")
        assert membership._post(client, token, body, proof).status_code == 403

        cleared = client.request(
            "DELETE", role_path, headers=case.operator,
            json={
                "request_id": str(uuid.uuid4()),
                "expected_version": changed_role.json()["version"],
            },
        )
        assert cleared.status_code == 200, cleared.text
        role = cleared.json()["roles"]["invocation"]
        assert role["legacy_state"] == "retained" and role["filter"] is None
        looked_up = len(synthetic_provider.requests)
        rejected = membership._post(client, token, body, proof)
        assert rejected.status_code == 403 and rejected.json()["detail"] == "caller_not_allowed"
        assert decision(client, check) == ("refuse", "caller_not_allowed")
        assert len(synthetic_provider.requests) == looked_up

        async def migrate(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session, session.begin():
                await agent_role_policy.apply_role_change(
                    session, change=change(
                        uuid.UUID(case.scope["tenant"]), uuid.UUID(case.scope["agent"]),
                        version=cleared.json()["version"], operation="migrate_role",
                    ),
                )

        run(migrate)
        assert decision(client, check) == ("continue", "current_authority")
        open_target = client.put(
            callers, headers=case.operator, params=case.route, json={"allowed_callers": None},
        )
        assert open_target.status_code == 200, open_target.text
        assert decision(client, check) == ("refuse", "caller_not_allowed")
        assert membership._post(client, token, body, proof).status_code == 403
        assert valkey.xlen(runs_stream) == 1


@pytest.mark.parametrize("failure", ["exception", "timeout"])
def test_external_verifier_failure_refuses_before_lookup_or_enqueue(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-33."""
    case = external_source
    received: list[str] = []
    cancelled: list[bool] = []

    async def unavailable(proof: str) -> SourceAttestationV1 | None:
        received.append(proof)
        if failure == "exception":
            raise OSError("synthetic verifier failure")
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise
        return None

    monkeypatch.setattr(sys.modules[__name__], "verify_example_proof", unavailable)
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(case.body, case.registration, generation)

        async def submit() -> httpx.Response:
            async with (
                httpx.AsyncClient(transport=httpx.ASGITransport(app=client.app)) as transport,
                asyncio.timeout(8),
            ):
                return await transport.post(
                    "http://curie.example.com/channels/turns", content=case.body,
                    headers={
                        "X-API-Key": token, "X-Curie-Receiver-Proof": proof,
                        "Content-Type": "application/json",
                    },
                )

        assert client.portal is not None
        refused = client.portal.call(submit)
        assert refused.status_code == 503
        assert refused.json() == {"detail": "identity_authority_unavailable"}
        assert received == [proof]
        assert cancelled == ([True] if failure == "timeout" else [])
        assert synthetic_provider.requests == []
        assert not membership._keys(valkey, case.binding) and valkey.xlen(runs_stream) == 0


@pytest.mark.parametrize("registration_change", ["remove", "rotate"])
def test_external_registration_change_refuses_issued_authority(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
    registration_change: str,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-33."""
    case = external_source
    with TestClient(case.app_for()) as original:
        token, generation = mint(original, case)
        proof = signed(case.body, case.registration, generation)
        assert membership._post(original, token, case.body, proof).status_code == 200
        _, _, check = queued_authority(valkey, runs_stream, case, generation)
        assert decision(original, check) == ("continue", "current_authority")

    changes = (
        {"binding_id": str(uuid.uuid4())} if registration_change == "remove"
        else {"generation": case.registration.generation + 1}
    )
    selected = SourceRegistrationV1.model_validate({**case.registration.model_dump(), **changes})
    with TestClient(case.app_for(selected)) as replacement:
        looked_up = len(synthetic_provider.requests)
        rejected = membership._post(replacement, token, case.body, proof)
        assert rejected.status_code == 401
        assert rejected.json() == {"detail": "invalid_http_receiver"}
        assert decision(replacement, check) == ("refuse", "invalid_context")
        assert len(synthetic_provider.requests) == looked_up
        assert valkey.xlen(runs_stream) == 1

        if registration_change == "rotate":
            fresh_delivery = case.body.replace(b"acme-delivery", b"acme-rotated-delivery")
            accepted = membership._post(
                replacement, token, fresh_delivery, signed(fresh_delivery, selected, generation),
            )
            assert accepted.status_code == 200 and accepted.json()["duplicate"] is False
            assert valkey.xlen(runs_stream) == 2


def test_external_binding_stays_selected_when_tenant_authority_is_unset(
    external_source: SimpleNamespace, valkey: redis.Redis, runs_stream: str,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-33 HTTP-APPROVAL-CONTINUITY-14."""
    case = external_source
    tenant_id = uuid.UUID(case.scope["tenant"])

    async def worker_classification(active: TestClient) -> bool:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=active.app),
            ) as transport:
                resolver = BindingResolver(
                    engine, WorkerConfig(), tenant_id=tenant_id,
                    identity_classifier=worker_for(transport),
                )
                binding = await resolver.identity_binding(KIND, ADAPTER, case.route["address"])
                assert binding is not None and str(binding.binding_id) == case.binding
                return binding.http_identity_required
        finally:
            await engine.dispose()

    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(case.body, case.registration, generation)
        assert membership._post(client, token, case.body, proof).status_code == 200
        _, _, check = queued_authority(valkey, runs_stream, case, generation)

        with without_http_selection(case.scope["tenant"]):
            rejected = membership._post(client, token, case.body, proof)
            assert rejected.status_code == 503 and rejected.json()["detail"] == (
                "identity_authority_unavailable"
            )
            omitted = client.post(
                "/channels/turns",
                headers={"X-API-Key": token, "Content-Type": "application/json"},
                content=case.body.replace(b"acme-delivery", b"acme-without-proof"),
            )
            assert "X-Curie-Receiver-Proof" not in omitted.request.headers
            assert omitted.status_code == 401, omitted.text
            assert omitted.json() == {"detail": "invalid_http_receiver"}
            assert valkey.xlen(runs_stream) == 1
            assert decision(client, check) == ("unavailable", "authority_unavailable")
            approval = client.post(
                "/approvals", headers=case.operator,
                json={
                    "agent_id": case.scope["agent"], "conversation_id": "acme-thread",
                    "author": membership.SUBJECT, "summary": "Review the request",
                    "reply_kind": KIND, "reply_channel": case.route["address"],
                    "reply_adapter": ADAPTER,
                    "reply_endpoint": ENDPOINT, "reply_placeholder": "acme-reply",
                    "dedupe_key": uuid.uuid4().hex, "card_channel": case.route["address"],
                },
            )
            assert approval.status_code == 409, approval.text
            assert approval.json()["detail"] == "unsupported_approval"
            assert valkey.xlen(runs_stream) == 1

            assert client.portal is not None and client.portal.call(worker_classification, client)
            foreign = SourceRegistrationV1.model_validate({
                **case.registration.model_dump(), "tenant_id": str(uuid.uuid4()),
            })
            with TestClient(case.app_for(foreign)) as replacement:
                assert replacement.portal is not None
                assert replacement.portal.call(worker_classification, replacement) is False


def test_matching_inactive_external_identity_revokes_console_session(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-33 HTTP-PRINCIPAL-ADOPTION-V1-8."""
    case = external_source
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(case.body, case.registration, generation)
        assert membership._post(client, token, case.body, proof).status_code == 200
        _, turn, check = queued_authority(valkey, runs_stream, case, generation)
        assert turn.author_principal is not None
        principal_id = uuid.UUID(turn.author_principal.principal_id)
        session_ids: list[uuid.UUID] = []
        stored_states: list[tuple[str, bool]] = []

        async def seed_session(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session, session.begin():
                _, live = await cookie(session, principal_id)
                session_ids.append(live.id)

        async def read_state(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session:
                principal = await session.get(Principal, principal_id)
                live = await session.get(ConsoleSession, session_ids[0])
                assert principal is not None and live is not None
                mismatched = await session.scalar(select(Principal.id).where(
                    Principal.tenant_id == principal.tenant_id,
                    Principal.idp_subject == "SyntheticOtherSubject",
                ))
                assert mismatched is None
                stored_states.append((principal.status, live.revoked_at is not None))

        run(seed_session)
        synthetic_provider.account_status = "disabled"
        synthetic_provider.subject = "SyntheticOtherSubject"
        assert decision(client, check) == ("refuse", "caller_not_allowed")
        run(read_state)
        synthetic_provider.subject = membership.SUBJECT
        assert decision(client, check) == ("refuse", "caller_not_allowed")
        run(read_state)
        assert stored_states == [("active", False), ("disabled", True)]
        assert membership._post(client, token, case.body, proof).status_code == 403
        assert valkey.xlen(runs_stream) == 1


OTHER_ISSUER = "https://expected.example.test/other"
OTHER_SUBJECT = "ExpectedOtherSubject"


def _expectation(issuer: str, subject: str) -> dict[str, dict[str, str]]:
    return {"expected_identity": {"issuer": issuer, "subject": subject}}


def _audit_rows() -> int:
    found: list[int] = []

    async def read(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            count = await session.scalar(select(func.count()).select_from(IdentityAuditEvent))
            found.append(int(count or 0))

    run(read)
    return found[0]


def _unchanged(valkey: redis.Redis, runs_stream: str, binding: str, audits: int) -> None:
    assert valkey.xlen(runs_stream) == 0
    assert not membership._keys(valkey, binding)
    assert _audit_rows() == audits


def _post_admission(client: TestClient, token: str, body: bytes, proof: str) -> Any:
    return client.post(
        "/channels/turns/admission",
        content=body,
        headers={
            "X-API-Key": token,
            "X-Curie-Receiver-Proof": proof,
            "Content-Type": "application/json",
        },
    )


def _assert_mismatch(response: Any, caplog: pytest.LogCaptureFixture) -> None:
    assert response.status_code == 403
    assert response.json() == {"detail": "identity_mismatch"}
    assert response.json()["detail"] != "caller_not_allowed"
    text = response.text
    assert OTHER_SUBJECT not in text and OTHER_ISSUER not in text
    assert ISSUER not in text and membership.SUBJECT not in text
    logged = "\n".join(
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.INFO
        and record.name.startswith(("curie_api.identity", "curie_api.routers.channels"))
    )
    assert OTHER_SUBJECT not in logged and OTHER_ISSUER not in logged
    assert membership.SUBJECT not in logged and ISSUER not in logged


def test_absent_expected_identity_omits_the_field_from_the_attestation_dump() -> None:
    claims = {
        "schema_version": 1,
        "receiver_id": str(uuid.uuid4()),
        "receiver_generation": 1,
        "binding_id": str(uuid.uuid4()),
        "binding_generation": 1,
        "body_sha256": "a" * 64,
        "delivery_id": "acme-delivery",
        "issuer": ISSUER,
        "subject": membership.SUBJECT,
    }
    absent = SourceAttestationV1.model_validate(claims)
    explicit = SourceAttestationV1.model_validate({**claims, "expected_identity": None})
    assert "expected_identity" not in absent.model_dump(mode="json")
    assert absent.model_dump(mode="json") == explicit.model_dump(mode="json")


def test_signed_expected_identity_match_enqueues(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
) -> None:
    case = external_source
    with TestClient(case.app_for()) as client:
        token, _generation = mint(client, case)
        proof = signed(
            case.body, case.registration, _generation,
            **_expectation(ISSUER, membership.SUBJECT),
        )
        preflight = _post_admission(client, token, case.body, proof)
        assert preflight.status_code == 204, preflight.text
        accepted = membership._post(client, token, case.body, proof)
        assert accepted.status_code == 200, accepted.text
        assert accepted.json()["duplicate"] is False
        assert valkey.xlen(runs_stream) == 1


def _mutation_entries(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Count calls to the identity writer. A mismatch must not enter it."""
    counted = [0]
    original = http_invocation.identity_fence.mutation

    @asynccontextmanager
    async def spy(*args: Any, **kwargs: Any):
        counted[0] += 1
        async with original(*args, **kwargs) as session:
            yield session

    monkeypatch.setattr(http_invocation.identity_fence, "mutation", spy)
    return counted


def test_signed_expected_subject_mismatch_refuses_before_enqueue(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = external_source
    audits = _audit_rows()
    caplog.set_level(logging.INFO)
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(
            case.body, case.registration, generation,
            **_expectation(ISSUER, OTHER_SUBJECT),
        )
        entries = _mutation_entries(monkeypatch)
        refused = membership._post(client, token, case.body, proof)
        assert refused.status_code == 403, refused.text
        _assert_mismatch(refused, caplog)
        again = membership._post(client, token, case.body, proof)
        _assert_mismatch(again, caplog)
        assert entries[0] == 0
        _unchanged(valkey, runs_stream, case.binding, audits)


def test_signed_expected_issuer_mismatch_refuses_before_enqueue(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    case = external_source
    audits = _audit_rows()
    caplog.set_level(logging.INFO)
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(
            case.body, case.registration, generation,
            **_expectation(OTHER_ISSUER, membership.SUBJECT),
        )
        refused = membership._post(client, token, case.body, proof)
        _assert_mismatch(refused, caplog)
        _unchanged(valkey, runs_stream, case.binding, audits)


def test_signed_expected_identity_refuses_when_lookup_resolves_none(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
) -> None:
    case = external_source
    audits = _audit_rows()
    caplog.set_level(logging.INFO)
    synthetic_provider.account_status = "disabled"
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(
            case.body, case.registration, generation,
            **_expectation(ISSUER, membership.SUBJECT),
        )
        refused = membership._post(client, token, case.body, proof)
        _assert_mismatch(refused, caplog)
        _unchanged(valkey, runs_stream, case.binding, audits)


def test_expected_identity_refuses_unresolved_service_sender(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = external_source
    audits = _audit_rows()
    caplog.set_level(logging.INFO)
    synthetic_provider.outcome_override = "unresolved"
    synthetic_provider.sender_kind = "service"
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(
            case.body, case.registration, generation,
            **_expectation(ISSUER, membership.SUBJECT),
        )
        entries = _mutation_entries(monkeypatch)
        refused = membership._post(client, token, case.body, proof)
        _assert_mismatch(refused, caplog)
        assert entries[0] == 0
        _unchanged(valkey, runs_stream, case.binding, audits)


def test_expected_identity_refuses_resolved_subject_longer_than_canonical(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = external_source
    audits = _audit_rows()
    caplog.set_level(logging.INFO)
    synthetic_provider.subject = "s" * 257
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(
            case.body, case.registration, generation,
            **_expectation(ISSUER, membership.SUBJECT),
        )
        entries = _mutation_entries(monkeypatch)
        refused = membership._post(client, token, case.body, proof)
        _assert_mismatch(refused, caplog)
        assert entries[0] == 0
        _unchanged(valkey, runs_stream, case.binding, audits)


def test_absent_expected_identity_keeps_today_behavior(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
) -> None:
    case = external_source
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(case.body, case.registration, generation)
        accepted = membership._post(client, token, case.body, proof)
        assert accepted.status_code == 200, accepted.text
        assert valkey.xlen(runs_stream) == 1
        synthetic_provider.subject = "SyntheticOtherSubject"
        refused = membership._post(client, token, case.body, proof)
        assert refused.status_code == 403
        assert refused.json() == {"detail": "caller_not_allowed"}
        assert valkey.xlen(runs_stream) == 1


def test_admission_preflight_returns_identity_mismatch(
    external_source: SimpleNamespace,
    valkey: redis.Redis,
    runs_stream: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    case = external_source
    audits = _audit_rows()
    caplog.set_level(logging.INFO)
    with TestClient(case.app_for()) as client:
        token, generation = mint(client, case)
        proof = signed(
            case.body, case.registration, generation,
            **_expectation(ISSUER, OTHER_SUBJECT),
        )
        refused = _post_admission(client, token, case.body, proof)
        _assert_mismatch(refused, caplog)
        _unchanged(valkey, runs_stream, case.binding, audits)
