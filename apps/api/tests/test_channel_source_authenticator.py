"""External source admission through the real channel and worker HTTP boundaries."""

import hashlib
import hmac
import json
import uuid
from importlib import metadata
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import redis
from aci_protocol import STREAM_PAYLOAD_FIELD, QueuedTurn
from curie_api import channel_token
from curie_api.config import get_settings
from curie_api.identity.http_credential_registry import build_provider_credential_registry
from curie_api.identity.http_invocation import build_http_invocation_runtime
from curie_api.identity.http_transport import HttpIdentityClient, ProviderBearer
from curie_api.identity.source_authenticator import SourceAttestationV1, SourceRegistrationV1
from curie_api.main import create_app
from curie_api.models import AgentChannel
from curie_internal.identity_authority import TurnAuthorityRequestV1, TurnAuthorityScopeV1
from curie_worker.identity_authority import HttpTurnAuthorityClient
from fastapi.testclient import TestClient
from principal_adoption_support import ISSUER
from role_policy_support import run
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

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
    return SourceAttestationV1.model_validate_json(claims)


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


def test_external_source_enqueues_only_the_live_authorized_requester(
    clean_db: None,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-33."""
    scope = membership._scope(synthetic_provider.url)
    address = "acme-" + uuid.uuid4().hex
    binding_id = uuid.uuid4()
    binding = str(binding_id)

    async def bind(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            row = AgentChannel(
                id=binding_id, tenant_id=uuid.UUID(scope["tenant"]),
                agent_id=uuid.UUID(scope["agent"]),
                kind=KIND, address=address, adapter=ADAPTER, endpoint=ENDPOINT,
                allowed_callers=[membership.SUBJECT],
            )
            session.add(row)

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
        namespace={"id": str(uuid.uuid4()), "authority": "", "kind": "account", "key": "acme"},
        issuer=ISSUER,
        authenticator=ADAPTER,
    )
    entry = SimpleNamespace(load=lambda: verify_example_proof)
    monkeypatch.setattr(metadata, "entry_points", lambda *, group, name: (
        [entry] if (group, name) == ("curie.channel_source_authenticator.v1", ADAPTER) else []
    ))
    runtime = build_http_invocation_runtime(
        build_provider_credential_registry(
            ((scope["configuration"], ProviderBearer(membership.BEARER)),),
        ),
        (),
        (("synthetic-context", 1, scope["context_key"]),),
        signing_key=("synthetic-context", 1),
        source_authenticators=(registration,),
    )
    settings = get_settings()
    operator = {"X-API-Key": settings.api_key}
    route = {"kind": KIND, "address": address, "adapter": ADAPTER}
    body = json.dumps({
        **route, "endpoint": "https://ignored.example.com/", "authenticator": "unselected",
        "delivery_id": "acme-delivery", "conversation_id": "acme-thread",
        "author": membership.SUBJECT, "text": "Original request", "reply_ref": "acme-reply",
    }).encode()

    try:
        with TestClient(create_app(
            http_identity_runtime=runtime,
            http_identity_client=HttpIdentityClient(tls_context=synthetic_provider.tls),
        )) as client:
            mint = client.post("/channels/token", headers=operator, json=route)
            assert mint.status_code == 200, mint.text
            token = mint.json()["token"]
            claims = channel_token.verify_claims(
                token, settings.api_key, scope=channel_token.CHANNEL_ENQUEUE_SCOPE,
            )
            assert claims is not None and claims.channel_id == binding
            proof = signed(body, registration, claims.generation)
            spoofed = body.replace(membership.SUBJECT.encode(), b"SyntheticOtherSubject")
            for candidate_body, candidate_proof in (
                (body, ""),
                (body.replace(b"Original", b"Modified"), proof),
                (body, signed(body, registration, claims.generation, delivery_id="other")),
                (body, signed(body, registration, claims.generation, binding_id=str(uuid.uuid4()))),
                (spoofed, signed(spoofed, registration, claims.generation)),
            ):
                refused = membership._post(client, token, candidate_body, candidate_proof)
                assert refused.status_code == 401 and refused.json() == {
                    "detail": "invalid_http_receiver",
                }
            assert synthetic_provider.requests == []
            assert valkey.xlen(runs_stream) == 0 and not membership._keys(valkey, binding)

            synthetic_provider.subject = "SyntheticOtherSubject"
            mismatch = membership._post(client, token, body, proof)
            assert mismatch.status_code == 403 and mismatch.json()["detail"] == "caller_not_allowed"
            assert valkey.xlen(runs_stream) == 0 and not membership._keys(valkey, binding)
            synthetic_provider.subject = membership.SUBJECT

            accepted = membership._post(client, token, body, proof)
            assert accepted.status_code == 200, accepted.text
            [(stream_id, fields)] = valkey.xrange(runs_stream)
            assert accepted.json()["stream_id"] == stream_id
            payload = fields[STREAM_PAYLOAD_FIELD]
            turn = QueuedTurn.model_validate_json(payload)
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
                client, token, modified, signed(modified, registration, claims.generation),
            )
            assert conflict.status_code == 409
            assert conflict.json()["detail"] == "delivery_intent_conflict"

            async def revalidate() -> tuple[str, str]:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=client.app),
                ) as transport:
                    worker = HttpTurnAuthorityClient(
                        api_base_url="http://curie.example.com",
                        worker_token=settings.internal_worker_token,
                        client=transport,
                    )
                    result = await worker.check(TurnAuthorityRequestV1(
                        schema_version=1, request_id=str(uuid.uuid4()), stage="start",
                        context=fields["curie_identity_context_v1"],
                        payload_sha256=hashlib.sha256(payload.encode()).hexdigest(),
                        event_id=turn.event_id, approval_id=None,
                        scope=TurnAuthorityScopeV1(
                            tenant_id=scope["tenant"], agent_id=scope["agent"], binding_id=binding,
                            binding_generation=claims.generation,
                        ),
                    ))
                    return result.decision, result.reason

            assert client.portal is not None
            assert client.portal.call(revalidate) == ("continue", "current_authority")
            synthetic_provider.subject = "SyntheticOtherSubject"
            assert client.portal.call(revalidate) == ("refuse", "caller_not_allowed")
            synthetic_provider.subject = membership.SUBJECT

            caller_path = f"/agents/{scope['agent']}/channels/callers"
            excluded = client.put(
                caller_path, headers=operator, params=route,
                json={"allowed_callers": ["SyntheticOtherSubject"]},
            )
            assert excluded.status_code == 200, excluded.text
            assert client.portal.call(revalidate) == ("refuse", "caller_not_allowed")
            assert membership._post(client, token, body, proof).status_code == 403

            restored = client.put(
                caller_path, headers=operator, params=route,
                json={"allowed_callers": [membership.SUBJECT]},
            )
            assert restored.status_code == 200, restored.text
            assert client.portal.call(revalidate) == ("continue", "current_authority")
            changed_role = client.put(
                f"/identity/roles/{scope['tenant']}/{scope['agent']}/invocation",
                headers=operator,
                json={
                    "request_id": str(uuid.uuid4()), "expected_version": scope["role_version"],
                    "groups": [{"issuer": ISSUER, "id": "UnmatchedGroup"}],
                },
            )
            assert changed_role.status_code == 200, changed_role.text
            assert client.portal.call(revalidate) == ("refuse", "caller_not_allowed")
            assert membership._post(client, token, body, proof).status_code == 403
            assert valkey.xlen(runs_stream) == 1
    finally:
        keys = membership._keys(valkey, binding)
        if keys:
            valkey.delete(*keys)
