"""Creation continuity over actual ingress, verified TLS, PostgreSQL and Valkey.

@spec HTTP-APPROVAL-CONTINUITY-1/3/4/5/9. Synthetic inputs only.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import importlib
import json
import threading
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
import redis
from aci_protocol import ApprovalRequest, QueuedTurn
from curie_api import agent_role_policy
from curie_api.config import get_settings
from curie_api.db import SCHEMA
from curie_api.identity.http_transport import HttpIdentityClient
from curie_internal import identity_context
from principal_adoption_support import ISSUER
from role_policy_support import change, run
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from apps.api.tests.test_http_invocation_membership import GROUP
from apps.api.tests.test_http_invocation_membership import synthetic_provider as synthetic_provider
from apps.api.tests.test_http_turn_authority import delivery_state, queued_invocation

PATH = "/v1/internal/identity/approvals"
RECORD_FIELDS = (
    "id", "agent_id", "conversation_id", "author", "summary", "reply_kind", "reply_channel",
    "reply_placeholder", "reply_endpoint", "reply_adapter", "reply_identity", "route",
    "card_channel", "dedupe_key", "status", "expires_at", "resolved_by", "resolution_note",
    "created_at", "resolved_at", "gate_kind", "granted_tool", "granted_arguments", "purpose",
    "policy_identity", "policy_version", "answer_policy_version", "note_admitted",
)


def canonical(value: Any) -> str:
    """@spec HTTP-APPROVAL-CONTINUITY-5: independent complete intent/row encoding."""
    def scalar(item: Any) -> Any:
        """@spec HTTP-APPROVAL-CONTINUITY-5: database naive timestamps mean UTC."""
        if isinstance(item, uuid.UUID):
            return str(item)
        if isinstance(item, datetime):
            if item.tzinfo is None:
                item = item.replace(tzinfo=UTC)
            return item.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
        raise TypeError(type(item).__name__)

    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
        allow_nan=False, default=scalar,
    )


def digest(value: str) -> str:
    """@spec HTTP-APPROVAL-CONTINUITY-5: hash the actual encoded bytes."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def request_for(invocation: SimpleNamespace) -> dict[str, Any]:
    """@spec HTTP-APPROVAL-CONTINUITY-3/4: derive expected fields from actual stream bytes."""
    turn = QueuedTurn.model_validate_json(invocation.payload)
    handle = turn.reply_handle
    assert handle is not None
    approval = ApprovalRequest(
        agent_id=uuid.UUID(invocation.scope["agent"]), conversation_id=turn.conversation_id,
        author=turn.author, summary="Approve the synthetic bounded operation",
        reply_kind=handle.kind, reply_channel=handle.channel,
        reply_placeholder="1760000000.000123", reply_endpoint=handle.endpoint,
        reply_adapter=handle.adapter, reply_identity=handle.identity, dedupe_key=turn.event_id,
        route=None, card_channel=handle.channel, gate_kind="permission",
        granted_tool="synthetic_read", granted_arguments={}, expires_in_seconds=300,
    )
    scope = invocation.context.scope
    return {
        "schema_version": 1, "request_id": str(uuid.uuid4()),
        "approval": approval.model_dump(mode="json"),
        "identity": {
            "schema_version": 1, "context": invocation.capsule, "payload": invocation.payload,
            "scope": {
                "tenant_id": scope.tenant_id, "agent_id": scope.agent_id,
                "binding_id": scope.binding_id, "binding_generation": scope.binding_generation,
            },
        },
    }


@contextmanager
def creation(
    valkey: redis.Redis, runs_stream: str,
    synthetic_provider: SimpleNamespace,
) -> Iterator[SimpleNamespace]:
    """@spec HTTP-APPROVAL-CONTINUITY-1/4: no fabricated invocation or datastore double."""
    with queued_invocation(synthetic_provider, valkey, runs_stream) as invocation:
        invocation.provider = synthetic_provider
        invocation.request = request_for(invocation)
        before = delivery_state(valkey, runs_stream, invocation.scope["binding"])
        yield invocation
        assert delivery_state(valkey, runs_stream, invocation.scope["binding"]) == before


@pytest.fixture
def creation_case(
    clean_db: None, valkey: redis.Redis, runs_stream: str,
    synthetic_provider: SimpleNamespace,
) -> Iterator[SimpleNamespace]:
    """@spec HTTP-APPROVAL-CONTINUITY-1/4: ordinary creation uses the clean session DB."""
    with creation(valkey, runs_stream, synthetic_provider) as case:
        yield case


def post(case: SimpleNamespace, request: dict[str, Any] | None = None) -> Any:
    """@spec HTTP-APPROVAL-CONTINUITY-3: use the existing worker credential."""
    return case.client.post(
        PATH, json=case.request if request is None else request,
        headers={"X-Curie-Worker-Token": get_settings().internal_worker_token},
    )


def accepted(response: Any, request: dict[str, Any], *, duplicate: bool = False) -> dict[str, Any]:
    """@spec HTTP-APPROVAL-CONTINUITY-3: missing route fails in the actual response assertion."""
    assert response.status_code == (200 if duplicate else 201), response.text
    assert response.headers["cache-control"] == "no-store"
    body = response.json()
    assert set(body) == {
        "schema_version", "request_id", "id", "status", "duplicate", "requested_by",
    }
    assert body["schema_version"] == 1
    assert body["request_id"] == request["request_id"]
    assert str(uuid.UUID(body["id"])) == body["id"]
    assert body["duplicate"] is duplicate
    assert body["status"] in {"pending", "approved", "rejected", "expired"}
    assert body["requested_by"] is None or isinstance(body["requested_by"], str)
    return body


def refused(response: Any, status: int, code: str) -> None:
    """@spec HTTP-APPROVAL-CONTINUITY-3: bounded errors do not echo transport secrets."""
    assert response.status_code == status, response.text
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"detail": code}


def rows(dedupe: str) -> list[dict[str, Any]]:
    """@spec HTTP-APPROVAL-CONTINUITY-5: observe real storage without assuming a new column."""
    result: list[dict[str, Any]] = []

    async def read(factory: async_sessionmaker[AsyncSession]) -> None:
        """@spec HTTP-APPROVAL-CONTINUITY-5."""
        async with factory() as session:
            found = await session.execute(
                text(f'SELECT * FROM "{SCHEMA}".approvals WHERE dedupe_key = :dedupe'),
                {"dedupe": dedupe},
            )
            result.extend(dict(row) for row in found.mappings())

    run(read)
    return result


def opened(case: SimpleNamespace, row: dict[str, Any]) -> tuple[Any, Any, Any]:
    """@spec HTTP-APPROVAL-CONTINUITY-5: only inspect new private storage after valid201."""
    module = importlib.import_module("curie_internal.identity_approval")
    ring = identity_context.build_identity_keyring(
        "context", (("synthetic-context", 1, case.scope["context_key"]),),
    )
    token = row["identity_context"]
    assert isinstance(token, str) and 0 < len(token.encode("ascii")) <= 16_384
    value = module.open_approval_context(token, ring)
    assert isinstance(value, module.ApprovalContextV1)
    return module, ring, value


def test_tampered_wire_scope_and_immutable_fields_never_reach_provider(
    creation_case: SimpleNamespace,
) -> None:
    """@spec HTTP-APPROVAL-CONTINUITY-3/4: exact raw payload is not a reconstructed model."""
    case = creation_case
    # A platform key alone cannot transport a selected creation.
    unauthenticated = case.client.post(
        PATH, json=case.request, headers={"X-API-Key": get_settings().api_key},
    )
    assert unauthenticated.status_code == 401, unauthenticated.text
    variants = []
    for field, value in (
        ("author", "U0OTHERHUMAN"), ("dedupe_key", "synthetic-other-event"),
        ("conversation_id", "synthetic-other-thread"), ("reply_channel", "C0OTHER"),
        ("reply_adapter", "synthetic-other-adapter"),
        ("reply_identity", "synthetic-other-identity"),
        ("reply_endpoint", "https://other.example.test"), ("reply_kind", "github"),
    ):
        item = copy.deepcopy(case.request)
        item["approval"][field] = value
        variants.append(item)
    altered = copy.deepcopy(case.request)
    altered["identity"]["payload"] += " "
    variants.append(altered)
    rewritten = copy.deepcopy(case.request)
    payload = json.loads(case.payload)
    payload["reply_handle"]["placeholder"] = "1760000000.000123"
    rewritten["identity"]["payload"] = canonical(payload)
    assert rewritten["identity"]["payload"] != case.payload
    variants.append(rewritten)
    for key in ("tenant_id", "agent_id", "binding_id", "binding_generation"):
        item = copy.deepcopy(case.request)
        item["identity"]["scope"][key] = (
            item["identity"]["scope"][key] + 1 if key == "binding_generation" else str(uuid.uuid4())
        )
        variants.append(item)
    altered = copy.deepcopy(case.request)
    altered["identity"]["context"] = "synthetic-invalid-context"
    variants.append(altered)
    for item in variants:
        refused(post(case, item), 422, "invalid_approval_context")
        assert rows(item["approval"]["dedupe_key"]) == []
    assert len(case.provider.requests) == 1


def test_creation_repeats_fresh_provider_membership_instead_of_using_queued_permission(
    creation_case: SimpleNamespace,
) -> None:
    """@spec HTTP-APPROVAL-CONTINUITY-4/9: queued permission is not creation authority."""
    case = creation_case
    case.provider.member = False
    refused(post(case), 403, "caller_not_allowed")
    assert len(case.provider.requests) == 2
    assert rows(case.request["approval"]["dedupe_key"]) == []


def test_selected_creation_refuses_invalid_route_card_and_grant_scope(
    creation_case: SimpleNamespace,
) -> None:
    case = creation_case
    for changes in (
        {"route": "synthetic-missing-route"}, {"card_channel": "C0EXAMPLEOTHER"},
        {"granted_tool": None}, {"granted_arguments": None},
        {"gate_kind": None, "summary": "Permission required: synthetic_read"},
    ):
        request = copy.deepcopy(case.request)
        request["approval"].update(changes)
        refused(post(case, request), 409, "unsupported_approval")
        assert rows(request["approval"]["dedupe_key"]) == []
    assert accepted(post(case), case.request)["status"] == "pending"


def test_creation_discards_authority_captured_before_a_policy_change(
    creation_case: SimpleNamespace,
) -> None:
    case = creation_case
    committed: list[int] = []

    def write_policy(group: str) -> None:
        async def write(factory: async_sessionmaker[AsyncSession]) -> None:
            async with factory() as session, session.begin():
                policy = await agent_role_policy.apply_role_change(session, change=change(
                    uuid.UUID(case.scope["tenant"]), uuid.UUID(case.scope["agent"]),
                    version=case.scope["role_version"], target="invocation",
                    filter={"entries": [{
                        "kind": "issuer_group", "group": {"issuer": ISSUER, "id": group},
                    }]},
                ))
                case.scope["role_version"] = policy.version
                committed.append(policy.version)

        run(write)

    # Creation can overlap two lookups now that the provider loop stays free.
    # Only the first callback may write the policy.
    once = threading.Lock()

    def revoke() -> None:
        if not once.acquire(blocking=False):
            return
        write_policy("SyntheticOtherGroup")

    case.provider.during_lookup = revoke
    try:
        refused(post(case), 403, "caller_not_allowed")
    finally:
        case.provider.during_lookup = None
    assert len(committed) == 1
    assert rows(case.request["approval"]["dedupe_key"]) == []
    write_policy(GROUP)
    assert accepted(post(case), case.request)["status"] == "pending"


def test_public_creation_cannot_hide_selected_scope_or_reuse_its_dedupe_key(
    creation_case: SimpleNamespace,
) -> None:
    case = creation_case
    approval = case.request["approval"]
    headers = {"X-API-Key": get_settings().api_key}
    unbound = {"reply_channel": "C0EXAMPLEUNBOUND", "reply_adapter": "synthetic-unbound"}
    dedupe = approval["dedupe_key"]
    before = len(case.provider.requests)
    for changes in ({"agent_id": None}, unbound):
        response = case.client.post("/approvals", json={**approval, **changes}, headers=headers)
        assert response.status_code == 409, response.text
        assert response.json() == {"detail": "unsupported_approval"}
        assert rows(dedupe) == []
    assert len(case.provider.requests) == before
    accepted(post(case), case.request)
    saved = rows(dedupe)
    lookups = len(case.provider.requests)
    response = case.client.post(
        "/approvals", json={**approval, **unbound, "agent_id": None}, headers=headers,
    )
    assert response.status_code == 409, response.text
    assert response.json() == {"detail": "unsupported_approval"}
    conflict = {**case.request, "approval": {**approval, "summary": "A conflicting operation"}}
    refused(post(case, conflict), 409, "approval_provenance_conflict")
    assert accepted(post(case), case.request, duplicate=True)["id"] == str(saved[0]["id"])
    assert rows(dedupe) == saved
    assert len(case.provider.requests) == lookups


@contextmanager
def _task_backend_pids(engine: AsyncEngine) -> Iterator[Callable[[], list[int]]]:
    """Track PostgreSQL backend PIDs currently checked out per asyncio task on ``engine``."""
    owners: dict[int, tuple[asyncio.Task[Any], int]] = {}

    def on_checkout(dbapi_connection: Any, connection_record: Any, _proxy: Any) -> None:
        task = asyncio.current_task()
        if task is None:
            return
        # asyncpg exposes the backend PID synchronously via get_server_pid().
        pid = int(dbapi_connection.driver_connection.get_server_pid())
        owners[id(connection_record)] = (task, pid)

    def on_checkin(_dbapi_connection: Any, connection_record: Any) -> None:
        owners.pop(id(connection_record), None)

    sync_engine = engine.sync_engine
    event.listen(sync_engine, "checkout", on_checkout)
    event.listen(sync_engine, "checkin", on_checkin)
    try:
        def current_pids() -> list[int]:
            task = asyncio.current_task()
            if task is None:
                return []
            return [pid for owner, pid in owners.values() if owner is task]

        yield current_pids
    finally:
        event.remove(sync_engine, "checkout", on_checkout)
        event.remove(sync_engine, "checkin", on_checkin)


async def _observe_task_transactions_and_writers(pids: list[int]) -> tuple[int, int]:
    """@spec HTTP-APPROVAL-CONTINUITY-9: inspect real PostgreSQL state for the given PIDs."""
    observer = create_async_engine(get_settings().database_url)
    try:
        async with observer.connect() as connection:
            # FastAPI lifespan background tasks share the worker's disposable database
            # and main engine, so scope pg_stat_activity to PIDs owned by the request task.
            if pids:
                active = await connection.scalar(
                    text(
                        "SELECT count(*) FROM pg_stat_activity "
                        "WHERE datname=current_database() "
                        "AND pid<>pg_backend_pid() "
                        "AND backend_type='client backend' "
                        "AND xact_start IS NOT NULL "
                        "AND pid = ANY(CAST(:pids AS integer[]))"
                    ),
                    {"pids": pids},
                )
            else:
                active = 0
            # Advisory locks are per database and each xdist worker has its own,
            # so the count is scoped to this request's database.
            writers = await connection.scalar(text(
                "SELECT count(*) FROM pg_locks WHERE locktype='advisory' "
                "AND granted AND objid=2250220 AND pid<>pg_backend_pid() "
                "AND database=(SELECT oid FROM pg_database WHERE datname=current_database())"
            ))
            return int(active or 0), int(writers or 0)
    finally:
        await observer.dispose()


def test_creation_external_lookup_holds_no_sql_transaction_or_writer_fence(
    creation_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """@spec HTTP-APPROVAL-CONTINUITY-9: inspect actual PostgreSQL locks during external work."""
    case = creation_case
    original = HttpIdentityClient.lookup
    checks: list[tuple[int, int]] = []

    with _task_backend_pids(case.client.app.state.engine) as current_pids:
        async def lookup(client: HttpIdentityClient, **kwargs: Any) -> Any:
            """@spec HTTP-APPROVAL-CONTINUITY-9: observe only the request task's connections."""
            checks.append(await _observe_task_transactions_and_writers(current_pids()))
            return await original(client, **kwargs)

        monkeypatch.setattr(HttpIdentityClient, "lookup", lookup)
        accepted(post(case), case.request)
    assert checks == [(0, 0)]


def test_creation_lookup_observer_ignores_sibling_task_and_catches_request_transaction(
    creation_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """@spec HTTP-APPROVAL-CONTINUITY-9: isolate request task from shared-engine sibling tasks."""
    case = creation_case
    app_engine: AsyncEngine = case.client.app.state.engine
    original = HttpIdentityClient.lookup
    observed: list[tuple[tuple[int, int], tuple[int, int]]] = []

    with _task_backend_pids(app_engine) as current_pids:
        async def lookup(client: HttpIdentityClient, **kwargs: Any) -> Any:
            ready = asyncio.Event()
            release = asyncio.Event()

            async def sibling_transaction() -> None:
                async with app_engine.begin() as conn:
                    await conn.execute(text("SELECT 1"))
                    ready.set()
                    await release.wait()

            sibling = asyncio.create_task(sibling_transaction())
            try:
                await ready.wait()
                with_sibling_only = await _observe_task_transactions_and_writers(current_pids())
                async with app_engine.begin() as own_conn:
                    await own_conn.execute(text("SELECT 1"))
                    with_own_tx = await _observe_task_transactions_and_writers(current_pids())
                observed.append((with_sibling_only, with_own_tx))
            finally:
                release.set()
                await sibling
            return await original(client, **kwargs)

        monkeypatch.setattr(HttpIdentityClient, "lookup", lookup)
        accepted(post(case), case.request)
    assert observed == [((0, 0), (1, 0))]


def resolve_and_resume(
    case: SimpleNamespace, *, status: str = "approved",
) -> tuple[dict[str, Any], dict[str, Any], str]:
    """@spec HTTP-APPROVAL-CONTINUITY-4/6: a resolved first approval and its sealed resume.

    The owned SQL fixture models the committed, correctly resealed answer and the
    core-built resume (criteria 10/11 own those writers). Returns the resolved row,
    the resume capsule fields and the exact resume payload the worker would carry.
    """
    accepted(post(case), case.request)
    row = rows(case.request["approval"]["dedupe_key"])[0]
    module, ring, capsule = opened(case, row)
    approver = "U0EXAMPLEAPPROVER"
    row.update(status=status, resolved_by=approver, resolved_at=datetime.now(UTC))
    scope = capsule.scope
    data = capsule.model_dump(mode="json")
    data.update(
        status=status,
        approval_record_sha256=digest(canonical({key: row[key] for key in RECORD_FIELDS})),
        actor_scope={
            "tenant_id": scope.tenant_id, "channel_identity_id": scope.channel_identity_id,
            "provider_installation_id": scope.provider_installation_id,
            "provider": scope.provider, "native_id": approver,
            "actor_channel": row["card_channel"], "namespace": scope.namespace.model_dump(),
        },
        actor_receiver_id=capsule.receiver_id,
        actor_receiver_generation=capsule.receiver_generation,
        actor_independent_human=True, actor_provider_issuer=capsule.provider_issuer,
        actor_provider_version=capsule.provider_version,
        actor_provider_credential_id=capsule.provider_credential_id,
        actor_provider_credential_generation=capsule.provider_credential_generation,
        actor_lifecycle_generation=capsule.lifecycle_generation,
        actor_role_policy_version=capsule.role_policy_version,
        actor_outcome=capsule.outcome,
        actor_canonical=None if capsule.canonical is None else capsule.canonical.model_dump(),
        actor_principal=None if capsule.principal is None else capsule.principal.model_dump(),
    )
    resealed = module.seal_approval_context(module.ApprovalContextV1.model_validate(data), ring)
    built: list[str] = []

    async def resolve(factory: async_sessionmaker[AsyncSession]) -> None:
        """@spec HTTP-APPROVAL-CONTINUITY-10/11: install the answer, then build its resume."""
        from curie_api.models import Approval
        from curie_api.resumequeue import resume_turn_for

        async with factory() as session:
            await session.execute(
                text(f'UPDATE "{SCHEMA}".approvals SET status=:status, resolved_by=:by, '
                     'resolved_at=:at, identity_context=:context WHERE id=:id'),
                {"status": status, "by": approver, "at": row["resolved_at"].replace(tzinfo=None),
                 "context": resealed, "id": row["id"]},
            )
            await session.commit()
            stored = await session.get(Approval, row["id"])
            assert stored is not None
            built.append(resume_turn_for(stored).model_dump_json())

    run(resolve)
    payload = built[0]
    resume = dict(data)
    resume.update(
        purpose="resume", event_id=f"approval-{row['id']}-resolved",
        payload_sha256=digest(payload),
    )
    return row, resume, payload


def seal_resume(case: SimpleNamespace, resume: dict[str, Any]) -> str:
    """@spec HTTP-APPROVAL-CONTINUITY-6: the purpose-specific resume seal core publishes."""
    module = importlib.import_module("curie_internal.identity_approval")
    ring = identity_context.build_identity_keyring(
        "context", (("synthetic-context", 1, case.scope["context_key"]),),
    )
    return module.seal_resume_context(module.ResumeContextV1.model_validate(resume), ring)


def resumed_request(case: SimpleNamespace, token: str, payload: str) -> dict[str, Any]:
    """@spec HTTP-APPROVAL-CONTINUITY-4: the second gate as the resumed worker sends it."""
    request = request_for(SimpleNamespace(
        payload=payload, capsule=token, scope=case.scope, context=case.context,
    ))
    request["approval"]["summary"] = "Approve the second synthetic bounded operation"
    request["approval"]["granted_tool"] = "synthetic_write"
    return request


def test_resuspension_refuses_a_forged_stale_or_foreign_resume(
    creation_case: SimpleNamespace,
) -> None:
    case = creation_case
    first, resume, payload = resolve_and_resume(case)
    good = seal_resume(case, resume)
    foreign_key = identity_context.build_identity_keyring(
        "context", (("synthetic-context", 1, b"f" * 32),),
    )
    foreign = importlib.import_module("curie_internal.identity_approval")
    other = str(uuid.uuid4())
    other_event = f"approval-{other}-resolved"
    other_payload = payload.replace(resume["event_id"], other_event)
    approved_rows = rows(case.request["approval"]["dedupe_key"])
    lookups = len(case.provider.requests)
    for token, carried in (
        (foreign.seal_resume_context(foreign.ResumeContextV1.model_validate(resume), foreign_key),
         payload),
        (seal_resume(case, {**resume, "status": "rejected"}), payload),
        (seal_resume(case, {**resume, "approval_id": other, "event_id": other_event,
                            "payload_sha256": digest(other_payload)}), other_payload),
        (seal_resume(case, {**resume, "original_payload_sha256": digest("synthetic")}), payload),
        (good, payload + " "),
    ):
        request = resumed_request(case, token, carried)
        refused(post(case, request), 422, "invalid_approval_context")
        assert rows(request["approval"]["dedupe_key"]) == []
        assert rows(case.request["approval"]["dedupe_key"]) == approved_rows
        assert len(case.provider.requests) == lookups
    request = resumed_request(case, good, payload)
    assert accepted(post(case, request), request)["id"] != first["id"]


def test_resumed_turn_suspends_again_under_its_original_invoker(
    creation_case: SimpleNamespace,
) -> None:
    """@spec HTTP-APPROVAL-CONTINUITY-4/5/6/13: recursive suspension without invoker retagging."""
    case = creation_case
    first, resume, payload = resolve_and_resume(case)
    token = seal_resume(case, resume)
    request = resumed_request(case, token, payload)
    assert request["approval"]["author"] == "U0EXAMPLEAPPROVER"
    calls = len(case.provider.requests)
    created = accepted(post(case, request), request)
    assert created["status"] == "pending" and created["id"] != str(first["id"])
    # Fresh current authority is the original invoker's, not the answering actor's.
    assert len(case.provider.requests) == calls + 1
    lookup, invoked = (
        {key: value for key, value in item.items() if key != "request_id"}
        for item in (case.provider.requests[-1], case.provider.requests[0])
    )
    assert lookup == invoked
    stored = rows(request["approval"]["dedupe_key"])
    assert len(stored) == 1
    _, _, capsule = opened(case, stored[0])
    assert capsule.approval_id == created["id"]
    assert capsule.source_event_id == resume["event_id"] == request["approval"]["dedupe_key"]
    assert capsule.source_context_sha256 == digest(token)
    assert capsule.source_payload_sha256 == digest(payload)
    assert capsule.original_event_id == case.context.event_id
    assert capsule.original_payload_sha256 == digest(case.payload)
    assert capsule.scope == case.context.scope
    assert capsule.receiver_id == case.context.receiver_id
    assert capsule.canonical == case.context.canonical
    assert capsule.principal == case.context.principal
    assert capsule.actor_scope is None and capsule.status == "pending"
    # An identical retry is historical and asks the provider nothing.
    retry = copy.deepcopy(request)
    retry["request_id"] = str(uuid.uuid4())
    assert accepted(post(case, retry), retry, duplicate=True)["id"] == created["id"]
    assert len(case.provider.requests) == calls + 1
