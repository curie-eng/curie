"""A connector withdraws the exact pending approval it issued (#6310).

Two same-resource email-origin requests each reach a selected approver's DM
card through the real ingress, creation, card registration and answer paths.
The issuing connector then withdraws one of them through
``POST /v1/connector-proofs/approval-withdrawal`` with a registered proxy
assertion (ADR 0297), naming it by its own preparation ticket. Postgres, Valkey
and the synthetic TLS identity provider are real; keys, people and addresses
are synthetic.
"""

from __future__ import annotations

import base64
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from _migration_support import sql_rows
from aci_protocol import QueuedTurn
from approval_answer_support import (
    NATIVE_A,
    actions,
    approval_row,
    audit_rows,
    grant_check,
    no_wake,
    published,
    still_pending,
    turn_check,
)
from approval_answer_support import selection_case as selection_case
from approver_dm_support import DM_CHANNEL, configured_dm, dm_answer, lapse
from approver_ticket_support import CONNECTOR, OTHER_CONNECTOR
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from curie_api.config import get_settings
from curie_api.crud import approvals as approvals_crud
from curie_api.crud import hosted_connectors
from curie_api.models import HostedConnectorRegistration
from curie_api.resumequeue import resume_event_id
from curie_api.resumereconciler import ResumeReconciler
from role_policy_support import run
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.api.tests.test_approver_dm_cross_channel import (
    _create_email_dm_approval,
    _downgrade_to_version_1,
    _set_email_list,
)
from apps.api.tests.test_approver_dm_cross_channel import (
    cross_channel_case as cross_channel_case,
)
from apps.api.tests.test_approver_dm_cross_channel import (
    synthetic_provider as synthetic_provider,
)
from apps.api.tests.test_connector_workload_exchange import _sign_proxy_auth
from apps.api.tests.test_http_approval_creation import opened, rows
from apps.api.tests.test_http_approval_resume import CONTEXT_FIELD, with_stores

ISSUER = "urn:curie:installation:2f0c3f8e-6a55-4c1e-9d0b-8b1e7c2a4d60"
URL = "https://testserver/v1/connector-proofs/approval-withdrawal"
CONTINUE = ("continue", "current_authority")
WITHDRAWN_DETAIL = "the request was withdrawn by its requester and can no longer be resolved"


def _public(key: Ed25519PrivateKey) -> str:
    raw = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _register(case: SimpleNamespace, connector: str) -> SimpleNamespace:
    """This agent's hosted registration for ``connector`` with a fresh proxy key."""
    key = Ed25519PrivateKey.generate()
    found: list[HostedConnectorRegistration] = []

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            row = await hosted_connectors.ensure_registration(
                session, tenant_id=uuid.UUID(case.scope["tenant"]),
                agent_id=uuid.UUID(case.scope["agent"]), connector=connector,
            )
            await session.execute(
                update(HostedConnectorRegistration)
                .where(HostedConnectorRegistration.id == row.id)
                .values(proxy_public_key=_public(key))
            )
            await session.commit()
            found.append(row)

    run(body)
    return SimpleNamespace(id=found[0].id, tenant_id=found[0].tenant_id, key=key)


@pytest.fixture
def withdrawal_case(
    cross_channel_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> SimpleNamespace:
    """The cross-channel DM case plus the issuing connector's registration."""
    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", ISSUER)
    get_settings.cache_clear()
    case = cross_channel_case
    configured_dm(case)
    case.access = _register(case, CONNECTOR)
    case.other = _register(case, OTHER_CONNECTOR)
    return case


def _auth(
    registration: SimpleNamespace, *, signed_by: Ed25519PrivateKey | None = None,
) -> dict[str, str]:
    return {
        "X-Curie-Connector-Proxy-Auth": _sign_proxy_auth(
            signed_by or registration.key, issuer=ISSUER,
            tenant_id=str(registration.tenant_id), connector_id=str(registration.id),
        ),
    }


def _body(case: SimpleNamespace, row: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """The ticket identity the connector issued before any card existed."""
    return {
        "tenant_id": case.scope["tenant"], "agent_id": case.scope["agent"],
        "connector": CONNECTOR, "nonce": row["selection_nonce"], **changes,
    }


def withdraw(
    case: SimpleNamespace, row: dict[str, Any], *, registration: SimpleNamespace | None = None,
    url: str = URL, headers: dict[str, str] | None = None, **changes: Any,
) -> Any:
    return case.client.post(
        url, json=_body(case, row, **changes),
        headers=_auth(registration or case.access) if headers is None else headers,
    )


def _pending_count() -> int:
    counts: list[int] = []

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            inventory = await approvals_crud.pending_approval_inventory(session)
        counts.append(sum(count for name, count, _ in inventory if name is not None))

    run(body)
    return counts[0]


def _due_reminders() -> set[str]:
    claimed: list[str] = []

    async def body(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session:
            claimed.extend(
                reminder.approval_id
                for reminder in await approvals_crud.claim_due_reminders(session)
            )

    run(body)
    return set(claimed)


def _remind_now(*rows: dict[str, Any]) -> None:
    for row in rows:
        sql_rows(
            "UPDATE curie.approvals SET remind_every_s = 60, "
            "next_remind_at = now() - interval '1 second' WHERE id = :id",
            {"id": row["id"]},
        )


def _two_requests(case: SimpleNamespace, policy: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """Two pending DM requests for the same resource under answer policy ``policy``."""
    first = _create_email_dm_approval(case)
    second = _create_email_dm_approval(case)
    # The same resource and tool; only the ticket (and its nonce) differs.
    assert (first["granted_tool"], first["selection_arguments_sha256"]) == (
        second["granted_tool"], second["selection_arguments_sha256"],
    )
    assert first["selection_nonce"] != second["selection_nonce"]
    if policy == 1:
        # Version 1 keeps the live caller intersection: an open caller list
        # admits the Slack approver, so the surviving card can still succeed.
        _set_email_list(case, "callers", None)
        first = _downgrade_to_version_1(case, first)
        second = _downgrade_to_version_1(case, second)
    assert (first["answer_policy_version"], second["answer_policy_version"]) == (policy, policy)
    return first, second


def _withdrawn(row_id: Any) -> dict[str, Any]:
    row = approval_row(row_id)
    assert row["status"] == "withdrawn"
    assert (row["resolved_by"], row["resolution_note"], row["next_remind_at"]) == (
        None, None, None,
    )
    assert row["resolved_at"] is not None
    entries = actions(row_id, "withdrawn")
    assert len(entries) == 1, entries
    assert entries[0]["decision"] == "withdrawn"
    assert entries[0]["principal_kind"] is None and entries[0]["authorized"] is True
    assert actions(row_id, "resolved") == []
    return row


@pytest.mark.parametrize("policy", [2, 1], ids=["current-policy", "pre-upgrade-policy"])
def test_withdrawal_settles_exactly_one_of_two_same_resource_requests(
    withdrawal_case: SimpleNamespace, policy: int,
) -> None:
    case = withdrawal_case
    first, second = _two_requests(case, policy)
    _remind_now(first, second)
    pending_before = _pending_count()

    response = withdraw(case, first)

    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    assert response.json()["status"] == "withdrawn"
    row = _withdrawn(first["id"])
    assert _pending_count() == pending_before - 1
    still_pending(second["id"])
    assert actions(second["id"], "withdrawn") == []
    # Reminders stop for the withdrawn request only.
    assert _due_reminders() == {str(second["id"])}

    # The original wait ends once: a platform-authored wake carrying no grant.
    entry = published(case, first["id"])
    turn = QueuedTurn.model_validate_json(entry["payload"])
    assert turn.text.startswith("[approval withdrawn]")
    assert turn.author == "system"
    assert turn_check(case, entry, first["id"]) == CONTINUE
    assert grant_check(case, entry, first["id"]) == ("refuse", "invalid_context")
    assert approval_row(first["id"])["resumed_at"] is not None

    # The old card can neither approve nor reject, and nothing else is woken.
    for decision in ("approved", "rejected"):
        refused = dm_answer(case, first["id"], NATIVE_A, channel=DM_CHANNEL, decision=decision)
        assert refused.status_code == 409, refused.text
        assert refused.json() == {"detail": WITHDRAWN_DETAIL}
    assert approval_row(first["id"]) == row
    assert len(actions(first["id"], "withdrawn")) == 1
    published(case, first["id"])

    # The other card still succeeds and still mints its grant.
    approved = dm_answer(case, second["id"], NATIVE_A, channel=DM_CHANNEL)
    assert approved.status_code == 200, approved.text
    assert approval_row(second["id"])["status"] == "approved"
    other = published(case, second["id"])
    assert grant_check(case, other, second["id"]) == CONTINUE


def test_a_retry_after_a_lost_response_is_idempotent(withdrawal_case: SimpleNamespace) -> None:
    case = withdrawal_case
    first, second = _two_requests(case, 2)

    initial = withdraw(case, first)
    assert initial.status_code == 200, initial.text
    retried = withdraw(case, first)

    assert retried.status_code == 200, retried.text
    assert retried.json() == initial.json()
    _withdrawn(first["id"])
    published(case, first["id"])
    still_pending(second["id"])
    no_wake(case, second["id"])


def _unchanged(case: SimpleNamespace, *rows: dict[str, Any]) -> None:
    for row in rows:
        still_pending(row["id"])
        assert actions(row["id"], "withdrawn") == []
        no_wake(case, row["id"])


def test_refused_withdrawals_leave_both_rows_unchanged(withdrawal_case: SimpleNamespace) -> None:
    case = withdrawal_case
    first, second = _two_requests(case, 2)
    stranger = Ed25519PrivateKey.generate()
    refusals = [
        (withdraw(case, first, url=URL.replace("https://", "http://")), 403, "https_required"),
        (withdraw(case, first, headers={}), 401, "invalid_proxy_auth"),
        (withdraw(case, first, headers=_auth(case.access, signed_by=stranger)), 401,
         "invalid_proxy_auth"),
        # A foreign registration naming the issuing connector, then naming itself.
        (withdraw(case, first, registration=case.other), 403, "binding_mismatch"),
        (withdraw(case, first, registration=case.other, connector=OTHER_CONNECTOR), 404,
         "approval_not_found"),
        (withdraw(case, first, tenant_id=str(uuid.uuid4())), 403, "binding_mismatch"),
        (withdraw(case, first, agent_id=str(uuid.uuid4())), 403, "binding_mismatch"),
        (withdraw(case, first, connector="access-two"), 403, "binding_mismatch"),
        # A request the connector never issued, by the same ticket nonce shape.
        (withdraw(case, first, nonce="A" * 43), 404, "approval_not_found"),
    ]
    for response, code, detail in refusals:
        assert response.status_code == code, response.text
        assert response.json() == {"detail": detail}, response.text
        _unchanged(case, first, second)
    extra = case.client.post(
        URL, json={**_body(case, first), "approval_id": str(first["id"])},
        headers=_auth(case.access),
    )
    assert extra.status_code == 422, extra.text
    _unchanged(case, first, second)

    # The valid neighbor still withdraws exactly the named request.
    assert withdraw(case, second).status_code == 200
    _withdrawn(second["id"])
    _unchanged(case, first)


def test_an_existing_terminal_outcome_is_preserved(withdrawal_case: SimpleNamespace) -> None:
    case = withdrawal_case
    answered, lapsed = _two_requests(case, 2)
    approved = dm_answer(case, answered["id"], NATIVE_A, channel=DM_CHANNEL)
    assert approved.status_code == 200, approved.text

    late = withdraw(case, answered)

    assert late.status_code == 409, late.text
    assert late.json() == {"detail": {"code": "approval_settled", "status": "approved"}}
    assert approval_row(answered["id"])["status"] == "approved"
    assert actions(answered["id"], "withdrawn") == []
    published(case, answered["id"])

    # A deadline that already passed decides the request; withdrawal never overrides it.
    lapse(case, lapsed)
    past = withdraw(case, lapsed)
    assert past.status_code == 409, past.text
    assert past.json() == {"detail": {"code": "approval_settled", "status": "expired"}}
    assert approval_row(lapsed["id"])["status"] == "pending"
    assert actions(lapsed["id"], "withdrawn") == []
    no_wake(case, lapsed["id"])


def test_concurrent_answer_and_withdrawal_have_one_winner(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    contested, _ = _two_requests(case, 2)

    def answer() -> Any:
        return dm_answer(case, contested["id"], NATIVE_A, channel=DM_CHANNEL)

    def withdrawal() -> Any:
        return withdraw(case, contested)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(answer), pool.submit(withdrawal), pool.submit(withdrawal)]
        responses = [future.result() for future in futures]

    answered, *withdrawals = responses
    row = approval_row(contested["id"])
    assert row["status"] in ("approved", "withdrawn"), row
    published(case, contested["id"])
    if row["status"] == "approved":
        assert answered.status_code == 200, answered.text
        assert actions(contested["id"], "withdrawn") == []
        for response in withdrawals:
            assert response.status_code == 409, response.text
            assert response.json()["detail"]["status"] == "approved"
    else:
        assert answered.status_code == 409, answered.text
        assert len(actions(contested["id"], "withdrawn")) == 1
        assert actions(contested["id"], "resolved") == []
        assert [response.status_code for response in withdrawals] == [200, 200]


def test_concurrent_expiry_and_withdrawal_keep_the_expiry(
    withdrawal_case: SimpleNamespace,
) -> None:
    case = withdrawal_case
    lapsed, _ = _two_requests(case, 2)
    lapse(case, lapsed)
    expiry = case.client.app.state.http_approval_expiry
    expired: list[Any] = []

    async def expire() -> None:
        expired.append(await expiry(lapsed["id"]))

    def sweep() -> None:
        case.client.portal.call(expire)

    with ThreadPoolExecutor(max_workers=2) as pool:
        swept = pool.submit(sweep)
        response = pool.submit(lambda: withdraw(case, lapsed)).result()
        swept.result()

    assert response.status_code == 409, response.text
    assert response.json() == {"detail": {"code": "approval_settled", "status": "expired"}}
    assert approval_row(lapsed["id"])["status"] == "expired"
    assert expired and expired[0] is not None
    assert actions(lapsed["id"], "withdrawn") == []
    assert [entry["action"] for entry in audit_rows(lapsed["id"])].count("expired") == 1
    # Once expired, a retry reports the same preserved outcome.
    again = withdraw(case, lapsed)
    assert again.json() == {"detail": {"code": "approval_settled", "status": "expired"}}


def test_a_deadline_that_passes_during_the_lock_wait_keeps_the_expiry(
    withdrawal_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The deadline is judged on the clock read once the row lock is held.

    The row is still pending and before its deadline when the withdrawal
    locates it. The lock wait (a concurrent writer holding the row) ends after
    the deadline, so the withdrawal must report the expiry and change nothing.
    """
    from curie_api import connector_withdrawal

    case = withdrawal_case
    waiting, other = _two_requests(case, 2)
    deadline = approval_row(waiting["id"])["expires_at"]
    clock = [deadline - timedelta(seconds=1)]
    locked = connector_withdrawal._locked

    async def lock_after_the_deadline(*args: Any, **kwargs: Any) -> Any:
        row = await locked(*args, **kwargs)
        clock[0] = deadline + timedelta(seconds=1)
        return row

    monkeypatch.setattr(connector_withdrawal, "_now", lambda: clock[0])
    monkeypatch.setattr(connector_withdrawal, "_locked", lock_after_the_deadline)

    response = withdraw(case, waiting)

    assert response.status_code == 409, response.text
    assert response.json() == {"detail": {"code": "approval_settled", "status": "expired"}}
    still_pending(waiting["id"])
    assert actions(waiting["id"], "withdrawn") == []
    no_wake(case, waiting["id"])
    still_pending(other["id"])


def test_the_request_body_is_closed() -> None:
    from curie_api.schemas.connectors import ApprovalWithdrawalRequest

    schema = ApprovalWithdrawalRequest.model_json_schema()
    assert set(schema["properties"]) == {"tenant_id", "agent_id", "connector", "nonce"}
    assert schema["additionalProperties"] is False
    assert json.dumps(schema).count("approval_id") == 0


def test_a_provenance_only_request_withdraws_by_its_source_ticket(
    selection_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An explicit-users route (ADR 0297) stores the nonce in its source provenance."""
    from apps.api.tests.test_source_ticket_provenance import (
        REVISION,
        answer,
        created,
        register_source,
        sha,
    )

    monkeypatch.setenv("CURIE_CONNECTOR_PROOF_ISSUER", ISSUER)
    get_settings.cache_clear()
    case = selection_case
    register_source(case)
    case.access = _register(case, CONNECTOR)
    first, second = created(case), created(case)
    assert first["selection_nonce"] is None and first["source_provenance"]["nonce"]

    response = case.client.post(
        URL, json=_body(case, first, nonce=first["source_provenance"]["nonce"]),
        headers=_auth(case.access),
    )

    assert response.status_code == 200, response.text
    _withdrawn(first["id"])
    assert actions(first["id"], "withdrawn")[0]["evidence"]["correlation"] == "source"
    acknowledged = {"decision": "approved", "source_revision_sha256": sha(REVISION)}
    refused = answer(case, first, NATIVE_A, acknowledged)
    assert refused.status_code == 409, refused.text
    assert refused.json() == {"detail": WITHDRAWN_DETAIL}
    still_pending(second["id"])
    assert answer(case, second, NATIVE_A, acknowledged).status_code == 200
    assert approval_row(second["id"])["status"] == "approved"


def test_a_withdrawal_wake_lost_to_a_restart_reaches_the_turn_once(
    withdrawal_case: SimpleNamespace,
) -> None:
    """#6310: the commit survives a lost wake; the reconciler delivers it exactly once.

    The withdrawal commits, then the process dies before its wake reaches the
    stream (the enqueue raises). After the restart one reconciler pass publishes
    the withdrawal turn, which the original invoker may still read but which
    carries no grant; later passes and a connector retry publish nothing more.
    No status notification is configured anywhere.
    """
    case = withdrawal_case
    row, _ = _two_requests(case, 2)
    queue = case.client.app.state.resume_queue

    async def crashed(*_: Any, **__: Any) -> str:
        raise ConnectionError("process stopped before the wake reached the stream")

    original = queue.enqueue_approval
    queue.enqueue_approval = crashed
    try:
        response = withdraw(case, row)
    finally:
        queue.enqueue_approval = original
    assert response.status_code == 200, response.text
    committed = rows(row["dedupe_key"])[0]
    assert (committed["status"], committed["resumed_at"]) == ("withdrawn", None)
    assert all(
        QueuedTurn.model_validate_json(fields["payload"]).event_id != resume_event_id(row["id"])
        for _, fields in case.valkey.xrange(case.stream) if "payload" in fields
    )

    passes: list[int] = []

    async def restarted(stores: SimpleNamespace) -> None:
        """A fresh process: its own stores, the production reconciler."""
        reconciler = ResumeReconciler(
            stores.factory, stores.queue, interval_seconds=1, grace_seconds=0, batch_limit=10,
        )
        passes.append(await reconciler.reconcile_once())
        passes.append(await reconciler.reconcile_once())

    entries = with_stores(case, restarted)
    assert passes == [1, 0]
    assert len(entries) == 1, entries
    fields = entries[0][1]
    turn = QueuedTurn.model_validate_json(fields["payload"])
    assert turn.event_id == resume_event_id(row["id"])
    assert turn.text.startswith("[approval withdrawn]") and turn.author == "system"
    context = _resume_context_for(case, row, fields[CONTEXT_FIELD])
    assert context.status == "withdrawn"
    settled = rows(row["dedupe_key"])[0]
    assert settled["resumed_at"] is not None

    entry = dict(fields)
    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == ("refuse", "invalid_context")

    # A connector retry after the restart reports the same outcome and wakes nothing.
    retried = withdraw(case, row)
    assert retried.status_code == 200, retried.text
    assert retried.json() == response.json()
    assert rows(row["dedupe_key"])[0]["resumed_at"] == settled["resumed_at"]
    assert all(
        QueuedTurn.model_validate_json(fields["payload"]).event_id != resume_event_id(row["id"])
        for _, fields in case.valkey.xrange(case.stream) if "payload" in fields
    )


def test_a_wake_appended_before_a_restart_lost_its_mark_is_one_event(
    withdrawal_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#6310: the wake reached the stream, then the process died before ``resumed_at``.

    The reconciler cannot tell that wake from a lost one, so after the restart
    it appends the withdrawal turn again, as it does for an answer or an expiry
    in the same window. Both copies carry the one deterministic resume event id
    for this approval, which is what the worker claims and marks done, so the
    suspended turn runs once (``apps/worker/tests/test_connector_withdrawal_resume.py``
    delivers both copies). The owed resume is then settled and nothing more is
    appended.
    """
    from curie_api import connector_withdrawal

    case = withdrawal_case
    row, other = _two_requests(case, 2)

    async def died_before_the_mark(*_: Any, **__: Any) -> None:
        raise ConnectionError("process stopped before resumed_at committed")

    with monkeypatch.context() as patch:
        patch.setattr(
            connector_withdrawal.approvals_crud, "mark_approval_resumed", died_before_the_mark,
        )
        response = withdraw(case, row)
    assert response.status_code == 200, response.text
    first = published(case, row["id"])
    assert rows(row["dedupe_key"])[0]["resumed_at"] is None

    passes: list[int] = []

    async def restarted(stores: SimpleNamespace) -> None:
        reconciler = ResumeReconciler(
            stores.factory, stores.queue, interval_seconds=1, grace_seconds=0, batch_limit=10,
        )
        passes.append(await reconciler.reconcile_once())
        passes.append(await reconciler.reconcile_once())

    entries = with_stores(case, restarted)
    assert passes == [1, 0]
    assert len(entries) == 1, entries
    copies = [QueuedTurn.model_validate_json(f["payload"]) for f in (first, entries[0][1])]
    assert {turn.event_id for turn in copies} == {resume_event_id(row["id"])}
    assert all(turn.text.startswith("[approval withdrawn]") for turn in copies)
    assert rows(row["dedupe_key"])[0]["resumed_at"] is not None
    no_wake(case, other["id"])


def _resume_context_for(case: SimpleNamespace, row: dict[str, Any], token: str) -> Any:
    """Open a resume capsule with the cross-channel case's context key."""
    module, ring, _ = opened(case, row)
    value = module.open_resume_context(token, ring)
    assert isinstance(value, module.ResumeContextV1), value
    return value
