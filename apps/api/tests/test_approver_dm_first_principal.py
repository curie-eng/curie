"""ADR 0272 decision 1 with ADR 0271 decision 4: a first card for an approver with no principal.

@spec APPROVER-DM-1 REQUEST-APPROVAL-4.

In HTTP identity mode a person's ``principals`` row used to be written only
when they invoked a bot or answered an approval, so a selected approver who
had done neither was refused ``approval_ticket_approver_inactive`` and never
got a card. Creation now records the recipient lookup it already makes, and
only that: the row's issuer, subject, kind and status come from the identity
owner's verified facts, never from the ticket.

Same harness as ``test_approver_dm_creation``: the real internal creation
owner, a real ingress capsule, a signed ticket, the roster TLS directory,
Postgres and Valkey. The selected approvers start with no principal row.
Synthetic, reserved example values only.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
import redis
from _migration_support import sql_dicts
from approval_answer_support import (
    NATIVE_A,
    NATIVE_B,
    NATIVE_OUTSIDER,
    NATIVE_UNRESOLVED,
    default_roster,
    person,
)
from approval_answer_support import synthetic_provider as synthetic_provider
from approver_dm_support import (
    account,
    configured_dm,
    create,
    dm_created,
    dm_queued,
    dm_request,
    expected_delivery,
    nonce_uses,
    refused_creation,
    selected,
)
from approver_ticket_support import (
    APPROVER_A,
    OUTSIDER,
    add_principal,
    prepare,
    selector_key,
)
from principal_adoption_support import ISSUER

from apps.api.tests.test_http_approval_creation import rows


@pytest.fixture
def fresh_dm_case(
    clean_db: None, valkey: redis.Redis, runs_stream: str, synthetic_provider: SimpleNamespace,
) -> Iterator[SimpleNamespace]:
    """``dm_case`` whose selected approvers have no principal row yet.

    @spec APPROVER-DM-1.
    """
    provider = synthetic_provider
    provider.roster.update(default_roster())
    with dm_queued(provider, valkey, runs_stream) as case:
        case.provider, case.valkey, case.stream = provider, valkey, runs_stream
        case.key = selector_key()
        case.turn_used = False
        prepare(case.client, case.scope, principals=())
        yield case


def _principals(case: SimpleNamespace, subject: str) -> list[dict[str, Any]]:
    """Every principal row of the tenant for ``subject``. @spec APPROVER-DM-1."""
    return sql_dicts(
        "SELECT id, idp_issuer, idp_subject, type, status, authorization_version "
        "FROM curie.principals WHERE tenant_id = :tenant AND idp_subject = :subject",
        {"tenant": uuid.UUID(case.scope["tenant"]), "subject": subject},
    )


def _observed(case: SimpleNamespace, principal_id: Any) -> int:
    """``identity.http_principal_observed`` audit rows naming ``principal_id``.

    @spec APPROVER-DM-1.
    """
    found = sql_dicts(
        "SELECT count(*) AS n FROM curie.identity_audit_events WHERE tenant_id = :tenant "
        "AND event_type = 'identity.http_principal_observed' AND principal_id = :principal",
        {"tenant": uuid.UUID(case.scope["tenant"]), "principal": principal_id},
    )
    return int(found[0]["n"])


def test_a_verified_approver_without_a_principal_gets_the_first_card(
    fresh_dm_case: SimpleNamespace,
) -> None:
    """@spec APPROVER-DM-1 REQUEST-APPROVAL-4: no prior bot message needed.

    Approver A has never invoked a bot or answered an approval, so the tenant
    holds no principal for them. The directory proves A's Slack account is A,
    an active human; the creation answers 201 with A's delivery, and A's
    principal now exists exactly as the facts name it, with its lifecycle
    audit. An identical retry stays historical and writes nothing more.
    """
    case = fresh_dm_case
    configured_dm(case)
    assert _principals(case, APPROVER_A) == []
    request, payload = dm_request(case)
    dm_created(create(case.client, request), request, expected_delivery(case.scope["main"]))
    assert nonce_uses(case.scope["agent"], payload["nonce"]) == 1
    stored = _principals(case, APPROVER_A)
    assert len(stored) == 1, stored
    row = stored[0]
    assert (row["idp_issuer"], row["idp_subject"], row["type"], row["status"]) == (
        ISSUER, APPROVER_A, "human", "active",
    ), row
    assert row["authorization_version"] == 1
    assert _observed(case, row["id"]) == 1

    retry = dict(request, request_id=str(uuid.uuid4()))
    dm_created(
        create(case.client, retry), retry, expected_delivery(case.scope["main"]), duplicate=True,
    )
    assert _principals(case, APPROVER_A) == stored
    assert _observed(case, row["id"]) == 1


def test_an_unverified_recipient_account_writes_no_principal_and_no_card(
    fresh_dm_case: SimpleNamespace,
) -> None:
    """@spec APPROVER-DM-1 REQUEST-APPROVAL-4: the ticket's claim alone writes nothing.

    The ticket selects approver A but names a Slack account the directory
    cannot resolve, or one that resolves to approver B. Each refuses
    ``approver_dm_account_unresolved`` with no approval and the nonce unspent,
    and no principal is written for A, nor for B, whose account was looked up
    but never selected. The valid neighbor then creates.
    """
    case = fresh_dm_case
    configured_dm(case)
    main = case.scope["main"]
    for native in (NATIVE_UNRESOLVED, NATIVE_B):
        request, payload = dm_request(case, [selected(case, APPROVER_A, account(main, native))])
        refused_creation(case, request, payload, 422, "approver_dm_account_unresolved")
        assert _principals(case, APPROVER_A) == []
    assert _principals(case, "SyntheticApproverB") == []
    request, _ = dm_request(case)
    dm_created(create(case.client, request), request, expected_delivery(main))
    assert len(_principals(case, APPROVER_A)) == 1


def test_an_inactive_approver_writes_no_principal_and_no_card(
    fresh_dm_case: SimpleNamespace,
) -> None:
    """@spec APPROVER-DM-1 REQUEST-APPROVAL-4: inactive facts never create a principal here.

    The directory reports approver A disabled: the creation refuses
    ``approver_dm_account_unresolved`` and records nothing for A, not even an
    inactive row. Once the directory reports A active the same shape creates.
    """
    case = fresh_dm_case
    configured_dm(case)
    saved = case.provider.roster[NATIVE_A]
    case.provider.roster[NATIVE_A] = person(APPROVER_A, status="disabled")
    try:
        request, payload = dm_request(case)
        refused_creation(case, request, payload, 422, "approver_dm_account_unresolved")
    finally:
        case.provider.roster[NATIVE_A] = saved
    assert _principals(case, APPROVER_A) == []
    request, _ = dm_request(case)
    dm_created(create(case.client, request), request, expected_delivery(case.scope["main"]))


def test_a_verified_person_outside_the_ceiling_keeps_no_principal(
    fresh_dm_case: SimpleNamespace,
) -> None:
    """@spec REQUEST-APPROVAL-4: recording a verified person grants no authority.

    The directory proves the outsider's account, but the outsider is not in
    the route's approver ceiling. The creation still refuses, and because the
    refusal rolls the identity writer back, the outsider's principal is not
    kept either.
    """
    case = fresh_dm_case
    configured_dm(case)
    request, payload = dm_request(
        case, [selected(case, OUTSIDER, account(case.scope["main"], NATIVE_OUTSIDER))],
    )
    refused_creation(case, request, payload, 422, "approval_ticket_outside_ceiling")
    assert _principals(case, OUTSIDER) == []


def test_a_disabled_principal_is_never_reactivated_by_a_creation(
    fresh_dm_case: SimpleNamespace,
) -> None:
    """@spec APPROVER-DM-1 REQUEST-APPROVAL-4: only a missing row is recorded.

    Approver A's stored principal is disabled while the directory reports A
    active. Creation leaves the row untouched and refuses
    ``approval_ticket_approver_inactive`` exactly as before: reactivation still
    needs A's own observation (an invocation or an answer).
    """
    case = fresh_dm_case
    configured_dm(case)
    disabled = add_principal(case.scope["tenant"], APPROVER_A, status="disabled")
    before = _principals(case, APPROVER_A)
    request, payload = dm_request(case)
    refused_creation(case, request, payload, 422, "approval_ticket_approver_inactive")
    assert _principals(case, APPROVER_A) == before
    assert _observed(case, disabled) == 0
    assert rows(request["approval"]["dedupe_key"]) == []
