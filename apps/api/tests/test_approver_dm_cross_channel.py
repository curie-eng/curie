"""Cross-channel approver-DM answers from an email-admitted origin binding.

An approval created from an email-admitted channel binding whose allow lists
admit requesters and approvers by email, and routed to a Slack approver's
registered DM (ADR 0272), keeps ADR 0306 binding admission intact: under answer
policy version 2, the Slack approver's verified identity-provider email is
resolved server-side and matched against the originating binding's
``allowed_approvers`` at answer time and on every resume check, failing closed
when no verified email resolves, when it is not listed, or when
``allowed_approvers`` is empty. Pending version 1 rows retain the live caller
intersection unchanged.

Every request goes through the real ingress, creation, card-registration,
resolve, approved-resume publication, turn-authority, and approval-grant
boundaries against the synthetic TLS directory, Postgres, and Valkey.
Synthetic, reserved example values only.
"""

from __future__ import annotations

import copy
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
import redis
from _migration_support import sql_rows
from aci_protocol import QueuedTurn
from approval_answer_support import (
    EQUALITY,
    EXCLUSION,
    HUMANS,
    NATIVE_A,
    NATIVE_ALIAS,
    NATIVE_B,
    SELECTION,
    UNRESOLVED,
    actions,
    approval_row,
    default_roster,
    grant_check,
    one_more_resume_refusal,
    person,
    published,
    republish,
    requester,
    resume_refusals,
    turn_check,
)
from approval_answer_support import synthetic_provider as synthetic_provider
from approver_dm_support import (
    ARGS,
    DM_CHANNEL,
    OTHER_DM_CHANNEL,
    SELECTION_FIELDS,
    account,
    add_receivers,
    card_body,
    card_registered,
    configured_dm,
    create,
    dm_answer,
    dm_created,
    dm_routes,
    expected_delivery,
    no_effect,
    post_card,
    selected,
    unauthenticated,
    write_dm,
)
from approver_ticket_support import (
    APPROVER_A,
    APPROVER_B,
    CEILING_FILTER,
    REQUESTER,
    ROUTE,
    carried,
    dynamic_request,
    prepare,
    registration,
    selector_key,
    set_approver_role,
    surface_entry,
    ticket_payload,
)
from curie_api.config import get_settings
from curie_api.identity.http_credential_registry import build_provider_credential_registry
from curie_api.identity.http_transport import HttpIdentityClient, ProviderBearer
from curie_api.main import create_app
from curie_api.models import AgentChannel
from fastapi.testclient import TestClient
from role_policy_support import run
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from apps.api.tests import test_http_email_receivers as email_receivers
from apps.api.tests import test_http_invocation_membership as membership
from apps.api.tests.test_http_approval_creation import (
    RECORD_FIELDS,
    canonical,
    digest,
    opened,
    rows,
)
from apps.api.tests.test_http_approval_grants import write as write_approval
from apps.api.tests.test_http_email_approvals import email_answer

EMAIL_SENDER = email_receivers.SENDER
OTHER_EMAIL = email_receivers.OTHER_SENDER
APPROVER_EMAIL = "approver-a@example.com"
ERROR_EMAIL = "broken@example.com"
UNTRUSTED_DOMAIN_EMAIL = "approver-a@other.example.com"
CONTINUE = ("continue", "current_authority")
REFUSE = ("refuse", "caller_not_allowed")
UNAVAILABLE = ("unavailable", "authority_unavailable")


def _email_dm_runtime(email: dict[str, Any]) -> Any:
    """Operator runtime with both the Slack DM receivers and the originating email receiver."""
    module = email_receivers._email_api()
    slack = email["slack"]
    providers = build_provider_credential_registry(
        ((slack["configuration"], ProviderBearer(membership.BEARER)),)
    )
    slack_receivers = tuple(
        (
            module.ReceiverRegistrationV1(
                schema_version=1,
                receiver_id=slack[name]["receiver_id"],
                generation=1,
                tenant_id=slack["tenant"],
                channel_identity_id=slack[name]["identity"],
                channel_identity_name=slack[name]["adapter"],
                provider_installation_id=slack[name]["installation"],
                namespace=slack[name]["namespace"],
                installation_account=slack[name]["account"],
                bot_user_id="U0EXAMPLEBOT",
                binding_ids=slack[name].get("binding_ids", (slack["binding"],)),
                human_native_ids=HUMANS,
            ),
            slack[name]["receiver_key"],
        )
        for name in ("main", "other", "foreign", "detached")
    )
    return module.build_http_invocation_runtime(
        providers,
        slack_receivers,
        (("synthetic-context", 1, slack["context_key"]),),
        signing_key=("synthetic-context", 1),
        email_receivers=(
            (email_receivers._registration(module, email), email_receivers.EMAIL_KEY),
        ),
    )


def _submit_email_turn(case: SimpleNamespace, *, author: str = EMAIL_SENDER) -> SimpleNamespace:
    """Enqueue one fresh email-origin turn without bumping the binding generation."""
    before = len(case.valkey.xrange(case.stream))
    body = email_receivers._body(author=author)
    posted = email_receivers._post(
        case.client, case.email_token, body, email_receivers._proof(case.email, body),
    )
    assert posted.status_code == 200, posted.text
    entries = case.valkey.xrange(case.stream)[before:]
    assert len(entries) == 1
    fields = entries[0][1]
    from curie_internal import identity_context as codec

    ring = codec.build_identity_keyring(
        "context", (("synthetic-context", 1, case.scope["context_key"]),),
    )
    context = codec.open_invocation_context(fields["curie_identity_context_v1"], ring)
    assert isinstance(context, codec.InvocationContextV1)
    assert context.scope.provider == "email"
    return SimpleNamespace(
        client=case.client,
        scope=case.scope,
        capsule=fields["curie_identity_context_v1"],
        context=context,
        payload=fields["payload"],
        entries=entries,
    )


def _set_email_list(case: SimpleNamespace, name: str, ids: list[str] | None) -> None:
    """Write ``allowed_callers`` or ``allowed_approvers`` on the originating email binding."""
    response = case.client.put(
        f"/agents/{case.scope['agent']}/channels/{name}",
        params={
            "kind": "email",
            "address": case.email["address"],
            "adapter": case.email["adapter"],
        },
        headers={"X-API-Key": get_settings().api_key},
        json={f"allowed_{name}": ids},
    )
    assert response.status_code == 200, response.text


def _seed_empty_allowed_approvers(case: SimpleNamespace) -> None:
    """Seed an empty ``allowed_approvers`` list directly (write API refuses ``[]``)."""
    sql_rows(
        "UPDATE curie.agent_channels SET allowed_approvers = '[]'::jsonb WHERE id = :id",
        {"id": uuid.UUID(case.email["binding"])},
    )


@pytest.fixture
def cross_channel_case(
    clean_db: None,
    valkey: redis.Redis,
    runs_stream: str,
    synthetic_provider: SimpleNamespace,
) -> Iterator[SimpleNamespace]:
    """Email-origin binding with requester and approver email lists + Slack approver_dm route."""
    provider = synthetic_provider
    provider.roster.update(default_roster())
    provider.roster[EMAIL_SENDER] = requester()
    provider.roster[APPROVER_EMAIL] = person(APPROVER_A, groups=(membership.GROUP,))
    email = email_receivers._email_scope(provider.url)
    slack = email["slack"]
    add_receivers(slack)

    async def restrict_email_binding(factory: async_sessionmaker[AsyncSession]) -> None:
        async with factory() as session, session.begin():
            binding = await session.get(AgentChannel, uuid.UUID(email["binding"]))
            assert binding is not None
            # Requester is admitted by email; approver is listed only in allowed_approvers.
            binding.allowed_callers = [EMAIL_SENDER]
            binding.allowed_approvers = [APPROVER_EMAIL]

    run(restrict_email_binding)
    identity_client = HttpIdentityClient(tls_context=provider.tls)
    try:
        with TestClient(create_app(
            http_identity_runtime=_email_dm_runtime(email),
            http_identity_client=identity_client,
        )) as client:
            email_token = email_receivers._email_credential(client, email)
            case = SimpleNamespace(
                client=client,
                scope=slack,
                email=email,
                email_token=email_token,
                provider=provider,
                valkey=valkey,
                stream=runs_stream,
                key=selector_key(),
            )
            first = _submit_email_turn(case)
            case.capsule = first.capsule
            case.context = first.context
            case.payload = first.payload
            case.entries = first.entries
            case.turn_used = False
            prepare(client, slack)
            yield case
        assert identity_client.close_status().state == "closed"
    finally:
        email_receivers._cleanup(valkey, email)


def _create_email_dm_approval(
    case: SimpleNamespace,
    *,
    approver_subject: str = APPROVER_A,
    approver_native: str = NATIVE_A,
    receiver: str = "main",
    channel: str = DM_CHANNEL,
) -> dict[str, Any]:
    """Create and register one email-origin approver_dm approval for ``approver_subject``."""
    turn = case if not case.turn_used else _submit_email_turn(case)
    case.turn_used = True
    payload = ticket_payload(case, ARGS)
    payload["approvers"] = [
        selected(case, approver_subject, account(case.scope[receiver], approver_native)),
    ]
    request = dynamic_request(turn, carried(case, ARGS, payload=payload))
    request["approval"]["card_channel"] = None
    response = create(case.client, request)
    dm_created(
        response, request, expected_delivery(case.scope[receiver], native=approver_native),
    )
    found = rows(request["approval"]["dedupe_key"])
    assert len(found) == 1, found
    row = found[0]
    assert row["reply_kind"] == "email" and row["card_channel"] is None
    registration_body = card_body(
        request,
        row["id"],
        card_identity=case.scope[receiver]["adapter"],
        channel=channel,
        recipient=approver_native,
    )
    card_registered(
        post_card(case.client, row["id"], registration_body),
        registration_body,
        channel=channel,
    )
    registered = rows(request["approval"]["dedupe_key"])
    assert len(registered) == 1 and registered[0]["card_channel"] == channel, registered
    return registered[0]


def _configure_dm_route(
    case: SimpleNamespace,
    *,
    users: list[str] | None = None,
    key: Any = None,
    key_id: str | None = None,
) -> None:
    """Update the dynamic approver_dm route with optional ceiling or selector key changes."""
    scope = case.scope
    ticketed = registration(
        key or case.key,
        scope["role_version"],
        users=users,
        **({"key_id": key_id} if key_id is not None else {}),
    )
    routes = dm_routes(scope, case.key)
    routes[ROUTE]["approver_ticket"] = ticketed
    response = write_dm(case.client, scope, routes)
    assert response.status_code == 200, response.text


def _downgrade_to_version_1(case: SimpleNamespace, row: dict[str, Any]) -> dict[str, Any]:
    """Project a pending row as a version 1 seal created before migration 0211."""
    module, ring, capsule = opened(case, row)
    fields = tuple(
        key for key in RECORD_FIELDS + SELECTION_FIELDS
        if key not in ("answer_policy_version", "note_admitted")
    )
    old = {key: row[key] for key in fields}
    updated = capsule.model_copy(update={"approval_record_sha256": digest(canonical(old))})
    write_approval(str(row["id"]), {
        "answer_policy_version": 1,
        "identity_context": module.seal_approval_context(updated, ring),
    })
    stored = approval_row(row["id"])
    assert stored["answer_policy_version"] == 1
    return dict(stored)


def test_cross_channel_email_origin_dm_approver_succeeds_and_resumes(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Verified email match admits v2 DM approver through resume; v1 stays refused."""
    case = cross_channel_case
    configured_dm(case)

    # The approver still cannot invoke the agent on the originating email channel.
    approver_body = email_receivers._body(author=APPROVER_EMAIL)
    denied_invoke = email_receivers._post(
        case.client, case.email_token, approver_body,
        email_receivers._proof(case.email, approver_body),
    )
    assert denied_invoke.status_code == 403, denied_invoke.text
    assert denied_invoke.json() == {"detail": "caller_not_allowed"}

    # Version 2 approval on a restricted email binding whose allowed_approvers lists
    # the selected Slack approver's verified email succeeds and resumes.
    row = _create_email_dm_approval(case)
    assert row["answer_policy_version"] == 2
    response = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert response.status_code == 200, response.text
    assert (response.json()["status"], response.json()["resolved_by"]) == ("approved", NATIVE_A)
    stored = approval_row(row["id"])
    assert (stored["status"], stored["resolved_by"], stored["card_channel"]) == (
        "approved", NATIVE_A, DM_CHANNEL,
    )
    resolved = actions(row["id"], "resolved")
    assert len(resolved) == 1, resolved
    selection = resolved[0]["evidence"]["selection"]
    assert selection["kind"] == SELECTION
    assert selection[EQUALITY] is False and selection[EXCLUSION] is True

    entry = published(case, row["id"])
    resumed = QueuedTurn.model_validate_json(entry["payload"])
    assert resumed.reply_handle is not None and resumed.reply_handle.kind == "email"
    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == CONTINUE

    # Revoking the approver's email from allowed_approvers after approval refuses resume.
    _set_email_list(case, "approvers", [EMAIL_SENDER])
    assert turn_check(case, entry, row["id"]) == REFUSE
    assert grant_check(case, entry, row["id"]) == REFUSE
    assert republish(case, row["id"]) == "caller_not_allowed"

    _seed_empty_allowed_approvers(case)
    assert turn_check(case, entry, row["id"]) == REFUSE
    assert grant_check(case, entry, row["id"]) == REFUSE
    assert republish(case, row["id"]) == "caller_not_allowed"

    # Revoking the verified email in the identity provider after approval also refuses resume.
    _set_email_list(case, "approvers", [APPROVER_EMAIL])
    saved_email = copy.deepcopy(case.provider.roster[APPROVER_EMAIL])
    try:
        case.provider.roster[APPROVER_EMAIL] = dict(UNRESOLVED)
        assert turn_check(case, entry, row["id"]) == REFUSE
        assert grant_check(case, entry, row["id"]) == REFUSE
        assert republish(case, row["id"]) == "caller_not_allowed"
    finally:
        case.provider.roster[APPROVER_EMAIL] = saved_email

    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == CONTINUE

    # Pending version 1 approval keeps the live caller intersection unchanged and refuses.
    _set_email_list(case, "callers", [EMAIL_SENDER, APPROVER_EMAIL])
    v1_row = _downgrade_to_version_1(case, _create_email_dm_approval(case))
    v1_response = dm_answer(case, v1_row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert v1_response.status_code == 403, v1_response.text
    assert v1_response.json() == {"detail": "caller_not_allowed"}
    no_effect(case, v1_row["id"], card_channel=DM_CHANNEL)


def test_cross_channel_dm_refuses_when_allowed_approvers_excludes_email_empty_or_unverified(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Gate fails closed when allowed_approvers excludes the email, is empty, or is unverified."""
    case = cross_channel_case
    configured_dm(case)
    row = _create_email_dm_approval(case)

    # 1. allowed_approvers excludes the selected approver's email.
    _set_email_list(case, "approvers", [EMAIL_SENDER])
    excluded = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert excluded.status_code == 403, excluded.text
    assert excluded.json() == {"detail": "caller_not_allowed"}
    no_effect(case, row["id"], card_channel=DM_CHANNEL)

    # 2. allowed_approvers is empty (seeded in storage).
    _seed_empty_allowed_approvers(case)
    empty = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert empty.status_code == 403, empty.text
    assert empty.json() == {"detail": "caller_not_allowed"}
    no_effect(case, row["id"], card_channel=DM_CHANNEL)

    # 3. allowed_approvers lists an email outside the receiver's trusted domains.
    # Map the untrusted-domain email to APPROVER_A so removing the domain filter fails this test.
    case.provider.roster[UNTRUSTED_DOMAIN_EMAIL] = person(
        APPROVER_A, groups=(membership.GROUP,),
    )
    _set_email_list(case, "approvers", [UNTRUSTED_DOMAIN_EMAIL])
    untrusted = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert untrusted.status_code == 403, untrusted.text
    assert untrusted.json() == {"detail": "caller_not_allowed"}
    no_effect(case, row["id"], card_channel=DM_CHANNEL)

    # 4. allowed_approvers lists the approver's email, but no verified email resolves for them.
    _set_email_list(case, "approvers", [APPROVER_EMAIL])
    saved_email = copy.deepcopy(case.provider.roster[APPROVER_EMAIL])
    try:
        case.provider.roster[APPROVER_EMAIL] = dict(UNRESOLVED)
        unresolved = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
        assert unresolved.status_code == 403, unresolved.text
        assert unresolved.json() == {"detail": "caller_not_allowed"}
        no_effect(case, row["id"], card_channel=DM_CHANNEL)

        # 5. The listed email resolves to a different canonical person.
        case.provider.roster[APPROVER_EMAIL] = person(APPROVER_B, groups=(membership.GROUP,))
        wrong_person = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
        assert wrong_person.status_code == 403, wrong_person.text
        assert wrong_person.json() == {"detail": "caller_not_allowed"}
        no_effect(case, row["id"], card_channel=DM_CHANNEL)
    finally:
        case.provider.roster[APPROVER_EMAIL] = saved_email

    # Liveness: once the verified email resolves to the selected approver and is listed, approve.
    ok = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert ok.status_code == 200, ok.text
    entry = published(case, row["id"])
    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == CONTINUE

    # Open allowed_approvers (null) adds no binding restriction under ADR 0306.
    _set_email_list(case, "approvers", None)
    open_row = _create_email_dm_approval(case)
    open_ok = dm_answer(case, open_row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert open_ok.status_code == 200, open_ok.text
    open_entry = published(case, open_row["id"])
    assert turn_check(case, open_entry, open_row["id"]) == CONTINUE


def test_cross_channel_dm_email_probe_skips_errors_and_enforces_deadline(
    cross_channel_case: SimpleNamespace, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """One erroring candidate does not block a matching entry; all-error or timeout returns 503."""
    from curie_api.identity import http_approval_answer

    case = cross_channel_case
    # groups=None produces an invalid lookup observation (FactsRefusal -> unavailable).
    case.provider.roster[ERROR_EMAIL] = person(APPROVER_B, groups=None)
    configured_dm(case)

    # 1. One erroring entry plus one matching entry admits and resumes.
    _set_email_list(case, "approvers", [ERROR_EMAIL, APPROVER_EMAIL])
    row = _create_email_dm_approval(case)
    ok = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert ok.status_code == 200, ok.text
    entry = published(case, row["id"])
    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == CONTINUE

    # 2. All erroring entries fail closed with 503 at resume and at answer.
    _set_email_list(case, "approvers", [ERROR_EMAIL])
    assert turn_check(case, entry, row["id"]) == UNAVAILABLE
    assert grant_check(case, entry, row["id"]) == UNAVAILABLE
    assert republish(case, row["id"]) == "authority_unavailable"

    err_row = _create_email_dm_approval(case)
    all_err = dm_answer(case, err_row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert all_err.status_code == 503, all_err.text
    assert all_err.json() == {"detail": "authority_unavailable"}
    no_effect(case, err_row["id"], card_channel=DM_CHANNEL)

    # 3. Exceeding the overall probe deadline fails closed with 503.
    _set_email_list(case, "approvers", [APPROVER_EMAIL])
    monkeypatch.setattr(http_approval_answer, "_APPROVER_EMAIL_PROBE_TIMEOUT_S", 0.0)
    timed_out = dm_answer(case, err_row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert timed_out.status_code == 503, timed_out.text
    assert timed_out.json() == {"detail": "authority_unavailable"}
    no_effect(case, err_row["id"], card_channel=DM_CHANNEL)

    # Liveness: restoring the deadline lets the matching entry approve.
    monkeypatch.undo()
    restored = dm_answer(case, err_row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert restored.status_code == 200, restored.text
    restored_entry = published(case, err_row["id"])
    assert turn_check(case, restored_entry, err_row["id"]) == CONTINUE


def test_cross_channel_dm_refuses_non_selected_user_and_wrong_channel_or_thread(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Only the selected DM recipient in the registered DM may answer; email thread refuses."""
    case = cross_channel_case
    configured_dm(case)
    row = _create_email_dm_approval(case)
    case.row = row

    # Non-selected Slack user in the same DM channel kind.
    wrong_user = dm_answer(case, row["id"], NATIVE_B, channel=DM_CHANNEL)
    unauthenticated(case, row["id"], wrong_user, card_channel=DM_CHANNEL)

    # Selected approver answering from a different DM or Slack channel.
    for channel in (OTHER_DM_CHANNEL, case.scope["address"], "C0EXAMPLECOPY"):
        wrong_channel = dm_answer(case, row["id"], NATIVE_A, channel=channel)
        unauthenticated(case, row["id"], wrong_channel, card_channel=DM_CHANNEL)

    # Answering from the originating email thread (even by a requester-admitted email sender).
    body, headers = email_answer(case, actor=EMAIL_SENDER)
    via_email = case.client.post(f"/approvals/{row['id']}/resolve", content=body, headers=headers)
    assert (via_email.status_code, via_email.json()) == (404, {"detail": "approval not found"})
    no_effect(case, row["id"], card_channel=DM_CHANNEL)

    # Liveness: the selected approver in the registered DM succeeds.
    ok = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert ok.status_code == 200, ok.text
    published(case, row["id"])


def test_cross_channel_dm_refuses_requester_self_approval(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Canonical separation excludes the requester even across email and Slack accounts."""
    case = cross_channel_case
    _set_email_list(case, "approvers", [EMAIL_SENDER, APPROVER_EMAIL])
    configured_dm(case)
    row = _create_email_dm_approval(
        case, approver_subject=REQUESTER, approver_native=NATIVE_ALIAS,
    )
    before = len(actions(row["id"], "denied"))
    response = dm_answer(case, row["id"], NATIVE_ALIAS, channel=DM_CHANNEL)
    assert response.status_code == 403, response.text
    assert response.json() == {"detail": "caller_not_allowed"}
    no_effect(case, row["id"], card_channel=DM_CHANNEL)
    denied = actions(row["id"], "denied")
    assert len(denied) == before + 1, denied
    evidence = denied[-1]["evidence"]
    assert evidence["code"] == "separation_requester_excluded"
    assert evidence[EQUALITY] is True and evidence[EXCLUSION] is True

    # Liveness: an eligible rejection by the same actor stops the action.
    rejected = dm_answer(case, row["id"], NATIVE_ALIAS, channel=DM_CHANNEL, decision="rejected")
    assert rejected.status_code == 200, rejected.text
    assert rejected.json()["status"] == "rejected"


def test_cross_channel_dm_refuses_unselected_admitted_actor_and_unresolved_identity(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Unselected actors (even requester-admitted) and unresolved identities fail closed."""
    case = cross_channel_case
    set_approver_role(case.scope, {
        "entries": [*CEILING_FILTER["entries"], surface_entry(case.scope, NATIVE_A)],
    })
    configured_dm(case)
    row = _create_email_dm_approval(case)

    # Actor resolves to a different person who holds the approver role and is
    # admitted on both allowed_callers and allowed_approvers, yet was not selected.
    case.provider.roster[OTHER_EMAIL] = person(APPROVER_B, groups=(membership.GROUP,))
    _set_email_list(case, "callers", [EMAIL_SENDER, OTHER_EMAIL])
    _set_email_list(case, "approvers", [EMAIL_SENDER, OTHER_EMAIL, APPROVER_EMAIL])
    saved_a = copy.deepcopy(case.provider.roster[NATIVE_A])
    try:
        case.provider.roster[NATIVE_A] = person(APPROVER_B, groups=(membership.GROUP,))
        not_selected = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
        assert not_selected.status_code == 403, not_selected.text
        assert not_selected.json() == {"detail": "caller_not_allowed"}
        assert (
            actions(row["id"], "denied")[-1]["evidence"]["code"]
            == "selection_actor_not_selected"
        )
        no_effect(case, row["id"], card_channel=DM_CHANNEL)

        # Unresolvable identity fails closed on a restricted binding and on an open one.
        case.provider.roster[NATIVE_A] = dict(UNRESOLVED)
        unresolved = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
        assert unresolved.status_code == 403, unresolved.text
        assert unresolved.json() == {"detail": "caller_not_allowed"}
        no_effect(case, row["id"], card_channel=DM_CHANNEL)

        _set_email_list(case, "approvers", None)
        unresolved_open = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
        assert unresolved_open.status_code == 403, unresolved_open.text
        assert unresolved_open.json() == {"detail": "caller_not_allowed"}
        assert (
            actions(row["id"], "denied")[-1]["evidence"]["code"]
            == "selection_actor_not_canonical"
        )
        no_effect(case, row["id"], card_channel=DM_CHANNEL)
    finally:
        case.provider.roster[NATIVE_A] = saved_a

    # Unresolvable identity without any raw surface-account entry also fails closed.
    _set_email_list(case, "approvers", [APPROVER_EMAIL])
    set_approver_role(case.scope, CEILING_FILTER)
    case.provider.roster[NATIVE_A] = dict(UNRESOLVED)
    try:
        unresolved_plain = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
        assert unresolved_plain.status_code == 403, unresolved_plain.text
        assert unresolved_plain.json() == {"detail": "caller_not_allowed"}
        no_effect(case, row["id"], card_channel=DM_CHANNEL)
    finally:
        case.provider.roster[NATIVE_A] = saved_a

    # Liveness: restoring the selected identity allows approval.
    ok = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert ok.status_code == 200, ok.text
    published(case, row["id"])


def test_cross_channel_dm_still_enforces_requester_admission_on_origin(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Removing the requester from originating allowed_callers refuses answer and resume."""
    case = cross_channel_case
    configured_dm(case)
    row = _create_email_dm_approval(case)

    _set_email_list(case, "callers", [OTHER_EMAIL])
    denied = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert denied.status_code == 403, denied.text
    assert denied.json() == {"detail": "caller_not_allowed"}
    no_effect(case, row["id"], card_channel=DM_CHANNEL)

    _set_email_list(case, "callers", [EMAIL_SENDER])
    ok = dm_answer(case, row["id"], NATIVE_A, channel=DM_CHANNEL)
    assert ok.status_code == 200, ok.text
    entry = published(case, row["id"])
    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == CONTINUE

    _set_email_list(case, "callers", [OTHER_EMAIL])
    assert turn_check(case, entry, row["id"]) == REFUSE
    assert grant_check(case, entry, row["id"]) == REFUSE
    assert republish(case, row["id"]) == "caller_not_allowed"

    _set_email_list(case, "callers", [EMAIL_SENDER])
    assert turn_check(case, entry, row["id"]) == CONTINUE
    assert grant_check(case, entry, row["id"]) == CONTINUE


def test_cross_channel_dm_resume_reverification_refuses_when_selection_changes(
    cross_channel_case: SimpleNamespace,
) -> None:
    """Resume checks refuse when ceiling, selector key, or canonical identity changes."""
    case = cross_channel_case
    case.provider.roster[OTHER_EMAIL] = person(APPROVER_B, groups=(membership.GROUP,))
    _set_email_list(case, "approvers", [APPROVER_EMAIL, OTHER_EMAIL])
    set_approver_role(case.scope, {
        "entries": [*CEILING_FILTER["entries"], surface_entry(case.scope, NATIVE_A)],
    })
    _configure_dm_route(case, users=[APPROVER_A, APPROVER_B])
    row = _create_email_dm_approval(case)
    approval_id = row["id"]

    ok = dm_answer(case, approval_id, NATIVE_A, channel=DM_CHANNEL)
    assert ok.status_code == 200, ok.text
    entry = published(case, approval_id)
    assert turn_check(case, entry, approval_id) == CONTINUE
    assert grant_check(case, entry, approval_id) == CONTINUE

    # 1. Ceiling narrowed to exclude the answering approver.
    _configure_dm_route(case, users=[APPROVER_B])
    before = len(resume_refusals(approval_id))
    assert turn_check(case, entry, approval_id) == REFUSE
    one_more_resume_refusal(approval_id, before, NATIVE_A, code="selection_actor_outside_ceiling")
    assert grant_check(case, entry, approval_id) == REFUSE
    one_more_resume_refusal(
        approval_id, before + 1, NATIVE_A, code="selection_actor_outside_ceiling",
    )
    assert republish(case, approval_id) == "caller_not_allowed"
    one_more_resume_refusal(
        approval_id, before + 2, NATIVE_A, code="selection_actor_outside_ceiling",
    )

    # 2. Selector key rotated after answer.
    _configure_dm_route(
        case, users=[APPROVER_A, APPROVER_B], key=selector_key(2), key_id="selector-example-2",
    )
    before = len(resume_refusals(approval_id))
    assert turn_check(case, entry, approval_id) == REFUSE
    one_more_resume_refusal(approval_id, before, NATIVE_A, code="selection_key_revoked")
    assert grant_check(case, entry, approval_id) == REFUSE
    one_more_resume_refusal(approval_id, before + 1, NATIVE_A, code="selection_key_revoked")
    assert republish(case, approval_id) == "caller_not_allowed"
    one_more_resume_refusal(approval_id, before + 2, NATIVE_A, code="selection_key_revoked")

    # 3. Canonical identity of the Slack account changes between answer and resume.
    _configure_dm_route(case, users=[APPROVER_A, APPROVER_B])
    saved_a = copy.deepcopy(case.provider.roster[NATIVE_A])
    try:
        case.provider.roster[NATIVE_A] = person(APPROVER_B)
        before = len(resume_refusals(approval_id))
        assert turn_check(case, entry, approval_id) == REFUSE
        one_more_resume_refusal(approval_id, before, NATIVE_A, code="selection_actor_changed")
        assert grant_check(case, entry, approval_id) == REFUSE
        one_more_resume_refusal(approval_id, before + 1, NATIVE_A, code="selection_actor_changed")
        assert republish(case, approval_id) == "caller_not_allowed"
        one_more_resume_refusal(approval_id, before + 2, NATIVE_A, code="selection_actor_changed")
    finally:
        case.provider.roster[NATIVE_A] = saved_a

    # Liveness: once selection and identity are restored, resume checks continue.
    assert republish(case, approval_id) is None
    assert turn_check(case, entry, approval_id) == CONTINUE
    assert grant_check(case, entry, approval_id) == CONTINUE
