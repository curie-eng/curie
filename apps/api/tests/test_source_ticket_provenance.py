"""ADR 0297 run 5: a source-sensitive request carries signed provenance to its answer.

A route registers a ``source_ticket_signer`` beside an explicit
``approvers.users`` list. Creation goes through ``POST
/v1/internal/identity/approvals`` with a real ingress capsule, exactly like the
selector suites; answers go through the real resolve route with
receiver-signed Slack proofs. Every refusal is followed by its admitted
neighbor. Keys, people and revisions are synthetic.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
import uuid
from types import SimpleNamespace
from typing import Any

import pytest
from approval_answer_support import (
    NATIVE_A,
    NATIVE_B,
    NATIVE_OUTSIDER,
    _turn,
    actions,
    answer_headers,
    approval_row,
    still_pending,
)
from approval_answer_support import selection_case as selection_case
from approval_answer_support import synthetic_provider as synthetic_provider
from approver_ticket_support import (
    CONNECTOR,
    KEY_ID,
    LIVE,
    OTHER_ROUTE,
    ROUTE,
    TOOL,
    agent_state,
    api_headers,
    carried,
    create,
    dynamic_request,
    exactly,
    public_key_text,
    readback,
    registration,
    route_map,
    selector_key,
    ticket_payload,
    write_routes,
)
from curie_api import approver_tickets
from curie_api.schemas.approvals import ApprovalResolve, ApprovalRouteBinding
from curie_internal.approver_ticket import (
    TicketError,
    displayed_source_revision,
    parse_ticket,
    sign_ticket,
    unverified_claims,
)
from pydantic import ValidationError
from sqlalchemy.exc import IntegrityError

from apps.api.tests._migration_support import ALEMBIC_DIR, sql_rows
from apps.api.tests.test_http_approval_creation import rows
from apps.api.tests.test_http_approval_legacy_writers import operator_headers

REVISION = "doc-rev-7f3a91c2"
ARGS: dict[str, Any] = {"account": "acct-example-1", "change": {"role": "reader"}, "count": 2}
CONFIG_VERSION = "connector_requester_identity_version"


def signer(key: Any, **changes: Any) -> dict[str, str]:
    return {
        "connector": CONNECTOR,
        "tool": TOOL,
        "key_id": KEY_ID,
        "public_key": public_key_text(key),
        **changes,
    }


def source_routes(case: SimpleNamespace, **binding: Any) -> dict[str, Any]:
    """The owning route with the signer and an explicit users list."""
    routes = route_map(case.scope["address"])
    routes[ROUTE]["approvers"] = {"users": [NATIVE_A, NATIVE_B]}
    routes[ROUTE]["source_ticket_signer"] = signer(case.key)
    routes[ROUTE].update(binding)
    return routes


def register_source(case: SimpleNamespace) -> None:
    response = write_routes(
        case.client,
        case.scope["agent"],
        source_routes(case),
        expected=case.scope["config_version"],
    )
    assert response.status_code == 200, response.text
    case.scope["config_version"] = response.json()[CONFIG_VERSION]


def v2(case: SimpleNamespace, *, flagged: bool = True, **changes: Any) -> dict[str, Any]:
    """Closed ``cat2`` claims for the ingress requester with no signed approvers."""
    turn = case.current
    payload = ticket_payload(
        turn,
        ARGS,
        approvers=(),
        version=2,
        ai_transcribed=flagged,
        source_revision=REVISION if flagged else None,
    )
    payload.update(changes)
    return payload


def source_request(case: SimpleNamespace, payload: dict[str, Any] | None) -> dict[str, Any]:
    turn = _turn(case)
    case.current = SimpleNamespace(scope=case.scope, context=turn.context)
    arguments = (
        dict(ARGS)
        if payload is None
        else carried(
            case,
            ARGS,
            payload=payload if payload else v2(case),
        )
    )
    return dynamic_request(turn, arguments)


def created(case: SimpleNamespace, *, flagged: bool = True) -> dict[str, Any]:
    request = source_request(case, {})
    if not flagged:
        request["approval"]["granted_arguments"] = carried(
            case,
            ARGS,
            payload=v2(case, flagged=False),
        )
    response = create(case.client, request)
    assert response.status_code == 201, response.text
    found = rows(request["approval"]["dedupe_key"])
    assert len(found) == 1, found
    return found[0]


def answer(
    case: SimpleNamespace,
    row: dict[str, Any],
    native: str,
    body: dict[str, Any],
) -> Any:
    raw = json.dumps(body, separators=(",", ":")).encode()
    return case.client.post(
        f"/approvals/{row['id']}/resolve",
        content=raw,
        headers=answer_headers(case, row, native, raw),
    )


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


# --- the codec -------------------------------------------------------------------------


def _claims(**changes: Any) -> dict[str, Any]:
    tenant = str(uuid.uuid4())
    claims: dict[str, Any] = {
        "version": 2,
        "purpose": "approval_request",
        "tenant_id": tenant,
        "agent_id": str(uuid.uuid4()),
        "connector": CONNECTOR,
        "tool": TOOL,
        "route": ROUTE,
        "key_id": KEY_ID,
        "requester": {
            "tenant_id": tenant,
            "issuer": "https://idp.example.test",
            "subject": "synthetic-requester",
        },
        "nonce": "A" * 43,
        "issued_at": 1_700_000_000,
        "expires_at": 1_700_000_300,
        "arguments_sha256": "0" * 64,
        "approvers": [],
        "ai_transcribed": True,
        "source_revision": REVISION,
    }
    claims.update(changes)
    return claims


def test_cat2_round_trips_and_keeps_a_null_revision_on_the_wire() -> None:
    key = selector_key(7)
    flagged = sign_ticket(_claims(), signing_key=key)
    assert flagged.startswith("cat2.")
    parsed = parse_ticket(flagged, public_key=key.verify_key)
    assert (parsed.ai_transcribed, parsed.source_revision) == (True, REVISION)
    assert parsed.flagged_revision == REVISION
    plain = sign_ticket(_claims(ai_transcribed=False, source_revision=None), signing_key=key)
    body = json.loads(__import__("base64").urlsafe_b64decode(plain.split(".")[1] + "=="))
    assert "source_revision" in body and body["source_revision"] is None
    assert parse_ticket(plain, public_key=key.verify_key).flagged_revision is None
    assert displayed_source_revision({"approval_ticket": flagged}) == REVISION
    assert displayed_source_revision({"approval_ticket": plain}) is None


@pytest.mark.parametrize(
    "changes",
    [
        {"source_revision": None},
        {"source_revision": ""},
        {"source_revision": "r" * 257},
        {"ai_transcribed": False},
        {"ai_transcribed": "yes"},
        {
            "approvers": [
                {"tenant_id": str(uuid.uuid4()), "issuer": "i", "subject": f"s{n}"}
                for n in range(17)
            ]
        },
    ],
)
def test_cat2_refuses_an_inconsistent_source_flag(changes: dict[str, Any]) -> None:
    with pytest.raises(TicketError):
        sign_ticket(_claims(**changes), signing_key=selector_key(7))


def test_a_cat1_prefix_cannot_carry_cat2_claims() -> None:
    key = selector_key(7)
    token = sign_ticket(_claims(), signing_key=key)
    _, payload, signature = token.split(".")
    with pytest.raises(TicketError):
        unverified_claims(".".join(("cat1", payload, signature)))


# --- the route schema ------------------------------------------------------------------


def test_route_schema_needs_explicit_users_and_refuses_both_registrations() -> None:
    key = selector_key(3)
    base = {"resolution": {"kind": "slack", "address": "C0EXAMPLE"}}
    ok = ApprovalRouteBinding.model_validate(
        {**base, "approvers": {"users": ["U0EXAMPLEA"]}, "source_ticket_signer": signer(key)}
    )
    assert ok.source_ticket_signer is not None
    with pytest.raises(ValidationError):
        ApprovalRouteBinding.model_validate({**base, "source_ticket_signer": signer(key)})
    with pytest.raises(ValidationError):
        ApprovalRouteBinding.model_validate(
            {**base, "approvers": {"group": "S0EXAMPLE"}, "source_ticket_signer": signer(key)}
        )
    with pytest.raises(ValidationError):
        ApprovalRouteBinding.model_validate(
            {
                **base,
                "approvers": {"users": ["U0EXAMPLEA"]},
                "source_ticket_signer": signer(key),
                "approver_ticket": registration(key, 1),
            }
        )
    with pytest.raises(ValidationError):
        ApprovalRouteBinding.model_validate(
            {
                **base,
                "approvers": {"users": ["U0EXAMPLEA"]},
                "source_ticket_signer": signer(key, public_key="not-a-key"),
            }
        )


def test_resolve_body_takes_one_acknowledgement_form() -> None:
    assert (
        ApprovalResolve.model_validate(
            {"decision": "approved", "source_revision": REVISION}
        ).source_revision
        == REVISION
    )
    assert ApprovalResolve.model_validate(
        {"decision": "approved", "source_revision_sha256": sha(REVISION)}
    ).source_revision_sha256 == sha(REVISION)
    for body in (
        {
            "decision": "approved",
            "source_revision": REVISION,
            "source_revision_sha256": sha(REVISION),
        },
        {"decision": "approved", "source_revision_sha256": "ABC"},
        {"decision": "approved", "source_revision": ""},
    ):
        with pytest.raises(ValidationError):
            ApprovalResolve.model_validate(body)


# --- the acknowledgement rule ----------------------------------------------------------


def _row(provenance: Any) -> Any:
    return SimpleNamespace(source_provenance=provenance)


@pytest.mark.parametrize(
    ("provenance", "decision", "revision", "digest", "stored"),
    [
        (
            {"ai_transcribed": True, "source_revision": REVISION},
            "approved",
            REVISION,
            None,
            {"source_revision": REVISION},
        ),
        (
            {"ai_transcribed": True, "source_revision": REVISION},
            "approved",
            None,
            sha(REVISION),
            {"source_revision": REVISION},
        ),
        ({"ai_transcribed": True, "source_revision": REVISION}, "rejected", None, None, None),
        ({"ai_transcribed": False, "source_revision": None}, "approved", None, None, None),
        (None, "approved", None, None, None),
    ],
)
def test_acknowledgement_is_exact_and_only_for_a_flagged_approval(
    provenance: Any,
    decision: str,
    revision: Any,
    digest: Any,
    stored: Any,
) -> None:
    assert (
        approver_tickets.source_acknowledgement(
            _row(provenance),
            decision=decision,
            revision=revision,
            revision_sha256=digest,
        )
        == stored
    )


@pytest.mark.parametrize(
    ("provenance", "revision", "digest"),
    [
        ({"ai_transcribed": True, "source_revision": REVISION}, None, None),
        ({"ai_transcribed": True, "source_revision": REVISION}, REVISION + "x", None),
        ({"ai_transcribed": True, "source_revision": REVISION}, None, sha(REVISION + "x")),
        ({"ai_transcribed": True, "source_revision": ""}, "", None),
        ({"ai_transcribed": "true", "source_revision": REVISION}, REVISION, None),
        ("not a snapshot", REVISION, None),
    ],
)
def test_a_missing_wrong_or_malformed_acknowledgement_refuses(
    provenance: Any,
    revision: Any,
    digest: Any,
) -> None:
    with pytest.raises(approver_tickets.ApproverTicketRefusal) as refusal:
        approver_tickets.source_acknowledgement(
            _row(provenance),
            decision="approved",
            revision=revision,
            revision_sha256=digest,
        )
    assert (refusal.value.status, refusal.value.code) == (403, "source_ack_required")


# --- registration through the operator write --------------------------------------------


def test_the_operator_registers_reads_back_and_cannot_hold_a_pair_twice(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    agent = case.scope["agent"]
    unversioned = write_routes(case.client, agent, source_routes(case))
    assert unversioned.status_code != 200, unversioned.text
    both = source_routes(case)
    both["ops_review"]["approver_ticket"] = registration(case.key, case.scope["role_version"])
    both["ops_review"]["approvers"] = None
    conflict = write_routes(case.client, agent, both, expected=case.scope["config_version"])
    assert conflict.status_code in (409, 422), conflict.text
    assert "source_ticket_signer" not in json.dumps(agent_state(agent)["approval_routes"])
    register_source(case)
    stored = readback(case.client, agent)["approval_routes"][ROUTE]
    assert stored["source_ticket_signer"] == signer(case.key)
    assert "approver_ticket" not in stored


# --- creation ---------------------------------------------------------------------------


def test_a_flagged_ticket_creates_one_row_with_its_provenance_snapshot(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    row = created(case)
    assert row["selection_mode"] == "ordinary"
    provenance = row["source_provenance"]
    assert provenance["registration"] == "source_ticket_signer"
    assert (provenance["route"], provenance["connector"], provenance["tool"]) == (
        ROUTE,
        CONNECTOR,
        TOOL,
    )
    assert (provenance["ai_transcribed"], provenance["source_revision"]) == (True, REVISION)
    assert provenance["key_id"] == KEY_ID
    audits = actions(row["id"], "created")
    assert len(audits) == 1 and audits[0]["evidence"]["kind"] == "source_ticket_provenance"
    assert audits[0]["evidence"]["source_revision_sha256"] == sha(REVISION)
    assert row["granted_arguments"]["approval_ticket"] not in json.dumps(audits, default=str)
    listed = case.client.get(
        "/approvals",
        params={"agent_id": case.scope["agent"]},
        headers=api_headers(),
    )
    assert listed.status_code == 200, listed.text
    (shown,) = [item for item in listed.json() if item["id"] == str(row["id"])]
    assert shown["source_revision"] == REVISION


@pytest.mark.parametrize(
    ("payload", "status", "code"),
    [
        ({"approvers": "selected"}, 422, "approval_ticket_approvers_not_empty"),
        ({"version": 1}, 422, "approval_ticket_version_unsupported"),
        (None, 409, "approval_ticket_required"),
        ({"source_revision": "doc-other"}, 422, "approval_ticket_invalid_ticket"),
    ],
)
def test_creation_refuses_signed_approvers_a_cat1_ticket_and_stripped_or_altered_provenance(
    selection_case: SimpleNamespace,
    payload: Any,
    status: int,
    code: str,
) -> None:
    case = selection_case
    register_source(case)
    request = source_request(case, {})
    if payload is None:
        request["approval"]["granted_arguments"] = dict(ARGS)
    elif payload.get("approvers") == "selected":
        claims = v2(case)
        claims["approvers"] = [
            {
                "tenant_id": case.scope["tenant"],
                "issuer": case.current.context.canonical.issuer,
                "subject": "SyntheticApproverA",
            }
        ]
        request["approval"]["granted_arguments"] = carried(case, ARGS, payload=claims)
    elif payload.get("version") == 1:
        claims = v2(case)
        for name in ("ai_transcribed", "source_revision"):
            claims.pop(name)
        claims["version"] = 1
        claims["approvers"] = [
            {
                "tenant_id": case.scope["tenant"],
                "issuer": case.current.context.canonical.issuer,
                "subject": "SyntheticApproverA",
            }
        ]
        request["approval"]["granted_arguments"] = carried(case, ARGS, payload=claims)
    else:
        token = carried(case, ARGS, payload=v2(case))["approval_ticket"]
        prefix, body, signature = token.split(".")
        raw = __import__("base64").urlsafe_b64decode(body + "=" * (-len(body) % 4))
        claims = json.loads(raw)
        claims.update(payload)
        forged = (
            __import__("base64")
            .urlsafe_b64encode(json.dumps(claims, sort_keys=True, separators=(",", ":")).encode())
            .rstrip(b"=")
            .decode()
        )
        request["approval"]["granted_arguments"] = {
            **ARGS,
            "approval_ticket": ".".join((prefix, forged, signature)),
        }
    exactly(create(case.client, request), status, code)
    assert rows(request["approval"]["dedupe_key"]) == []
    created(case)


# --- answers ----------------------------------------------------------------------------


def test_a_slack_answer_needs_the_exact_revision_digest(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    row = created(case)
    for body in (
        {"decision": "approved"},
        {"decision": "approved", "source_revision_sha256": sha("doc-other")},
    ):
        refused = answer(case, row, NATIVE_A, body)
        assert refused.status_code == 403, refused.text
        assert refused.json() == {"detail": "source_ack_required"}
        still_pending(row["id"])
    ok = answer(
        case, row, NATIVE_A, {"decision": "approved", "source_revision_sha256": sha(REVISION)}
    )
    assert ok.status_code == 200, ok.text
    stored = approval_row(row["id"])
    assert stored["status"] == "approved"
    assert stored["proof_source_ack"] == {"source_revision": REVISION}


def test_rejection_and_an_unflagged_request_need_no_acknowledgement(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    flagged = created(case)
    rejected = answer(case, flagged, NATIVE_A, {"decision": "rejected"})
    assert rejected.status_code == 200, rejected.text
    assert approval_row(flagged["id"])["proof_source_ack"] is None
    plain = created(case, flagged=False)
    assert plain["source_provenance"]["ai_transcribed"] is False
    approved = answer(case, plain, NATIVE_A, {"decision": "approved"})
    assert approved.status_code == 200, approved.text
    stored = approval_row(plain["id"])
    assert (stored["status"], stored["proof_source_ack"]) == ("approved", None)


def test_the_database_refuses_an_unacknowledged_flagged_approval(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    row = created(case)
    with pytest.raises(IntegrityError):
        sql_rows(
            "UPDATE curie.approvals SET status = 'approved' WHERE id = :id",
            {"id": row["id"]},
        )
    still_pending(row["id"])


def test_the_ack_check_needs_a_boolean_flag_and_a_nonempty_string_revision(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    row = created(case)
    for statement in (
        "UPDATE curie.approvals SET status = 'approved', "
        'proof_source_ack = \'{"source_revision": ""}\'::jsonb, '
        "source_provenance = jsonb_set(source_provenance, '{source_revision}', '\"\"') "
        "WHERE id = :id",
        "UPDATE curie.approvals SET status = 'approved', "
        "proof_source_ack = '{\"source_revision\": 123}'::jsonb, "
        "source_provenance = jsonb_set(source_provenance, '{source_revision}', '123') "
        "WHERE id = :id",
        "UPDATE curie.approvals SET status = 'approved', "
        "source_provenance = jsonb_set(source_provenance, '{ai_transcribed}', '\"false\"') "
        "WHERE id = :id",
    ):
        with pytest.raises(IntegrityError):
            sql_rows(statement, {"id": row["id"]})
        still_pending(row["id"])


def test_the_database_keeps_the_requester_flag_on_while_a_signer_is_registered(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    with pytest.raises(IntegrityError):
        sql_rows(
            "UPDATE curie.agents SET connector_requester_identity = false WHERE id = :id",
            {"id": case.scope["agent"]},
        )
    assert sql_rows(
        "SELECT connector_requester_identity FROM curie.agents WHERE id = :id",
        {"id": case.scope["agent"]},
    ) == [(True,)]


def test_a_route_holding_both_registrations_refuses_creation(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    sql_rows(
        "UPDATE curie.agents SET approval_routes = jsonb_set(approval_routes, "
        "ARRAY[:route, 'approver_ticket'], CAST(:ticket AS jsonb)) WHERE id = :id",
        {
            "id": case.scope["agent"],
            "route": ROUTE,
            "ticket": json.dumps(registration(case.key, case.scope["role_version"])),
        },
    )
    request = source_request(case, {})
    response = create(case.client, request)
    exactly(response, 409, "approver_ticket_state_invalid")
    assert rows(request["approval"]["dedupe_key"]) == []


def _downgrade_0201() -> None:
    """Run revision 0201's downgrade in a transaction that is always rolled back."""
    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext
    from curie_api.config import get_settings
    from sqlalchemy.engine import Connection
    from sqlalchemy.ext.asyncio import create_async_engine

    path = next((ALEMBIC_DIR / "versions").glob("0201_*.py"))
    spec = importlib.util.spec_from_file_location("revision_0201", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def run(conn: Connection) -> None:
        with Operations.context(MigrationContext.configure(conn)):
            module.downgrade()

    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.connect() as conn:
                transaction = await conn.begin()
                try:
                    await conn.run_sync(run)
                finally:
                    await transaction.rollback()
        finally:
            await engine.dispose()

    asyncio.run(go())


def test_the_downgrade_refuses_while_source_provenance_exists(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    with pytest.raises(RuntimeError, match="0 approval.*1 agent"):
        _downgrade_0201()
    row = created(case)
    with pytest.raises(RuntimeError, match="refusing to downgrade below revision 0201"):
        _downgrade_0201()
    assert approval_row(row["id"])["source_provenance"]["source_revision"] == REVISION


def test_a_caller_who_may_not_answer_learns_nothing_about_the_revision(
    selection_case: SimpleNamespace,
) -> None:
    """Authorization is judged before the acknowledgement, for a chat and an operator."""
    case = selection_case
    register_source(case)
    row = created(case)
    wrong = {"decision": "approved", "source_revision_sha256": "0" * 64}
    for body in ({"decision": "approved"}, wrong):
        outsider = answer(case, row, NATIVE_OUTSIDER, body)
        assert outsider.status_code == 403, outsider.text
        assert outsider.json() != {"detail": "source_ack_required"}
    operator = case.client.post(
        f"/approvals/{row['id']}/resolve",
        json={"decision": "approved"},
        headers=operator_headers(),
    )
    assert operator.status_code == 403, operator.text
    assert operator.json() != {"detail": "source_ack_required"}
    still_pending(row["id"])


def test_a_spent_source_ticket_cannot_create_a_second_approval(
    selection_case: SimpleNamespace,
) -> None:
    case = selection_case
    register_source(case)
    first = source_request(case, {})
    assert create(case.client, first).status_code == 201
    second = source_request(case, {})
    second["approval"]["granted_arguments"] = first["approval"]["granted_arguments"]
    exactly(create(case.client, second), 409, "approval_ticket_replayed")
    assert rows(second["approval"]["dedupe_key"]) == []


def test_an_unlisted_operator_on_a_proof_route_learns_nothing_about_the_revision(
    selection_case: SimpleNamespace,
) -> None:
    """The listed owner judges the acknowledgement only after the listed actor."""
    case = selection_case
    response = write_routes(
        case.client,
        case.scope["agent"],
        source_routes(case, proof_required_tools=[LIVE]),
        expected=case.scope["config_version"],
    )
    assert response.status_code == 200, response.text
    case.scope["config_version"] = response.json()[CONFIG_VERSION]
    row = created(case)
    assert row["proof_request"] is not None
    for body in (
        {"decision": "approved"},
        {"decision": "approved", "source_revision": "doc-other"},
    ):
        refused = case.client.post(
            f"/approvals/{row['id']}/resolve", json=body, headers=operator_headers()
        )
        assert refused.status_code == 403, refused.text
        assert refused.json() == {"detail": "identity_policy"}
    still_pending(row["id"])


def test_the_route_lock_refuses_any_creation_while_a_route_holds_both_registrations(
    selection_case: SimpleNamespace,
) -> None:
    """The database backstop, below the API's own strict route read."""
    case = selection_case
    register_source(case)
    row = created(case)
    sql_rows(
        "UPDATE curie.agents SET approval_routes = jsonb_set(approval_routes, "
        "ARRAY[:route, 'approver_ticket'], CAST(:ticket AS jsonb)) WHERE id = :id",
        {
            "id": case.scope["agent"],
            "route": ROUTE,
            "ticket": json.dumps(registration(case.key, case.scope["role_version"])),
        },
    )
    with pytest.raises(IntegrityError, match="approver_ticket_state_invalid"):
        sql_rows(
            "INSERT INTO curie.approvals SELECT (jsonb_populate_record(NULL::curie.approvals, "
            "to_jsonb(a) || jsonb_build_object('id', gen_random_uuid(), 'dedupe_key', "
            "'synthetic-both-' || gen_random_uuid(), 'route', CAST(:other AS text), "
            "'granted_tool', 'mcp__other__read', 'source_provenance', NULL, "
            "'granted_arguments', '{}'::jsonb))).* FROM curie.approvals a WHERE a.id = :id",
            {"id": row["id"], "other": OTHER_ROUTE},
        )
