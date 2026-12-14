"""The neutral reply wire: four events, opaque ids, a strict discriminated union.

T-B1 (ADR-0096 phase 2, plan section 7 / Stream B). The wire shape asserted here
is EB-B1's model list: ``ReplyTarget`` is ``{kind, address, conversation_id,
reply_ref}``, ``reply_ref`` is opaque and adapter-minted (D2), ``TurnCompleted``
carries ``event_id`` (revision 4) because per-``event_id`` idempotency is a wire
contract (EB-B6(e)) and is unimplementable without it, and ``NavAffordance`` is
the wire-owned form of the worker-local ``NavPack`` (finding 16) so navigation is
not silently dropped at the seam.

Sibling of ``test_models.py``: same package, same strictness (``extra="forbid"``),
same explicit-version construction (``OutboundMessage(version="1.0", ...)``).
"""

from __future__ import annotations

import json

import pytest
from channel_protocol import OutboundMessage
from channel_protocol.reply import (
    REPLY_WIRE_VERSION,
    NavAffordance,
    ReplyAck,
    ReplyEvent,
    ReplyPost,
    ReplyTarget,
    ReplyUpdate,
    SettledOutcome,
    TurnCompleted,
    TurnStatus,
)
from channel_protocol.schema_export import render_schema
from pydantic import TypeAdapter, ValidationError

_EVENTS = TypeAdapter(ReplyEvent)


def _target(**overrides: object) -> ReplyTarget:
    base: dict[str, object] = {
        "kind": "email",
        "address": "agent@example.test",
        "conversation_id": "thread-9",
        "reply_ref": "msg_abc123",
    }
    base.update(overrides)
    return ReplyTarget(**base)  # type: ignore[arg-type]


def _round_trip(event: ReplyEvent) -> ReplyEvent:
    """Serialize and re-validate THROUGH the discriminated union.

    Validating the concrete class back would not exercise the discriminator,
    which is the half an adapter actually depends on: it receives JSON and must
    resolve which event it holds from the ``event`` field alone.
    """
    return _EVENTS.validate_json(event.model_dump_json())


def test_turn_status_round_trips() -> None:
    event = TurnStatus(
        version=REPLY_WIRE_VERSION,
        event="turn.status",
        target=_target(),
        status="Working on it",
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, TurnStatus)
    assert decoded == event
    assert decoded.target.address == "agent@example.test"


def test_empty_status_is_the_clear_and_survives_the_wire() -> None:
    # EB-B6(a): the terminal ``finally`` keeps only the shimmer clear, expressed
    # as ``TurnStatus(status="")``. An empty string must therefore be a VALID
    # status and must not be coerced to None or dropped by the serializer, or
    # the caption is stranded on every turn.
    event = TurnStatus(
        version=REPLY_WIRE_VERSION, event="turn.status", target=_target(), status=""
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, TurnStatus)
    assert decoded.status == ""
    assert json.loads(event.model_dump_json())["status"] == ""


def test_reply_update_round_trips_with_text() -> None:
    event = ReplyUpdate(
        version=REPLY_WIRE_VERSION,
        event="reply.update",
        target=_target(),
        text="the streamed answer",
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, ReplyUpdate)
    assert decoded.text == "the streamed answer"
    # The three optional halves are genuinely optional: a streamed reply carries
    # text alone, a settled card carries message+settled, and nav rides either.
    assert decoded.message is None
    assert decoded.settled is None
    assert decoded.nav is None


def test_reply_update_round_trips_with_message_and_settled_outcome() -> None:
    # The neutral form of today's ``SettledCard`` (slack_sink.py:41-54): who
    # asked, what was decided, by whom, with what note. ``decision is None`` is
    # the expiry case (#419); a decision is the resolved case (#1084).
    event = ReplyUpdate(
        version=REPLY_WIRE_VERSION,
        event="reply.update",
        target=_target(),
        message=OutboundMessage(version="1.0", text="Deploy this change?"),
        settled=SettledOutcome(
            requested_by="U9", decision="approved", resolver="U7", note="ship it"
        ),
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, ReplyUpdate)
    assert decoded.message is not None
    assert decoded.message.text == "Deploy this change?"
    assert decoded.settled is not None
    assert decoded.settled.decision == "approved"
    assert decoded.settled.resolver == "U7"


def test_settled_outcome_expiry_form_has_no_decision() -> None:
    outcome = SettledOutcome(requested_by="U9")
    assert outcome.decision is None
    assert outcome.resolver is None


def test_nav_affordance_round_trips() -> None:
    # Finding 16: ``NavPack`` is worker-local (behaviorpacks.py:132-141) and
    # cannot be imported here without inverting the package dependency, so the
    # wire owns ``NavAffordance`` and the worker's sink layer maps into it.
    event = ReplyUpdate(
        version=REPLY_WIRE_VERSION,
        event="reply.update",
        target=_target(),
        text="the streamed answer",
        nav=NavAffordance(label="Home", command="hub"),
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, ReplyUpdate)
    assert decoded.nav == NavAffordance(label="Home", command="hub")


def test_reply_post_round_trips() -> None:
    event = ReplyPost(
        version=REPLY_WIRE_VERSION,
        event="reply.post",
        target=_target(),
        message=OutboundMessage(version="1.0", text="Deploy this change?"),
        requested_by="U9",
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, ReplyPost)
    assert decoded.requested_by == "U9"
    assert decoded.message.text == "Deploy this change?"


def test_turn_completed_round_trips_and_carries_the_event_id() -> None:
    # Revision 4 / EB-B6(e): delivery is at-least-once, so the dedupe key has to
    # BE on the event. Without ``event_id`` an adapter cannot tell a duplicate
    # completion from a second turn in the same conversation, which is exactly
    # the guard today's adapter gets wrong (adapter.py:209-214 keys on the
    # conversation).
    event = TurnCompleted(
        version=REPLY_WIRE_VERSION,
        event="turn.completed",
        target=_target(),
        event_id="chn-7f3-a1b2c3d4e5f60718",
        outcome="delivered",
    )
    decoded = _round_trip(event)
    assert isinstance(decoded, TurnCompleted)
    assert decoded.event_id == "chn-7f3-a1b2c3d4e5f60718"
    assert decoded.outcome == "delivered"


def test_turn_completed_requires_an_event_id() -> None:
    with pytest.raises(ValidationError):
        TurnCompleted(  # type: ignore[call-arg]
            version=REPLY_WIRE_VERSION,
            event="turn.completed",
            target=_target(),
            outcome="delivered",
        )


@pytest.mark.parametrize(
    "outcome", ["delivered", "dropped", "escalated", "awaiting-approval"]
)
def test_every_terminal_outcome_is_on_the_wire(outcome: str) -> None:
    # EB-B1's four outcomes, one per terminal path the kernel actually reaches:
    # a finished turn, a polite drop (_drop_with_message), an escalation
    # (_escalate), and a suspension (_pause_for_approval). A missing member here
    # means a terminal path has no honest value to report.
    event = TurnCompleted(
        version=REPLY_WIRE_VERSION,
        event="turn.completed",
        target=_target(),
        event_id="ev-1",
        outcome=outcome,  # type: ignore[arg-type]
    )
    assert _round_trip(event) == event


def test_an_unmodelled_outcome_is_rejected() -> None:
    with pytest.raises(ValidationError):
        TurnCompleted(
            version=REPLY_WIRE_VERSION,
            event="turn.completed",
            target=_target(),
            event_id="ev-1",
            outcome="finished-ish",  # type: ignore[arg-type]
        )


def test_the_union_rejects_an_unknown_event_name() -> None:
    payload = json.dumps(
        {
            "version": REPLY_WIRE_VERSION,
            "event": "reply.delete",
            "target": _target().model_dump(),
        }
    )
    with pytest.raises(ValidationError):
        _EVENTS.validate_json(payload)


@pytest.mark.parametrize(
    "event_name", ["turn.status", "reply.update", "reply.post", "turn.completed"]
)
def test_the_union_dispatches_on_the_event_discriminator(event_name: str) -> None:
    # The discriminator is what lets an adapter switch on one field instead of
    # trying each model in turn, and it is the reason ``event`` is a Literal on
    # every member rather than a free string.
    bodies: dict[str, dict[str, object]] = {
        "turn.status": {"status": "working"},
        "reply.update": {"text": "hi"},
        "reply.post": {
            "message": OutboundMessage(version="1.0", text="hi").model_dump(),
            "requested_by": "U9",
        },
        "turn.completed": {"event_id": "ev-1", "outcome": "delivered"},
    }
    payload = json.dumps(
        {
            "version": REPLY_WIRE_VERSION,
            "event": event_name,
            "target": _target().model_dump(),
            **bodies[event_name],
        }
    )
    assert _EVENTS.validate_json(payload).event == event_name


def test_an_unmodelled_field_is_rejected() -> None:
    # ``extra="forbid"``, matching ``models.py``'s ``_STRICT``: a producer that
    # invents a field must fail loudly rather than have it silently ignored,
    # which is the ACI's own extra="ignore" hazard (events.py:38-48) that
    # T-A15 makes executable.
    payload = json.dumps(
        {
            "version": REPLY_WIRE_VERSION,
            "event": "reply.update",
            "target": _target().model_dump(),
            "text": "hi",
            "endpoint": "https://attacker.example",
        }
    )
    with pytest.raises(ValidationError):
        _EVENTS.validate_json(payload)


def test_the_target_rejects_an_unmodelled_field() -> None:
    with pytest.raises(ValidationError):
        ReplyTarget(
            kind="email",
            address="a@b.c",
            conversation_id="t-1",
            reply_ref=None,
            adapter="agentmail-sandbox",  # type: ignore[call-arg]
        )


def test_the_event_body_carries_no_route() -> None:
    # EB-B2: ``TargetRoute`` (endpoint + adapter) is a kwarg on ``emit``, never a
    # wire field -- a published event body must not tell an adapter where the
    # platform is sending it, and must never carry the egress credential
    # selector. This is the field-level half of D4.1.
    fields = set(
        ReplyUpdate.model_fields
        | TurnStatus.model_fields
        | ReplyPost.model_fields
        | TurnCompleted.model_fields
    )
    assert "endpoint" not in fields
    assert "adapter" not in fields
    assert "secret" not in fields
    assert "endpoint" not in ReplyTarget.model_fields
    assert "adapter" not in ReplyTarget.model_fields


def test_the_reply_ref_is_optional_and_opaque() -> None:
    # D2: the worker never parses it. A target with no ref at all is valid --
    # that is a post to a conversation that has no placeholder yet.
    assert _target(reply_ref=None).reply_ref is None
    # Nothing Slack-shaped is enforced: an AgentMail message id is as valid as
    # a Slack ts.
    assert _target(reply_ref="1720000000.000200").reply_ref == "1720000000.000200"


def test_the_wire_version_is_pinned_and_required() -> None:
    assert REPLY_WIRE_VERSION == "1.0"
    with pytest.raises(ValidationError):
        TurnStatus(  # type: ignore[call-arg]
            event="turn.status", target=_target(), status="working"
        )


def test_reply_ack_carries_the_adapter_minted_ref() -> None:
    # The ack is how ``reply.post`` returns the new message's handle (today's
    # ``post`` -> ``card_ts``, kernel.py:1313-1319). ``None`` is a legitimate
    # ack from an adapter whose channel has no addressable message id.
    assert ReplyAck(ref="msg_1").ref == "msg_1"
    assert ReplyAck(ref=None).ref is None


def test_the_reply_models_are_exported_in_the_committed_schema() -> None:
    # The drift gate (``test_schema_compat.py``) only sees models listed in
    # ``schema_export._MODELS``, so a new model that is never added there is
    # invisible to it -- the schema would stay "current" while the wire it
    # documents is missing half its surface. This asserts the export, not the
    # drift.
    rendered = json.loads(render_schema())
    defs = rendered.get("$defs", {})
    for name in (
        "ReplyTarget",
        "NavAffordance",
        "SettledOutcome",
        "TurnStatus",
        "ReplyUpdate",
        "ReplyPost",
        "TurnCompleted",
    ):
        assert name in defs, f"{name} is missing from the exported channel-protocol schema"


# --- reply wire 1.6: structured approval_status (ADR 0309) ----------------------

_APPROVAL = "5f0c2a8e-1d7b-4c3e-9a61-2b7f0d4e8c19"
_DELIVERY = "00000000-0000-4000-8000-000000000016"


def _status(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "approval_id": _APPROVAL,
        "approval_state": "pending",
        "sequence": 1,
    }
    base.update(overrides)
    return base


def _body(**fields: object) -> dict[str, object]:
    body: dict[str, object] = {
        "version": "1.6",
        "event": "reply.update",
        "target": _target().model_dump(),
    }
    body.update(fields)
    return body


def _refusal(body: dict[str, object]) -> list[str]:
    with pytest.raises(ValidationError) as caught:
        _EVENTS.validate_python(body)
    return [error["type"] for error in caught.value.errors()]


def test_approval_status_wire_version_is_1_6() -> None:
    from channel_protocol.reply import APPROVAL_STATUS_REPLY_WIRE_VERSION

    assert APPROVAL_STATUS_REPLY_WIRE_VERSION == "1.6"


def test_approval_status_update_models_every_adr_field() -> None:
    from channel_protocol.reply import ApprovalStatusUpdate

    assert list(ApprovalStatusUpdate.model_fields) == [
        "approval_id",
        "request_id",
        "approval_state",
        "grant_state",
        "approver_display_name",
        "resource",
        "level",
        "duration",
        "sequence",
    ]


def test_approval_status_pause_notice_round_trips() -> None:
    event = _EVENTS.validate_python(
        _body(text="Awaiting approval.", pending_approval_id=_APPROVAL, approval_status=_status())
    )
    assert isinstance(event, ReplyUpdate)
    assert event.approval_status is not None
    assert event.approval_status.approval_state == "pending"
    assert _round_trip(event) == event
    assert "delivery_id" not in json.loads(event.model_dump_json())


def test_approval_status_pause_notice_accepts_a_plain_notice() -> None:
    # The plain_notice and text_mode gates extend to 1.6.
    event = _EVENTS.validate_python(
        _body(
            text="Approval requested from an approver.",
            text_mode="plain",
            plain_notice={"before": "Approval requested from an approver."},
            pending_approval_id=_APPROVAL,
            approval_status=_status(),
        )
    )
    assert isinstance(event, ReplyUpdate)
    assert event.text_mode == "plain"


def test_approval_status_only_update_round_trips_with_no_answer_fields() -> None:
    event = _EVENTS.validate_python(
        _body(
            delivery_id=_DELIVERY,
            approval_status=_status(
                approval_state="approved", approver_display_name="Ada Example", sequence=2
            ),
        )
    )
    wire = json.loads(event.model_dump_json())
    assert wire["approval_status"]["approval_state"] == "approved"
    # Every answer field is absent from the body, the reply wire 1.0 ones included.
    assert not {
        "text", "message", "settled", "nav", "progress", "text_mode", "plain_notice",
        "pending_approval_id", "message_mode",
    } & set(wire)
    assert _round_trip(event) == event


@pytest.mark.parametrize("field", ["text", "message", "settled", "nav", "pending_approval_id"])
def test_approval_status_only_update_refuses_an_answer_field_even_as_null(field: str) -> None:
    body = _body(
        delivery_id=_DELIVERY,
        approval_status=_status(approval_state="rejected", sequence=2),
    )
    body[field] = None
    assert "approval_status_not_an_answer" in _refusal(body)


def test_approval_status_grant_state_rides_only_on_approved() -> None:
    event = _EVENTS.validate_python(
        _body(
            delivery_id=_DELIVERY,
            approval_status=_status(approval_state="approved", grant_state="applied", sequence=3),
        )
    )
    assert isinstance(event, ReplyUpdate)
    for state in ("pending", "rejected", "withdrawn", "expired"):
        assert "approval_status_shape" in _refusal(
            _body(
                delivery_id=_DELIVERY,
                approval_status=_status(approval_state=state, grant_state="applied", sequence=2),
            )
        ), state


@pytest.mark.parametrize(
    ("fields", "code"),
    [
        pytest.param(
            {"delivery_id": _DELIVERY, "approval_status": _status(sequence=0)},
            "approval_status_shape",
            id="sequence-zero",
        ),
        pytest.param(
            {
                "text": "x",
                "pending_approval_id": _APPROVAL,
                "delivery_id": _DELIVERY,
                "approval_status": _status(),
            },
            "approval_status_shape",
            id="pause-notice-with-delivery-id",
        ),
        pytest.param(
            {"text": "x", "pending_approval_id": _APPROVAL,
             "approval_status": _status(approval_state="approved")},
            "approval_status_shape",
            id="pause-notice-not-pending",
        ),
        pytest.param(
            {"text": "x", "approval_status": _status()},
            "approval_status_shape",
            id="pause-notice-without-pending-approval-id",
        ),
        pytest.param(
            {"text": "", "pending_approval_id": _APPROVAL, "approval_status": _status()},
            "approval_status_shape",
            id="pause-notice-empty-text",
        ),
        pytest.param(
            {"text": "x", "text_mode": "verbatim", "pending_approval_id": _APPROVAL,
             "approval_status": _status()},
            "approval_status_shape",
            id="pause-notice-verbatim",
        ),
        pytest.param(
            {"approval_status": _status(approval_state="expired", sequence=2)},
            "approval_status_shape",
            id="status-only-without-delivery-id",
        ),
        pytest.param({"text": "x"}, "reply_wire_version", id="1-6-without-approval-status"),
    ],
)
def test_approval_status_shape_refusals(fields: dict[str, object], code: str) -> None:
    assert code in _refusal(_body(**fields))


@pytest.mark.parametrize(
    "extra",
    [
        {"text": "Approved."},
        {"message": {"version": "1.0", "text": "x"}},
        {"settled": {"requested_by": "U1"}},
        {"nav": {"label": "Back", "command": "/back"}},
        {"text_mode": "plain"},
        {"plain_notice": {"before": "x"}},
        {"pending_approval_id": _APPROVAL},
        {"message_mode": "replace"},
    ],
    ids=lambda extra: next(iter(extra)),
)
def test_approval_status_only_update_is_never_an_answer(extra: dict[str, object]) -> None:
    body = _body(
        delivery_id=_DELIVERY,
        approval_status=_status(approval_state="rejected", sequence=2),
        **extra,
    )
    assert "approval_status_not_an_answer" in _refusal(body)


@pytest.mark.parametrize("version", ["1.0", "1.4", "1.5"])
def test_approval_status_requires_reply_wire_1_6(version: str) -> None:
    body = _body(text="Awaiting approval.", approval_status=_status())
    body["version"] = version
    if version == "1.5":
        body["pending_approval_id"] = _APPROVAL
    if version == "1.4":
        body["text_mode"] = "plain"
    assert "reply_wire_version" in _refusal(body)


@pytest.mark.parametrize(
    "body",
    [
        {"event": "turn.status", "status": ""},
        {"event": "reply.post", "message": {"version": "1.0", "text": "x"}, "requested_by": "U1"},
        {"event": "turn.completed", "event_id": "evt-1", "outcome": "delivered"},
    ],
    ids=lambda body: body["event"],
)
def test_approval_status_wire_is_refused_on_every_other_event(body: dict[str, object]) -> None:
    assert _refusal({"version": "1.6", "target": _target().model_dump(), **body}) == [
        "reply_wire_version"
    ]


def test_approval_status_absent_keeps_the_1_5_pause_body_byte_identical() -> None:
    # A 1.5 binding's pause notice serializes exactly as before 1.6 existed:
    # the new key is omitted, never sent as null.
    event = ReplyUpdate(
        version="1.5",
        event="reply.update",
        target=_target(),
        text="Awaiting approval.",
        pending_approval_id=_APPROVAL,
    )
    assert event.model_dump_json() == (
        '{"version":"1.5","target":{"kind":"email","address":"agent@example.test",'
        '"conversation_id":"thread-9","reply_ref":"msg_abc123"},"event":"reply.update",'
        '"text":"Awaiting approval.","message":null,"settled":null,"nav":null,'
        f'"pending_approval_id":"{_APPROVAL}"}}'
    )


@pytest.mark.parametrize("sequence", [True, "1", 1.0])
def test_approval_status_sequence_is_never_coerced(sequence: object) -> None:
    body = _body(
        text="Awaiting approval",
        pending_approval_id=_APPROVAL,
        approval_status={**_status(), "sequence": sequence},
    )
    with pytest.raises(ValidationError):
        _EVENTS.validate_python(body)
    with pytest.raises(ValidationError):
        _EVENTS.validate_json(json.dumps(body))


@pytest.mark.parametrize("state", ["pending", "withdrawn", "expired"])
def test_approval_status_display_name_rides_only_on_a_decision(state: str) -> None:
    sequence = 1 if state == "pending" else 2
    assert "approval_status_shape" in _refusal(
        _body(
            delivery_id=None if state == "pending" else _DELIVERY,
            approval_status=_status(
                approval_state=state, approver_display_name="Ada Example", sequence=sequence,
            ),
        )
    )


def test_an_explicit_null_approval_status_needs_reply_wire_1_6() -> None:
    body = _body(text="Awaiting approval", pending_approval_id=_APPROVAL, approval_status=None)
    body["version"] = "1.5"
    assert "reply_wire_version" in _refusal(body)
