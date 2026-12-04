"""Focused unit tests for ``curie_api.authorizer.authorize_approval``.

These tests exercise the module directly with a fake ``ApproverSet`` rather than
through the selector, so every public branch and each eligibility flag can be
driven on its own. They pin the exact refusals, evidence dictionaries, the order
of the canonical-route checks, and the exact arguments a set receives.
"""

from __future__ import annotations

import asyncio
import dataclasses
from typing import Any

import pytest
from curie_api.approvers import MembershipVerdict
from curie_api.authorizer import AuthzDecision, authorize_approval
from curie_api.models import Approval

_OPERATOR_REFUSED = (
    "operator approval principals cannot answer an approval whose route selects its "
    "approvers per request or excludes the requester: only a selected person's own "
    "verified identity can answer it"
)
_REQUIRES_HTTP_ANSWER = (
    "this approval's route selects its approvers per request or excludes the requester, "
    "so it is answered only through a verified identity answer"
)

_DEFAULT_REFUSALS = {
    "test_driver": (
        "test driver approval principals can resolve only routes bound to an explicit user list",
        "explicit_users_required",
    ),
    "operator": (
        "operator approval principals can resolve only routes bound to an explicit user list",
        "explicit_users_required",
    ),
    "adapter": (
        "adapter approval principals cannot resolve an approval whose approvers are "
        "Slack users: only a Slack click can prove a Slack identity",
        "slack_identity_required",
    ),
    "console": (
        "console approval principals can resolve only routes bound to an explicit user "
        "list or verifiable user group",
        "channel_evidence_required",
    ),
    "chat": (
        "a Slack click cannot resolve this approval",
        "slack_ineligible",
    ),
}

_ELIGIBILITY_ATTR = {
    "test_driver": "test_driver_eligible",
    "chat": "chat_eligible",
    "console": "console_eligible",
    "operator": "operator_eligible",
    "adapter": "adapter_eligible",
}


class FakeApproverSet:
    """An ``ApproverSet`` that records calls and returns a canned verdict."""

    def __init__(
        self,
        *,
        audit_name: str | None = "FakeApproverSet",
        verdict: MembershipVerdict | None = None,
        ineligible_reason: str | None = None,
        **eligibility: bool,
    ) -> None:
        self.audit_name = audit_name
        self.verdict = verdict if verdict is not None else MembershipVerdict(member=True)
        self.ineligible_reason = ineligible_reason
        self.test_driver_eligible = eligibility.get("test_driver_eligible", True)
        self.chat_eligible = eligibility.get("chat_eligible", True)
        self.console_eligible = eligibility.get("console_eligible", True)
        self.operator_eligible = eligibility.get("operator_eligible", True)
        self.adapter_eligible = eligibility.get("adapter_eligible", True)
        self.calls: list[tuple[str, str | None]] = []

    async def contains(self, actor: str, actor_channel: str | None) -> MembershipVerdict:
        self.calls.append((actor, actor_channel))
        return self.verdict


def _approval(*, dynamic: bool = False, **fields: Any) -> Approval:
    approval = Approval(
        conversation_id="conv-1",
        author="U_REQUESTER",
        summary="Approve the discount",
        reply_kind="slack",
        reply_channel="C_REQUEST",
        reply_placeholder="placeholder-1",
        dedupe_key="dedupe-1",
        **fields,
    )
    # SQLAlchemy column defaults apply on flush, not construction, so set the
    # stored mode explicitly the way a real row carries it.
    approval.selection_mode = "dynamic" if dynamic else "ordinary"
    return approval


def _authorize(
    approval: Approval,
    actor: str = "U_ACTOR",
    actor_channel: str | None = "C_REQUEST",
    *,
    approver_set: FakeApproverSet,
    principal_kind: str = "chat",
    route_binding: Any = None,
    canonical_owner: bool = False,
) -> tuple[str | None, AuthzDecision]:
    return asyncio.run(
        authorize_approval(
            approval,
            actor,
            actor_channel,
            approver_set=approver_set,
            principal_kind=principal_kind,  # type: ignore[arg-type]
            route_binding=route_binding,
            canonical_owner=canonical_owner,
        )
    )


# --- AuthzDecision ------------------------------------------------------------


def test_authz_decision_defaults_and_frozen_contract() -> None:
    decision = AuthzDecision(allowed=True)
    assert decision.allowed is True
    assert decision.reason == ""
    assert decision.evidence is None
    assert dataclasses.is_dataclass(decision)
    with pytest.raises(dataclasses.FrozenInstanceError):
        decision.allowed = False  # type: ignore[misc]


# --- the allowed path ---------------------------------------------------------


def test_member_is_allowed_with_the_set_name_and_a_copy_of_its_evidence() -> None:
    evidence = {"kind": "user_list", "actor_listed": True}
    approver_set = FakeApproverSet(
        audit_name="ExplicitUserListAuthorizer",
        verdict=MembershipVerdict(member=True, evidence=evidence),
    )

    name, decision = _authorize(_approval(), "U_LISTED", "C_REQUEST", approver_set=approver_set)

    assert name == "ExplicitUserListAuthorizer"
    assert decision.allowed is True
    assert decision.reason == ""
    assert decision.evidence == {"kind": "user_list", "actor_listed": True}
    # The audit snapshot must not alias the set's own dictionary.
    assert decision.evidence is not evidence
    decision.evidence["mutated"] = True
    assert evidence == {"kind": "user_list", "actor_listed": True}


def test_allowed_without_evidence_yields_an_empty_mapping_not_none() -> None:
    approver_set = FakeApproverSet(verdict=MembershipVerdict(member=True, evidence=None))

    _name, decision = _authorize(_approval(), approver_set=approver_set)

    assert decision.allowed is True
    assert decision.evidence == {}
    assert decision.evidence is not None


@pytest.mark.parametrize("actor_channel", [None, "", "C_OTHER"])
def test_contains_receives_the_actor_and_channel_verbatim(actor_channel: str | None) -> None:
    approver_set = FakeApproverSet(verdict=MembershipVerdict(member=True, evidence={}))

    _authorize(
        _approval(),
        "U_EXACT",
        actor_channel,
        approver_set=approver_set,
        principal_kind="chat",
    )

    assert approver_set.calls == [("U_EXACT", actor_channel)]


# --- membership refusals ------------------------------------------------------


def test_a_non_member_is_denied_with_the_set_reason_and_evidence() -> None:
    evidence = {"kind": "user_list", "actor_listed": False}
    approver_set = FakeApproverSet(
        audit_name="ExplicitUserListAuthorizer",
        verdict=MembershipVerdict(
            member=False,
            reason="you are not an approver: explicit list",
            evidence=evidence,
        ),
    )

    name, decision = _authorize(_approval(), "U_OUTSIDER", approver_set=approver_set)

    assert name == "ExplicitUserListAuthorizer"
    assert decision.allowed is False
    assert decision.reason == "you are not an approver: explicit list"
    assert decision.evidence == evidence
    assert approver_set.calls == [("U_OUTSIDER", "C_REQUEST")]


def test_undetermined_denies_even_when_the_verdict_also_says_member() -> None:
    """A failed lookup must fail closed; membership cannot override it."""

    evidence = {"kind": "user_group", "lookup_failed": True}
    approver_set = FakeApproverSet(
        verdict=MembershipVerdict(
            member=True,
            undetermined=True,
            reason="could not verify approvers",
            evidence=evidence,
        )
    )

    _name, decision = _authorize(_approval(), approver_set=approver_set)

    assert decision.allowed is False
    assert decision.reason == "could not verify approvers"
    assert decision.evidence == evidence


def test_undetermined_with_no_member_is_denied_with_the_set_reason() -> None:
    approver_set = FakeApproverSet(
        verdict=MembershipVerdict(
            member=False,
            undetermined=True,
            reason="could not verify approvers: route unreadable",
            evidence={"kind": "approvers_config"},
        )
    )

    _name, decision = _authorize(_approval(), approver_set=approver_set)

    assert decision.allowed is False
    assert decision.reason == "could not verify approvers: route unreadable"
    assert decision.evidence == {"kind": "approvers_config"}


# --- principal eligibility ----------------------------------------------------


@pytest.mark.parametrize("kind", sorted(_ELIGIBILITY_ATTR))
def test_each_principal_kind_reads_its_own_eligibility_flag(kind: str) -> None:
    """Only the flag for the presented kind matters; the others are irrelevant."""

    assert _ELIGIBILITY_ATTR[kind] in {
        "test_driver_eligible",
        "chat_eligible",
        "console_eligible",
        "operator_eligible",
        "adapter_eligible",
    }

    refused = FakeApproverSet(**{_ELIGIBILITY_ATTR[kind]: False})
    name, decision = _authorize(_approval(), approver_set=refused, principal_kind=kind)
    assert name == "FakeApproverSet"
    assert decision.allowed is False
    assert refused.calls == []

    allowed = FakeApproverSet(**{_ELIGIBILITY_ATTR[kind]: True})
    for other, attr in _ELIGIBILITY_ATTR.items():
        if other != kind:
            setattr(allowed, attr, False)
    _name, decision = _authorize(_approval(), approver_set=allowed, principal_kind=kind)
    assert decision.allowed is True
    assert allowed.calls == [("U_ACTOR", "C_REQUEST")]


@pytest.mark.parametrize("kind", sorted(_DEFAULT_REFUSALS))
def test_each_ineligible_kind_gets_its_own_default_reason_and_evidence_flag(
    kind: str,
) -> None:
    expected_reason, evidence_flag = _DEFAULT_REFUSALS[kind]
    approver_set = FakeApproverSet(**{_ELIGIBILITY_ATTR[kind]: False})

    name, decision = _authorize(_approval(), approver_set=approver_set, principal_kind=kind)

    assert name == "FakeApproverSet"
    assert decision.allowed is False
    assert decision.reason == expected_reason
    assert decision.evidence == {
        "kind": "principal_set_eligibility",
        "principal_kind": kind,
        evidence_flag: True,
    }
    assert approver_set.calls == []


def test_a_sets_own_ineligible_reason_replaces_the_default_evidence_shape() -> None:
    approver_set = FakeApproverSet(
        audit_name="EmailApproverList",
        chat_eligible=False,
        ineligible_reason="on email, only the listed address may answer",
    )

    name, decision = _authorize(_approval(), approver_set=approver_set, principal_kind="chat")

    assert name == "EmailApproverList"
    assert decision.allowed is False
    assert decision.reason == "on email, only the listed address may answer"
    assert decision.evidence == {
        "kind": "principal_set_eligibility",
        "principal_kind": "chat",
        "approver_set": "EmailApproverList",
    }
    # The Slack-evidence vocabulary must not be mixed into a set-specific reason.
    assert "slack_ineligible" not in (decision.evidence or {})
    assert approver_set.calls == []


def test_ineligible_reason_is_only_consulted_when_the_principal_is_ineligible() -> None:
    """An eligible principal must still be judged on membership, not on a set note."""

    approver_set = FakeApproverSet(
        chat_eligible=True,
        ineligible_reason="must not be rendered",
        verdict=MembershipVerdict(member=True, evidence={"kind": "user_list"}),
    )

    _name, decision = _authorize(_approval(), approver_set=approver_set, principal_kind="chat")

    assert decision.allowed is True
    assert decision.reason == ""
    assert approver_set.calls == [("U_ACTOR", "C_REQUEST")]


# --- canonical routes ---------------------------------------------------------

_CANONICAL_BINDINGS = [
    {"channel": "C_REQUEST", "separation": {"exclude_requester": True}},
    {"channel": "C_REQUEST", "separation": {}},
    {"channel": "C_REQUEST", "separation": None},
    {"channel": "C_REQUEST", "separation": "not-an-object"},
    {"channel": "C_REQUEST", "separation": {"exclude_requester": "false"}},
]


@pytest.mark.parametrize("binding", _CANONICAL_BINDINGS)
def test_an_operator_is_refused_first_on_a_separation_enforcing_binding(
    binding: Any,
) -> None:
    approver_set = FakeApproverSet(
        audit_name="ExplicitUserListAuthorizer",
        operator_eligible=True,
        verdict=MembershipVerdict(member=True, evidence={"kind": "user_list"}),
    )

    name, decision = _authorize(
        _approval(route="review"),
        "U_LISTED",
        None,
        approver_set=approver_set,
        principal_kind="operator",
        route_binding=binding,
    )

    assert name == "ExplicitUserListAuthorizer"
    assert decision.allowed is False
    assert decision.reason == _OPERATOR_REFUSED
    assert decision.evidence == {
        "kind": "canonical_route_operator_refused",
        "principal_kind": "operator",
    }
    assert approver_set.calls == []


def test_an_operator_is_refused_on_a_dynamic_approval_even_as_canonical_owner() -> None:
    approver_set = FakeApproverSet(
        operator_eligible=True,
        verdict=MembershipVerdict(member=True),
    )

    for binding in (None, {"channel": "C_REQUEST", "approvers": {"users": ["U_LISTED"]}}):
        _name, decision = _authorize(
            _approval(dynamic=True),
            "U_LISTED",
            None,
            approver_set=approver_set,
            principal_kind="operator",
            route_binding=binding,
            canonical_owner=True,
        )
        assert decision.allowed is False
        assert decision.reason == _OPERATOR_REFUSED
        assert decision.evidence == {
            "kind": "canonical_route_operator_refused",
            "principal_kind": "operator",
        }
    assert approver_set.calls == []


@pytest.mark.parametrize("kind", ["chat", "console", "test_driver", "adapter"])
def test_every_non_owner_caller_is_refused_on_a_dynamic_approval(kind: str) -> None:
    approver_set = FakeApproverSet(verdict=MembershipVerdict(member=True))

    name, decision = _authorize(
        _approval(dynamic=True),
        "U_ACTOR",
        "C_REQUEST",
        approver_set=approver_set,
        principal_kind=kind,
        route_binding={"channel": "C_REQUEST"},
        canonical_owner=False,
    )

    assert name == "FakeApproverSet"
    assert decision.allowed is False
    assert decision.reason == _REQUIRES_HTTP_ANSWER
    assert decision.evidence == {
        "kind": "canonical_route_requires_http_answer",
        "principal_kind": kind,
    }
    assert approver_set.calls == []


def test_the_canonical_route_check_precedes_eligibility() -> None:
    """Even an ineligible kind gets the HTTP-answer refusal, not a set refusal."""

    approver_set = FakeApproverSet(chat_eligible=False)

    _name, decision = _authorize(
        _approval(dynamic=True),
        approver_set=approver_set,
        principal_kind="chat",
        canonical_owner=False,
    )

    assert decision.allowed is False
    assert decision.reason == _REQUIRES_HTTP_ANSWER
    assert decision.evidence is not None
    assert decision.evidence["kind"] == "canonical_route_requires_http_answer"
    assert approver_set.calls == []


@pytest.mark.parametrize("kind", ["chat", "adapter", "console", "test_driver"])
def test_the_canonical_owner_still_reaches_eligibility_and_membership(kind: str) -> None:
    approver_set = FakeApproverSet(verdict=MembershipVerdict(member=True, evidence={}))

    _name, decision = _authorize(
        _approval(dynamic=True),
        "U_ACTOR",
        "C_REQUEST",
        approver_set=approver_set,
        principal_kind=kind,
        canonical_owner=True,
    )

    assert decision.allowed is True
    assert approver_set.calls == [("U_ACTOR", "C_REQUEST")]


def test_the_canonical_owner_is_still_denied_by_the_set() -> None:
    approver_set = FakeApproverSet(
        verdict=MembershipVerdict(
            member=False,
            reason="not a selected approver",
            evidence={"kind": "user_list", "actor_listed": False},
        )
    )

    _name, decision = _authorize(
        _approval(dynamic=True),
        approver_set=approver_set,
        principal_kind="chat",
        canonical_owner=True,
    )

    assert decision.allowed is False
    assert decision.reason == "not a selected approver"
    assert decision.evidence == {"kind": "user_list", "actor_listed": False}


@pytest.mark.parametrize(
    "binding",
    [
        {"channel": "C_REQUEST", "separation": {"exclude_requester": False}},
        {"channel": "C_REQUEST"},
        {"channel": "C_REQUEST", "approvers": {"users": ["U_ACTOR"]}},
        None,
        "C_REQUEST",
        ["U_ACTOR"],
        123,
    ],
)
def test_non_canonical_routes_proceed_normally_for_every_principal_kind(
    binding: Any,
) -> None:
    approver_set = FakeApproverSet(
        verdict=MembershipVerdict(member=True, evidence={"kind": "user_list"})
    )

    _name, decision = _authorize(
        _approval(route="review"),
        "U_ACTOR",
        "C_REQUEST",
        approver_set=approver_set,
        principal_kind="operator",
        route_binding=binding,
        canonical_owner=False,
    )

    assert decision.allowed is True
    assert approver_set.calls == [("U_ACTOR", "C_REQUEST")]


def test_a_non_dynamic_approval_without_separation_is_not_canonical() -> None:
    approver_set = FakeApproverSet(verdict=MembershipVerdict(member=True))

    _name, decision = _authorize(
        _approval(dynamic=False),
        approver_set=approver_set,
        principal_kind="chat",
        route_binding={"channel": "C_REQUEST"},
    )

    assert decision.allowed is True
    assert approver_set.calls == [("U_ACTOR", "C_REQUEST")]
