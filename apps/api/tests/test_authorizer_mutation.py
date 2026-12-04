"""Mutation-focused tests for ``curie_api.authorizer.authorize_approval``.

Each test below drives the authorizer directly with a real ``ApproverSet`` and
pins one branch the module can refuse on: the reason rendered to the clicker,
the evidence the audit row keeps, and the two flags that decide entry into that
branch at all. A flipped default, a dropped or ``None`` reason, a renamed
evidence key or a changed evidence value must fail one of these, while the
unmodified module keeps them green. Nothing here reaches a network, database or
container: the sets used are pure config.
"""

import asyncio
from typing import Any

from curie_api.approvers import ApproverSet, EmailApprovers, ExplicitUsers
from curie_api.authorizer import AuthzDecision, PrincipalKind, authorize_approval
from curie_api.models import Approval

_CARD_CHANNEL = "C0BROAD01"
_REQUEST_CHANNEL = "C0REQ0001"
_LISTED = "U0LISTED1"
_EMAIL_APPROVER = "approver@example.com"

# The exact strings the authorizer renders, copied from the module so a mutated
# ``reason=`` expression cannot satisfy them by falling back to a default.
_OPERATOR_REFUSED = (
    "operator approval principals cannot answer an approval whose route selects its "
    "approvers per request or excludes the requester: only a selected person's own "
    "verified identity can answer it"
)
_REQUIRES_HTTP_ANSWER = (
    "this approval's route selects its approvers per request or excludes the "
    "requester, so it is answered only through a verified identity answer"
)
_ADAPTER_INELIGIBLE = (
    "adapter approval principals cannot resolve an approval whose approvers are "
    "Slack users: only a Slack click can prove a Slack identity"
)

_UNSET: Any = object()


def _approval(*, route: str | None = None) -> Approval:
    return Approval(
        conversation_id="th-mutation",
        author=_LISTED,
        summary="Discount for ACME",
        reply_kind="slack",
        reply_channel=_REQUEST_CHANNEL,
        reply_placeholder="p-1",
        dedupe_key="ev-mutation",
        route=route,
        card_channel=_CARD_CHANNEL,
    )


def _dynamic_approval() -> Approval:
    """A dynamic row, which ``canonical_route`` classifies as canonical."""

    approval = _approval(route="access_review")
    approval.selection_mode = "dynamic"
    return approval


def _decide(
    approval: Approval,
    *,
    approver_set: ApproverSet,
    principal_kind: PrincipalKind,
    actor: str = _LISTED,
    canonical_owner: Any = _UNSET,
) -> tuple[str | None, AuthzDecision]:
    """Call the authorizer at its default ``canonical_owner`` unless one is given.

    Omitting the argument is the point of one test below: the production default
    is the only thing that decides whether a non-owner caller reaches the route's
    set, so a test that always passes it explicitly cannot see a flipped default.
    """

    kwargs: dict[str, Any] = {
        "approver_set": approver_set,
        "principal_kind": principal_kind,
        "route_binding": None,
    }
    if canonical_owner is not _UNSET:
        kwargs["canonical_owner"] = canonical_owner
    return asyncio.run(authorize_approval(approval, actor, _CARD_CHANNEL, **kwargs))


def test_a_canonical_route_refuses_an_operator_before_eligibility() -> None:
    """The operator refusal is ``False`` with its own reason and evidence.

    ``canonical_owner=True`` proves the refusal outranks the HTTP answer's
    ownership, and ``ExplicitUsers`` is operator eligible and names the actor, so
    only this branch can produce the verdict below.
    """

    name, decision = _decide(
        _dynamic_approval(),
        approver_set=ExplicitUsers([_LISTED]),
        principal_kind="operator",
        canonical_owner=True,
    )
    assert name == "ExplicitUserListAuthorizer"
    assert decision.allowed is False
    assert decision.reason == _OPERATOR_REFUSED
    assert decision.evidence == {
        "kind": "canonical_route_operator_refused",
        "principal_kind": "operator",
    }


def test_a_canonical_route_refuses_a_chat_click_at_the_default_owner_setting() -> None:
    """``canonical_owner`` defaults to ``False``, so no caller is trusted for free.

    The argument is deliberately omitted. A flipped default reaches the explicit
    user list, which admits this chat click, so the assertions below fail.
    """

    name, decision = _decide(
        _dynamic_approval(),
        approver_set=ExplicitUsers([_LISTED]),
        principal_kind="chat",
    )
    assert name == "ExplicitUserListAuthorizer"
    assert decision.allowed is False
    assert decision.reason == _REQUIRES_HTTP_ANSWER
    assert decision.evidence == {
        "kind": "canonical_route_requires_http_answer",
        "principal_kind": "chat",
    }


def test_an_ineligible_set_speaks_in_its_own_words() -> None:
    """A set carrying its own ineligible reason supplies that exact reason.

    ``EmailApprovers`` refuses an ``operator`` and names why itself, rather than
    deferring to the authorizer's per-kind default. A ``None`` or empty reason
    loses the only explanation the clicker would see.
    """

    approver_set = EmailApprovers([_EMAIL_APPROVER])
    assert approver_set.ineligible_reason is not None

    name, decision = _decide(
        _approval(),
        approver_set=approver_set,
        principal_kind="operator",
        actor=_EMAIL_APPROVER,
    )
    assert name == "EmailApproverList"
    assert decision.allowed is False
    assert decision.reason == approver_set.ineligible_reason
    assert decision.evidence == {
        "kind": "principal_set_eligibility",
        "principal_kind": "operator",
        "approver_set": "EmailApproverList",
    }


def test_an_ineligible_kind_gets_the_default_reason_and_evidence_flag() -> None:
    """The per-kind default keeps both its rendered reason and its audit flag.

    ``ExplicitUsers`` admits no ``adapter`` and offers no reason of its own, so
    the authorizer's ``_INELIGIBLE_DEFAULTS`` entry decides. The flag the audit
    row records must stay the adapter one and must stay ``True``.
    """

    name, decision = _decide(
        _approval(),
        approver_set=ExplicitUsers([_LISTED]),
        principal_kind="adapter",
    )
    assert name == "ExplicitUserListAuthorizer"
    assert decision.allowed is False
    assert decision.reason == _ADAPTER_INELIGIBLE
    assert decision.evidence == {
        "kind": "principal_set_eligibility",
        "principal_kind": "adapter",
        "slack_identity_required": True,
    }
