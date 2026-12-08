"""Slack approver selection and membership verdicts."""

import asyncio
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from curie_api.approver_dm import DmCard
from curie_api.config import Settings
from curie_api.models import Approval
from curie_api.slack_approvers import (
    SlackApproverSetSelector,
    SlackChannelMembers,
    SlackUserGroupMembers,
    _GroupMembershipPolicy,
    approval_token_identity,
    build_approver_set_selector,
)
from curie_channel_gateway.group_models import UserGroupLookupError, UserGroupMembership

_GROUP = "S0MGRS001"
_ACTOR = "U0APPROV1"
_CARD_CHANNEL = "C0EXAMPLE1"
_REPLY_CHANNEL = "C0EXAMPLE2"
_FETCHED_AT = datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC)
_ISO = "2024-01-02T03:04:05+00:00"
_DECLARED = (
    '[{"name": "default", "app_token_env": "SLACK_APP_TOKEN",'
    ' "bot_token_env": "SLACK_BOT_TOKEN", "signing_secret_env": null},'
    ' {"name": "ops-bot", "app_token_env": "CURIE_SLACK_APP_TOKEN__1",'
    ' "bot_token_env": "CURIE_SLACK_BOT_TOKEN__1", "signing_secret_env": null}]'
)


def _approval(**overrides: Any) -> Approval:
    values: dict[str, Any] = {
        "conversation_id": "th-420",
        "author": "U0AUTHOR1",
        "summary": "Discount for ACME",
        "reply_kind": "slack",
        "reply_channel": _REPLY_CHANNEL,
        "reply_placeholder": "p-1",
        "dedupe_key": "ev-420",
        "route": "managers",
        "card_channel": _CARD_CHANNEL,
    }
    values.update(overrides)
    return Approval(**values)


def _membership(
    group: str = _GROUP,
    users: frozenset[str] = frozenset({_ACTOR}),
    cache_age_s: float = 5.0,
) -> UserGroupMembership:
    return UserGroupMembership(
        group=group, users=users, fetched_at=_FETCHED_AT, cache_age_s=cache_age_s
    )


class _Source:
    """A membership source recording every call it receives."""

    def __init__(self, answers: list[Any] | None = None) -> None:
        self.answers = list(answers or [])
        self.calls: list[tuple[str, str]] = []

    async def members(self, group_id: str) -> UserGroupMembership:
        self.calls.append(("members", group_id))
        return self._next()

    async def fresh_members(self, group_id: str) -> UserGroupMembership:
        self.calls.append(("fresh_members", group_id))
        return self._next()

    def _next(self) -> UserGroupMembership:
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        assert isinstance(answer, UserGroupMembership)
        return answer


def test_channel_members_pins_the_audit_vocabulary_and_eligibility() -> None:
    assert SlackChannelMembers.audit_name == "ChannelMembershipAuthorizer"
    assert SlackChannelMembers.operator_eligible is False
    assert SlackChannelMembers.console_eligible is False
    assert SlackChannelMembers.adapter_eligible is False
    assert SlackChannelMembers.test_driver_eligible is False
    assert SlackChannelMembers.chat_eligible is True
    assert SlackChannelMembers.ineligible_reason is None


def test_channel_members_admits_the_exact_channel_and_records_evidence() -> None:
    verdict = asyncio.run(SlackChannelMembers(_CARD_CHANNEL).contains(_ACTOR, _CARD_CHANNEL))

    assert verdict.member is True
    assert verdict.undetermined is False
    assert verdict.reason == ""
    assert verdict.evidence == {
        "kind": "channel_membership",
        "approvers_channel": _CARD_CHANNEL,
        "actor_channel": _CARD_CHANNEL,
    }


@pytest.mark.parametrize(
    ("approvers_channel", "actor_channel"),
    [
        (None, _CARD_CHANNEL),
        (_CARD_CHANNEL, None),
        (None, None),
        (_CARD_CHANNEL, "other-channel"),
    ],
)
def test_channel_members_refuses_without_matching_channel_proof(
    approvers_channel: str | None, actor_channel: str | None
) -> None:
    verdict = asyncio.run(SlackChannelMembers(approvers_channel).contains(_ACTOR, actor_channel))

    assert verdict.member is False
    assert verdict.undetermined is False
    assert verdict.reason == ("you are not an approver: resolve this from the approval's channel")
    assert verdict.evidence == {
        "kind": "channel_membership",
        "approvers_channel": approvers_channel,
        "actor_channel": actor_channel,
    }


def test_channel_members_keeps_the_approvers_channel_it_was_built_with() -> None:
    set_ = SlackChannelMembers(_CARD_CHANNEL)
    assert set_._approvers_channel == _CARD_CHANNEL


def test_user_group_set_pins_the_audit_vocabulary_and_eligibility() -> None:
    assert SlackUserGroupMembers.audit_name == "UserGroupAuthorizer"
    assert SlackUserGroupMembers.operator_eligible is False
    assert SlackUserGroupMembers.console_eligible is True
    assert SlackUserGroupMembers.adapter_eligible is False
    assert SlackUserGroupMembers.test_driver_eligible is False
    assert SlackUserGroupMembers.chat_eligible is True
    assert SlackUserGroupMembers.ineligible_reason is None


def test_contains_looks_up_the_configured_group_and_admits_a_member() -> None:
    source = _Source([_membership(users=frozenset({_ACTOR, "U0OTHER01"}))])

    verdict = asyncio.run(SlackUserGroupMembers(_GROUP, source).contains(_ACTOR, None))

    assert source.calls == [("members", _GROUP)]
    assert verdict.member is True
    assert verdict.undetermined is False
    assert verdict.reason == ""
    assert verdict.evidence == {
        "kind": "user_group",
        "group": _GROUP,
        "actor_in_group": True,
        "member_count": 2,
        "fetched_at": _ISO,
        "cache_age_s": 5.0,
    }


def test_contains_refuses_a_non_member_with_its_own_reason() -> None:
    source = _Source([_membership(users=frozenset({"U0OTHER01"}))])

    verdict = asyncio.run(SlackUserGroupMembers(_GROUP, source).contains(_ACTOR, None))

    assert verdict.member is False
    assert verdict.undetermined is False
    assert verdict.reason == (
        "you are not an approver: this approval's route is bound to "
        "a Slack user group you are not a member of"
    )
    assert verdict.evidence == {
        "kind": "user_group",
        "group": _GROUP,
        "actor_in_group": False,
        "member_count": 1,
        "fetched_at": _ISO,
        "cache_age_s": 5.0,
    }


def test_contains_ignores_the_click_channel() -> None:
    source = _Source([_membership()])

    verdict = asyncio.run(SlackUserGroupMembers(_GROUP, source).contains(_ACTOR, "wrong-channel"))

    assert verdict.member is True


def test_a_missing_source_is_undetermined_carrying_its_reason() -> None:
    set_ = SlackUserGroupMembers(_GROUP, None)

    verdict = asyncio.run(set_.contains(_ACTOR, None))

    assert verdict.member is False
    assert verdict.undetermined is True
    assert verdict.reason == (
        "could not verify approver group membership: this approval's "
        "route is bound to a Slack user group and the membership "
        "lookup failed"
    )
    assert verdict.evidence == {
        "kind": "user_group",
        "group": _GROUP,
        "lookup_failed": True,
        "error": "no channel gateway is configured for the API",
    }


def test_a_custom_missing_source_reason_is_used_in_the_evidence() -> None:
    set_ = SlackUserGroupMembers(_GROUP, None, missing_source_reason="custom reason")

    verdict = asyncio.run(set_.contains(_ACTOR, None))

    assert verdict.evidence == {
        "kind": "user_group",
        "group": _GROUP,
        "lookup_failed": True,
        "error": "custom reason",
    }


def test_a_lookup_failure_records_only_the_exception_class_name() -> None:
    class GroupGone(UserGroupLookupError):
        pass

    source = _Source([GroupGone(f"group {_GROUP} is gone")])

    verdict = asyncio.run(SlackUserGroupMembers(_GROUP, source).contains(_ACTOR, None))

    assert source.calls == [("members", _GROUP)]
    assert verdict.member is False
    assert verdict.undetermined is True
    assert verdict.evidence == {
        "kind": "user_group",
        "group": _GROUP,
        "lookup_failed": True,
        "error": "GroupGone",
    }


def test_an_empty_group_is_a_verdict_not_an_undetermined() -> None:
    source = _Source([_membership(users=frozenset())])

    verdict = asyncio.run(SlackUserGroupMembers(_GROUP, source).contains(_ACTOR, None))

    assert verdict.member is False
    assert verdict.undetermined is False
    assert verdict.evidence is not None
    assert verdict.evidence["member_count"] == 0


def test_fresh_reads_the_group_without_using_cached_membership() -> None:
    source = _Source([_membership(cache_age_s=0.0)])
    selected = SlackUserGroupMembers(_GROUP, source).fresh().fresh()

    verdict = asyncio.run(selected.contains(_ACTOR, None))

    assert verdict.member
    assert source.calls == [("fresh_members", _GROUP)]


def test_fresh_without_a_source_is_undetermined() -> None:
    selected = SlackUserGroupMembers(_GROUP, None).fresh()

    verdict = asyncio.run(selected.contains(_ACTOR, None))

    assert not verdict.member and verdict.undetermined
    assert verdict.evidence is not None
    assert verdict.evidence["error"] == "no channel gateway is configured for the API"


def test_fresh_without_fresh_members_becomes_undetermined() -> None:
    class CachedOnly:
        fresh_members = None

        async def members(self, group_id: str) -> UserGroupMembership:
            raise AssertionError("cached read must not be used for freshness")

    selected = SlackUserGroupMembers(_GROUP, CachedOnly()).fresh()

    verdict = asyncio.run(selected.contains(_ACTOR, None))

    assert not verdict.member and verdict.undetermined
    assert verdict.evidence is not None
    assert verdict.evidence["error"] == "fresh membership lookup unavailable"


# ---------------------------------------------------------------------------
# approval_token_identity
# ---------------------------------------------------------------------------


def test_a_registered_dm_card_identity_wins_over_the_reply_route() -> None:
    dm = DmCard(
        identity="ops-bot",
        provider_installation_id="T1",
        namespace_id="ns",
        recipient="U0RECIP01",
        channel="D0DM0001",
    )

    assert approval_token_identity(_approval(reply_kind="email"), dm) == "ops-bot"


def test_a_missing_reply_kind_uses_the_default_identity() -> None:
    approval = _approval(reply_kind=None, reply_adapter="ops-bot")

    assert approval_token_identity(approval) == "default"


# ---------------------------------------------------------------------------
# SlackApproverSetSelector
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "binding,error",
    [
        (["approvers"], "route binding is not a JSON object"),
        ("approvers", "route binding is not a JSON object"),
        (7, "route binding is not a JSON object"),
        (True, "route binding is not a JSON object"),
        ({"approvers": {"group": "not-a-group"}}, "ValidationError"),
        ({"approvers": {"users": []}}, "ValidationError"),
        ({"approvers": {"emails": []}}, "ValidationError"),
        ({"approvers": {"approver": {"group": _GROUP}}}, "ValidationError"),
        ({"approvers": {"users": ["U0123ABCD", "bad user"]}}, "ValidationError"),
    ],
)
def test_unreadable_binding_refuses_even_with_channel_membership(binding: Any, error: str) -> None:
    selected = SlackApproverSetSelector(None)(_approval(), binding)

    verdict = asyncio.run(selected.contains(_ACTOR, _CARD_CHANNEL))

    assert not verdict.member and verdict.undetermined
    assert verdict.evidence is not None
    assert verdict.evidence["kind"] == "approvers_config"
    assert verdict.evidence["error"] == error


def test_a_dynamic_row_with_no_approvers_block_uses_its_stored_selection() -> None:
    from curie_api.approvers import SelectedApprovers

    set_ = SlackApproverSetSelector(None)(_approval(selection_mode="dynamic"), {})

    assert isinstance(set_, SelectedApprovers)


def test_a_dynamic_row_with_a_missing_binding_is_still_unbound() -> None:
    from curie_api.approvers import UnboundRoute

    set_ = SlackApproverSetSelector(None)(_approval(selection_mode="dynamic"), None)

    assert isinstance(set_, UnboundRoute)
    assert set_._route == "managers"


def test_a_dynamic_row_with_a_declared_block_stays_an_explicit_list() -> None:
    from curie_api.approvers import ExplicitUsers

    set_ = SlackApproverSetSelector(None)(
        _approval(selection_mode="dynamic"),
        {"approvers": {"users": ["U0123ABCD"]}},
    )

    assert isinstance(set_, ExplicitUsers)


def test_an_ordinary_row_with_no_approvers_block_keeps_channel_membership() -> None:
    set_ = SlackApproverSetSelector(None)(_approval(selection_mode="ordinary"), {})

    assert isinstance(set_, SlackChannelMembers)


def test_an_email_card_with_route_emails_uses_the_email_list() -> None:
    approval = _approval(reply_kind="email", reply_channel="asker@example.com", card_channel=None)
    binding = {
        "resolution": {"mode": "requesting_surface"},
        "approvers": {"emails": ["Approver@Example.com"]},
    }

    selected = SlackApproverSetSelector(None)(approval, binding)

    assert asyncio.run(selected.contains("approver@example.com", None)).member
    assert not asyncio.run(selected.contains("asker@example.com", None)).member


@pytest.mark.parametrize(
    "kind, approvers, slack_declared",
    [
        ("email", {"users": ["U0123ABCD"]}, True),
        ("email", None, False),
        ("webhook", None, False),
    ],
)
def test_non_slack_card_without_email_approvers_admits_nobody(
    kind: str, approvers: dict | None, slack_declared: bool
) -> None:
    approval = _approval(reply_kind=kind, reply_channel="example-address", card_channel=None)
    binding = {"resolution": {"mode": "requesting_surface"}, "approvers": approvers}
    selected = SlackApproverSetSelector(None)(approval, binding)

    verdict = asyncio.run(selected.contains("approver@example.com", None))

    assert not verdict.member and verdict.undetermined
    assert verdict.evidence is not None
    assert verdict.evidence["surface_kind"] == kind
    assert verdict.evidence["slack_approvers_declared"] is slack_declared


def test_a_slack_card_never_takes_the_off_slack_sets() -> None:
    approval = _approval(reply_kind="slack", reply_channel=_REPLY_CHANNEL, card_channel=None)
    binding = {"resolution": {"mode": "requesting_surface"}}

    set_ = SlackApproverSetSelector(None)(approval, binding)

    assert isinstance(set_, SlackChannelMembers)


def test_a_named_route_with_no_binding_is_unbound_and_names_the_route() -> None:
    from curie_api.approvers import UnboundRoute

    set_ = SlackApproverSetSelector(None)(_approval(route="managers"), None)

    assert isinstance(set_, UnboundRoute)
    assert set_._route == "managers"


@pytest.mark.parametrize(
    "route,binding,card_channel,expected_channel",
    [
        ("", None, _CARD_CHANNEL, _CARD_CHANNEL),
        ("managers", {}, _CARD_CHANNEL, _CARD_CHANNEL),
        ("managers", {"approvers": None}, _CARD_CHANNEL, _CARD_CHANNEL),
        ("managers", {"channel": _CARD_CHANNEL}, None, _REPLY_CHANNEL),
    ],
)
def test_channel_membership_uses_card_channel_then_reply_channel(
    route: str, binding: dict | None, card_channel: str | None, expected_channel: str
) -> None:
    approval = _approval(route=route, card_channel=card_channel)
    selected = SlackApproverSetSelector(None)(approval, binding)

    assert asyncio.run(selected.contains(_ACTOR, expected_channel)).member


def test_explicit_users_take_precedence_over_a_group() -> None:
    from curie_api.approvers import ExplicitUsers

    set_ = SlackApproverSetSelector(None)(
        _approval(), {"approvers": {"group": _GROUP, "users": ["U0123ABCD"]}}
    )

    assert isinstance(set_, ExplicitUsers)
    assert set_._users == ("U0123ABCD",)


def test_explicit_users_drop_oidc_entries() -> None:
    set_ = SlackApproverSetSelector(None)(
        _approval(),
        {"approvers": {"users": ["U0123ABCD", "oidc:iss subj", "U0456EFGH"]}},
    )

    assert set_._users == ("U0123ABCD", "U0456EFGH")


def test_an_approvers_block_with_no_group_refuses_instead_of_widening() -> None:
    from curie_api.approvers import InvalidApprovers

    set_ = SlackApproverSetSelector(None)(_approval(), {"approvers": {"emails": ["a@example.com"]}})

    assert isinstance(set_, InvalidApprovers)
    assert set_._error == "approvers block declares neither users nor group"


def test_an_unknown_identity_fails_closed_without_reading_the_default_group() -> None:
    default = _Source([_membership()])
    selected = SlackApproverSetSelector(default)(
        _approval(reply_adapter="unknown"), {"approvers": {"group": _GROUP}},
    )

    verdict = asyncio.run(selected.contains(_ACTOR, _CARD_CHANNEL))

    assert not verdict.member and verdict.undetermined
    assert verdict.evidence == {
        "kind": "user_group",
        "group": _GROUP,
        "lookup_failed": True,
        "error": "no channel gateway is configured for the API for identity 'unknown'",
    }
    assert default.calls == []


def test_selector_keeps_identity_clients_after_the_caller_clears_its_mapping() -> None:
    named = _Source([_membership()])
    clients = {"ops-bot": named}
    selector = SlackApproverSetSelector(None, identity_clients=clients)
    clients.clear()

    selected = selector(_approval(reply_adapter="ops-bot"), {"approvers": {"group": _GROUP}})

    assert asyncio.run(selected.contains(_ACTOR, None)).member
    assert named.calls == [("members", _GROUP)]


def test_a_dm_card_identity_reads_the_group_through_that_client() -> None:
    named = _Source([_membership()])
    default = _Source([_membership(users=frozenset())])
    selector = SlackApproverSetSelector(default, identity_clients={"ops-bot": named})
    dm = DmCard(
        identity="ops-bot",
        provider_installation_id="T1",
        namespace_id="ns",
        recipient="U0RECIP01",
        channel="D0DM0001",
    )

    set_ = selector(
        _approval(reply_kind="slack", reply_adapter=None),
        {"approvers": {"group": _GROUP}},
        dm,
    )

    assert asyncio.run(set_.contains(_ACTOR, None)).member
    assert named.calls == [("members", _GROUP)]
    assert default.calls == []


@pytest.mark.parametrize("max_age", [0.0, -1.0])
def test_policy_with_nonpositive_max_age_always_fetches_fresh(max_age: float) -> None:
    source = _Source([_membership(cache_age_s=0.0)])
    policy = _GroupMembershipPolicy(source, max_age)

    result = asyncio.run(policy.members(_GROUP))

    assert source.calls == [("fresh_members", _GROUP)]
    assert result.cache_age_s == 0.0


def test_policy_returns_a_fresh_cached_answer() -> None:
    cached = _membership(cache_age_s=4.9)
    source = _Source([cached])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.members(_GROUP)) is cached
    assert source.calls == [("members", _GROUP)]


@pytest.mark.parametrize("cache_age", [5.0, 6.0])
def test_policy_refetches_at_or_above_the_max_age(cache_age: float) -> None:
    fresh = _membership(cache_age_s=0.0)
    source = _Source([_membership(cache_age_s=cache_age), fresh])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.members(_GROUP)) is fresh
    assert source.calls == [("members", _GROUP), ("fresh_members", _GROUP)]


def test_policy_fresh_members_delegates_directly() -> None:
    answer = _membership(cache_age_s=0.0)
    source = _Source([answer])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.fresh_members(_GROUP)) is answer
    assert source.calls == [("fresh_members", _GROUP)]


def test_build_with_a_gateway_gives_each_identity_its_own_policy() -> None:
    settings = Settings(
        CURIE_CHANNEL_GATEWAY_URL="https://gateway.example",
        CURIE_CHANNEL_GATEWAY_TOKEN="gateway-token",
        CURIE_SLACK_IDENTITIES=_DECLARED,
        CURIE_SLACK_USERGROUP_CACHE_TTL_S="12.5",
        SLACK_USERGROUP_CACHE_TTL_S="12.5",
    )

    async def scenario() -> SlackApproverSetSelector:
        async with httpx.AsyncClient() as http:
            return build_approver_set_selector(http, settings)

    selector = asyncio.run(scenario())

    default_policy = selector._group_client
    assert isinstance(default_policy, _GroupMembershipPolicy)
    assert default_policy._max_age_s == 12.5
    assert default_policy._source.identity == "default"

    assert set(selector._identity_clients) == {"ops-bot"}
    named_policy = selector._identity_clients["ops-bot"]
    assert isinstance(named_policy, _GroupMembershipPolicy)
    assert named_policy._max_age_s == 12.5
    assert named_policy._source.identity == "ops-bot"
