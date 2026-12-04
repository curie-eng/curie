"""Mutation-killing coverage for Slack's approver sets and the selector.

Each test pins one observable detail (a branch, a constant, a reason string, an
evidence field or a call argument) that a small source mutation would otherwise
change silently. No database, network or external service is used: the gateway
client is constructed but never asked to call Slack, and every membership source
is an in-memory fake.
"""

import asyncio
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from curie_api.approver_dm import DmCard
from curie_api.config import Settings
from curie_api.models import Approval
from curie_api.slack_approvers import (
    _NO_GATEWAY,
    SlackApproverSetSelector,
    SlackChannelMembers,
    SlackUserGroupMembers,
    _FreshMembers,
    _GroupMembershipPolicy,
    _parse_approvers,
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


# ---------------------------------------------------------------------------
# SlackChannelMembers
# ---------------------------------------------------------------------------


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


# ---------------------------------------------------------------------------
# SlackUserGroupMembers
# ---------------------------------------------------------------------------


def test_user_group_set_pins_the_audit_vocabulary_and_eligibility() -> None:
    assert SlackUserGroupMembers.audit_name == "UserGroupAuthorizer"
    assert SlackUserGroupMembers.operator_eligible is False
    assert SlackUserGroupMembers.console_eligible is True
    assert SlackUserGroupMembers.adapter_eligible is False
    assert SlackUserGroupMembers.test_driver_eligible is False
    assert SlackUserGroupMembers.chat_eligible is True
    assert SlackUserGroupMembers.ineligible_reason is None


def test_missing_gateway_defaults_to_the_module_reason() -> None:
    assert _NO_GATEWAY == "no channel gateway is configured for the API"
    assert SlackUserGroupMembers(_GROUP, None)._missing_source_reason == _NO_GATEWAY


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
        "error": _NO_GATEWAY,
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


def test_fresh_wraps_the_uncached_fetch_and_preserves_the_group() -> None:
    source = _Source()

    rebuilt = SlackUserGroupMembers(_GROUP, source).fresh()

    assert rebuilt._group_id == _GROUP
    assert isinstance(rebuilt._source, _FreshMembers)
    assert rebuilt._missing_source_reason == "fresh membership lookup unavailable"


def test_fresh_without_a_source_keeps_the_missing_gateway_reason() -> None:
    rebuilt = SlackUserGroupMembers(_GROUP, None).fresh()

    assert rebuilt._source is None
    assert rebuilt._missing_source_reason == _NO_GATEWAY


def test_fresh_without_fresh_members_becomes_undetermined() -> None:
    class CachedOnly:
        fresh_members = None

        async def members(self, group_id: str) -> UserGroupMembership:
            raise AssertionError("cached read must not be used for freshness")

    rebuilt = SlackUserGroupMembers(_GROUP, CachedOnly()).fresh()

    assert rebuilt._source is None
    assert rebuilt._missing_source_reason == "fresh membership lookup unavailable"


# ---------------------------------------------------------------------------
# _FreshMembers
# ---------------------------------------------------------------------------


def test_fresh_members_adapter_forwards_the_group_and_returns_the_answer() -> None:
    seen: list[str] = []
    answer = _membership(cache_age_s=0.0)

    async def fetch(group_id: str) -> UserGroupMembership:
        seen.append(group_id)
        return answer

    adapter = _FreshMembers(fetch)

    assert asyncio.run(adapter.members(_GROUP)) is answer
    assert seen == [_GROUP]


def test_fresh_members_adapter_delegates_fresh_to_members() -> None:
    seen: list[str] = []
    answer = _membership(cache_age_s=0.0)

    async def fetch(group_id: str) -> UserGroupMembership:
        seen.append(group_id)
        return answer

    adapter = _FreshMembers(fetch)

    assert asyncio.run(adapter.fresh_members(_GROUP)) is answer
    assert seen == [_GROUP]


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


def test_a_registered_dm_card_identity_wins_with_the_default_route() -> None:
    dm = DmCard(
        identity="ops-bot",
        provider_installation_id="T1",
        namespace_id="ns",
        recipient="U0RECIP01",
        channel="D0DM0001",
    )

    assert approval_token_identity(_approval(), dm) == "ops-bot"


@pytest.mark.parametrize(
    ("kind", "adapter", "expected"),
    [
        ("slack", None, "default"),
        ("slack", "ops-bot", "ops-bot"),
        ("slack", "curie-cluster-message", "default"),
        ("email", "ops-bot", "default"),
        (None, "ops-bot", "default"),
    ],
)
def test_reply_route_identity_uses_the_shared_speaking_identity(
    kind: str | None, adapter: str | None, expected: str
) -> None:
    assert approval_token_identity(_approval(reply_kind=kind, reply_adapter=adapter)) == expected


# ---------------------------------------------------------------------------
# _parse_approvers
# ---------------------------------------------------------------------------


def test_parse_absent_binding_and_absent_block_are_both_nothing() -> None:
    assert _parse_approvers(None) == (None, None)
    assert _parse_approvers({}) == (None, None)
    assert _parse_approvers({"approvers": None}) == (None, None)


@pytest.mark.parametrize("binding", [["approvers"], "approvers", 7, True])
def test_parse_a_non_object_binding_fails_closed(binding: Any) -> None:
    assert _parse_approvers(binding) == (None, "route binding is not a JSON object")


def test_parse_a_declared_block_returns_the_spec() -> None:
    spec, error = _parse_approvers({"approvers": {"group": _GROUP, "users": ["U0123ABCD"]}})

    assert error is None
    assert spec is not None
    assert spec.group == _GROUP
    assert spec.users == ["U0123ABCD"]


def test_parse_validates_an_email_block_into_lowercase() -> None:
    spec, error = _parse_approvers({"approvers": {"emails": ["Approver@Example.COM"]}})

    assert error is None
    assert spec is not None
    assert spec.emails == ["approver@example.com"]


@pytest.mark.parametrize(
    "block",
    [
        {"group": "not-a-group"},
        {"users": []},
        {"emails": []},
        {"approver": {"group": _GROUP}},
        {"users": ["U0123ABCD", "bad user"]},
    ],
)
def test_parse_an_unreadable_block_reports_the_validation_error_class(
    block: dict[str, Any],
) -> None:
    assert _parse_approvers({"approvers": block}) == (None, "ValidationError")


# ---------------------------------------------------------------------------
# SlackApproverSetSelector
# ---------------------------------------------------------------------------


def test_selector_copies_the_identity_clients_and_defaults_to_empty() -> None:
    clients: dict[str, Any] = {"ops-bot": object()}

    selector = SlackApproverSetSelector(None, identity_clients=clients)
    clients.clear()

    assert selector._identity_clients.keys() == {"ops-bot"}


def test_selector_with_no_identity_clients_has_an_empty_mapping() -> None:
    selector = SlackApproverSetSelector(None)
    assert selector._identity_clients == {}
    assert selector._group_client is None


def test_a_selector_construction_keeps_the_group_client() -> None:
    client = object()
    selector = SlackApproverSetSelector(client)  # type: ignore[arg-type]
    assert selector._group_client is client


def test_an_unreadable_binding_is_invalid_approvers_with_the_error() -> None:
    from curie_api.approvers import InvalidApprovers

    set_ = SlackApproverSetSelector(None)(_approval(), ["not-an-object"])

    assert isinstance(set_, InvalidApprovers)
    assert set_._error == "route binding is not a JSON object"


def test_a_declared_but_unreadable_approvers_block_is_invalid() -> None:
    from curie_api.approvers import InvalidApprovers

    set_ = SlackApproverSetSelector(None)(_approval(), {"approvers": {"group": "bad-group"}})

    assert isinstance(set_, InvalidApprovers)
    assert set_._error == "ValidationError"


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
    from curie_api.approvers import EmailApprovers

    approval = _approval(reply_kind="email", reply_channel="asker@example.com", card_channel=None)
    binding = {
        "resolution": {"mode": "requesting_surface"},
        "approvers": {"emails": ["Approver@Example.com"]},
    }

    set_ = SlackApproverSetSelector(None)(approval, binding)

    assert isinstance(set_, EmailApprovers)
    assert set_._emails == ("approver@example.com",)


def test_an_email_card_with_only_slack_approvers_admits_nobody() -> None:
    from curie_api.approvers import NoVerifiableApprovers

    approval = _approval(reply_kind="email", reply_channel="asker@example.com", card_channel=None)
    binding = {
        "resolution": {"mode": "requesting_surface"},
        "approvers": {"users": ["U0123ABCD"]},
    }

    set_ = SlackApproverSetSelector(None)(approval, binding)

    assert isinstance(set_, NoVerifiableApprovers)
    assert set_._surface_kind == "email"
    assert set_._slack_declared is True


def test_an_email_card_with_no_approvers_has_nothing_to_verify() -> None:
    from curie_api.approvers import NoVerifiableApprovers

    approval = _approval(reply_kind="email", reply_channel="asker@example.com", card_channel=None)
    binding = {"resolution": {"mode": "requesting_surface"}}

    set_ = SlackApproverSetSelector(None)(approval, binding)

    assert isinstance(set_, NoVerifiableApprovers)
    assert set_._surface_kind == "email"
    assert set_._slack_declared is False


def test_another_non_slack_card_takes_no_verifiable_approvers() -> None:
    from curie_api.approvers import NoVerifiableApprovers

    approval = _approval(reply_kind="webhook", reply_channel="hook-1", card_channel=None)
    binding = {"resolution": {"mode": "requesting_surface"}}

    set_ = SlackApproverSetSelector(None)(approval, binding)

    assert isinstance(set_, NoVerifiableApprovers)
    assert set_._surface_kind == "webhook"
    assert set_._slack_declared is False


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


def test_an_empty_route_name_is_routeless_and_keeps_channel_membership() -> None:
    set_ = SlackApproverSetSelector(None)(_approval(route=""), None)

    assert isinstance(set_, SlackChannelMembers)
    assert set_._approvers_channel == _CARD_CHANNEL


def test_a_binding_with_no_approvers_uses_the_card_channel() -> None:
    set_ = SlackApproverSetSelector(None)(_approval(), {"channel": _CARD_CHANNEL})

    assert isinstance(set_, SlackChannelMembers)
    assert set_._approvers_channel == _CARD_CHANNEL


def test_channel_membership_falls_back_to_the_reply_channel() -> None:
    set_ = SlackApproverSetSelector(None)(_approval(card_channel=None), {"channel": _CARD_CHANNEL})

    assert isinstance(set_, SlackChannelMembers)
    assert set_._approvers_channel == _REPLY_CHANNEL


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


def test_a_group_on_the_default_identity_uses_the_selector_group_client() -> None:
    client = object()
    selector = SlackApproverSetSelector(client)  # type: ignore[arg-type]

    set_ = selector(
        _approval(reply_kind="slack", reply_adapter=None), {"approvers": {"group": _GROUP}}
    )

    assert isinstance(set_, SlackUserGroupMembers)
    assert set_._group_id == _GROUP
    assert set_._source is client
    assert set_._missing_source_reason == _NO_GATEWAY


def test_a_group_on_a_named_identity_uses_that_identitys_client() -> None:
    named = object()
    default = object()
    selector = SlackApproverSetSelector(
        default,
        identity_clients={"ops-bot": named},  # type: ignore[arg-type]
    )

    set_ = selector(
        _approval(reply_kind="slack", reply_adapter="ops-bot"),
        {"approvers": {"group": _GROUP}},
    )

    assert isinstance(set_, SlackUserGroupMembers)
    assert set_._source is named
    assert set_._missing_source_reason == f"{_NO_GATEWAY} for identity 'ops-bot'"


def test_an_unknown_identity_fails_closed_with_its_own_reason() -> None:
    selector = SlackApproverSetSelector(object())  # type: ignore[arg-type]

    set_ = selector(
        _approval(reply_kind="slack", reply_adapter="unknown"),
        {"approvers": {"group": _GROUP}},
    )

    assert isinstance(set_, SlackUserGroupMembers)
    assert set_._source is None
    assert set_._missing_source_reason == f"{_NO_GATEWAY} for identity 'unknown'"


def test_a_dm_card_identity_reads_the_group_through_that_client() -> None:
    named = object()
    default = object()
    selector = SlackApproverSetSelector(
        default,
        identity_clients={"ops-bot": named},  # type: ignore[arg-type]
    )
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

    assert isinstance(set_, SlackUserGroupMembers)
    assert set_._source is named


# ---------------------------------------------------------------------------
# _GroupMembershipPolicy
# ---------------------------------------------------------------------------


def test_policy_with_zero_max_age_always_fetches_fresh() -> None:
    source = _Source([_membership(cache_age_s=0.0)])
    policy = _GroupMembershipPolicy(source, 0)

    result = asyncio.run(policy.members(_GROUP))

    assert source.calls == [("fresh_members", _GROUP)]
    assert result.cache_age_s == 0.0


def test_policy_with_negative_max_age_fetches_fresh() -> None:
    source = _Source([_membership(cache_age_s=0.0)])
    policy = _GroupMembershipPolicy(source, -1.0)

    asyncio.run(policy.members(_GROUP))

    assert source.calls == [("fresh_members", _GROUP)]


def test_policy_returns_a_fresh_cached_answer() -> None:
    cached = _membership(cache_age_s=4.9)
    source = _Source([cached])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.members(_GROUP)) is cached
    assert source.calls == [("members", _GROUP)]


def test_policy_refetches_at_the_max_age_boundary() -> None:
    fresh = _membership(cache_age_s=0.0)
    source = _Source([_membership(cache_age_s=5.0), fresh])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.members(_GROUP)) is fresh
    assert source.calls == [("members", _GROUP), ("fresh_members", _GROUP)]


def test_policy_refetches_a_stale_answer() -> None:
    fresh = _membership(cache_age_s=0.0)
    source = _Source([_membership(cache_age_s=6.0), fresh])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.members(_GROUP)) is fresh
    assert source.calls == [("members", _GROUP), ("fresh_members", _GROUP)]


def test_policy_fresh_members_delegates_directly() -> None:
    answer = _membership(cache_age_s=0.0)
    source = _Source([answer])
    policy = _GroupMembershipPolicy(source, 5.0)

    assert asyncio.run(policy.fresh_members(_GROUP)) is answer
    assert source.calls == [("fresh_members", _GROUP)]


# ---------------------------------------------------------------------------
# build_approver_set_selector
# ---------------------------------------------------------------------------


def test_build_without_a_gateway_has_no_group_client() -> None:
    settings = Settings(CURIE_CHANNEL_GATEWAY_URL="", CURIE_CHANNEL_GATEWAY_TOKEN="")

    async def scenario() -> SlackApproverSetSelector:
        async with httpx.AsyncClient() as http:
            return build_approver_set_selector(http, settings)

    selector = asyncio.run(scenario())

    assert selector._group_client is None
    assert selector._identity_clients == {}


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
