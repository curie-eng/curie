"""Focused coverage for the Slack sender-field mapping.

Every workspace, organisation and user id here is synthetic.
"""

from __future__ import annotations

from typing import Any

import pytest
from curie_api.identity import slack as slack_module
from curie_api.identity.slack import (
    AUTH_TEST_KEY,
    INTERACTION_DELIVERIES,
    MAX_ENTERPRISE_IDS,
    MAX_EVIDENCE_LENGTH,
    NAMESPACE_CONFLICT,
    OBSERVED_EVENT_TEAM_DELIVERIES,
    SUBJECT_UNIDENTIFIED,
    SlackEvidence,
    derive,
    derive_registered_sender,
)
from pydantic import ValidationError

HOME = "T0EXAMPLEHOME"
PARTNER = "T0EXAMPLEPARTNER"
STRANGER = "T0EXAMPLESTRANGER"
SIBLING = "T0EXAMPLESIBLING"
ORG = "E0EXAMPLEORG"
OTHER_ORG = "E0EXAMPLEOTHER"
USER = "U0EXAMPLEPERSON"
INSTALL = "is_enterprise_install"

POSITIVE_AUTH = {"team_id": HOME, "enterprise_id": None, "is_enterprise_install": False}


def mention(**changes: Any) -> SlackEvidence:
    """A synthetic ordinary non-Grid app_mention."""
    return SlackEvidence.model_validate(
        {
            "delivery": "app_mention",
            "user_id": USER,
            "event_team": HOME,
            "is_ext_shared_channel": False,
            "enterprise_ids": [],
            **changes,
        }
    )


def interaction(delivery: str = "block_actions", **changes: Any) -> SlackEvidence:
    """A synthetic ordinary non-Grid interaction."""
    return SlackEvidence.model_validate(
        {
            "delivery": delivery,
            "user_id": USER,
            "interaction_user_team_id": HOME,
            "enterprise_ids": [],
            **changes,
        }
    )


def direct_message(**changes: Any) -> SlackEvidence:
    """A synthetic one-to-one direct message."""
    return SlackEvidence.model_validate(
        {
            "delivery": "message",
            "user_id": USER,
            "event_user_team": HOME,
            "event_team": HOME,
            "is_ext_shared_channel": False,
            "enterprise_ids": [],
            "channel_type": "im",
            **changes,
        }
    )


def local(evidence: SlackEvidence, **changes: Any) -> Any:
    return derive(
        evidence,
        **{
            "identity_attributes": {AUTH_TEST_KEY: dict(POSITIVE_AUTH)},
            "installation_authority": "",
            "installation_account": HOME,
            **changes,
        },
    )


def ordinary(evidence: SlackEvidence, **changes: Any) -> Any:
    return derive_registered_sender(
        evidence,
        **{
            "namespace_kind": "slack_workspace",
            "namespace_authority": "",
            "namespace_key": HOME,
            "installation_account": HOME,
            **changes,
        },
    )


def enterprise(evidence: SlackEvidence, **changes: Any) -> Any:
    return derive_registered_sender(
        evidence,
        **{
            "namespace_kind": "slack_enterprise",
            "namespace_authority": "",
            "namespace_key": ORG,
            "installation_account": HOME,
            **changes,
        },
    )


# --- constants and evidence model ---------------------------------------------------------


def test_public_constants_pin_the_contract() -> None:
    assert AUTH_TEST_KEY == "slack_auth_test"
    assert SUBJECT_UNIDENTIFIED == "subject_unidentified"
    assert NAMESPACE_CONFLICT == "namespace_conflict"
    assert INTERACTION_DELIVERIES == frozenset({"block_actions", "view_submission"})
    assert OBSERVED_EVENT_TEAM_DELIVERIES == frozenset({"app_mention"})
    assert MAX_EVIDENCE_LENGTH == 256
    assert MAX_ENTERPRISE_IDS == 32
    assert slack_module.SLACK_WORKSPACE_KIND == "slack_workspace"
    assert slack_module.SLACK_ENTERPRISE_KIND == "slack_enterprise"
    assert slack_module.ENTERPRISE_INSTALL_SIGNAL == "is_enterprise_install"
    assert slack_module.DIRECT_MESSAGE_DELIVERY == "message"
    assert slack_module.DIRECT_MESSAGE_CHANNEL_TYPE == "im"


def test_evidence_is_strict_about_the_shared_flag() -> None:
    with pytest.raises(ValidationError):
        SlackEvidence.model_validate({"delivery": "app_mention", "is_ext_shared_channel": "false"})
    with pytest.raises(ValidationError):
        SlackEvidence.model_validate({"delivery": "app_mention", "is_ext_shared_channel": 0})


def test_evidence_forbids_unknown_fields() -> None:
    with pytest.raises(ValidationError):
        SlackEvidence.model_validate({"delivery": "app_mention", "team_id": HOME})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("delivery", "x" * (MAX_EVIDENCE_LENGTH + 1)),
        ("user_id", "x" * (MAX_EVIDENCE_LENGTH + 1)),
        ("event_user_team", "x" * (MAX_EVIDENCE_LENGTH + 1)),
        ("event_team", "x" * (MAX_EVIDENCE_LENGTH + 1)),
        ("interaction_user_team_id", "x" * (MAX_EVIDENCE_LENGTH + 1)),
        ("event_source_team", "x" * (MAX_EVIDENCE_LENGTH + 1)),
        ("channel_type", "x" * (MAX_EVIDENCE_LENGTH + 1)),
    ],
)
def test_evidence_bounds_each_id_field(field: str, value: str) -> None:
    with pytest.raises(ValidationError):
        SlackEvidence.model_validate({"delivery": "app_mention", field: value})
    SlackEvidence.model_validate({"delivery": "app_mention", field: value[:-1]})


def test_evidence_bounds_the_enterprise_id_list_and_its_members() -> None:
    SlackEvidence.model_validate({"delivery": "app_mention", "enterprise_ids": ["E"] * 32})
    with pytest.raises(ValidationError):
        SlackEvidence.model_validate({"delivery": "app_mention", "enterprise_ids": ["E"] * 33})
    with pytest.raises(ValidationError):
        SlackEvidence.model_validate({"delivery": "app_mention", "enterprise_ids": ["E" * 257]})
    SlackEvidence.model_validate({"delivery": "app_mention", "enterprise_ids": ["E" * 256]})


def test_evidence_omits_absent_optionals_from_serialisation() -> None:
    plain = SlackEvidence.model_validate({"delivery": "app_mention"})
    for mode in ("python", "json"):
        dumped = plain.model_dump(mode=mode)
        assert "event_source_team" not in dumped
        assert "channel_type" not in dumped
        assert dumped["delivery"] == "app_mention"
        assert dumped["user_id"] is None
        assert dumped["enterprise_ids"] == []

    present = SlackEvidence.model_validate(
        {
            "delivery": "message",
            "event_source_team": HOME,
            "channel_type": "im",
        }
    )
    dumped = present.model_dump(mode="json")
    assert dumped["event_source_team"] == HOME
    assert dumped["channel_type"] == "im"


def test_evidence_keeps_explicit_absent_optionals_absent_after_a_round_trip() -> None:
    evidence = direct_message()
    restored = SlackEvidence.model_validate(evidence.model_dump(mode="json"))
    assert restored == evidence


# --- _auth_test and _grid_signal ----------------------------------------------------------


def test_auth_test_reads_only_a_stored_mapping() -> None:
    stored = {"team_id": HOME}
    assert slack_module._auth_test({AUTH_TEST_KEY: stored}) is stored
    for value in (None, "text", ["x"], 1):
        assert slack_module._auth_test({AUTH_TEST_KEY: value}) is None
    assert slack_module._auth_test({}) is None


@pytest.mark.parametrize(
    ("evidence_changes", "auth_test", "expected"),
    [
        ({"enterprise_ids": [ORG]}, None, True),
        ({"enterprise_ids": [INSTALL]}, None, True),
        ({"enterprise_ids": []}, None, False),
        ({"enterprise_ids": []}, {}, False),
        ({"enterprise_ids": []}, {"enterprise_id": ORG}, True),
        ({"enterprise_ids": []}, {"enterprise_id": ""}, True),
        ({"enterprise_ids": []}, {"enterprise_id": None}, False),
        ({"enterprise_ids": []}, {"is_enterprise_install": True}, True),
        ({"enterprise_ids": []}, {"is_enterprise_install": 1}, False),
        ({"enterprise_ids": []}, {"is_enterprise_install": False}, False),
        ({"enterprise_ids": []}, {"is_enterprise_install": "true"}, False),
    ],
)
def test_grid_signal_detection(
    evidence_changes: dict[str, Any],
    auth_test: dict[str, Any] | None,
    expected: bool,
) -> None:
    evidence = mention(**evidence_changes)
    assert slack_module._grid_signal(evidence, auth_test) is expected


# --- _positively_non_grid -----------------------------------------------------------------


def test_positively_non_grid_requires_every_positive_statement() -> None:
    assert slack_module._positively_non_grid(dict(POSITIVE_AUTH), "", HOME) is True
    assert (
        slack_module._positively_non_grid(
            {"team_id": HOME, "is_enterprise_install": False},
            "",
            HOME,
        )
        is True
    )
    assert slack_module._positively_non_grid(None, "", HOME) is False
    assert (
        slack_module._positively_non_grid(
            {"team_id": HOME, "enterprise_id": ORG, "is_enterprise_install": False},
            "",
            HOME,
        )
        is False
    )
    assert (
        slack_module._positively_non_grid(
            {"team_id": HOME, "is_enterprise_install": True},
            "",
            HOME,
        )
        is False
    )
    assert (
        slack_module._positively_non_grid(
            {"team_id": HOME, "is_enterprise_install": 0},
            "",
            HOME,
        )
        is False
    )
    assert slack_module._positively_non_grid({"team_id": HOME}, "", HOME) is False
    assert (
        slack_module._positively_non_grid(
            {"team_id": PARTNER, "is_enterprise_install": False},
            "",
            HOME,
        )
        is False
    )
    assert slack_module._positively_non_grid(dict(POSITIVE_AUTH), "authority", HOME) is False


# --- derive -------------------------------------------------------------------------------


@pytest.mark.parametrize("user_id", [None, "", " ", "\t\n"])
def test_derive_refuses_a_blank_sender(user_id: str | None) -> None:
    assert local(mention(user_id=user_id)) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize(
    "auth_test",
    [
        {"team_id": HOME, "enterprise_id": ORG, "is_enterprise_install": False},
        {"team_id": HOME, "enterprise_id": None, "is_enterprise_install": True},
    ],
)
def test_derive_refuses_every_grid_auth_test(auth_test: dict[str, Any]) -> None:
    assert (
        derive(
            mention(),
            identity_attributes={AUTH_TEST_KEY: auth_test},
            installation_authority="",
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_derive_refuses_payload_enterprise_ids_even_without_auth_test() -> None:
    assert (
        derive(
            interaction(enterprise_ids=[ORG]),
            identity_attributes={},
            installation_authority="",
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_derive_ignores_a_non_mapping_auth_test() -> None:
    # A non-mapping auth.test is no evidence, so the context path fails closed.
    assert local(mention(), identity_attributes={AUTH_TEST_KEY: "grid?"}) == (SUBJECT_UNIDENTIFIED)
    # An interaction needs no auth.test evidence at all.
    assert local(
        interaction(),
        identity_attributes={AUTH_TEST_KEY: ["grid?"]},
    ) == (HOME, USER)


def test_derive_requires_positive_non_grid_evidence_for_the_context_path() -> None:
    assert (
        derive(
            mention(),
            identity_attributes={},
            installation_authority="",
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )
    assert (
        derive(
            mention(),
            identity_attributes={AUTH_TEST_KEY: dict(POSITIVE_AUTH)},
            installation_authority="operator",
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )
    assert (
        derive(
            mention(),
            identity_attributes={AUTH_TEST_KEY: {**POSITIVE_AUTH, "team_id": PARTNER}},
            installation_authority="",
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )


@pytest.mark.parametrize("delivery", ["block_actions", "view_submission"])
def test_derive_interactions_use_the_documented_user_team(delivery: str) -> None:
    assert local(interaction(delivery)) == (HOME, USER)
    assert local(interaction(delivery, interaction_user_team_id=PARTNER)) == (PARTNER, USER)
    assert local(interaction(delivery, interaction_user_team_id=None)) == SUBJECT_UNIDENTIFIED
    assert local(interaction(delivery, interaction_user_team_id="")) == SUBJECT_UNIDENTIFIED
    # event.user_team is not consulted on an interaction path.
    assert local(interaction(delivery, event_user_team=PARTNER)) == (HOME, USER)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, (HOME, USER)),
        ({"event_team": HOME}, (HOME, USER)),
        ({"event_team": ""}, (HOME, USER)),
        ({"event_team": PARTNER}, NAMESPACE_CONFLICT),
        ({"event_source_team": PARTNER}, (HOME, USER)),
    ],
)
def test_derive_prefers_the_events_user_team(
    changes: dict[str, Any],
    expected: Any,
) -> None:
    evidence = SlackEvidence.model_validate(
        {
            "delivery": "app_mention",
            "user_id": USER,
            "event_user_team": HOME,
            "is_ext_shared_channel": True,
            "enterprise_ids": [],
            **changes,
        }
    )
    assert local(evidence) == expected


def test_derive_never_strips_a_present_sender_id() -> None:
    padded = f" {USER} "
    assert local(mention(user_id=padded)) == (HOME, padded)


def test_derive_treats_an_empty_event_user_team_as_absent() -> None:
    # Only a non-empty user_team takes the documented path; the empty string
    # falls through to the context-established app_mention path.
    assert local(mention(event_user_team="")) == (HOME, USER)
    assert local(mention(event_user_team="", event_team=PARTNER)) == NAMESPACE_CONFLICT


def test_derive_context_path_requires_the_observed_delivery() -> None:
    assert local(mention(delivery="message")) == SUBJECT_UNIDENTIFIED
    assert local(mention(delivery="channel_created")) == SUBJECT_UNIDENTIFIED
    assert local(mention(delivery="block_actions", interaction_user_team_id=None)) == (
        SUBJECT_UNIDENTIFIED
    )


def test_derive_context_path_requires_a_positive_not_shared_flag() -> None:
    assert local(mention(is_ext_shared_channel=True)) == SUBJECT_UNIDENTIFIED
    assert local(mention(is_ext_shared_channel=None)) == SUBJECT_UNIDENTIFIED
    assert local(mention(is_ext_shared_channel=False)) == (HOME, USER)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, (HOME, USER)),
        ({"event_team": None}, SUBJECT_UNIDENTIFIED),
        ({"event_team": ""}, SUBJECT_UNIDENTIFIED),
        ({"event_team": PARTNER}, NAMESPACE_CONFLICT),
        ({"event_team": HOME, "is_ext_shared_channel": True}, SUBJECT_UNIDENTIFIED),
        ({"event_team": HOME, "enterprise_ids": [ORG]}, SUBJECT_UNIDENTIFIED),
    ],
)
def test_derive_context_path_team_checks(
    changes: dict[str, Any],
    expected: Any,
) -> None:
    assert local(mention(**changes)) == expected


# --- _connect_home_team -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, HOME),
        ({"event_source_team": HOME}, HOME),
        ({"event_source_team": PARTNER}, NAMESPACE_CONFLICT),
        ({"event_source_team": ""}, NAMESPACE_CONFLICT),
        ({"event_user_team": "", "event_source_team": ""}, ""),
        ({"event_user_team": "", "event_source_team": None}, ""),
    ],
)
def test_connect_home_team_uses_user_team_first(
    changes: dict[str, Any],
    expected: Any,
) -> None:
    evidence = mention(**{"event_user_team": HOME, "event_team": None, **changes})
    assert slack_module._connect_home_team(evidence, HOME) == expected


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({"event_team": None}, SUBJECT_UNIDENTIFIED),
        ({"event_team": ""}, SUBJECT_UNIDENTIFIED),
        ({"event_source_team": PARTNER, "event_team": HOME}, SUBJECT_UNIDENTIFIED),
        ({"event_source_team": PARTNER, "event_team": None}, SUBJECT_UNIDENTIFIED),
        ({"event_source_team": "", "event_team": HOME}, SUBJECT_UNIDENTIFIED),
        ({"event_team": PARTNER}, NAMESPACE_CONFLICT),
        ({"event_team": HOME}, HOME),
    ],
)
def test_connect_home_team_falls_back_only_to_event_team(
    changes: dict[str, Any],
    expected: Any,
) -> None:
    evidence = mention(**{"event_user_team": None, "event_team": None, **changes})
    assert slack_module._connect_home_team(evidence, HOME) == expected


# --- _ordinary_namespace ------------------------------------------------------------------


def namespace(
    home: str,
    *,
    workspaces: Any = (),
    organisations: Any = (),
    **changes: Any,
) -> Any:
    return slack_module._ordinary_namespace(
        mention(**changes),
        home,
        installation_account=HOME,
        workspaces=workspaces,
        organisations=organisations,
    )


@pytest.mark.parametrize(
    ("home", "workspaces", "expected"),
    [
        (HOME, (), HOME),
        (HOME, (HOME,), HOME),
        (PARTNER, (PARTNER,), PARTNER),
        (PARTNER, (SIBLING,), NAMESPACE_CONFLICT),
        (STRANGER, (), NAMESPACE_CONFLICT),
    ],
)
def test_ordinary_namespace_without_enterprise_signals(
    home: str,
    workspaces: Any,
    expected: Any,
) -> None:
    assert namespace(home, workspaces=workspaces) == expected


@pytest.mark.parametrize(
    ("signals", "home", "organisations", "expected"),
    [
        ([ORG], PARTNER, (), SUBJECT_UNIDENTIFIED),
        ([ORG], HOME, (), SUBJECT_UNIDENTIFIED),
        ([INSTALL], PARTNER, (ORG,), SUBJECT_UNIDENTIFIED),
        ([ORG, INSTALL], PARTNER, (ORG,), SUBJECT_UNIDENTIFIED),
        ([ORG], PARTNER, (ORG,), ORG),
        ([ORG, ORG], PARTNER, (ORG,), ORG),
        ([ORG], HOME, (ORG,), NAMESPACE_CONFLICT),
        ([OTHER_ORG], PARTNER, (ORG,), NAMESPACE_CONFLICT),
        ([ORG], PARTNER, (OTHER_ORG,), NAMESPACE_CONFLICT),
        ([ORG, OTHER_ORG], PARTNER, (ORG,), NAMESPACE_CONFLICT),
        ([ORG, OTHER_ORG], PARTNER, (ORG, OTHER_ORG), NAMESPACE_CONFLICT),
    ],
)
def test_ordinary_namespace_enterprise_signals(
    signals: list[str],
    home: str,
    organisations: Any,
    expected: Any,
) -> None:
    assert namespace(home, organisations=organisations, enterprise_ids=signals) == expected


# --- _derive_ordinary ---------------------------------------------------------------------


def test_derive_ordinary_connect_requires_the_observed_delivery() -> None:
    assert (
        slack_module._derive_ordinary(
            mention(delivery="message", is_ext_shared_channel=True),
            installation_account=HOME,
            workspaces=(),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )


@pytest.mark.parametrize(
    ("changes", "workspaces", "expected"),
    [
        ({}, (), (HOME, USER)),
        ({"event_user_team": HOME}, (), (HOME, USER)),
        ({"event_user_team": PARTNER}, (PARTNER,), (PARTNER, USER)),
        ({"event_user_team": PARTNER}, (), NAMESPACE_CONFLICT),
        ({"event_user_team": PARTNER, "event_source_team": HOME}, (PARTNER,), NAMESPACE_CONFLICT),
        ({"event_user_team": None, "event_team": HOME}, (), (HOME, USER)),
        ({"user_id": "  "}, (), SUBJECT_UNIDENTIFIED),
        ({"event_user_team": None, "event_team": "", "user_id": USER}, (), SUBJECT_UNIDENTIFIED),
    ],
)
def test_derive_ordinary_connect_mentions(
    changes: dict[str, Any],
    workspaces: Any,
    expected: Any,
) -> None:
    evidence = mention(
        **{
            "is_ext_shared_channel": True,
            "event_user_team": None,
            "event_team": HOME,
            **changes,
        }
    )
    assert (
        slack_module._derive_ordinary(
            evidence,
            installation_account=HOME,
            workspaces=workspaces,
            organisations=(),
        )
        == expected
    )


def test_derive_ordinary_connect_with_enterprise_signal_and_no_trusted_org() -> None:
    evidence = mention(
        is_ext_shared_channel=True,
        event_user_team=PARTNER,
        enterprise_ids=[ORG],
    )
    assert (
        slack_module._derive_ordinary(
            evidence,
            installation_account=HOME,
            workspaces=(PARTNER,),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )


@pytest.mark.parametrize("delivery", ["block_actions", "view_submission"])
def test_derive_ordinary_answers_use_the_trusted_keys(delivery: str) -> None:
    assert slack_module._derive_ordinary(
        interaction(delivery),
        installation_account=HOME,
        workspaces=(),
        organisations=(),
    ) == (HOME, USER)
    assert slack_module._derive_ordinary(
        interaction(delivery, interaction_user_team_id=PARTNER),
        installation_account=HOME,
        workspaces=(PARTNER,),
        organisations=(),
    ) == (PARTNER, USER)
    assert (
        slack_module._derive_ordinary(
            interaction(delivery, interaction_user_team_id=None),
            installation_account=HOME,
            workspaces=(PARTNER,),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )
    assert (
        slack_module._derive_ordinary(
            interaction(delivery, user_id=""),
            installation_account=HOME,
            workspaces=(PARTNER,),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_derive_ordinary_answer_uses_a_trusted_organisation() -> None:
    evidence = interaction(
        interaction_user_team_id=SIBLING,
        enterprise_ids=[ORG],
    )
    assert slack_module._derive_ordinary(
        evidence,
        installation_account=HOME,
        workspaces=(),
        organisations=(ORG,),
    ) == (ORG, USER)
    assert (
        slack_module._derive_ordinary(
            evidence,
            installation_account=HOME,
            workspaces=(SIBLING,),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_derive_ordinary_without_trust_falls_through_to_derive() -> None:
    assert slack_module._derive_ordinary(
        interaction(interaction_user_team_id=PARTNER),
        installation_account=HOME,
        workspaces=(),
        organisations=(),
    ) == (PARTNER, USER)
    assert slack_module._derive_ordinary(
        mention(event_user_team=PARTNER, event_team=None),
        installation_account=HOME,
        workspaces=(),
        organisations=(),
    ) == (PARTNER, USER)


def test_derive_ordinary_trust_never_widens_the_context_path() -> None:
    assert (
        slack_module._derive_ordinary(
            mention(event_user_team=PARTNER),
            installation_account=HOME,
            workspaces=(PARTNER,),
            organisations=(),
        )
        == NAMESPACE_CONFLICT
    )
    assert slack_module._derive_ordinary(
        mention(event_team=HOME),
        installation_account=HOME,
        workspaces=(PARTNER,),
        organisations=(),
    ) == (HOME, USER)


def test_derive_ordinary_trust_never_widens_a_direct_message_delivery() -> None:
    evidence = mention(delivery="message", is_ext_shared_channel=True)
    assert (
        slack_module._derive_ordinary(
            evidence,
            installation_account=HOME,
            workspaces=(PARTNER,),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_derive_ordinary_fallthrough_refuses_enterprise_signals() -> None:
    assert (
        slack_module._derive_ordinary(
            mention(enterprise_ids=[ORG]),
            installation_account=HOME,
            workspaces=(PARTNER,),
            organisations=(),
        )
        == SUBJECT_UNIDENTIFIED
    )


# --- _derive_grid -------------------------------------------------------------------------


def grid_derive(evidence: SlackEvidence, **changes: Any) -> Any:
    return slack_module._derive_grid(
        evidence,
        **{
            "organisation": ORG,
            "installation_account": HOME,
            "workspaces": (),
            **changes,
        },
    )


@pytest.mark.parametrize("user_id", [None, "", "  "])
def test_derive_grid_refuses_a_blank_sender(user_id: str | None) -> None:
    assert grid_derive(mention(user_id=user_id, enterprise_ids=[ORG])) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize(
    ("delivery", "team", "workspaces", "expected"),
    [
        ("view_submission", PARTNER, (PARTNER,), (PARTNER, USER)),
        ("view_submission", HOME, (HOME, PARTNER), (HOME, USER)),
        ("view_submission", None, (PARTNER,), SUBJECT_UNIDENTIFIED),
        ("view_submission", PARTNER, (), SUBJECT_UNIDENTIFIED),
        ("view_submission", PARTNER, (HOME,), SUBJECT_UNIDENTIFIED),
        ("block_actions", PARTNER, (PARTNER,), SUBJECT_UNIDENTIFIED),
        ("app_mention", PARTNER, (PARTNER,), SUBJECT_UNIDENTIFIED),
    ],
)
def test_derive_grid_without_enterprise_signals(
    delivery: str,
    team: str | None,
    workspaces: Any,
    expected: Any,
) -> None:
    evidence = interaction(delivery, interaction_user_team_id=team)
    assert grid_derive(evidence, workspaces=workspaces) == expected


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, (ORG, USER)),
        ({"is_ext_shared_channel": None}, SUBJECT_UNIDENTIFIED),
        ({"is_ext_shared_channel": True, "event_user_team": HOME}, (ORG, USER)),
        ({"is_ext_shared_channel": True, "event_user_team": PARTNER}, (PARTNER, USER)),
        ({"is_ext_shared_channel": True, "event_user_team": None, "event_team": HOME}, (ORG, USER)),
        (
            {"is_ext_shared_channel": True, "event_user_team": None, "event_team": None},
            SUBJECT_UNIDENTIFIED,
        ),
        (
            {"is_ext_shared_channel": True, "event_user_team": None, "event_team": PARTNER},
            NAMESPACE_CONFLICT,
        ),
        (
            {
                "is_ext_shared_channel": True,
                "event_user_team": PARTNER,
                "event_source_team": STRANGER,
            },
            NAMESPACE_CONFLICT,
        ),
    ],
)
def test_derive_grid_mentions(changes: dict[str, Any], expected: Any) -> None:
    evidence = mention(
        **{
            "is_ext_shared_channel": False,
            "event_user_team": None,
            "event_team": HOME,
            "enterprise_ids": [ORG],
            **changes,
        },
    )
    assert grid_derive(evidence, workspaces=(PARTNER,)) == expected


@pytest.mark.parametrize(
    ("delivery", "team", "workspaces", "expected"),
    [
        ("block_actions", HOME, (), (ORG, USER)),
        ("block_actions", HOME, (HOME, PARTNER), (ORG, USER)),
        ("view_submission", PARTNER, (PARTNER,), (PARTNER, USER)),
        ("block_actions", PARTNER, (PARTNER,), (PARTNER, USER)),
        ("block_actions", SIBLING, (PARTNER,), NAMESPACE_CONFLICT),
        ("block_actions", None, (PARTNER,), SUBJECT_UNIDENTIFIED),
        ("block_actions", "", (PARTNER,), SUBJECT_UNIDENTIFIED),
    ],
)
def test_derive_grid_answers(
    delivery: str,
    team: str | None,
    workspaces: Any,
    expected: Any,
) -> None:
    evidence = interaction(
        delivery,
        interaction_user_team_id=team,
        enterprise_ids=[ORG],
    )
    assert grid_derive(evidence, workspaces=workspaces) == expected


@pytest.mark.parametrize("delivery", ["message", "channel_created", "reaction_added"])
def test_derive_grid_refuses_other_deliveries(delivery: str) -> None:
    evidence = SlackEvidence.model_validate(
        {
            "delivery": delivery,
            "user_id": USER,
            "event_team": HOME,
            "enterprise_ids": [ORG],
        }
    )
    assert grid_derive(evidence) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize(
    ("signals", "expected"),
    [
        ([INSTALL], SUBJECT_UNIDENTIFIED),
        ([ORG, INSTALL], SUBJECT_UNIDENTIFIED),
        ([INSTALL, ORG], SUBJECT_UNIDENTIFIED),
        ([OTHER_ORG], NAMESPACE_CONFLICT),
        ([ORG, OTHER_ORG], NAMESPACE_CONFLICT),
        ([ORG, ORG], (ORG, USER)),
    ],
)
def test_derive_grid_checks_the_payload_enterprise_ids(
    signals: list[str],
    expected: Any,
) -> None:
    assert grid_derive(mention(enterprise_ids=signals)) == expected


# --- _derive_direct_message ---------------------------------------------------------------


def dm_derive(evidence: SlackEvidence, **changes: Any) -> Any:
    return slack_module._derive_direct_message(
        evidence,
        **{
            "namespace_kind": "slack_workspace",
            "namespace_key": HOME,
            "installation_account": HOME,
            "grid_shape_valid": True,
            **changes,
        },
    )


@pytest.mark.parametrize("user_id", [None, "", " "])
def test_direct_message_refuses_a_blank_sender(user_id: str | None) -> None:
    assert dm_derive(direct_message(user_id=user_id)) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize("channel_type", [None, "", "mpim", "channel", "group", "IM"])
def test_direct_message_requires_the_exact_conversation_type(channel_type: str | None) -> None:
    assert dm_derive(direct_message(channel_type=channel_type)) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize("shared", [None, True])
def test_direct_message_requires_a_positive_not_shared_flag(shared: bool | None) -> None:
    assert dm_derive(direct_message(is_ext_shared_channel=shared)) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, (HOME, USER)),
        ({"event_user_team": None, "event_team": HOME}, (HOME, USER)),
        ({"event_user_team": HOME, "event_team": None}, (HOME, USER)),
        (
            {"event_user_team": None, "event_team": None, "event_source_team": HOME},
            SUBJECT_UNIDENTIFIED,
        ),
        ({"event_user_team": None, "event_team": None}, SUBJECT_UNIDENTIFIED),
        ({"event_source_team": HOME}, (HOME, USER)),
        ({"event_source_team": PARTNER}, NAMESPACE_CONFLICT),
        ({"event_user_team": PARTNER}, NAMESPACE_CONFLICT),
        ({"event_team": PARTNER}, NAMESPACE_CONFLICT),
    ],
)
def test_ordinary_direct_message_team_checks(
    changes: dict[str, Any],
    expected: Any,
) -> None:
    assert dm_derive(direct_message(**changes)) == expected


@pytest.mark.parametrize("signals", [[ORG], [INSTALL], [ORG, ORG]])
def test_ordinary_direct_message_refuses_any_enterprise_signal(signals: list[str]) -> None:
    assert dm_derive(direct_message(enterprise_ids=signals)) == SUBJECT_UNIDENTIFIED


def test_ordinary_direct_message_requires_the_registrations_own_namespace() -> None:
    assert (
        dm_derive(
            direct_message(),
            namespace_kind="slack_workspace",
            namespace_key=PARTNER,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_ordinary_direct_message_ignores_an_unknown_namespace_kind() -> None:
    assert (
        dm_derive(
            direct_message(),
            namespace_kind="slack_other",
            namespace_key=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_grid_direct_message_resolves_in_the_organisation() -> None:
    assert dm_derive(
        direct_message(enterprise_ids=[ORG], event_user_team=PARTNER, event_team=None),
        namespace_kind="slack_enterprise",
        namespace_key=ORG,
    ) == (ORG, USER)
    assert dm_derive(
        direct_message(enterprise_ids=[ORG, ORG], event_user_team=None, event_team=None),
        namespace_kind="slack_enterprise",
        namespace_key=ORG,
    ) == (ORG, USER)


@pytest.mark.parametrize(
    ("signals", "expected"),
    [
        ([], SUBJECT_UNIDENTIFIED),
        ([INSTALL], SUBJECT_UNIDENTIFIED),
        ([ORG, INSTALL], SUBJECT_UNIDENTIFIED),
        ([OTHER_ORG], NAMESPACE_CONFLICT),
        ([ORG, OTHER_ORG], NAMESPACE_CONFLICT),
    ],
)
def test_grid_direct_message_refusals(signals: list[str], expected: Any) -> None:
    assert (
        dm_derive(
            direct_message(enterprise_ids=signals),
            namespace_kind="slack_enterprise",
            namespace_key=ORG,
        )
        == expected
    )


def test_grid_direct_message_requires_a_valid_grid_shape() -> None:
    assert (
        dm_derive(
            direct_message(enterprise_ids=[ORG]),
            namespace_kind="slack_enterprise",
            namespace_key=ORG,
            grid_shape_valid=False,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_grid_direct_message_requires_a_non_installation_namespace() -> None:
    assert (
        dm_derive(
            direct_message(enterprise_ids=[ORG]),
            namespace_kind="slack_enterprise",
            namespace_key=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )


# --- derive_registered_sender -------------------------------------------------------------


def test_registered_sender_refuses_a_namespaced_authority() -> None:
    for authority in ("operator", " "):
        assert ordinary(mention(), namespace_authority=authority) == SUBJECT_UNIDENTIFIED
        assert ordinary(direct_message(), namespace_authority=authority) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize(
    "trusted",
    [
        {"trusted_workspaces": (HOME,)},
        {"trusted_workspaces": frozenset({HOME})},
        {"trusted_organisations": (HOME,)},
        {"trusted_workspaces": (PARTNER,), "trusted_organisations": (HOME,)},
    ],
)
def test_registered_sender_refuses_trusting_its_own_namespace(
    trusted: dict[str, Any],
) -> None:
    assert ordinary(mention(), **trusted) == SUBJECT_UNIDENTIFIED
    assert ordinary(direct_message(), **trusted) == SUBJECT_UNIDENTIFIED


@pytest.mark.parametrize(
    "trusted",
    [
        {"trusted_workspaces": (HOME,)},
        {"trusted_organisations": (ORG,)},
    ],
)
def test_registered_sender_refuses_trusting_its_own_installation(
    trusted: dict[str, Any],
) -> None:
    assert enterprise(mention(is_ext_shared_channel=True, enterprise_ids=[ORG]), **trusted) == (
        SUBJECT_UNIDENTIFIED
    )


def test_registered_sender_refuses_a_channel_type_on_a_non_message_delivery() -> None:
    assert ordinary(interaction(channel_type="im")) == SUBJECT_UNIDENTIFIED
    assert ordinary(interaction(channel_type="channel")) == SUBJECT_UNIDENTIFIED
    assert ordinary(mention(channel_type="im")) == SUBJECT_UNIDENTIFIED
    assert ordinary(interaction(channel_type=None)) == (HOME, USER)
    assert ordinary(mention(channel_type=None)) == (HOME, USER)


def test_registered_sender_ordinary_workspace_requires_its_own_key() -> None:
    assert ordinary(mention(), namespace_key=PARTNER) == SUBJECT_UNIDENTIFIED
    assert (
        ordinary(
            direct_message(),
            namespace_key=PARTNER,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_registered_sender_ordinary_workspace_delegates_to_derive() -> None:
    assert ordinary(mention()) == (HOME, USER)
    assert ordinary(mention(event_team=PARTNER)) == NAMESPACE_CONFLICT
    assert ordinary(mention(event_team=None)) == SUBJECT_UNIDENTIFIED
    assert ordinary(mention(is_ext_shared_channel=None)) == SUBJECT_UNIDENTIFIED
    assert ordinary(interaction(interaction_user_team_id=PARTNER)) == (PARTNER, USER)
    assert ordinary(mention(enterprise_ids=[ORG])) == SUBJECT_UNIDENTIFIED


def test_registered_sender_ordinary_workspace_connect_mention() -> None:
    connect = mention(is_ext_shared_channel=True, event_user_team=HOME)
    assert ordinary(connect) == (HOME, USER)
    assert ordinary(connect, trusted_workspaces=(PARTNER,)) == (HOME, USER)
    assert (
        ordinary(
            mention(is_ext_shared_channel=True, event_user_team=PARTNER),
        )
        == NAMESPACE_CONFLICT
    )
    assert ordinary(
        mention(is_ext_shared_channel=True, event_user_team=PARTNER),
        trusted_workspaces=(PARTNER,),
    ) == (PARTNER, USER)


def test_registered_sender_ordinary_workspace_direct_message() -> None:
    assert ordinary(direct_message()) == (HOME, USER)
    assert ordinary(direct_message(event_user_team=None, event_team=None)) == (SUBJECT_UNIDENTIFIED)
    assert ordinary(direct_message(event_user_team=PARTNER)) == NAMESPACE_CONFLICT


def test_registered_sender_ordinary_workspace_direct_message_ignores_trust() -> None:
    partner = direct_message(event_source_team=PARTNER, event_user_team=PARTNER)
    assert ordinary(partner, trusted_workspaces=(PARTNER,)) == NAMESPACE_CONFLICT
    # Trust still refuses its own key before the delivery split.
    assert ordinary(direct_message(), trusted_workspaces=(HOME,)) == SUBJECT_UNIDENTIFIED


def test_registered_sender_grid_workspace_delegates_to_derive_grid() -> None:
    assert enterprise(mention(enterprise_ids=[ORG])) == (ORG, USER)
    assert enterprise(mention(enterprise_ids=[ORG], event_team=HOME)) == (ORG, USER)
    assert enterprise(mention(enterprise_ids=[OTHER_ORG])) == NAMESPACE_CONFLICT
    assert enterprise(mention(enterprise_ids=[])) == SUBJECT_UNIDENTIFIED
    assert enterprise(interaction(enterprise_ids=[ORG])) == (ORG, USER)
    assert enterprise(mention(enterprise_ids=[ORG], is_ext_shared_channel=True)) == (ORG, USER)


def test_registered_sender_grid_workspace_with_trusted_workspace() -> None:
    connect = mention(
        enterprise_ids=[ORG],
        is_ext_shared_channel=True,
        event_user_team=PARTNER,
    )
    assert enterprise(connect, trusted_workspaces=(PARTNER,)) == (PARTNER, USER)
    assert enterprise(connect) == NAMESPACE_CONFLICT


def test_registered_sender_grid_workspace_refuses_trusted_organisations() -> None:
    evidence = mention(enterprise_ids=[ORG])
    assert enterprise(evidence, trusted_organisations=(OTHER_ORG,)) == SUBJECT_UNIDENTIFIED
    assert (
        enterprise(
            mention(enterprise_ids=[ORG], is_ext_shared_channel=True, event_user_team=PARTNER),
            trusted_organisations=(OTHER_ORG,),
            trusted_workspaces=(PARTNER,),
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_registered_sender_grid_workspace_requires_a_non_installation_key() -> None:
    assert enterprise(mention(enterprise_ids=[ORG]), namespace_key=HOME) == SUBJECT_UNIDENTIFIED


def test_registered_sender_grid_direct_message() -> None:
    own = direct_message(enterprise_ids=[ORG])
    assert enterprise(own) == (ORG, USER)
    assert enterprise(own, trusted_workspaces=(PARTNER,)) == (ORG, USER)
    # A trusted organisation invalidates a Grid direct message's shape.
    assert enterprise(own, trusted_organisations=(OTHER_ORG,)) == SUBJECT_UNIDENTIFIED
    assert enterprise(direct_message(enterprise_ids=[])) == SUBJECT_UNIDENTIFIED


def test_registered_sender_refuses_an_unknown_namespace_kind() -> None:
    assert (
        derive_registered_sender(
            mention(),
            namespace_kind="slack_other",
            namespace_authority="",
            namespace_key=HOME,
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )
    assert (
        derive_registered_sender(
            direct_message(),
            namespace_kind="slack_other",
            namespace_authority="",
            namespace_key=HOME,
            installation_account=HOME,
        )
        == SUBJECT_UNIDENTIFIED
    )


def test_registered_sender_default_trust_is_empty() -> None:
    assert derive_registered_sender(
        mention(),
        namespace_kind="slack_workspace",
        namespace_authority="",
        namespace_key=HOME,
        installation_account=HOME,
    ) == (HOME, USER)
