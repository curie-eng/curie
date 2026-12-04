"""Mutation-killing coverage for the behavior-pack substrate (pure, no stack).

The existing suite pins the headline behavior (bare greeting matching, seeded
sampling, pack resolution). This file pins the parts a mutation would otherwise
slip through: the normalization/de-elongation helpers, the exact seeded pick
(including the salt), every error message and boundary in ``coerce_setting``,
the ``from_config`` totality warnings, the frozen model defaults, and the
``ensure_hub_button`` delegation details.
"""

from __future__ import annotations

import logging
from collections import UserDict
from types import MappingProxyType

import pytest
from curie_worker.behaviorpacks import (
    BehaviorPacks,
    GreetingPack,
    HelpPack,
    LoadPack,
    NavPack,
    Setting,
    SettingError,
    SettingsPack,
    TipsPack,
    _deelongate,
    _matches_bare,
    _normalize,
    _pick,
    coerce_setting,
    ensure_hub_button,
    match_greeting,
    match_help,
    resolve_settings,
    sample_load,
    sample_tip,
)

_LOGGER = "curie_worker.behaviorpacks"


def _packs(
    *,
    greeting: GreetingPack | None = None,
    tips: TipsPack | None = None,
    load: LoadPack | None = None,
    help: HelpPack | None = None,
    settings: SettingsPack | None = None,
    nav: NavPack | None = None,
) -> BehaviorPacks:
    return BehaviorPacks(
        greeting=greeting or GreetingPack(),
        tips=tips or TipsPack(),
        load=load or LoadPack(),
        help=help or HelpPack(),
        settings=settings or SettingsPack(),
        nav=nav or NavPack(),
    )


# -- _normalize ---------------------------------------------------------------


def test_normalize_folds_case_and_strips_accents() -> None:
    assert _normalize("CAFÉ") == "cafe"
    assert _normalize("HeLLo") == "hello"


def test_normalize_replaces_punctuation_with_spaces() -> None:
    # The substitution inserts a space (not nothing), so adjacent punctuation
    # does not glue the surrounding words together.
    assert _normalize("hi!there") == "hi there"
    assert _normalize("hi_there") == "hi there"
    assert _normalize("what's up?") == "what s up"


def test_normalize_collapses_and_strips_whitespace() -> None:
    assert _normalize("  HI \t\n there ") == "hi there"
    assert _normalize("a b") == "a b"


def test_normalize_pure_punctuation_is_empty() -> None:
    assert _normalize("!!!") == ""
    assert _normalize("   ") == ""


# -- _deelongate --------------------------------------------------------------


def test_deelongate_collapses_three_or_more_only() -> None:
    assert _deelongate("hiiii") == "hi"
    assert _deelongate("sooo") == "so"
    assert _deelongate("aaaa") == "a"
    assert _deelongate("abbbbc") == "abc"


def test_deelongate_leaves_single_and_double_alone() -> None:
    assert _deelongate("hhi") == "hhi"
    assert _deelongate("hi") == "hi"
    assert _deelongate("hi there") == "hi there"


# -- _pick --------------------------------------------------------------------


def test_pick_empty_sequence_returns_empty_string() -> None:
    assert _pick((), "seed") == ""
    assert _pick((), "", salt="w:") == ""


def test_pick_empty_seed_returns_first_item_before_hashing() -> None:
    # Even with a salt that would hash to a later index, an empty seed is the
    # literal first item.
    assert _pick(("a", "b", "c"), "") == "a"
    assert _pick(("a", "b", "c"), "", salt="w:") == "a"
    assert _pick(("a", "b", "c"), "", salt="t:") == "a"


def test_pick_is_deterministic_crc32_selection() -> None:
    assert _pick(("a", "b", "c"), "s") == "b"
    assert _pick(("a", "b", "c", "d", "e"), "s") == "e"


def test_pick_salt_changes_the_choice() -> None:
    # The salt is part of the hashed string, and the two packs' salts select
    # different items off one seed.
    assert _pick(("a", "b", "c", "d", "e"), "s", salt="w:") == "b"
    assert _pick(("a", "b", "c", "d", "e"), "s", salt="t:") == "a"


def test_pick_salt_is_prefixed_not_suffixed() -> None:
    # "{salt}{seed}", not "{seed}{salt}": a suffixed salt would hash differently.
    assert _pick(("a", "b", "c"), "s", salt="w:") == "b"
    assert _pick(("a", "b", "c"), "sw:") == "c"


# -- _matches_bare ------------------------------------------------------------


def test_matches_bare_empty_text_is_false() -> None:
    assert _matches_bare(("hi",), "") is False
    assert _matches_bare(("hi",), "   ") is False
    assert _matches_bare(("hi",), "!!!") is False


def test_matches_bare_skips_empty_phrases() -> None:
    # A phrase that normalizes to nothing is skipped, not treated as a
    # zero-token wildcard over the whole message.
    assert _matches_bare(("!!!",), "there") is False
    assert _matches_bare(("",), "there") is False
    assert _matches_bare(("!!!", "hi"), "hi") is True


def test_matches_bare_phrase_alone_matches() -> None:
    assert _matches_bare(("hi",), "HI") is True
    assert _matches_bare(("good morning",), "Good  Morning!") is True


def test_matches_bare_allows_only_filler_after_phrase() -> None:
    assert _matches_bare(("hi",), "hi there team") is True
    assert _matches_bare(("hi",), "hi everyone folks peeps") is True
    assert _matches_bare(("hi",), "hi cow") is False


@pytest.mark.parametrize(
    "filler",
    sorted({"there", "team", "all", "everyone", "folks", "yall", "guys", "peeps", "bot"}),
)
def test_matches_bare_recognizes_each_filler_token(filler: str) -> None:
    assert _matches_bare(("hi",), f"hi {filler}") is True


def test_matches_bare_multi_token_phrase() -> None:
    assert _matches_bare(("good morning",), "good morning there") is True
    assert _matches_bare(("good morning",), "good morning report") is False
    # A shorter phrase is not satisfied by a longer configured one.
    assert _matches_bare(("hi there",), "hi") is False


def test_matches_bare_uses_elongation_collapsed_tokens() -> None:
    assert _matches_bare(("hi",), "hiiii") is True
    assert _matches_bare(("hi",), "heyyy there") is False  # "hey" != "hi"
    assert _matches_bare(("hey",), "heyyy there") is True
    assert _matches_bare(("hi",), "hiiii show me") is False


# -- match_greeting / match_help gates ----------------------------------------


def test_match_greeting_returns_the_exact_reply() -> None:
    pack = GreetingPack(enabled=True, phrases=("hi",), reply="hello there")
    assert match_greeting(_packs(greeting=pack), "hi") == "hello there"


def test_match_greeting_reads_the_greeting_pack_not_help() -> None:
    # greeting disabled, help enabled: the greeting matcher stays silent.
    packs = _packs(
        greeting=GreetingPack(enabled=False, phrases=("hi",), reply="g"),
        help=HelpPack(enabled=True, phrases=("hi",), reply="h"),
    )
    assert match_greeting(packs, "hi") is None


def test_match_help_returns_the_exact_reply() -> None:
    pack = HelpPack(enabled=True, phrases=("help",), reply="here is help")
    assert match_help(_packs(help=pack), "help") == "here is help"


def test_match_help_reads_the_help_pack_not_greeting() -> None:
    packs = _packs(
        greeting=GreetingPack(enabled=True, phrases=("help",), reply="g"),
        help=HelpPack(enabled=False, phrases=("help",), reply="h"),
    )
    assert match_help(packs, "help") is None


def test_match_greeting_enabled_but_no_phrases_is_none() -> None:
    pack = GreetingPack(enabled=True, phrases=(), reply="r")
    assert match_greeting(_packs(greeting=pack), "hi") is None


# -- sample_load / sample_tip -------------------------------------------------

_LINES = ("L0", "L1", "L2", "L3", "L4")
_TIPS = ("T0", "T1", "T2", "T3", "T4")


def _samplers() -> BehaviorPacks:
    return _packs(
        load=LoadPack(enabled=True, lines=_LINES),
        tips=TipsPack(enabled=True, tips=_TIPS),
    )


def test_sample_load_exact_seeded_choice() -> None:
    assert sample_load(_samplers(), "s") == "L1"
    assert sample_load(_samplers(), "omega") == "L0"


def test_sample_tip_exact_seeded_choice() -> None:
    assert sample_tip(_samplers(), "s") == "T0"
    assert sample_tip(_samplers(), "omega") == "T3"


def test_sample_load_empty_seed_returns_first_line() -> None:
    assert sample_load(_samplers(), "") == "L0"
    assert sample_tip(_samplers(), "") == "T0"


def test_sample_load_empty_line_text_is_none() -> None:
    # A configured-but-blank line collapses to None via ``or None``.
    assert sample_load(_packs(load=LoadPack(enabled=True, lines=("",))), "s") is None
    assert sample_tip(_packs(tips=TipsPack(enabled=True, tips=("",))), "s") is None


def test_samplers_ignore_the_other_pack_when_disabled() -> None:
    only_tips = _packs(tips=TipsPack(enabled=True, tips=_TIPS))
    only_load = _packs(load=LoadPack(enabled=True, lines=_LINES))
    assert sample_load(only_tips, "omega") is None
    assert sample_tip(only_load, "omega") is None


# -- coerce_setting -----------------------------------------------------------


def test_coerce_int_normalizes_to_canonical_decimal() -> None:
    assert coerce_setting(Setting(key="n", kind="int"), "007") == "7"
    assert coerce_setting(Setting(key="n", kind="int"), " 7 ") == "7"
    assert coerce_setting(Setting(key="n", kind="int"), "+7") == "7"
    # Boundary: exactly 1 is accepted.
    assert coerce_setting(Setting(key="n", kind="int"), "1") == "1"


@pytest.mark.parametrize("raw", ["x", "1.5", "", "  "])
def test_coerce_int_rejects_non_numbers_with_exact_message(raw: str) -> None:
    with pytest.raises(SettingError) as excinfo:
        coerce_setting(Setting(key="n", kind="int"), raw)
    assert str(excinfo.value) == "must be a whole number"
    # ``raise ... from None``: the underlying ValueError is suppressed.
    assert excinfo.value.__suppress_context__ is True


@pytest.mark.parametrize("raw", ["0", "-1", "-5"])
def test_coerce_int_rejects_below_one_with_exact_message(raw: str) -> None:
    with pytest.raises(SettingError) as excinfo:
        coerce_setting(Setting(key="n", kind="int"), raw)
    assert str(excinfo.value) == "must be 1 or more"


@pytest.mark.parametrize("raw", ["1", "true", "yes", "on", "TRUE", "Yes", "ON"])
def test_coerce_bool_truthy_tokens_normalize_to_true(raw: str) -> None:
    assert coerce_setting(Setting(key="b", kind="bool"), raw) == "true"


@pytest.mark.parametrize("raw", ["0", "false", "no", "off", "FALSE", "No", "OFF"])
def test_coerce_bool_falsy_tokens_normalize_to_false(raw: str) -> None:
    assert coerce_setting(Setting(key="b", kind="bool"), raw) == "false"


def test_coerce_bool_strips_surrounding_whitespace() -> None:
    assert coerce_setting(Setting(key="b", kind="bool"), " no ") == "false"


@pytest.mark.parametrize("raw", ["maybe", "2", "", "y"])
def test_coerce_bool_rejects_other_tokens_with_exact_message(raw: str) -> None:
    with pytest.raises(SettingError) as excinfo:
        coerce_setting(Setting(key="b", kind="bool"), raw)
    assert str(excinfo.value) == "use on or off"


def test_coerce_choice_membership_and_message() -> None:
    setting = Setting(key="c", kind="choice", choices=("a", "b"))
    assert coerce_setting(setting, " b ") == "b"
    with pytest.raises(SettingError) as excinfo:
        coerce_setting(setting, "z")
    assert str(excinfo.value) == "choose one of: a, b"


def test_coerce_choice_does_not_strip_configured_choices() -> None:
    # ``value`` is stripped, the choices are compared verbatim.
    setting = Setting(key="c", kind="choice", choices=(" a ",))
    with pytest.raises(SettingError):
        coerce_setting(setting, "a")


def test_coerce_str_trims_and_rejects_blank() -> None:
    assert coerce_setting(Setting(key="s", kind="str"), "  hi  ") == "hi"
    with pytest.raises(SettingError) as excinfo:
        coerce_setting(Setting(key="s", kind="str"), "   ")
    assert str(excinfo.value) == "cannot be empty"


def test_coerce_unknown_kind_falls_back_to_str() -> None:
    assert coerce_setting(Setting(key="x", kind="weird"), " v ") == "v"
    with pytest.raises(SettingError):
        coerce_setting(Setting(key="x", kind="weird"), "")


def test_coerce_treats_none_raw_as_empty() -> None:
    # ``(raw or "")`` makes a None safe rather than an AttributeError.
    with pytest.raises(SettingError) as excinfo:
        coerce_setting(Setting(key="s", kind="str"), None)  # type: ignore[arg-type]
    assert str(excinfo.value) == "cannot be empty"


def test_setting_error_is_a_value_error() -> None:
    assert issubclass(SettingError, ValueError)


# -- resolve_settings ---------------------------------------------------------

_RESOLVE = SettingsPack(
    enabled=True,
    settings=(
        Setting(key="page_size", kind="int", default="5"),
        Setting(key="notify", kind="bool", default="false"),
        Setting(key="severity", kind="choice", default="High", choices=("Low", "High")),
        Setting(key="label", kind="str", default="leaks"),
    ),
)


def test_resolve_settings_returns_exactly_the_declared_keys() -> None:
    resolved = resolve_settings(_packs(settings=_RESOLVE), {})
    assert set(resolved) == {"page_size", "notify", "severity", "label"}


def test_resolve_settings_override_is_coerced_and_not_overwritten() -> None:
    resolved = resolve_settings(_packs(settings=_RESOLVE), {"page_size": " 9 ", "notify": "ON"})
    assert resolved["page_size"] == "9"
    assert resolved["notify"] == "true"


def test_resolve_settings_invalid_override_falls_back_to_default() -> None:
    resolved = resolve_settings(
        _packs(settings=_RESOLVE),
        {"page_size": "-3", "notify": "maybe", "severity": " Nope "},
    )
    assert resolved["page_size"] == "5"
    assert resolved["notify"] == "false"
    assert resolved["severity"] == "High"


def test_resolve_settings_unknown_override_key_is_dropped() -> None:
    resolved = resolve_settings(_packs(settings=_RESOLVE), {"bogus": "x"})
    assert "bogus" not in resolved


def test_resolve_settings_coerces_a_valid_default() -> None:
    pack = SettingsPack(enabled=True, settings=(Setting(key="n", kind="int", default=" 7 "),))
    assert resolve_settings(_packs(settings=pack), {}) == {"n": "7"}


def test_resolve_settings_keeps_an_invalid_default_verbatim() -> None:
    pack = SettingsPack(enabled=True, settings=(Setting(key="n", kind="int", default="abc"),))
    assert resolve_settings(_packs(settings=pack), {}) == {"n": "abc"}


def test_resolve_settings_keeps_an_empty_str_default() -> None:
    pack = SettingsPack(enabled=True, settings=(Setting(key="s", kind="str", default=""),))
    assert resolve_settings(_packs(settings=pack), {}) == {"s": ""}


def test_resolve_settings_override_wins_over_an_invalid_default() -> None:
    pack = SettingsPack(enabled=True, settings=(Setting(key="n", kind="int", default="abc"),))
    assert resolve_settings(_packs(settings=pack), {"n": "3"}) == {"n": "3"}


def test_resolve_settings_disabled_is_empty_regardless_of_overrides() -> None:
    pack = SettingsPack(enabled=False, settings=_RESOLVE.settings)
    assert resolve_settings(_packs(settings=pack), {"page_size": "9"}) == {}


# -- ensure_hub_button --------------------------------------------------------


def _nav(**kwargs: str | bool) -> NavPack:
    return NavPack(enabled=True, hub_label="Help", hub_command="help", **kwargs)  # type: ignore[arg-type]


def test_hub_button_left_arrow_and_command_tuple() -> None:
    out = ensure_hub_button(_packs(nav=_nav()), [("Details", "details")])
    assert out == [("Details", "details"), ("← Help", "help")]


def test_hub_button_up_arrow_when_a_back_button_is_present() -> None:
    out = ensure_hub_button(_packs(nav=_nav()), [("← Reports", "reports")])
    assert out[-1] == ("↑ Help", "help")


def test_hub_button_back_detection_lstrips_label() -> None:
    # Leading whitespace still counts as a back button.
    out = ensure_hub_button(_packs(nav=_nav()), [("  ← Reports", "reports")])
    assert out[-1] == ("↑ Help", "help")


def test_hub_button_arrow_must_be_leading() -> None:
    # A label that merely contains the arrow is not a back button.
    out = ensure_hub_button(_packs(nav=_nav()), [("Back ←", "reports")])
    assert out[-1] == ("← Help", "help")


def test_hub_button_no_duplicate_only_matches_on_command() -> None:
    same_label_other_command = [("Help", "other")]
    out = ensure_hub_button(_packs(nav=_nav()), same_label_other_command)
    assert out == [("Help", "other"), ("← Help", "help")]


def test_hub_button_existing_hub_command_is_untouched() -> None:
    buttons = [("Home", "help"), ("X", "x")]
    assert ensure_hub_button(_packs(nav=_nav()), buttons) == buttons


def test_hub_button_empty_label_has_no_trailing_space() -> None:
    nav = NavPack(enabled=True, hub_label="", hub_command="help")
    assert ensure_hub_button(_packs(nav=nav), []) == [("←", "help")]


def test_hub_button_off_or_missing_command_is_a_copy() -> None:
    buttons = [("Details", "details")]
    assert ensure_hub_button(_packs(), buttons) == buttons
    no_cmd = NavPack(enabled=True, hub_label="Help", hub_command="")
    assert ensure_hub_button(_packs(nav=no_cmd), buttons) == buttons


def test_hub_button_returns_a_new_list_and_accepts_a_tuple() -> None:
    buttons = [("Details", "details")]
    out = ensure_hub_button(_packs(nav=_nav()), buttons)
    assert out is not buttons
    assert buttons == [("Details", "details")]  # input not mutated
    assert ensure_hub_button(_packs(nav=_nav()), (("D", "d"),)) == [
        ("D", "d"),
        ("← Help", "help"),
    ]


# -- from_config --------------------------------------------------------------


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.name == _LOGGER]


def test_from_config_falsy_inputs_are_all_off_without_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=_LOGGER)
    for falsy in (None, {}, "", 0, []):
        assert BehaviorPacks.from_config(falsy) == BehaviorPacks()  # type: ignore[arg-type]
    assert _warnings(caplog) == []


@pytest.mark.parametrize("bad", ["nav", ["nav"], 42, {1, 2}])
def test_from_config_non_mapping_warns_with_the_type(
    caplog: pytest.LogCaptureFixture, bad: object
) -> None:
    caplog.set_level(logging.WARNING, logger=_LOGGER)
    assert BehaviorPacks.from_config(bad) == BehaviorPacks()  # type: ignore[arg-type]
    messages = _warnings(caplog)
    assert len(messages) == 1
    assert "is not a mapping" in messages[0]
    assert type(bad).__name__ in messages[0]
    assert "defaulting to all-off" in messages[0]


def test_from_config_malformed_nested_pack_warns_and_is_total(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=_LOGGER)
    packs = BehaviorPacks.from_config({"nav": {"enabled": "banana"}})
    assert packs == BehaviorPacks()
    messages = _warnings(caplog)
    assert len(messages) == 1
    assert "malformed behavior_packs" in messages[0]
    assert "nav.enabled" in messages[0]


def test_from_config_accepts_a_mapping_subclass() -> None:
    data: dict[str, object] = {"greeting": {"enabled": True, "phrases": ["hi"], "reply": "yo"}}
    for mapping in (UserDict(data), MappingProxyType(data)):
        assert BehaviorPacks.from_config(mapping).greeting.reply == "yo"


def test_from_config_normalizes_nested_lists_to_tuples() -> None:
    packs = BehaviorPacks.from_config({"load": {"enabled": True, "lines": ["a", "b"]}})
    assert packs.load.lines == ("a", "b")
    assert isinstance(packs.load.lines, tuple)
    assert packs.tips.enabled is False  # unmentioned packs stay off


def test_from_config_ignores_unknown_top_level_keys() -> None:
    packs = BehaviorPacks.from_config(
        {"bogus": 1, "greeting": {"enabled": True, "phrases": ["hi"], "reply": "yo"}}
    )
    assert packs.greeting.reply == "yo"


# -- model defaults and frozen config -----------------------------------------


def test_pack_defaults() -> None:
    assert BehaviorPacks() == _packs()
    assert LoadPack().enabled is False
    assert LoadPack().lines == ()
    assert TipsPack().tips == ()
    assert GreetingPack().phrases == ()
    assert GreetingPack().reply == ""
    assert HelpPack().reply == ""
    assert NavPack().hub_label == ""
    assert NavPack().hub_command == ""
    assert SettingsPack().settings == ()


def test_setting_defaults() -> None:
    setting = Setting(key="k")
    assert setting.label == ""
    assert setting.kind == "str"
    assert setting.default == ""
    assert setting.help == ""
    assert setting.choices == ()
    assert setting.applies_live is True


def test_models_are_frozen() -> None:
    from pydantic import ValidationError

    for model in (BehaviorPacks(), LoadPack(), Setting(key="k"), NavPack()):
        with pytest.raises(ValidationError):
            model.__setattr__("enabled", True)


# -- _FILLER wiring through the public matchers -------------------------------


def test_bare_greeting_with_every_filler_via_public_matcher() -> None:
    pack = GreetingPack(enabled=True, phrases=("hey",), reply="yo")
    for filler in ("there", "team", "all", "everyone", "folks", "yall", "guys", "peeps", "bot"):
        assert match_greeting(_packs(greeting=pack), f"hey {filler}") == "yo"
