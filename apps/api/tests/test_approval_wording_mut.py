"""Unit-level pinning of approval wording branches and constants."""

import json

import pytest
from curie_api.approval_wording import (
    _DISPLAY_LIMIT,
    _MACHINE_PREFIX,
    _value,
    action_label,
    approval_display,
    describe_approval,
    presentation_text,
)

_NOTICE = "Details exceed this preview; review the original request before approving."
_INCOMPLETE = "Details are incomplete; review the original request before approving."


# --- action_label: input validation -----------------------------------------


@pytest.mark.parametrize("tool", [None, 17, True, 3.5, ["Bash"], {"a": 1}])
def test_action_label_non_strings_and_non_identifiers_read_as_action(tool: object) -> None:
    assert action_label(tool) == "action"


@pytest.mark.parametrize(
    "tool",
    ["", " ", "bad\nname", "two words", "a.b", "mcp__acme__x y", "a/b", "Read ", " Read"],
)
def test_action_label_rejects_strings_that_are_not_a_single_identifier(tool: str) -> None:
    assert action_label(tool) == "action"


# --- action_label: MCP namespace --------------------------------------------


@pytest.mark.parametrize(
    "tool",
    ["mcp__acme__", "mcp__only", "mcp__", "mcp____name", "mcp__a____name", "mcp__a__b__"],
)
def test_action_label_malformed_mcp_names_read_as_action(tool: str) -> None:
    assert action_label(tool) == "action"


@pytest.mark.parametrize(
    ("tool", "expected"),
    [
        ("mcp__acme__file_attachment", "file attachment"),
        ("mcp__acme__nested__createInvoice", "create invoice"),
        ("mcp__a__b", "b"),
        ("mcp__acme__Bash", "bash"),
        ("mcp__acme__-", "action"),
    ],
)
def test_action_label_uses_the_last_mcp_suffix(tool: str, expected: str) -> None:
    assert action_label(tool) == expected


# --- action_label: native mapping -------------------------------------------


@pytest.mark.parametrize(
    ("tool", "expected"),
    [
        ("Bash", "shell request"),
        ("Skill", "instruction request"),
        ("Read", "read file"),
        ("Write", "write file"),
        ("Edit", "edit file"),
        ("MultiEdit", "edit files"),
        ("Glob", "find files"),
        ("Grep", "search files"),
        ("WebFetch", "fetch web page"),
        ("WebSearch", "search web"),
    ],
)
def test_action_label_native_ids_map_exactly(tool: str, expected: str) -> None:
    assert action_label(tool) == expected


@pytest.mark.parametrize(
    ("tool", "expected"),
    [
        ("bash", "bash"),
        ("BASH", "bash"),
        ("Readme", "readme"),
        ("Read_x", "read x"),
        ("Multi_Edit", "multi edit"),
    ],
)
def test_action_label_native_mapping_is_case_and_shape_exact(tool: str, expected: str) -> None:
    assert action_label(tool) == expected


# --- action_label: identifier decomposition ---------------------------------


@pytest.mark.parametrize(
    ("tool", "expected"),
    [
        ("XMLHttpRequest", "xml http request"),
        ("HTTPServer", "http server"),
        ("version2Value", "version2 value"),
        ("ABc", "a bc"),
        ("createInvoice", "create invoice"),
        ("A1B2", "a1 b2"),
    ],
)
def test_action_label_splits_camel_and_acronym_runs(tool: str, expected: str) -> None:
    assert action_label(tool) == expected


@pytest.mark.parametrize(
    ("tool", "expected"),
    [
        ("restart-deployment", "restart deployment"),
        ("restart_deployment", "restart deployment"),
        ("a__b", "a b"),
        ("a--b", "a b"),
        ("a_-b", "a b"),
        ("___", "action"),
        ("---", "action"),
        ("_a_", "a"),
        ("계정조회", "계정조회"),
        ("123abc", "123abc"),
    ],
)
def test_action_label_normalizes_separators_and_preserves_unicode(tool: str, expected: str) -> None:
    assert action_label(tool) == expected


# --- presentation_text: MCP references --------------------------------------


def test_presentation_text_replaces_a_sentence_final_mcp_reference() -> None:
    assert presentation_text("Review mcp__acme__send_message.", None) == "Review send message."


def test_presentation_text_replaces_each_mcp_reference_in_a_run() -> None:
    text = "mcp__acme__send_message then mcp__acme__nested__createInvoice."
    assert presentation_text(text, None) == "send message then create invoice."


def test_presentation_text_handles_closing_punctuation_after_an_mcp_reference() -> None:
    assert presentation_text("Use mcp__acme__send_message!)", None) == "Use send message!)"


@pytest.mark.parametrize(
    "text",
    [
        "Review mcp__acme__send_message.json",
        "Review /tmp/mcp__acme__send_message",
        "Review https://example.com/mcp__acme__send_message",
        "Review prefixmcp__acme__send_message",
        "Review a/mcp__acme__send_message",
        "Review mcp__acme__send_message/x",
    ],
)
def test_presentation_text_leaves_paths_and_identifier_continuations(text: str) -> None:
    assert presentation_text(text, None) == text


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Review mcp__acme__send_message-x", "Review send message x"),
        ("Review mcp__acme__send_message_2", "Review send message 2"),
    ],
)
def test_presentation_text_treats_trailing_identifier_chars_as_part_of_the_name(
    text: str, expected: str
) -> None:
    assert presentation_text(text, None) == expected


def test_presentation_text_does_not_match_an_mcp_reference_after_a_dot() -> None:
    assert (
        presentation_text("Review thing.mcp__acme__send_message", None)
        == "Review thing.mcp__acme__send_message"
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Review mcp__acme__send_message. Next", "Review send message. Next"),
        ("Review mcp__acme__send_message.)", "Review send message.)"),
        ("Review mcp__acme__send_message.\nNext", "Review send message.\nNext"),
        ("Review mcp__acme__send_message.`", "Review send message.`"),
    ],
)
def test_presentation_text_accepts_prose_periods_after_an_mcp_reference(
    text: str, expected: str
) -> None:
    assert presentation_text(text, None) == expected


def test_presentation_text_keeps_a_reference_tightly_joined_by_a_period() -> None:
    text = "Review mcp__acme__send_message.Next"
    assert presentation_text(text, None) == text


def test_presentation_text_replaces_a_bare_mcp_id_even_when_it_is_the_tool() -> None:
    assert presentation_text("mcp__acme__send_message", "mcp__acme__send_message") == "send message"


# --- presentation_text: native tools ----------------------------------------


def test_presentation_text_rewrites_only_quoted_native_words() -> None:
    assert presentation_text("`Read` and `Write` here", "Read") == "`read file` and `Write` here"


def test_presentation_text_leaves_an_unquoted_native_word_alone() -> None:
    text = "Read permissions are granted."
    assert presentation_text(text, "Read") == text


def test_presentation_text_quoted_native_word_is_still_rewritten_inside_prose() -> None:
    assert (
        presentation_text("the `Bash` tool, Read later", "Bash")
        == "the `shell request` tool, Read later"
    )


# --- presentation_text: non-native tools ------------------------------------


def test_presentation_text_replaces_a_sentence_final_custom_reference() -> None:
    assert (
        presentation_text("Please restart-deployment.", "restart-deployment")
        == "Please restart deployment."
    )


def test_presentation_text_replaces_a_custom_reference_before_punctuation() -> None:
    assert (
        presentation_text("Please restart-deployment, then wait", "restart-deployment")
        == "Please restart deployment, then wait"
    )


@pytest.mark.parametrize(
    "text",
    [
        "restart-deployment.json",
        "/restart-deployment",
        "a/restart-deployment",
        "restart-deployment_x",
        "restart-deployment-x",
        "prefix.restart-deployment",
    ],
)
def test_presentation_text_leaves_custom_identifier_continuations(text: str) -> None:
    assert presentation_text(text, "restart-deployment") == text


def test_presentation_text_skips_the_custom_scan_for_an_empty_tool() -> None:
    assert presentation_text("action here", "") == "action here"


def test_presentation_text_skips_the_custom_scan_for_an_mcp_tool() -> None:
    assert presentation_text("nothing to change", "mcp__acme__go") == "nothing to change"


def test_presentation_text_escapes_a_regex_metacharacter_tool() -> None:
    assert presentation_text("call a.b now", "a.b") == "call action now"


def test_presentation_text_replaces_every_occurrence_of_a_custom_reference() -> None:
    assert (
        presentation_text("a restart-deployment b restart-deployment.", "restart-deployment")
        == "a restart deployment b restart deployment."
    )


def test_presentation_text_ignores_a_non_string_tool() -> None:
    assert presentation_text("nothing", None) == "nothing"


# --- _value -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("plain", '"plain"'),
        ("café 문", '"café 문"'),
        ({"a": 1}, '{"a": 1}'),
        ([1, "two", None], '[1, "two", null]'),
        ({}, "{}"),
        ([], "[]"),
    ],
)
def test_value_json_encodes_string_dict_and_list(value: object, expected: str) -> None:
    assert _value(value) == expected


def test_value_escapes_semicolons_in_keys_and_values() -> None:
    encoded = _value({"a;b": "c;d"})
    assert encoded == '{"a\\u003bb": "c\\u003bd"}'
    assert ";" not in encoded
    assert json.loads(encoded) == {"a;b": "c;d"}


def test_value_escapes_semicolons_in_nested_lists() -> None:
    assert _value(["x;y"]) == '["x\\u003by"]'


def test_value_escapes_zero_width_and_other_format_characters() -> None:
    assert _value("​") == '"\\u200b"'


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("before‮after", '"before\\u202eafter"'),
        ("before after", '"before\\u2028after"'),
        ("before after", '"before\\u2029after"'),
        ("before\x7fafter", '"before\\u007fafter"'),
    ],
)
def test_value_escapes_invisible_unicode_categories(value: str, expected: str) -> None:
    assert _value(value) == expected


@pytest.mark.parametrize(("value", "expected"), [(True, "yes"), (False, "no")])
def test_value_renders_booleans_as_yes_and_no(value: bool, expected: str) -> None:
    assert _value(value) == expected


def test_value_renders_none_as_none() -> None:
    assert _value(None) == "none"


@pytest.mark.parametrize(
    ("value", "expected"),
    [(1, "1"), (0, "0"), (-3, "-3"), (1.5, "1.5"), ((1, 2), "(1, 2)")],
)
def test_value_falls_back_to_str_for_other_types(value: object, expected: str) -> None:
    assert _value(value) == expected


# --- describe_approval: shape -----------------------------------------------


def test_describe_approval_prefix_and_sorted_fields() -> None:
    assert (
        describe_approval("mcp__acme__apply_grant", {"zeta": "z", "alpha": "a"})
        == 'Approve apply grant. Alpha: "a"; Zeta: "z"'
    )


def test_describe_approval_capitalizes_each_field_label_via_action_label() -> None:
    assert (
        describe_approval("mcp__acme__go", {"requestId": "r", "Bash": "ls"})
        == 'Approve go. Shell request: "ls"; Request id: "r"'
    )


def test_describe_approval_renders_non_string_values_through_value() -> None:
    assert (
        describe_approval("mcp__acme__go", {"a": True, "b": None, "c": [1], "d": 3})
        == "Approve go. A: yes; B: none; C: [1]; D: 3"
    )


def test_describe_approval_with_no_arguments_reports_incomplete() -> None:
    assert describe_approval("mcp__acme__go", None) == "Approve go. " + _INCOMPLETE


def test_describe_approval_with_empty_arguments_adds_nothing() -> None:
    assert describe_approval("mcp__acme__go", {}) == "Approve go."


def test_describe_approval_with_only_the_ticket_adds_nothing() -> None:
    assert describe_approval("mcp__acme__go", {"approval_ticket": "x"}) == "Approve go."


def test_describe_approval_keeps_a_nested_ticket_member() -> None:
    nested = {"approval_ticket": "nested"}
    assert describe_approval("mcp__acme__go", {"payload": nested}) == (
        "Approve go. Payload: " + json.dumps(nested)
    )


def test_describe_approval_does_not_mutate_arguments() -> None:
    arguments = {"note": "n", "approval_ticket": "x"}
    describe_approval("mcp__acme__go", arguments)
    assert arguments == {"note": "n", "approval_ticket": "x"}


def test_describe_approval_sorts_on_raw_keys_before_labelling() -> None:
    assert (
        describe_approval("mcp__acme__go", {"zzz": "z", "file-name": "f"})
        == 'Approve go. File name: "f"; Zzz: "z"'
    )


def test_describe_approval_labels_an_mcp_key_by_its_last_suffix() -> None:
    assert describe_approval("mcp__acme__go", {"mcp__acme__Bash": "ls"}) == 'Approve go. Bash: "ls"'


def test_describe_approval_labels_the_tool_argument_itself() -> None:
    assert describe_approval("Bash", {"a": "b"}) == 'Approve shell request. A: "b"'


def test_describe_approval_with_a_non_string_tool_reads_as_action() -> None:
    assert describe_approval(None, {"a": "b"}) == 'Approve action. A: "b"'


# --- describe_approval: display bound ---------------------------------------


def test_display_limit_constant_is_2400() -> None:
    assert _DISPLAY_LIMIT == 2400


@pytest.mark.parametrize("size", [2382, 2383])
def test_describe_approval_at_or_below_the_limit_is_not_truncated(size: int) -> None:
    text = describe_approval("mcp__acme__go", {"a": "x" * size})
    assert len(text) <= _DISPLAY_LIMIT
    assert _NOTICE not in text
    assert text.endswith('"')


def test_describe_approval_just_over_the_limit_is_truncated() -> None:
    text = describe_approval("mcp__acme__go", {"a": "x" * 2384})
    assert len(text) == _DISPLAY_LIMIT + len("… " + _NOTICE)
    assert text == text[:_DISPLAY_LIMIT] + "… " + _NOTICE


def test_describe_approval_reorders_short_fields_ahead_of_a_long_value() -> None:
    text = describe_approval("mcp__acme__go", {"note": "n" * 5000, "id": "z"})
    assert text.startswith('Approve go. Id: "z"; Note: "nn')
    assert text.endswith("… " + _NOTICE)
    assert len(text) == _DISPLAY_LIMIT + len("… " + _NOTICE)


def test_describe_approval_does_not_count_the_dropped_ticket_toward_the_limit() -> None:
    text = describe_approval("mcp__acme__go", {"a": "x" * 2383, "approval_ticket": "t" * 5000})
    assert len(text) <= _DISPLAY_LIMIT
    assert _NOTICE not in text


# --- approval_display: machine summaries ------------------------------------


def test_machine_prefix_constant_is_exact() -> None:
    assert _MACHINE_PREFIX == "Tool call awaiting approval: "


def test_approval_display_decodes_a_machine_payload_when_no_arguments_given() -> None:
    summary = 'Tool call awaiting approval: mcp__acme__go {"note": "machine"}'
    assert approval_display(summary) == 'Approve go. Note: "machine"'


def test_approval_display_uses_the_summary_name_when_no_tool_is_given() -> None:
    summary = 'Tool call awaiting approval: restart-deployment {"a": 1}'
    assert approval_display(summary) == "Approve restart deployment. A: 1"


def test_approval_display_falls_back_to_the_name_for_an_empty_tool() -> None:
    summary = 'Tool call awaiting approval: mcp__acme__go {"a": 1}'
    assert approval_display(summary, "") == "Approve go. A: 1"


def test_approval_display_prefers_supplied_arguments_over_the_payload() -> None:
    summary = 'Tool call awaiting approval: mcp__acme__go {"note": "machine"}'
    assert approval_display(summary, None, {"note": "stored"}) == 'Approve go. Note: "stored"'


def test_approval_display_empty_arguments_are_not_treated_as_missing() -> None:
    summary = 'Tool call awaiting approval: mcp__acme__go {"note": "machine"}'
    assert approval_display(summary, None, {}) == "Approve go."


@pytest.mark.parametrize(
    "payload",
    ["not-json", "[1, 2]", '"text"', "123", "", "null", "true"],
)
def test_approval_display_non_object_payload_reports_incomplete(payload: str) -> None:
    summary = f"Tool call awaiting approval: mcp__acme__go {payload}".rstrip()
    text = approval_display(summary)
    assert text == "Approve go. " + _INCOMPLETE


def test_approval_display_machine_summary_without_payload_reports_incomplete() -> None:
    assert approval_display("Tool call awaiting approval: mcp__acme__go") == (
        "Approve go. " + _INCOMPLETE
    )


def test_approval_display_payload_with_a_trailing_word_is_not_object_json() -> None:
    summary = 'Tool call awaiting approval: mcp__acme__go {"a": 1} trailing'
    assert approval_display(summary) == "Approve go. " + _INCOMPLETE


def test_approval_display_machine_payload_drops_the_ticket() -> None:
    summary = 'Tool call awaiting approval: mcp__acme__go {"note": "n", "approval_ticket": "t"}'
    assert approval_display(summary) == 'Approve go. Note: "n"'


# --- approval_display: non-machine summaries --------------------------------


def test_approval_display_leaves_non_machine_summary_for_presentation_text() -> None:
    assert approval_display("Approve the revised budget", None) == "Approve the revised budget"


def test_approval_display_non_machine_summary_still_normalizes_references() -> None:
    assert approval_display("Review mcp__acme__send_message.", None) == "Review send message."


def test_approval_display_requires_the_prefix_at_the_start() -> None:
    text = "See Tool call awaiting approval: restart-deployment"
    assert approval_display(text, None) == text


def test_approval_display_non_machine_summary_uses_the_tool_parameter() -> None:
    assert (
        approval_display("Please restart-deployment.", "restart-deployment")
        == "Please restart deployment."
    )
