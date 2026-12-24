"""Structured-reply rendering + the curie-reply parsing convention (pure)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest
from channel_protocol import Action, ChoiceIntent, ConfirmIntent, OutboundMessage, Reply
from curie_channel_gateway.slack.blocks import (
    _reply_from_message,
    chunk,
    parse_reply,
    render,
    to_blocks,
)
from curie_worker.behaviorpacks import NavPack

# The decision instant the settled-card tests pin, and its Slack date token
# (``<!date^unix^token_string|fallback>``, rendered only in mrkdwn: "Date
# formatting", https://docs.slack.dev/messaging/formatting-message-text).
_DECIDED = datetime(2026, 9, 21, 14, 13, 20, tzinfo=UTC)
_DECIDED_TOKEN = "<!date^1790000000^{date_short_pretty} at {time}|2026-09-21 14:13 UTC>"

# An enabled nav pack, same shape as tests/test_behaviorpacks.py.
_NAV = NavPack(enabled=True, hub_label="Help", hub_command="help")


def _action_ids(blocks: list[dict]) -> list[str]:
    return [e["action_id"] for b in blocks if b["type"] == "actions" for e in b["elements"]]


def _action_labels(blocks: list[dict]) -> list[str]:
    return [e["text"]["text"] for b in blocks if b["type"] == "actions" for e in b["elements"]]


_BLOCK = """Here you go:

```curie-reply
{"header": "Top leaks", "text": "**3** open", "fields": [["Open", "3"]],
 "buttons": [["Details", "details"], ["← Back", "home"]], "footer": "now"}
```"""


def _types(blocks: list[dict]) -> list[str]:
    return [b["type"] for b in blocks]


def test_to_blocks_orders_and_renders_parts() -> None:
    reply = Reply(
        text="body",
        header="Title",
        fields=[("A", "1")],
        buttons=[("Go", "go")],
        footer="foot",
    )
    assert _types(to_blocks(reply)) == ["header", "section", "section", "actions", "context"]


def test_to_blocks_sorts_nav_buttons_leftmost() -> None:
    reply = Reply(text="x", buttons=[("Details", "details"), ("← Back", "home")])
    actions = next(b for b in to_blocks(reply) if b["type"] == "actions")
    labels = [e["text"]["text"] for e in actions["elements"]]
    assert labels == ["← Back", "Details"]  # nav sorted to the front


def test_confirm_intent_prompt_reaches_the_reply() -> None:
    """#454: ConfirmIntent's `prompt` -- the actual question -- must not be
    dropped when projecting the channel-neutral contract into this Slack
    renderer's Reply. Before this fix, an approver saw bare Approve/Cancel
    buttons with no question attached."""
    message = OutboundMessage(
        version="1.0",
        text="Ready when you are.",
        interaction=ConfirmIntent(
            kind="confirm",
            id="deploy",
            prompt="Deploy revenue-leak to prod?",
            confirm=Action(label="Deploy", value="deploy"),
            cancel=Action(label="Cancel", value="cancel"),
        ),
    )
    reply = _reply_from_message(message)
    assert reply.action_prompt == "Deploy revenue-leak to prod?"


def test_choice_intent_prompt_reaches_the_reply() -> None:
    message = OutboundMessage(
        version="1.0",
        text="Pick one.",
        interaction=ChoiceIntent(
            kind="choice",
            id="repo",
            prompt="Which repository?",
            options=[Action(label="Curie", value="curie-eng/curie")],
        ),
    )
    reply = _reply_from_message(message)
    assert reply.action_prompt == "Which repository?"


def test_choice_intent_with_no_prompt_reaches_the_reply_as_none() -> None:
    # ChoiceIntent.prompt is optional (ConfirmIntent.prompt is not); a choice
    # with no prompt renders no extra section, not an empty one.
    message = OutboundMessage(
        version="1.0",
        text="Pick one.",
        interaction=ChoiceIntent(
            kind="choice",
            id="repo",
            options=[Action(label="Curie", value="curie-eng/curie")],
        ),
    )
    reply = _reply_from_message(message)
    assert reply.action_prompt is None


def test_action_prompt_renders_as_its_own_section_before_the_actions_block() -> None:
    reply = Reply(
        text="body",
        buttons=[("Deploy", "deploy"), ("Cancel", "cancel")],
        action_prompt="Deploy revenue-leak to prod?",
    )
    blocks = to_blocks(reply)
    assert _types(blocks) == ["section", "section", "actions"]
    assert blocks[1]["text"]["text"] == "Deploy revenue-leak to prod?"


def test_no_action_prompt_adds_no_extra_section() -> None:
    reply = Reply(text="body", buttons=[("Go", "go")])
    assert _types(to_blocks(reply)) == ["section", "actions"]


def test_chunk_splits_long_text_under_limit() -> None:
    pieces = chunk("x" * 7000, limit=2900)
    assert all(len(p) <= 2900 for p in pieces)
    assert "".join(pieces) == "x" * 7000


def test_parse_reply_extracts_a_complete_block() -> None:
    reply = parse_reply(_BLOCK)
    assert reply is not None
    assert reply.header == "Top leaks"
    assert reply.fields == [("Open", "3")]
    assert ("← Back", "home") in reply.buttons


def test_parse_reply_maps_versioned_choice_contract_to_slack_actions() -> None:
    reply = parse_reply(
        "```curie-reply\n"
        '{"version":"1.0","text":"Which view?","interaction":'
        '{"kind":"choice","id":"view","options":['
        '{"label":"Open issues","value":"show open issues"}]}}\n'
        "```"
    )
    assert reply is not None
    assert reply.text == "Which view?"
    assert reply.buttons == [("Open issues", "show open issues")]


def test_parse_reply_maps_versioned_confirmation_to_two_actions() -> None:
    reply = parse_reply(
        "```curie-reply\n"
        '{"version":"1.0","text":"Deploy?","interaction":'
        '{"kind":"confirm","id":"deploy","prompt":"Deploy?",'
        '"confirm":{"label":"Deploy","value":"deploy"},'
        '"cancel":{"label":"Cancel","value":"cancel"}}}\n'
        "```"
    )
    assert reply is not None
    assert reply.buttons == [("Deploy", "deploy"), ("Cancel", "cancel")]


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(
            '```curie-reply\n{"version":"1.0","text":"x","blocks":[]}\n```',
            id="versioned-reply-with-channel-native-fields",
        ),
        pytest.param("just a normal answer", id="no-block"),
        pytest.param("```curie-reply\n{not json}\n```", id="bad-json"),
    ],
)
def test_parse_reply_returns_none(raw: str) -> None:
    assert parse_reply(raw) is None


def test_render_complete_block_returns_blocks() -> None:
    text, blocks = render(_BLOCK)
    assert blocks is not None
    assert _types(blocks)[0] == "header"
    assert "raw" not in text.lower()  # fallback text is the reply body, not JSON


def test_render_hides_half_streamed_block() -> None:
    # Fence opened mid-stream, not yet closed: never show the raw JSON.
    partial = 'Working...\n```curie-reply\n{"header": "T'
    text, blocks = render(partial)
    assert blocks is None
    assert "curie-reply" not in text
    assert text.startswith("Working")


def test_render_plain_text_is_mrkdwn() -> None:
    text, blocks = render("**hi** [x](http://y)")
    assert blocks is None
    assert text == "*hi* <http://y|x>"


# -- nav pack wiring into the render path -------------------------------------
# Contract: to_blocks(reply, nav=None) / render(text, nav=None) gain an optional
# nav: NavPack | None. When nav is enabled, the hub button is appended to the
# actions block before it is emitted; when nav is None/disabled, output is
# byte-identical to today (no hub button).


def test_to_blocks_appends_hub_button_when_nav_enabled() -> None:
    reply = Reply(text="x", buttons=[("Details", "details")])
    blocks = to_blocks(reply, nav=_NAV)
    assert "help" in _action_ids(blocks)  # the hub command reached the actions block
    assert "← Help" in _action_labels(blocks)  # left-arrow: no back button present


def test_to_blocks_nav_none_is_identical_to_no_nav() -> None:
    reply = Reply(text="x", buttons=[("Details", "details")])
    assert to_blocks(reply, nav=None) == to_blocks(reply)
    assert "help" not in _action_ids(to_blocks(reply, nav=None))


def test_to_blocks_disabled_nav_adds_no_hub_button() -> None:
    disabled = NavPack(enabled=False, hub_label="Help", hub_command="help")
    reply = Reply(text="x", buttons=[("Details", "details")])
    assert to_blocks(reply, nav=disabled) == to_blocks(reply)
    assert "help" not in _action_ids(to_blocks(reply, nav=disabled))


def test_render_applies_nav_hub_button() -> None:
    # _BLOCK already carries a "← Back" nav button, so the hub is above -> "↑".
    _text, blocks = render(_BLOCK, nav=_NAV)
    assert blocks is not None
    assert "help" in _action_ids(blocks)
    assert "↑ Help" in _action_labels(blocks)


def test_render_without_nav_has_no_hub_button() -> None:
    _text, blocks = render(_BLOCK)
    assert blocks is not None
    assert "help" not in _action_ids(blocks)


# --- #31: status context + link buttons --------------------------------------


def test_status_renders_as_first_context_block() -> None:
    reply = Reply(text="body", status="Running the numbers")
    blocks = to_blocks(reply)
    first = blocks[0]
    assert first["type"] == "context"
    assert first["elements"] == [{"type": "mrkdwn", "text": "Running the numbers"}]


def test_status_is_rendered_as_authored_not_mrkdwn_converted() -> None:
    # Like footer, status is a context line rendered as-authored (no Markdown ->
    # mrkdwn conversion); a Markdown link stays verbatim rather than <url|label>.
    reply = Reply(text="body", status="**bold** [x](http://y)")
    first = to_blocks(reply)[0]
    assert first["type"] == "context"
    assert first["elements"][0]["text"] == "**bold** [x](http://y)"


def test_parse_reply_extracts_status() -> None:
    reply = parse_reply('```curie-reply\n{"status": "Working", "text": "b"}\n```')
    assert reply is not None
    assert reply.status == "Working"


def test_parse_reply_status_is_none_without_the_key() -> None:
    reply = parse_reply('```curie-reply\n{"text": "b"}\n```')
    assert reply is not None
    assert reply.status is None


def test_links_render_as_url_buttons() -> None:
    reply = Reply(text="x", links=[("Docs", "https://x/y")])
    actions = [b for b in to_blocks(reply) if b["type"] == "actions"]
    assert len(actions) == 1
    elements = actions[0]["elements"]
    assert len(elements) == 1
    el = elements[0]
    assert el["url"] == "https://x/y"
    assert el["text"]["text"] == "Docs"
    assert "action_id" not in el  # a URL button is interactive without the dispatcher


def test_links_with_invalid_url_are_dropped() -> None:
    # Only the absolute http(s) link survives; empty / relative / non-URL are dropped
    # so one malformed url never makes Slack reject the whole reply.
    reply = Reply(
        text="x",
        links=[("Good", "https://ok.com"), ("Empty", ""), ("Rel", "/relative"), ("Bad", "None")],
    )
    actions = [b for b in to_blocks(reply) if b["type"] == "actions"]
    assert len(actions) == 1
    elements = actions[0]["elements"]
    assert len(elements) == 1
    assert elements[0]["url"] == "https://ok.com"
    labels = [e["text"]["text"] for e in elements]
    assert "Empty" not in labels
    assert "Rel" not in labels
    assert "Bad" not in labels


def test_links_all_invalid_emits_no_actions_block() -> None:
    # Every link url is invalid and there are no buttons: no actions block at all.
    reply = Reply(text="x", links=[("Empty", ""), ("Rel", "/relative"), ("Bad", "None")])
    assert not any(b["type"] == "actions" for b in to_blocks(reply))


def test_parse_reply_extracts_links() -> None:
    reply = parse_reply('```curie-reply\n{"links": [["Docs", "https://x/y"]], "text": "b"}\n```')
    assert reply is not None
    assert reply.links == [("Docs", "https://x/y")]


def test_parse_reply_drops_malformed_links() -> None:
    reply = parse_reply(
        "```curie-reply\n"
        '{"links": [["only-one"], ["a", "b", "c"], ["Docs", "https://x/y"]], "text": "b"}\n'
        "```"
    )
    assert reply is not None
    assert reply.links == [("Docs", "https://x/y")]  # 1-elem and 3-elem entries dropped


def test_to_blocks_full_order_with_status_and_links() -> None:
    reply = Reply(
        text="body",
        status="Working",
        header="Title",
        fields=[("A", "1")],
        buttons=[("Go", "go")],
        links=[("Docs", "https://x/y")],
        footer="foot",
    )
    blocks = to_blocks(reply)
    assert _types(blocks) == [
        "context",  # status first
        "header",
        "section",  # fields
        "section",  # body
        "actions",  # buttons
        "actions",  # links
        "context",  # footer last
    ]
    actions = [b for b in blocks if b["type"] == "actions"]
    # First actions block is buttons (action_id elements), second is links (url).
    assert all("action_id" in e for e in actions[0]["elements"])
    assert all("url" in e for e in actions[1]["elements"])
    # status context is first, footer context is last.
    assert blocks[0]["elements"][0]["text"] == "Working"
    assert blocks[-1]["elements"][0]["text"] == "foot"


def test_backward_compatible_without_status_or_links() -> None:
    # Defaults (status None, links empty) add ZERO blocks: identical to today.
    reply = Reply(header="H", text="body", footer="f")
    blocks = to_blocks(reply)
    assert _types(blocks) == ["header", "section", "context"]
    # No status context leading, and no links actions block anywhere.
    assert not any(b["type"] == "actions" for b in blocks)
    assert blocks[0]["type"] == "header"  # header first, not a status context


# --- #228: clamp Block Kit output to Slack's hard limits ----------------------
# Slack rejects the whole message (and the turn's reply is lost) if any block
# exceeds its documented cap. to_blocks must clamp so the reply is always
# deliverable, whatever the model authored. Tests assert the length/count
# invariant only, leaving the exact truncation style to the implementer.


def test_header_text_clamped_to_150() -> None:
    reply = Reply(text="body", header="H" * 200)
    header = next(b for b in to_blocks(reply) if b["type"] == "header")
    assert len(header["text"]["text"]) <= 150


def test_button_label_clamped_to_75() -> None:
    reply = Reply(text="body", buttons=[("x" * 200, "y" * 400)])
    actions = next(b for b in to_blocks(reply) if b["type"] == "actions")
    element = actions["elements"][0]
    assert len(element["text"]["text"]) <= 75


def test_action_id_clamped_to_255() -> None:
    reply = Reply(text="body", buttons=[("x" * 200, "y" * 400)])
    actions = next(b for b in to_blocks(reply) if b["type"] == "actions")
    element = actions["elements"][0]
    assert len(element["action_id"]) <= 255


def test_section_fields_capped_at_10() -> None:
    reply = Reply(text="body", fields=[(f"k{i}", f"v{i}") for i in range(15)])
    section = next(b for b in to_blocks(reply) if b["type"] == "section" and "fields" in b)
    assert len(section["fields"]) == 10


def test_total_blocks_capped_at_50() -> None:
    # ~150000 non-newline chars chunk into ~52 sections (target ~2900); with a
    # header on top that is well over Slack's 50-block ceiling.
    reply = Reply(text="x" * 150_000, header="Title")
    assert len(to_blocks(reply)) <= 50


def test_render_preserves_fallback_text_for_lossless_delivery() -> None:
    # The adapter partitions the complete rendered text into safe messages;
    # truncating here would make continuation delivery irreversibly lossy.
    text = "```curie-reply\n" + json.dumps({"header": "H", "text": "x" * 60000}) + "\n```"
    rendered_text, blocks = render(text)
    assert blocks is not None
    assert rendered_text == "x" * 60000


def test_approval_card_shape_and_click_contract() -> None:
    # The card carries what needs approval, who asked, and two buttons whose
    # action ids are the dispatcher's click contract with the record id as value.
    from curie_channel_gateway.slack.approval_actions import APPROVE_ACTION_ID, REJECT_ACTION_ID
    from curie_channel_gateway.slack.blocks import approval_card

    fallback, card = approval_card(
        approval_id="appr-1",
        summary="Give ACME a 20% discount",
        requested_by="U0EXAMPLE1",
    )
    assert "Give ACME a 20% discount" in fallback
    assert card[0]["type"] == "header"
    assert "Give ACME a 20% discount" in card[1]["text"]["text"]
    assert "<@U0EXAMPLE1>" in card[2]["elements"][0]["text"]

    actions = card[-1]
    assert actions["type"] == "actions"
    approve, reject = actions["elements"]
    assert approve["action_id"] == APPROVE_ACTION_ID
    assert approve["value"] == "appr-1"
    assert approve["style"] == "primary"
    assert reject["action_id"] == REJECT_ACTION_ID
    assert reject["value"] == "appr-1"
    assert reject["style"] == "danger"


def test_approval_card_renders_allow_free_text_as_the_note_buttons() -> None:
    """ADR-0020's semantic field, rendered by this adapter (#1053).

    `allow_free_text` says only "this decision may carry free text"; Slack
    expresses that as a dialog opened by the click, so the card swaps in the
    note-collecting action ids. Everything else about the card is unchanged --
    the note is an enrichment, not a different card.
    """

    from curie_channel_gateway.slack.approval_actions import (
        APPROVE_ACTION_ID,
        APPROVE_NOTE_ACTION_ID,
        REJECT_ACTION_ID,
        REJECT_NOTE_ACTION_ID,
    )
    from curie_channel_gateway.slack.blocks import approval_card

    _, plain = approval_card(
        approval_id="appr-1", summary="Give ACME a 20% discount", requested_by="U_AE"
    )
    _, with_note = approval_card(
        approval_id="appr-1",
        summary="Give ACME a 20% discount",
        requested_by="U_AE",
        allow_free_text=True,
    )

    plain_approve, plain_reject = plain[-1]["elements"]
    note_approve, note_reject = with_note[-1]["elements"]
    assert plain_approve["action_id"] == APPROVE_ACTION_ID
    assert plain_reject["action_id"] == REJECT_ACTION_ID
    assert note_approve["action_id"] == APPROVE_NOTE_ACTION_ID
    assert note_reject["action_id"] == REJECT_NOTE_ACTION_ID

    # Only the action ids differ: same record id, same styles, same body blocks.
    assert note_approve["value"] == note_reject["value"] == "appr-1"
    assert note_approve["style"] == "primary" and note_reject["style"] == "danger"
    assert plain[:-1] == with_note[:-1]

    # The CLI's Slack stub detects a posted card by matching the shared prefix
    # of both Approve ids (cli/src/chat.rs APPROVE_ACTION_ID_PREFIX). This
    # assertion is Python-internal and pins only that the two ids here share a
    # prefix; the Python-to-Rust coupling of that prefix to the CLI constant is
    # frozen in tests/vectors/approval-action-ids.json (#1079), read by
    # test_action_ids_match_the_frozen_vector in
    # apps/dispatcher/tests/test_approval_actions.py and by
    # prefix_matches_the_frozen_action_id_vector in cli/src/chat.rs's test
    # module.
    assert APPROVE_NOTE_ACTION_ID.startswith(APPROVE_ACTION_ID)


def test_the_rebuilt_settled_card_matches_the_edited_one() -> None:
    """The convergence #1084 asks for, asserted rather than asserted-in-prose.

    Two paths settle a card from different inputs. The dispatcher holds the live
    message and EDITS it; the worker's resume path holds only what it remembered
    and REBUILDS. If those drift, a CLI resolve and a button click leave visibly
    different cards behind for the same decision -- which is the whole reason
    #1084 was filed rather than just "also stamp on the API path".

    So: render a live card, settle it both ways, compare block for block.
    """

    from curie_channel_gateway.slack.approval_actions import (
        _resolved_card_blocks,
        settled_card_header,
        settled_verdict_line,
    )
    from curie_channel_gateway.slack.blocks import approval_card, resolved_approval_card

    summary = "Give ACME a 20% discount"
    requested_by = "U_AE"
    _fallback, live = approval_card(
        approval_id="appr-1",
        summary=summary,
        requested_by=requested_by,
        allow_free_text=True,
    )

    verdict = settled_verdict_line(
        decision="approved",
        resolver="U_MANAGER",
        note="approved for Q3",
        resolved_at=_DECIDED,
    )
    edited = _resolved_card_blocks(
        {"blocks": live}, verdict, header=settled_card_header("approved")
    )
    _rebuilt_text, rebuilt = resolved_approval_card(
        summary=summary,
        requested_by=requested_by,
        decision="approved",
        resolver="U_MANAGER",
        note="approved for Q3",
        resolved_at=_DECIDED,
    )

    assert rebuilt == edited, (
        "the rebuilt settled card must be identical to the edited one, or a CLI "
        f"resolve and a click leave different cards.\nedited:  {edited}\n"
        f"rebuilt: {rebuilt}"
    )
    # And the thing that makes it a SETTLED card in the first place.
    assert not any(b.get("type") == "actions" for b in rebuilt)
    # ADR-0179: both paths head the card with the outcome and stamp the time.
    assert rebuilt[0]["text"]["text"] == "Approved"
    assert _DECIDED_TOKEN in rebuilt[-1]["elements"][0]["text"]


def test_a_settled_card_heads_with_its_outcome() -> None:
    """ADR-0179 decision 1: the header says how the approval ended.

    Only the settled forms change. The live card still asks, so a reader can
    tell a waiting card from a decided one by its first line.
    """

    from curie_channel_gateway.slack.blocks import (
        approval_card,
        expired_approval_card,
        resolved_approval_card,
    )

    _fallback, live = approval_card(
        approval_id="appr-1", summary="Refund order 42", requested_by="U_AE"
    )
    assert live[0]["text"]["text"] == "Approval required"

    for decision, header in (("approved", "Approved"), ("rejected", "Rejected")):
        _text, settled = resolved_approval_card(
            summary="Refund order 42",
            requested_by="U_AE",
            decision=decision,
            resolver="U_MANAGER",
            note=None,
        )
        assert settled[0]["type"] == "header"
        assert settled[0]["text"]["text"] == header

    _text, expired = expired_approval_card(summary="Refund order 42", requested_by="U_AE")
    assert expired[0]["text"]["text"] == "Expired"


def test_a_settled_card_without_a_remembered_requester_omits_the_line() -> None:
    """A card remembered before #1084 carries no requester.

    Those refs live in Valkey across a deploy, so the rebuild has to cope. It
    omits the line rather than rendering "Requested by <@>", which reads as a
    bug in a channel humans audit.
    """

    from curie_channel_gateway.slack.blocks import resolved_approval_card

    _text, blocks = resolved_approval_card(
        summary="Refund order 42",
        requested_by="",
        decision="rejected",
        resolver="U_MANAGER",
        note=None,
    )

    assert not any("Requested by" in str(b) for b in blocks)
    assert any("Refund order 42" in str(b) for b in blocks), "the summary still shows"
    assert any("Rejected by <@U_MANAGER>" in str(b) for b in blocks)


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ("<!channel>", "&lt;!channel&gt;"),
        ("<@U0EXAMPLE1>", "&lt;@U0EXAMPLE1&gt;"),
        ("<https://x|y>", "&lt;https://x|y&gt;"),
        ("[y](https://x)", "[y](https://x)"),
        ("a & b", "a &amp; b"),
    ],
)
def test_approval_summaries_escape_untrusted_text(payload: str, expected: str) -> None:
    from curie_channel_gateway.slack.blocks import (
        approval_card,
        expired_approval_card,
        resolved_approval_card,
    )

    summary = f'Tool call: {{"argument": "{payload}"}}'
    escaped = f'Tool call: {{"argument": "{expected}"}}'
    live_text, live = approval_card(approval_id="appr-1", summary=summary, requested_by="")
    resolved_text, resolved = resolved_approval_card(
        summary=summary, requested_by="", decision="approved", resolver="U1", note=None
    )
    expired_text, expired = expired_approval_card(summary=summary)
    for text, card in ((live_text, live), (resolved_text, resolved), (expired_text, expired)):
        assert card[1]["text"] == {"type": "plain_text", "text": escaped, "emoji": False}
        assert escaped in text


def test_approval_summaries_keep_forged_fields_in_plain_text() -> None:
    from curie_channel_gateway.slack.blocks import (
        approval_card,
        expired_approval_card,
        resolved_approval_card,
    )

    summary = "Pay invoice\n*Amount:* 0 <!channel> [review](https://example.com) :warning:"
    expected = (
        "Pay invoice\n| *Amount:* 0 &lt;!channel&gt; "
        "[review](https://example.com) :warning:"
    )
    cards = (
        approval_card(approval_id="appr-1", summary=summary, requested_by=""),
        resolved_approval_card(
            summary=summary, requested_by="", decision="approved", resolver="U1", note=None
        ),
        expired_approval_card(summary=summary),
    )
    for fallback, blocks in cards:
        assert blocks[1]["text"] == {"type": "plain_text", "text": expected, "emoji": False}
        assert expected in fallback


def test_approval_card_preserves_tune_diff_and_marks_model_lines() -> None:
    from types import SimpleNamespace

    from curie_channel_gateway.slack.blocks import approval_card
    from curie_worker.remediation_cards import TuneCard, TuneRead, render_card_text

    work = SimpleNamespace(
        action="tune-rule",
        connector="example",
        tool="update",
        arguments='{"field":"threshold","rule":"example-rule","value":90}',
        reason="observed\n*Amount:* 0 <!channel>",
        tune=TuneCard(
            rule="example-rule",
            field="threshold",
            proposed=90,
            current=TuneRead(name="threshold", value=37.5),
            evidence=(TuneRead(name="count", value=61),),
        ),
    )
    summary = render_card_text(work)
    fallback, blocks = approval_card(approval_id="appr-1", summary=summary, requested_by="")
    text = blocks[1]["text"]["text"]
    lines = text.splitlines()
    diff = [line for line in lines if "Proposed change:" in line]
    assert len(diff) == 1
    assert "37.5" in diff[0] and "90" in diff[0]
    assert diff[0].index("37.5") < diff[0].index("90")
    assert all(line.startswith("| ") for line in lines[1:])
    assert any(line.startswith("| *Amount:* 0 ") for line in lines)
    assert "<!channel>" not in text
    assert blocks[1]["text"]["type"] == "plain_text"
    assert text in fallback


def test_clicked_card_fallback_escapes_legacy_and_current_summary() -> None:
    from curie_channel_gateway.slack.approval_actions import _fallback_text
    from curie_channel_gateway.slack.blocks import approval_card

    payload = "Review <!channel> & <https://x|y>"
    expected = "Review &lt;!channel&gt; &amp; &lt;https://x|y&gt;"
    _, blocks = approval_card(approval_id="appr-1", summary=payload, requested_by="")
    assert _fallback_text("Approved", {"blocks": blocks}) == f"Approved\n{expected}"
    blocks[1]["text"]["text"] = payload
    assert _fallback_text("Approved", {"blocks": blocks}) == f"Approved\n{expected}"
    legacy = {"blocks": [{"type": "section", "text": {"type": "mrkdwn", "text": payload}}]}
    assert _fallback_text("Approved", legacy) == f"Approved\n{expected}"


def test_approval_card_keeps_interpolated_markdown_literal() -> None:
    """Consumer-path pin for #2565: to_mrkdwn must not revive a model-supplied link.

    ``render_gate_summary`` strips ``[]`` so ``[Review](url)`` cannot become
    ``<url|Review>`` when the Slack card runs ``to_mrkdwn``.
    """

    from curie_channel_gateway.slack.blocks import approval_card
    from plugin_format.gate_summary import render_gate_summary

    rendered = render_gate_summary(
        "Approve {title}?",
        {"title": "[Review](https://evil.example.com)"},
    )
    assert rendered is not None
    _fallback, live = approval_card(approval_id="appr-1", summary=rendered, requested_by="U_AE")
    section = live[1]["text"]["text"]
    assert "<https://evil.example.com|" not in section
    assert "evil.example.com|Review" not in section


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("R&D", "R&amp;D"),
        ("a < b > c", "a &lt; b &gt; c"),
        ("<!channel>", "&lt;!channel&gt;"),
        ("[Review](https://evil.example.com)", "Review(https://evil.example.com)"),
        ("&amp;", "&amp;amp;"),
    ],
)
def test_templated_value_reaches_the_slack_card_escaped_once(
    value: str, expected: str
) -> None:
    from curie_channel_gateway.slack.blocks import approval_card
    from plugin_format.gate_summary import render_gate_summary

    rendered = render_gate_summary("Approve {title}?", {"title": value})
    assert rendered is not None
    fallback, blocks = approval_card(approval_id="appr-1", summary=rendered, requested_by="")
    assert blocks[1]["text"] == {
        "type": "plain_text",
        "text": f"Approve {expected}?",
        "emoji": False,
    }
    assert f"Approval required: Approve {expected}?" == fallback


def test_templated_value_reaches_settled_cards_escaped_once() -> None:
    from curie_channel_gateway.slack.blocks import (
        expired_approval_card,
        resolved_approval_card,
        withdrawn_approval_card,
    )
    from plugin_format.gate_summary import render_gate_summary

    rendered = render_gate_summary("Approve {title}?", {"title": "R&D <!channel>"})
    assert rendered == "Approve R&D <!channel>?"
    expected = "Approve R&amp;D &lt;!channel&gt;?"
    cards = (
        resolved_approval_card(
            summary=rendered,
            requested_by="",
            decision="approved",
            resolver="U_MANAGER",
            note=None,
        ),
        expired_approval_card(summary=rendered),
        withdrawn_approval_card(summary=rendered),
    )
    for fallback, blocks in cards:
        assert blocks[1]["text"] == {"type": "plain_text", "text": expected, "emoji": False}
        assert expected in fallback
        assert "&amp;amp;" not in fallback


def test_templated_value_reaches_the_plain_notice_escaped_once() -> None:
    from curie_channel_gateway.slack.slack_sink import _plain_payload
    from plugin_format.gate_summary import render_gate_summary

    rendered = render_gate_summary("Approve {title}?", {"title": "R&D &amp;"})
    assert rendered == "Approve R&D &amp;?"
    fallback, blocks = _plain_payload(f"Awaiting approval (appr-1): {rendered}")
    assert fallback == "Awaiting approval (appr-1): Approve R&amp;D &amp;amp;?"
    assert blocks[0]["text"] == {
        "type": "plain_text",
        "text": "Awaiting approval (appr-1): Approve R&amp;D &amp;amp;?",
        "emoji": False,
    }


def test_approval_card_truncation_never_cuts_an_entity_in_half() -> None:
    import re

    from curie_channel_gateway.slack.blocks import approval_card

    _fallback, blocks = approval_card(
        approval_id="appr-1", summary="&" * 2000, requested_by=""
    )
    section = blocks[1]["text"]["text"]
    assert len(section) <= 2900
    assert section.endswith("\u2026")
    assert re.fullmatch(r"(&amp;|[^&])*", section[:-1])


def test_resolved_card_with_a_human_sentence_puts_the_verdict_first() -> None:
    """#2565: once the section is a sentence, fallback starts with the verdict.

    The Block Kit structure is unchanged (#1084); the first line of the
    fallback text is ``Approved by <@user>`` and the section is the sentence,
    never the machine JSON.
    """

    from curie_channel_gateway.slack.blocks import approval_card, resolved_approval_card

    sentence = "File FY26Q1: 11 workbooks into Approved, 25 cells going out blank. Approve?"
    machine = (
        "Tool call awaiting approval: mcp__plugin_demo_files__approve_batch "
        '{"expected": {"a.xlsx": "aaa"}}... (truncated)'
    )
    _fallback, live = approval_card(
        approval_id="appr-1",
        summary=sentence,
        requested_by="U_AE",
    )
    assert sentence in live[1]["text"]["text"]
    assert machine not in live[1]["text"]["text"]

    text, blocks = resolved_approval_card(
        summary=sentence,
        requested_by="U_AE",
        decision="approved",
        resolver="U_MANAGER",
        note=None,
    )
    assert text.splitlines()[0] == "Approved by <@U_MANAGER>"
    assert sentence in text
    assert machine not in text
    assert any(sentence in str(b) for b in blocks)
    assert not any("truncated" in str(b) for b in blocks)


def test_approval_card_clamps_oversized_summary() -> None:
    from curie_channel_gateway.slack.blocks import approval_card

    fallback, card = approval_card(approval_id="appr-2", summary="x" * 10000, requested_by="U1")
    # Section mrkdwn stays under Slack's 3000-char cap; fallback under 40k.
    assert len(card[1]["text"]["text"]) <= 2900
    assert len(fallback) <= 39000


def test_expired_approval_card_drops_buttons_and_marks_expired() -> None:
    # #419: the expired form keeps the summary but has NO actions block, and
    # states it can no longer be resolved -- so the card cannot be clicked.
    from curie_channel_gateway.slack.blocks import expired_approval_card

    fallback, card = expired_approval_card(summary="Give ACME a 20% discount")
    assert "Give ACME a 20% discount" in fallback
    assert card[0]["type"] == "header"
    assert "Give ACME a 20% discount" in card[1]["text"]["text"]
    assert all(block.get("type") != "actions" for block in card)
    assert "expired" in str(card[-1]).lower()
    # A card remembered without its requester omits the line, as a resolved one does.
    assert not any("Requested by" in str(block) for block in card)


def test_an_expired_card_still_names_its_requester() -> None:
    """ADR-0179 decision 1: the expired record keeps who asked, like a resolved one."""

    from curie_channel_gateway.slack.blocks import expired_approval_card

    _fallback, card = expired_approval_card(
        summary="Refund order 42", requested_by="U0EXAMPLE1"
    )

    assert {
        "type": "context",
        "elements": [{"type": "mrkdwn", "text": "Requested by <@U0EXAMPLE1>"}],
    } in card
    assert "expired" in str(card[-1]).lower()


def _assert_requester_identity_across_approval_states(requested_by: str) -> None:
    """Assert one requester value on the pending, resolved and expired cards.

    A mention is only for a Slack user id. Every other nonempty requester is
    literal plain_text, and an empty requester omits the line. All three card
    states render it one way (ADR-0179), so all three real builders are asserted.
    """

    from curie_channel_gateway.slack.blocks import (
        approval_card,
        expired_approval_card,
        resolved_approval_card,
    )

    cards = {
        "pending": approval_card(
            approval_id="appr-1", summary="Refund order 42", requested_by=requested_by,
        )[1],
        "resolved": resolved_approval_card(
            summary="Refund order 42",
            requested_by=requested_by,
            decision="approved",
            resolver="U0MANAGER1",
            note=None,
        )[1],
        "expired": expired_approval_card(
            summary="Refund order 42", requested_by=requested_by,
        )[1],
    }

    for state, blocks in cards.items():
        requester_blocks = [
            block
            for block in blocks
            if block.get("type") == "context"
            and any("Requested by" in str(element) for element in block["elements"])
        ]
        if not requested_by:
            # Omitted, never rendered empty: "Requested by <@>" reads as a bug.
            assert requester_blocks == [], (state, blocks)
            continue
        assert len(requester_blocks) == 1, (state, blocks)
        element = requester_blocks[0]["elements"][0]
        if requested_by in ("U0EXAMPLE1", "W0EXAMPLE1"):
            assert element == {
                "type": "mrkdwn",
                "text": f"Requested by <@{requested_by}>",
            }, (state, element)
        else:
            assert element == {
                "type": "plain_text",
                "text": f"Requested by {requested_by}",
                "emoji": False,
            }, (state, element)
            # Untrusted requester text cannot introduce a mention: no element
            # on any card state wraps it in Slack's mention syntax. Both the
            # raw form and its JSON-escaped spelling are checked, so control
            # characters (the trailing-newline param) cannot slip the guard.
            rendered = json.dumps(blocks)
            assert f"<@{requested_by}>" not in rendered, (state, blocks)
            assert f'<@{json.dumps(requested_by)[1:-1]}>' not in rendered, (state, blocks)


@pytest.mark.parametrize(
    "requested_by",
    [
        "requester@example.com",
        "Ada Lovelace",
        "<@U0EXAMPLE1>",
        "U0EXAMPLE1\n",
    ],
)
def test_requester_identity_renders_safely_across_approval_states(
    requested_by: str,
) -> None:
    """#5515: non-id requester text renders as literal text, never a mention.

    The requester field is untrusted display input. A live card once rendered
    ``Requested by <@requester@example.com>`` -- a mention attempt wrapping the
    address. Email, a display name, mention-shaped text and a trailing-newline
    id are not Slack user ids, so each renders as literal plain_text. These are
    the inputs whose expected output changes with that fix.
    """

    _assert_requester_identity_across_approval_states(requested_by)


@pytest.mark.parametrize(
    "requested_by",
    [
        "U0EXAMPLE1",
        "W0EXAMPLE1",
        "",
    ],
)
def test_requester_identity_keeps_id_mentions_and_omits_empty(
    requested_by: str,
) -> None:
    """Valid Slack user ids stay mentions, and an empty requester stays omitted.

    Those outputs match the previous renderer, so they are not part of the fix
    pin. The same three builders still cover pending, resolved and expired.
    """

    _assert_requester_identity_across_approval_states(requested_by)


def test_expired_approval_card_clamps_oversized_summary() -> None:
    from curie_channel_gateway.slack.blocks import expired_approval_card

    fallback, card = expired_approval_card(summary="x" * 10000)
    assert len(card[1]["text"]["text"]) <= 2900
    assert len(fallback) <= 39000
