"""Unit tests for the pure SVG status card renderer (``factory_card``).

These tests build ``PhaseView`` values directly, so they need no database,
network or Docker. They pin the exact markup, geometry and escape behavior of
``render_card`` and the layout helpers it composes.
"""

from __future__ import annotations

import xml.etree.ElementTree as ET
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest
from curie_api.factory_card import (
    HEIGHT,
    WIDTH,
    CardInput,
    _arcs,
    _elapsed,
    _icon,
    _label_lines,
    _row_y,
    _stage,
    _stage_step,
    _stage_xy,
    _text,
    render_card,
)
from curie_internal.factory_phase_view import LoopView, PhaseView, StageSlot

NOW = datetime(2026, 9, 24, 12, 30, 5, tzinfo=UTC)
_UNSET = object()


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _parse(body: str) -> ET.Element:
    return ET.fromstring(body)


def _classes(element: ET.Element) -> set[str]:
    return set((element.get("class") or "").split())


def _all(root: ET.Element, local: str) -> list[ET.Element]:
    return [element for element in root.iter() if _local(element.tag) == local]


def _with_class(root: ET.Element, name: str) -> list[ET.Element]:
    return [element for element in root.iter() if name in _classes(element)]


def _ones(root: ET.Element, name: str) -> ET.Element:
    found = _with_class(root, name)
    assert len(found) == 1, [e.get("class") for e in found]
    return found[0]


def _exact_class(root: ET.Element, names: set[str]) -> ET.Element:
    found = [element for element in root.iter() if _classes(element) == names]
    assert len(found) == 1, [e.get("class") for e in found]
    return found[0]


def _stage_slot(
    stage_id: str,
    label: str,
    state: str = "pending",
    round_label: str | None = None,
) -> StageSlot:
    return StageSlot(
        id=stage_id,
        label=label,
        phase_ids=(stage_id,),
        state=state,  # type: ignore[arg-type]
        round_label=round_label,
    )


def _loop(
    start: str,
    review: str,
    *,
    kickbacks: int = 1,
    cap: int = 3,
    round: int = 1,
    approved: bool = False,
    active: bool = False,
    stage_start: Any = _UNSET,
    stage_review: Any = _UNSET,
) -> LoopView:
    return LoopView(
        start=start,
        review=review,
        cap=cap,
        round=round,
        kickbacks=kickbacks,
        approved=approved,
        active=active,
        stage_start=start if stage_start is _UNSET else stage_start,
        stage_review=review if stage_review is _UNSET else stage_review,
    )


def _view(
    stages: list[StageSlot] | tuple[StageSlot, ...] = (),
    loops: list[LoopView] | tuple[LoopView, ...] = (),
    *,
    staged: bool = True,
    reviewer: str | None = None,
) -> PhaseView:
    return PhaseView(
        phases=(),
        loops=tuple(loops),
        current=None,
        stages=tuple(stages),
        reviewer_model=reviewer,
        staged=staged,
    )


def _card(view: PhaseView | None = None, **overrides: Any) -> CardInput:
    values: dict[str, Any] = {
        "repo": "acme/repo",
        "issue_number": 42,
        "title": None,
        "revision_pr": None,
        "status": "running",
        "publishing": False,
        "started_at": None,
        "terminal_at": None,
        "now": NOW,
        "activity": None,
        "note": None,
        "phase_view": _view() if view is None else view,
        "cause_text": None,
        "retrying": False,
    }
    values.update(overrides)
    return CardInput(**values)


def _five_stages() -> list[StageSlot]:
    return [
        _stage_slot("plan", "Plan", "done"),
        _stage_slot("plan_review", "Plan review", "done"),
        _stage_slot("implement", "Implement", "current"),
        _stage_slot("review_diff", "Review diff", "pending"),
        _stage_slot("wait_ci", "Wait for CI", "pending"),
    ]


# --- CardInput -------------------------------------------------------------------


def test_card_input_keeps_every_field_and_retrying_defaults_off() -> None:
    view = _view()
    card = CardInput(
        repo="acme/repo",
        issue_number=7,
        title="A title",
        revision_pr=3,
        status="failed",
        publishing=True,
        started_at=NOW,
        terminal_at=NOW,
        now=NOW,
        activity={"turns": 1},
        note="a note",
        phase_view=view,
        cause_text="a cause",
    )
    assert card.retrying is False
    assert (card.repo, card.issue_number, card.title, card.revision_pr) == (
        "acme/repo",
        7,
        "A title",
        3,
    )
    assert (card.status, card.publishing) == ("failed", True)
    assert card.started_at is NOW and card.terminal_at is NOW and card.now is NOW
    assert card.activity == {"turns": 1}
    assert (card.note, card.cause_text) == ("a note", "a cause")
    assert card.phase_view is view
    assert CardInput.__dataclass_params__.frozen  # type: ignore[attr-defined]


def test_card_input_is_frozen() -> None:
    card = _card()
    with pytest.raises(FrozenInstanceError):
        card.status = "completed"  # type: ignore[misc]


# --- _text -----------------------------------------------------------------------


def test_text_escapes_markup_and_quotes() -> None:
    assert _text("<b>&\"'") == "&lt;b&gt;&amp;&quot;&#x27;"


def test_text_stringifies_non_strings() -> None:
    assert _text(42) == "42"
    assert _text(None) == "None"
    assert _text(True) == "True"


def test_text_keeps_a_value_at_the_limit_and_truncates_one_past_it() -> None:
    assert _text("a" * 85, 85) == "a" * 85
    assert _text("a" * 86, 85) == "a" * 82 + "..."


def test_text_strips_trailing_spaces_from_the_truncated_slice() -> None:
    assert _text("abc de    fgh", 10) == "abc de..."
    assert _text("abcdefg  hij", 10) == "abcdefg..."


def test_text_without_a_limit_never_truncates() -> None:
    value = "x" * 500
    assert _text(value) == value


# --- _elapsed --------------------------------------------------------------------


def test_elapsed_before_a_start_is_a_hyphen() -> None:
    assert _elapsed(_card(started_at=None, terminal_at=NOW)) == "-"


def test_elapsed_prefers_the_terminal_time() -> None:
    card = _card(
        started_at=NOW - timedelta(minutes=12, seconds=4),
        terminal_at=NOW - timedelta(minutes=2),
    )
    assert _elapsed(card) == "10m 04s"


def test_elapsed_pads_seconds_and_rolls_over_at_sixty() -> None:
    assert _elapsed(_card(started_at=NOW - timedelta(seconds=59))) == "0m 59s"
    assert _elapsed(_card(started_at=NOW - timedelta(seconds=60))) == "1m 00s"
    assert _elapsed(_card(started_at=NOW - timedelta(minutes=60))) == "60m 00s"


def test_elapsed_clamps_negative_time_and_truncates_fractions() -> None:
    assert _elapsed(_card(started_at=NOW + timedelta(seconds=5))) == "0m 00s"
    assert _elapsed(_card(started_at=NOW - timedelta(seconds=4, microseconds=900000))) == "0m 04s"


# --- _stage_step -----------------------------------------------------------------


def test_stage_step_spreads_the_usable_track() -> None:
    assert _stage_step(5) == 177.0
    assert _stage_step(2) == 708.0
    assert _stage_step(1) == 708.0
    assert _stage_step(0) == 708.0


# --- _stage_xy -------------------------------------------------------------------


def test_staged_positions_run_left_to_right_on_the_row() -> None:
    assert [_stage_xy(index, 5, True) for index in range(5)] == [
        (85, 216),
        (262, 216),
        (439, 216),
        (616, 216),
        (793, 216),
    ]
    assert _stage_xy(0, 5, True, 204) == (85, 204)
    assert _stage_xy(0, 1, True) == (85, 216)


def test_legacy_positions_wrap_into_three_rows_of_columns() -> None:
    assert [_stage_xy(index, 4, False) for index in range(4)] == [
        (48, 150),
        (48, 190),
        (48, 230),
        (314, 150),
    ]
    assert [_stage_xy(index, 9, False) for index in range(9)] == [
        (48, 150),
        (48, 190),
        (48, 230),
        (314, 150),
        (314, 190),
        (314, 230),
        (580, 150),
        (580, 190),
        (580, 230),
    ]
    assert _stage_xy(11, 12, False) == (645, 230)
    assert _stage_xy(1, 2, False) == (48, 190)


# --- _icon -----------------------------------------------------------------------


def test_each_state_has_its_own_icon_markup() -> None:
    assert _icon("done", 100, 200) == (
        '<circle class="icon-done" cx="100" cy="200" r="8"/>'
        '<path class="tick" d="M96 200 l3 3 l5 -6"/>'
    )
    assert _icon("current", 100, 200) == ('<circle class="icon-current" cx="100" cy="200" r="7"/>')
    assert _icon("redo", 100, 200) == (
        '<path class="icon-redo" d="M95 195 L105 205 M105 195 L95 205"/>'
    )
    assert _icon("blocked", 100, 200) == (
        '<path class="icon-blocked" d="M95 195 L105 205 M105 195 L95 205"/>'
    )
    assert _icon("pending", 100, 200) == ('<circle class="icon-pending" cx="100" cy="200" r="7"/>')


def test_an_unknown_state_falls_back_to_the_pending_icon() -> None:
    assert _icon("something-else", 1, 2) == ('<circle class="icon-pending" cx="1" cy="2" r="7"/>')


# --- _label_lines ----------------------------------------------------------------


def test_a_label_that_fits_stays_on_one_line() -> None:
    assert _label_lines("Review diff", 5) == ["Review diff"]


def test_a_single_stage_or_a_single_word_never_wraps() -> None:
    assert _label_lines("A very long label here", 1) == ["A very long label here"]
    assert _label_lines("Supercalifragilisticexpialidocious", 13) == [
        "Supercalifragilisticexpialidocious"
    ]


def test_the_wrap_threshold_is_the_available_label_width() -> None:
    # Thirteen stages leave 59 px per stage minus 8 px of gap: 51 px.
    assert _label_lines("Plan X", 13) == ["Plan X"]  # 45 px fits
    assert _label_lines("Plan XY", 13) == ["Plan", "XY"]  # 52.5 px does not


def test_a_narrow_label_splits_at_the_balancing_word_boundary() -> None:
    assert _label_lines("Wait for CI", 13) == ["Wait", "for CI"]
    assert _label_lines("Lightweight check run", 13) == ["Lightweight", "check run"]


def test_a_word_boundary_tie_takes_the_first_split() -> None:
    assert _label_lines("aaa bbb ccc", 13) == ["aaa", "bbb ccc"]


# --- _row_y ----------------------------------------------------------------------


def test_only_a_wrapped_staged_row_moves_up() -> None:
    normal = _view([_stage_slot(f"s{index}", "Plan") for index in range(5)])
    assert _row_y(normal) == 216

    wrapped = _view([_stage_slot(f"s{index}", "Plan review") for index in range(13)])
    assert _row_y(wrapped) == 204

    legacy = _view([_stage_slot(f"s{index}", "Plan review") for index in range(13)], staged=False)
    assert _row_y(legacy) == 216


# --- _stage ----------------------------------------------------------------------


def test_a_staged_single_line_stage_has_no_phase_attribute() -> None:
    slot = _stage_slot("plan", "Plan", "current", "round 1 of 3")
    assert _stage(0, 1, slot, True) == (
        '<g data-stage="plan" class="stage slot current">'
        '<circle class="icon-current" cx="85" cy="216" r="7"/>'
        '<text class="label fg" x="85" y="244">Plan</text>'
        '<text class="round-label muted" x="85" y="262">round 1 of 3</text>'
        "</g>"
    )


def test_a_legacy_stage_names_its_phase() -> None:
    slot = _stage_slot("wait_ci", "Wait for CI", "pending", "completed, 1 round")
    assert _stage(0, 4, slot, False) == (
        '<g data-stage="wait_ci" data-phase="wait_ci" class="stage slot pending">'
        '<circle class="icon-pending" cx="48" cy="150" r="7"/>'
        '<text class="label fg" x="48" y="178">Wait for CI</text>'
        '<text class="round-label muted" x="48" y="196">completed, 1 round</text>'
        "</g>"
    )


def test_a_wrapped_stage_splits_its_label_and_lowers_the_round_label() -> None:
    slot = _stage_slot("plan_review", "Plan review", "redo", "round 2 of 3")
    assert _stage(0, 13, slot, True, 204) == (
        '<g data-stage="plan_review" class="stage slot redo">'
        '<path class="icon-redo" d="M80 199 L90 209 M90 199 L80 209"/>'
        '<text class="label fg" x="85" y="232">'
        '<tspan x="85" y="232">Plan</tspan><tspan x="85" y="247">review</tspan>'
        "</text>"
        '<text class="round-label muted" x="85" y="265">round 2 of 3</text>'
        "</g>"
    )


def test_stage_label_limits_differ_between_staged_and_legacy_rows() -> None:
    staged = _stage(0, 1, _stage_slot("s", "A" * 20), True)
    assert f">{'A' * 20}</text>" in staged
    staged_over = _stage(0, 1, _stage_slot("s", "A" * 21), True)
    assert f">{'A' * 17}...</text>" in staged_over

    legacy = _stage(0, 1, _stage_slot("s", "B" * 40), False)
    assert f">{'B' * 40}</text>" in legacy
    legacy_over = _stage(0, 1, _stage_slot("s", "B" * 41), False)
    assert f">{'B' * 37}...</text>" in legacy_over


def test_a_stage_without_a_round_label_omits_it() -> None:
    markup = _stage(0, 1, _stage_slot("s", "Plan", "done"), True)
    assert "round-label" not in markup
    assert 'class="icon-done"' in markup


def test_stage_ids_are_escaped_in_attributes() -> None:
    markup = _stage(0, 1, _stage_slot('a"b<c', "Plan"), True)
    assert 'data-stage="a&quot;b&lt;c"' in markup


# --- _arcs -----------------------------------------------------------------------


def test_a_staged_view_without_loops_draws_nothing() -> None:
    assert _arcs(_view([_stage_slot("plan", "Plan")])) == []


def test_a_legacy_view_never_draws_an_arc() -> None:
    view = _view(
        [_stage_slot("plan", "Plan"), _stage_slot("plan_review", "Review")],
        [_loop("plan", "plan_review")],
        staged=False,
    )
    assert _arcs(view) == []


def test_a_loop_without_a_kickback_or_a_mapped_stage_is_skipped() -> None:
    stages = [_stage_slot("plan", "Plan"), _stage_slot("plan_review", "Review")]
    assert _arcs(_view(stages, [_loop("plan", "plan_review", kickbacks=0)])) == []
    assert _arcs(_view(stages, [_loop("plan", "plan_review", stage_start=None)])) == []
    assert _arcs(_view(stages, [_loop("plan", "plan_review", stage_review=None)])) == []


def test_a_plan_arc_and_its_badge_use_the_plan_top() -> None:
    view = _view(
        [_stage_slot("plan", "Plan"), _stage_slot("plan_review", "Review")],
        [_loop("plan", "plan_review", kickbacks=1, approved=False, active=False)],
    )
    assert _arcs(view) == [
        '<path class="loop-arc pending" data-loop="plan" d="M793 203 C793 157 85 157 85 203"/>',
        '<text class="badge-halo" x="439.0" y="152">1</text>'
        '<text class="loop-badge pending" data-loop="plan" '
        'x="439.0" y="152">1</text>',
    ]


def test_a_wait_ci_arc_uses_its_own_top_and_data_loop_name() -> None:
    view = _view(_five_stages(), [_loop("implement", "wait_ci", kickbacks=2, active=True)])
    assert _arcs(view) == [
        '<path class="loop-arc live" data-loop="wait_ci" d="M793 203 C793 126 439 126 439 203"/>',
        '<text class="badge-halo" x="616.0" y="121">2</text>'
        '<text class="loop-badge live" data-loop="wait_ci" '
        'x="616.0" y="121">2</text>',
    ]


def test_arc_state_prefers_live_then_approved_then_pending() -> None:
    stages = _five_stages()

    def state(loop: LoopView) -> str:
        (path,) = [item for item in _arcs(_view(stages, [loop])) if "loop-arc" in item]
        return path.split('class="loop-arc ', 1)[1].split('"', 1)[0]

    assert state(_loop("implement", "review_diff", active=True, approved=True)) == "live"
    assert state(_loop("implement", "review_diff", approved=True)) == "approved"
    assert state(_loop("implement", "review_diff")) == "pending"


def test_every_arc_precedes_every_badge() -> None:
    view = _view(
        _five_stages(),
        [
            _loop("plan", "plan_review", kickbacks=1, approved=True),
            _loop("implement", "review_diff", kickbacks=2, active=True),
        ],
    )
    out = _arcs(view)
    assert len(out) == 4
    assert all("loop-arc" in item for item in out[:2])
    assert all("badge-halo" in item and "loop-badge" in item for item in out[2:])


def test_arcs_follow_the_wrapped_row() -> None:
    stages = [_stage_slot(f"s{index}", "Plan review") for index in range(13)]
    view = _view(stages, [_loop("s0", "s1")])
    assert _arcs(view) == [
        '<path class="loop-arc pending" data-loop="s0" d="M144 191 C144 157 85 157 85 191"/>',
        '<text class="badge-halo" x="114.5" y="152">1</text>'
        '<text class="loop-badge pending" data-loop="s0" '
        'x="114.5" y="152">1</text>',
    ]


# --- render_card: document shell -------------------------------------------------


def test_the_document_shell_is_an_878_by_300_svg() -> None:
    svg = render_card(_card())
    assert svg.startswith(
        '<svg xmlns="http://www.w3.org/2000/svg" width="878" height="300" '
        'viewBox="0 0 878 300" role="img"><style>'
    )
    assert svg.endswith("phases reported by the agent | 12:30:05 UTC</text></svg>")
    root = _parse(svg)
    assert root.get("width") == "878"
    assert root.get("height") == "300"
    assert root.get("viewBox") == "0 0 878 300"
    assert (root.get("width"), root.get("height")) == (str(WIDTH), str(HEIGHT))

    background = _exact_class(root, {"bg"})
    assert (background.get("x"), background.get("y")) == ("0.5", "0.5")
    assert (background.get("width"), background.get("height")) == ("877", "299")
    assert background.get("rx") == "8"


def test_both_themes_and_reduced_motion_ride_one_style_block() -> None:
    style = "".join(
        text
        for element in _all(_parse(render_card(_card())), "style")
        for text in element.itertext()
    )
    assert "@media (prefers-color-scheme: dark)" in style
    assert "@media (prefers-reduced-motion: reduce)" in style
    assert "@keyframes pulse" in style
    assert ".pill-dot.live { animation: pulse 1.6s ease-in-out infinite; }" in style


# --- render_card: title ----------------------------------------------------------


def test_the_title_joins_repo_issue_and_pull_request() -> None:
    root = _parse(
        render_card(_card(repo="acme/widget", issue_number=12, revision_pr=34, title="Fix it"))
    )
    assert _exact_class(root, {"title", "fg"}).text == "acme/widget #12 (PR #34)  ·  Fix it"


def test_a_zero_pull_request_number_is_still_shown() -> None:
    root = _parse(render_card(_card(revision_pr=0, title="Fix it")))
    assert "(PR #0)" in _exact_class(root, {"title", "fg"}).text


def test_a_missing_title_leaves_an_empty_suffix() -> None:
    assert _exact_class(_parse(render_card(_card(title=None))), {"title", "fg"}).text == (
        "acme/repo #42  ·  "
    )


def test_the_title_truncates_above_eighty_five_characters() -> None:
    fits = _exact_class(
        _parse(render_card(_card(repo="r", issue_number=1, title="T" * 76))),
        {
            "title",
            "fg",
        },
    )
    assert fits.text == "r #1  ·  " + "T" * 76

    over = _exact_class(
        _parse(render_card(_card(repo="r", issue_number=1, title="T" * 77))),
        {
            "title",
            "fg",
        },
    )
    assert over.text == "r #1  ·  " + "T" * 73 + "..."
    assert len(over.text) == 85


def test_the_title_escapes_markup() -> None:
    svg = render_card(_card(title='<script>alert("x")</script>'))
    assert "<script" not in svg
    assert "&lt;script&gt;" in svg
    assert _exact_class(_parse(svg), {"title", "fg"}).text == (
        'acme/repo #42  ·  <script>alert("x")</script>'
    )


# --- render_card: pill -----------------------------------------------------------


@pytest.mark.parametrize(
    ("overrides", "label", "color", "live"),
    [
        ({"status": "queued"}, "QUEUED", "#9a6700", False),
        ({"status": "waiting"}, "QUEUED", "#9a6700", False),
        ({"status": "running"}, "RUNNING", "#2f81f7", True),
        ({"status": "cancellation_requested"}, "STOPPING", "#bc4c00", True),
        ({"status": "completed"}, "SUCCEEDED", "#1a7f37", False),
        ({"status": "failed"}, "NEEDS HUMAN", "#bf8700", False),
        ({"status": "expired"}, "NEEDS HUMAN", "#bf8700", False),
        ({"status": "cancelled"}, "CANCELLED", "#6e7781", False),
        ({"status": "paused"}, "PAUSED", "#6e7781", False),
        ({"status": "running", "publishing": True}, "PUBLISHING", "#8250df", True),
        ({"status": "failed", "publishing": True}, "NEEDS HUMAN", "#bf8700", False),
        ({"status": "failed", "retrying": True}, "RETRYING", "#2f81f7", False),
        (
            {"status": "running", "publishing": True, "retrying": True},
            "RETRYING",
            "#2f81f7",
            False,
        ),
    ],
)
def test_each_pill_state_draws_its_label_color_and_pulse(
    overrides: dict[str, Any], label: str, color: str, live: bool
) -> None:
    root = _parse(render_card(_card(**overrides)))
    pill = next(rect for rect in _all(root, "rect") if rect.get("rx") == "12")
    width = 34 + 8 * len(label)
    assert (pill.get("x"), pill.get("width"), pill.get("fill")) == (
        str(WIDTH - 24 - width),
        str(width),
        color,
    )
    assert (pill.get("y"), pill.get("height")) == ("18", "24")

    text = _exact_class(root, {"pill-text"})
    assert text.text == label
    assert (text.get("x"), text.get("y")) == (str(WIDTH - 24 - width + 24), "35")

    dot = _exact_class(root, {"pill-dot", "live"} if live else {"pill-dot"})
    assert (dot.get("cx"), dot.get("cy"), dot.get("r"), dot.get("fill")) == (
        str(WIDTH - 24 - width + 14),
        "30",
        "4",
        "#ffffff",
    )


def test_the_running_pill_geometry_is_exact() -> None:
    root = _parse(render_card(_card(status="running")))
    pill = next(rect for rect in _all(root, "rect") if rect.get("rx") == "12")
    assert (pill.get("x"), pill.get("y"), pill.get("width"), pill.get("height")) == (
        "764",
        "18",
        "90",
        "24",
    )
    dot = _exact_class(root, {"pill-dot", "live"})
    assert (dot.get("cx"), dot.get("cy")) == ("778", "30")
    assert _exact_class(root, {"pill-text"}).get("x") == "788"


def test_an_unknown_status_is_uppercased_and_escaped() -> None:
    root = _parse(render_card(_card(status="odd<&")))
    assert _exact_class(root, {"pill-text"}).text == "ODD<&"
    assert "ODD&lt;&amp;" in render_card(_card(status="odd<&"))


# --- render_card: stats, note, cause, review meta --------------------------------


def test_the_stats_line_reports_activity_in_order() -> None:
    root = _parse(
        render_card(
            _card(
                started_at=NOW - timedelta(minutes=12, seconds=4),
                activity={
                    "model": "glm-5.3-flash",
                    "turns": 14,
                    "tool_calls": 37,
                    "last_tool": "Bash",
                },
            )
        )
    )
    stats = _exact_class(root, {"stats", "muted"})
    assert stats.text == (
        "elapsed 12m 04s  |  model glm-5.3-flash  |  turns 14  |  tool calls 37  |  last tool Bash"
    )
    assert (stats.get("x"), stats.get("y")) == ("24", "61")


def test_zero_activity_counts_still_render_and_null_ones_are_omitted() -> None:
    zeroed = _exact_class(
        _parse(render_card(_card(activity={"turns": 0, "tool_calls": 0}))), {"stats", "muted"}
    )
    assert zeroed.text == "elapsed -  |  turns 0  |  tool calls 0"

    omitted = _exact_class(
        _parse(
            render_card(
                _card(activity={"model": "", "turns": None, "tool_calls": None, "last_tool": ""})
            )
        ),
        {"stats", "muted"},
    )
    assert omitted.text == "elapsed -"


def test_an_empty_activity_mapping_leaves_only_elapsed() -> None:
    root = _parse(render_card(_card(activity={})))
    assert _exact_class(root, {"stats", "muted"}).text == "elapsed -"


def test_each_stat_is_truncated_to_forty_five_characters() -> None:
    root = _parse(render_card(_card(activity={"last_tool": "x" * 50})))
    assert _exact_class(root, {"stats", "muted"}).text == (
        "elapsed -  |  last tool " + "x" * 32 + "..."
    )


def test_activity_values_are_escaped() -> None:
    svg = render_card(_card(activity={"model": "<m>&"}))
    assert "&lt;m&gt;&amp;" in svg
    assert "<m>" not in svg


def test_a_note_renders_italic_on_the_first_text_line() -> None:
    root = _parse(render_card(_card(note="Checking <the> fix")))
    note = _exact_class(root, {"note"})
    assert note.text == "Checking <the> fix"
    assert (note.get("x"), note.get("y"), note.get("font-style")) == ("24", "91", "italic")


def test_an_empty_note_does_not_render() -> None:
    root = _parse(render_card(_card(note="")))
    assert _with_class(root, "note") == []


def test_a_cause_renders_plain_on_the_first_text_line() -> None:
    root = _parse(render_card(_card(status="failed", cause_text="Review did not pass")))
    cause = _exact_class(root, {"fg"})
    assert cause.text == "Review did not pass"
    assert (cause.get("x"), cause.get("y")) == ("24", "91")


def test_a_note_and_a_cause_stack_on_two_lines() -> None:
    root = _parse(render_card(_card(status="failed", note="Retrying", cause_text="CI failed")))
    note = _exact_class(root, {"note"})
    cause = _exact_class(root, {"fg"})
    assert (note.text, note.get("y")) == ("Retrying", "91")
    assert (cause.text, cause.get("y")) == ("CI failed", "108")


def test_note_and_cause_limits_tighten_when_review_meta_is_present() -> None:
    without = _parse(render_card(_card(note="n" * 72)))
    assert _exact_class(without, {"note"}).text == "n" * 72
    over_without = _parse(render_card(_card(note="n" * 73)))
    assert _exact_class(over_without, {"note"}).text == "n" * 69 + "..."

    view = _view(reviewer="acme/reviewer-1")
    with_review = _parse(render_card(_card(view=view, note="n" * 60)))
    assert _exact_class(with_review, {"note"}).text == "n" * 60
    over_with_review = _parse(render_card(_card(view=view, note="n" * 61)))
    assert _exact_class(over_with_review, {"note"}).text == "n" * 57 + "..."

    cause_without = _parse(render_card(_card(status="failed", cause_text="c" * 105)))
    assert _exact_class(cause_without, {"fg"}).text == "c" * 105
    cause_over = _parse(render_card(_card(status="failed", cause_text="c" * 106)))
    assert _exact_class(cause_over, {"fg"}).text == "c" * 102 + "..."

    cause_review = _parse(render_card(_card(view=view, status="failed", cause_text="c" * 61)))
    assert _exact_class(cause_review, {"fg"}).text == "c" * 57 + "..."


def test_a_cause_below_a_note_keeps_its_full_limit() -> None:
    view = _view(reviewer="r")
    root = _parse(render_card(_card(view=view, status="failed", note="n", cause_text="c" * 105)))
    cause = _exact_class(root, {"fg"})
    assert cause.get("y") == "108"
    assert cause.text == "c" * 105


def test_the_review_meta_names_the_reviewer_and_the_largest_cap() -> None:
    view = _view(
        _five_stages(),
        [
            _loop("implement", "review_diff", cap=2),
            _loop("implement", "wait_ci", cap=5),
        ],
        reviewer="acme/reviewer-1",
    )
    meta = _exact_class(_parse(render_card(_card(view=view))), {"review-meta", "muted"})
    assert meta.text == "reviewer acme/reviewer-1  ·  loop cap 5"
    assert (meta.get("x"), meta.get("y"), meta.get("text-anchor")) == ("854", "91", "end")


def test_a_cap_without_a_reviewer_still_renders() -> None:
    view = _view(_five_stages(), [_loop("implement", "review_diff", cap=4)])
    assert (
        _exact_class(_parse(render_card(_card(view=view))), {"review-meta", "muted"}).text
        == "  ·  loop cap 4"
    )


def test_a_reviewer_without_stages_has_no_cap_suffix() -> None:
    view = _view(staged=False, reviewer="acme/reviewer-1", loops=[_loop("a", "b")])
    assert (
        _exact_class(_parse(render_card(_card(view=view))), {"review-meta", "muted"}).text
        == "reviewer acme/reviewer-1"
    )


def test_a_blank_reviewer_renders_no_review_meta() -> None:
    view = _view(_five_stages(), reviewer="")
    assert _with_class(_parse(render_card(_card(view=view))), "review-meta") == []


def test_the_review_meta_is_truncated_to_fifty_two_characters() -> None:
    view = _view(reviewer="m" * 60)
    meta = _exact_class(_parse(render_card(_card(view=view))), {"review-meta", "muted"})
    assert meta.text == "reviewer " + "m" * 40 + "..."
    assert len(meta.text) == 52


# --- render_card: stages, track and arcs -----------------------------------------


def test_a_staged_row_draws_a_track_between_the_endpoints() -> None:
    root = _parse(render_card(_card(view=_view(_five_stages()))))
    track = _exact_class(root, {"track"})
    assert track.get("d") == "M85 216 L793 216"


def test_a_wrapped_row_moves_the_track_up() -> None:
    stages = [_stage_slot(f"s{index}", "Plan review") for index in range(13)]
    track = _exact_class(_parse(render_card(_card(view=_view(stages)))), {"track"})
    assert track.get("d") == "M85 204 L793 204"


def test_a_single_staged_stage_draws_a_zero_length_track() -> None:
    track = _exact_class(
        _parse(render_card(_card(view=_view([_stage_slot("plan", "Plan")])))), {"track"}
    )
    assert track.get("d") == "M85 216 L85 216"


def test_a_legacy_row_or_an_empty_row_has_no_track() -> None:
    legacy = _parse(
        render_card(
            _card(
                view=_view([_stage_slot("plan", "Plan"), _stage_slot("done", "Done")], staged=False)
            )
        )
    )
    assert _with_class(legacy, "track") == []
    assert _with_class(_parse(render_card(_card(view=_view()))), "track") == []


def test_every_stage_renders_in_order_with_its_state_icon() -> None:
    states = ["done", "current", "redo", "blocked", "pending"]
    stages = [
        _stage_slot(f"s{index}", f"Stage {index}", state) for index, state in enumerate(states)
    ]
    root = _parse(render_card(_card(view=_view(stages))))
    groups = [element for element in root.iter() if element.get("data-stage")]
    assert [group.get("data-stage") for group in groups] == [f"s{index}" for index in range(5)]
    for group, state in zip(groups, states, strict=True):
        assert _classes(group) == {"stage", "slot", state}
        assert group.get("data-phase") is None
        icons = [
            element
            for element in group.iter()
            if _local(element.tag) in {"circle", "path"} and element is not group
        ]
        assert icons
        assert any(f"icon-{state}" in _classes(icon) for icon in icons)


def test_a_legacy_row_names_each_phase_and_carries_no_arcs() -> None:
    stages = [_stage_slot(f"p{index}", f"Phase {index}") for index in range(9)]
    root = _parse(
        render_card(
            _card(
                view=_view(
                    stages,
                    [_loop("p0", "p1")],
                    staged=False,
                )
            )
        )
    )
    groups = [element for element in root.iter() if element.get("data-stage")]
    assert [group.get("data-phase") for group in groups] == [f"p{index}" for index in range(9)]
    assert [icon.get("cx") for group in groups for icon in _all(group, "circle")] == [
        "48",
        "48",
        "48",
        "314",
        "314",
        "314",
        "580",
        "580",
        "580",
    ]
    assert _with_class(root, "loop-arc") == []
    assert _with_class(root, "loop-badge") == []


def test_rendered_arcs_and_badges_match_the_loop_state() -> None:
    view = _view(
        _five_stages(),
        [
            _loop("plan", "plan_review", kickbacks=1, approved=True),
            _loop("implement", "review_diff", kickbacks=2, active=True),
        ],
    )
    root = _parse(render_card(_card(view=view)))
    arcs = {arc.get("data-loop"): arc for arc in _with_class(root, "loop-arc")}
    assert set(arcs) == {"plan", "implement"}
    assert _classes(arcs["plan"]) == {"loop-arc", "approved"}
    assert _classes(arcs["implement"]) == {"loop-arc", "live"}
    badges = {
        badge.get("data-loop"): "".join(badge.itertext()).strip()
        for badge in _with_class(root, "loop-badge")
    }
    assert badges == {"plan": "1", "implement": "2"}


def test_stage_round_labels_render_under_their_stage() -> None:
    stages = [
        _stage_slot("plan", "Plan", "done", "completed · 1 round"),
        _stage_slot("plan_review", "Plan review", "current", "round 2 of 3"),
    ]
    root = _parse(render_card(_card(view=_view(stages))))
    rounds = [element.text for element in _with_class(root, "round-label")]
    assert rounds == ["completed · 1 round", "round 2 of 3"]


def test_the_stage_label_is_escaped_text() -> None:
    view = _view([_stage_slot("plan", "<b>&x</b>", "current")])
    svg = render_card(_card(view=view))
    label = _exact_class(_parse(svg), {"label", "fg"})
    assert label.text == "<b>&x</b>"
    assert "&lt;b&gt;" in svg
    assert not any(_local(element.tag) == "b" for element in _parse(svg).iter())


# --- render_card: footer ---------------------------------------------------------


def test_the_footer_stamps_now_converted_to_utc() -> None:
    now = datetime(2026, 9, 24, 8, 30, 5, tzinfo=timezone(timedelta(hours=-4)))
    footer = _exact_class(_parse(render_card(_card(now=now))), {"footer", "muted"})
    assert footer.text == "phases reported by the agent | 12:30:05 UTC"
    assert (footer.get("x"), footer.get("y")) == ("24", "284")


def test_the_footer_uses_the_supplied_now_not_the_wall_clock() -> None:
    early = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert "03:04:05 UTC" in render_card(_card(now=early))


# --- render_card: hostile input --------------------------------------------------


def test_free_text_from_every_source_stays_escaped_text() -> None:
    view = _view(
        [
            _stage_slot(
                '<g onload="id">',
                "<b>&label</b>",
                "current",
                "<i>round</i>",
            )
        ],
        reviewer='<svg onload="meta">',
    )
    svg = render_card(
        _card(
            repo="<a href='x'>",
            title="<script>alert(1)</script>",
            note="<b>note</b> & more",
            cause_text="<i>cause</i>",
            activity={"model": "<m>", "last_tool": "<t>"},
            phase_view=view,
        )
    )
    lowered = svg.lower()
    assert "<script" not in lowered
    assert "foreignobject" not in lowered
    root = _parse(svg)
    for element in root.iter():
        assert not any(name.lower().startswith("on") for name in element.attrib)
    assert {_local(element.tag) for element in root.iter()} <= {
        "svg",
        "style",
        "rect",
        "text",
        "tspan",
        "circle",
        "path",
        "g",
    }
    assert len(_all(root, "svg")) == 1
    assert _exact_class(root, {"note"}).text == "<b>note</b> & more"
    assert _exact_class(root, {"fg"}).text == "<i>cause</i>"
    assert _exact_class(root, {"title", "fg"}).text.endswith("<script>alert(1)</script>")
    assert "&lt;b&gt;note&lt;/b&gt; &amp; more" in svg
