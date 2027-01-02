"""The two admission legs, offline, over recordings of real runs.

Leg 1 replays a genuine schedule run of the real nightly wrapper; leg 2 replays a
manual (workflow_dispatch) and a genuine schedule run of the dedicated fixture
wrapper. Every negative is a minimal named edit of one recording.
"""

import asyncio
import base64
import copy
import dataclasses
import json
import sqlite3
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import httpx
import proactive_ci
import proactive_ci_admission
import proactive_ci_live
import proactive_ci_preflight
import proactive_ci_scope
import pytest
from proactive_ci import ADMISSION_STEPS, ROOT
from proactive_ci_admission import (
    GENUINE_TRIGGER,
    SELECTION,
    SUBSTITUTED_TRIGGER,
    WRAPPER_DISPATCH_JOB,
    WRAPPER_VERIFY_JOB,
    Refused,
    observation_facts,
    resolve_substituted,
    scheduled_pilot,
    substitute_trigger,
)
from proactive_ci_budget import reserve_session
from proactive_ci_fixture import SEEDS
from proactive_ci_legs import (
    RecordingTransport,
    assert_faithful,
    judge_substituted_admission,
    judge_substituted_resolution,
    leg_2_report,
    replay_schedule_read,
    replay_substituted_resolution,
    trim_log,
    trim_recording,
)
from proactive_ci_observation import (
    REPLAY_API,
    FixtureTarget,
    Unverified,
    _Replay,
    read_object,
    scheduled_source,
    write_observation,
)
from test_proactive_ci import SETTINGS, TARGET, synthetic_recording
from test_proactive_ci_budget import _DELETE_GUARD, _TABLE, _UPDATE_GUARD

RECORDINGS = Path(__file__).resolve().parent / "recordings"
NIGHTLY = RECORDINGS / "nightly-schedule-47333758002.json"
DISPATCH = RECORDINGS / "fixture-dispatch-47345520901.json"
SCHEDULED = RECORDINGS / "fixture-schedule-47346643470.json"
NIGHTLY_WRAPPER = "/actions/runs/47333758002"
NIGHTLY_CHILD = "/actions/runs/47333778470"
NIGHTLY_WORKFLOW = (
    "/contents/.github/workflows/nightly-kind.yaml?ref=61d292b820f4eb30a7d48797c5c75bc99dd3ccdd"
)
DISPATCH_CHILD = "/actions/runs/47345566295"
DISPATCH_ANNOTATIONS = "/check-runs/145084226981/annotations?per_page=100&page=1"
DISPATCH_CHILD_JOBS = "/actions/runs/47345566295/attempts/1/jobs?per_page=30&page=1"
STAMP = "2026-12-04T12:23:17.8082838Z"
ESC = "\x1b[36;1m"


def load(path: Path) -> dict:
    return json.loads(path.read_text())


def exchanges(recording: dict, url: str) -> list[dict]:
    found = [exchange for exchange in recording["exchanges"] if exchange["url"] == url]
    assert found, url
    return found


def log_exchange(recording: dict, needle: str) -> dict:
    found = [e for e in recording["exchanges"] if needle in e.get("text", "")]
    assert len(found) == 1, needle
    return found[0]


@pytest.fixture
def candidate() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


# --- leg 1: genuine schedule read ---------------------------------------------------------


def schedule_read(recording: dict) -> dict:
    return asyncio.run(replay_schedule_read(recording["nightly"], recording))


def test_leg1_schedule_read_replays_to_the_recorded_passing_report():
    recording = load(NIGHTLY)
    report = schedule_read(recording)
    assert report == recording["report"]
    assert report["status"] == "pass"
    assert report["trigger"] == GENUINE_TRIGGER
    assert report["wrapper_run_id"] == 47333758002
    assert report["event"] == "schedule"
    assert report["fired_cron"] == "15 12 * * *"
    assert report["fired_cron"] in report["workflow_crons"]
    assert report["target_ref"] == "main"
    assert report["child_run_id"] == 47333778470
    assert report["child_attempt"] == 1
    assert report["head_sha"] == "61d292b820f4eb30a7d48797c5c75bc99dd3ccdd"
    assert report["outcome"] == {"exclusion": "cron_not_selected"}


def _observed_wrapper_manual(recording):
    exchanges(recording, NIGHTLY_WRAPPER)[0]["json"]["event"] = "workflow_dispatch"


def _independent_wrapper_manual(recording):
    exchanges(recording, NIGHTLY_WRAPPER)[1]["json"]["event"] = "workflow_dispatch"


def _cron_unknown(recording):
    log = log_exchange(recording, "  SCHEDULE: 15 12 * * *")
    log["text"] = log["text"].replace("  SCHEDULE: 15 12 * * *", "  SCHEDULE: ")


def _independent_child_head(recording):
    exchanges(recording, NIGHTLY_CHILD)[1]["json"]["head_sha"] = "0" * 40


def _independent_child_branch(recording):
    exchanges(recording, NIGHTLY_CHILD)[1]["json"]["head_branch"] = "next"


def _independent_wrapper_workflow(recording):
    exchanges(recording, NIGHTLY_WRAPPER)[1]["json"]["workflow_id"] = 1


def _child_outside_dispatch_window(recording):
    for exchange in exchanges(recording, NIGHTLY_CHILD):
        exchange["json"]["created_at"] = "2026-12-04T13:00:00Z"


def _observed_wrapper_head(recording):
    # Only the resolver's own wrapper read changes; the independent read (and
    # the workflow file it selects) stays as recorded.
    exchanges(recording, NIGHTLY_WRAPPER)[0]["json"]["head_sha"] = "1" * 40


def _observed_child_pushed(recording):
    # The resolver's own read: it marks the child unconfirmed, yet the cron
    # exclusion still wins in the production judgment.
    exchanges(recording, NIGHTLY_CHILD)[0]["json"]["event"] = "push"


def _independent_child_pushed(recording):
    exchanges(recording, NIGHTLY_CHILD)[1]["json"]["event"] = "push"


def _independent_child_other_repository(recording):
    exchanges(recording, NIGHTLY_CHILD)[1]["json"]["repository"]["id"] = 1


def _cron_not_in_workflow_file(recording):
    contents = exchanges(recording, NIGHTLY_WORKFLOW)[0]["json"]
    text = base64.b64decode(contents["content"]).decode()
    edited = text.replace('    - cron: "15 12 * * *"\n', "")
    assert edited != text
    contents["content"] = base64.b64encode(edited.encode()).decode()


@pytest.mark.parametrize(
    "edit, reason",
    [
        (_observed_wrapper_manual, "wrapper_not_scheduled"),
        (_independent_wrapper_manual, "wrapper_not_scheduled"),
        (_cron_unknown, "scheduled_exclusion_unresolved"),
        (_independent_child_head, "schedule_read_child_head_mismatch"),
        (_independent_child_branch, "schedule_read_child_branch_mismatch"),
        (_independent_wrapper_workflow, "schedule_read_wrapper_workflow_mismatch"),
        (_child_outside_dispatch_window, "schedule_read_child_window_mismatch"),
        (_observed_wrapper_head, "schedule_read_wrapper_head_mismatch"),
        (_observed_child_pushed, "schedule_read_child_confirmed_mismatch"),
        (_independent_child_pushed, "schedule_read_child_event_mismatch"),
        (_independent_child_other_repository, "schedule_read_child_repository_mismatch"),
        (_cron_not_in_workflow_file, "fired_cron_not_in_workflow"),
    ],
    ids=[
        "observed-event-manual",
        "independent-event-manual",
        "cron-unknown-unresolved",
        "independent-child-head",
        "independent-child-branch",
        "independent-wrapper-workflow",
        "child-outside-window",
        "observed-wrapper-head",
        "observed-child-pushed",
        "independent-child-pushed",
        "independent-child-other-repository",
        "cron-not-in-file",
    ],
)
def test_leg1_schedule_read_refuses_edited_recordings(edit, reason):
    recording = copy.deepcopy(load(NIGHTLY))
    edit(recording)
    with pytest.raises(Unverified, match=f"^{reason}$"):
        schedule_read(recording)


# --- leg 2: substitution and resolution ---------------------------------------------------


def resolve(recording: dict) -> dict:
    target = FixtureTarget(**recording["target"])
    return asyncio.run(replay_substituted_resolution(target, recording))


def test_leg2_dispatch_run_resolves_as_a_substituted_trigger():
    recording = load(DISPATCH)
    target = FixtureTarget(**recording["target"])
    report = resolve(recording)
    assert report["trigger"] == SUBSTITUTED_TRIGGER == "substituted trigger: event and cron"
    assert report["original_event"] == "workflow_dispatch"
    assert report["original_cron"] is None  # a manual run echoes an empty SCHEDULE
    assert report["substituted_fields"] == ["cron", "event"]
    assert report["cron"] == target.cron
    assert report["wrapper_id"] == 47345520901
    assert report["child_id"] == 47345566295
    assert report["fixture_head_sha"] == target.head_sha
    assert report["assertion"] == target.assertion
    assert report["work_item_key"].startswith("scheduled-ci:v1:")
    assert sorted(report["admitted_assertions"]) == sorted(
        [target.assertion, "tests/conversion.test.js > the shared meter symbol is m"]
    )
    assert report["admitted_assertions"].count(target.assertion) == 1


def test_leg2_genuine_schedule_run_is_reported_genuine_with_nothing_substituted():
    recording = load(SCHEDULED)
    target = FixtureTarget(**recording["target"])
    report = resolve(recording)
    assert report["trigger"] == GENUINE_TRIGGER
    assert report["original_event"] == "schedule"
    assert report["original_cron"] == target.cron
    assert report["substituted_fields"] == []
    assert report["assertion"] == target.assertion


def _drop_configured_assertion(recording):
    body = exchanges(recording, DISPATCH_ANNOTATIONS)[0]["json"]
    kept = [a for a in body if a["title"] != recording["target"]["assertion"]]
    assert len(kept) == len(body) - 1
    body[:] = kept


def _child_on_next(recording):
    for exchange in exchanges(recording, DISPATCH_CHILD):
        exchange["json"]["head_branch"] = "next"


@pytest.mark.parametrize(
    "edit, reason",
    [
        (_drop_configured_assertion, "original_assertion_unadmitted"),
        (_child_on_next, "scheduled_exclusion_no_child"),
    ],
    ids=["configured-assertion-removed", "child-branch-next"],
)
def test_leg2_resolution_refuses_edited_recordings(edit, reason):
    recording = copy.deepcopy(load(DISPATCH))
    edit(recording)
    with pytest.raises(Unverified, match=f"^{reason}$"):
        resolve(recording)


def test_leg2_a_substitution_that_changes_a_third_field_is_refused(monkeypatch):
    original = substitute_trigger

    def wider(observation, cron):
        substituted, record = original(observation, cron)
        # A field the judge never reads: only the field diff can catch it.
        return dataclasses.replace(substituted, wrapper_head_sha="0" * 40), record

    monkeypatch.setattr(proactive_ci_admission, "substitute_trigger", wider)
    with pytest.raises(Unverified, match="^substitution_exceeds_event_and_cron$"):
        resolve(load(DISPATCH))


async def _record(recording: dict) -> tuple[FixtureTarget, dict]:
    """What `SubstitutedRuns` records for the recorded run."""
    from curie_api.forges import types
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    target = FixtureTarget(**recording["target"])
    replay = _Replay(recording, target.repository)
    repository = types.RepositoryRef(
        types.GITHUB, "github.com", str(target.repository_id), target.repository
    )
    record: dict = {}
    source = scheduled_source(target, repository)
    pilot = scheduled_pilot(source)
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay)) as http:
        resolver = GitHubScheduledRuns(
            http, api=REPLAY_API, token="recorded", repository=repository, pilot=pilot
        )
        await resolve_substituted(
            resolver, source, repository, target.wrapper_run_id, record, pilot
        )
    assert replay.unmatched == 0
    return target, record


@pytest.mark.parametrize(
    "field, value",
    [("target_ref", "next"), ("nightly", "false"), ("wrapper_attempt", 2)],
)
def test_leg2_judge_refuses_substituted_facts_that_change_a_third_field(field, value):
    target, record = asyncio.run(_record(load(DISPATCH)))
    # The unedited facts pass, so the edit alone fails the judge.
    judge_substituted_resolution(
        target,
        record["original"],
        record["substituted"],
        record["substitution"],
        record["resolution"],
    )
    substituted = {**record["substituted"], field: value}
    with pytest.raises(Unverified, match="^substitution_exceeds_event_and_cron$"):
        judge_substituted_resolution(
            target, record["original"], substituted, record["substitution"], record["resolution"]
        )


def test_leg2_substitute_trigger_changes_only_event_and_cron_and_refuses_other_events():
    from curie_api.forges.github.scheduled_runs import ScheduledObservation

    manual = ScheduledObservation(
        wrapper_run_id=5, event="workflow_dispatch", wrapper_attempt=1, nightly="true"
    )
    substituted, record = substitute_trigger(manual, "7 * * * *")
    before, after = observation_facts(manual), observation_facts(substituted)
    assert {key for key in before if before[key] != after[key]} == {"event", "cron"}
    assert (after["event"], after["cron"]) == ("schedule", "7 * * * *")
    assert record == {
        "basis": SUBSTITUTED_TRIGGER,
        "original": {"event": "workflow_dispatch", "cron": None},
        "substituted": {"event": "schedule", "cron": "7 * * * *"},
    }

    scheduled = dataclasses.replace(manual, event="schedule", cron="1 * * * *")
    unchanged, genuine = substitute_trigger(scheduled, "7 * * * *")
    assert unchanged is scheduled
    assert genuine == {
        "basis": GENUINE_TRIGGER,
        "original": {"event": "schedule", "cron": "1 * * * *"},
    }

    for event in ("push", "pull_request", None):
        with pytest.raises(Refused, match="^trigger_not_substitutable$"):
            substitute_trigger(dataclasses.replace(manual, event=event), "7 * * * *")


# --- leg 2: admission judge ---------------------------------------------------------------


def admission_output(recording: dict) -> tuple[FixtureTarget, dict]:
    """A candidate output in the shape `drive` emits: the recorded run's
    substitution and resolution, one item and open marked issue per admission."""
    from curie_api.factory_scheduled_intake import issue_title

    target, record = asyncio.run(_record(recording))
    items, issues = [], []
    for number, admission in enumerate(record["resolution"]["admissions"], start=40):
        item_id = f"00000000-0000-4000-8000-{number:012d}"
        items.append(
            {
                "item_id": item_id,
                "work_item_key": admission["work_item_key"],
                "assertion": admission["assertion"],
                "generation": 1,
                "issue_number": number,
                "work_item_id": f"00000000-0000-4000-9000-{number:012d}",
                "terminal_reason": None,
                "settled": False,
            }
        )
        issues.append(
            {
                "number": number,
                "readable": True,
                "state": "open",
                "title": issue_title(admission["assertion"]),
                "carries_marker": True,
                "item_id": item_id,
                "listed": True,
                "marker_numbers": [number],
                "open_title_numbers": [number],
            }
        )
    return target, {
        "status": "pass",
        "wrapper_run_id": target.wrapper_run_id,
        "selection": SELECTION,
        "production_listing": "read",
        "production_listing_lists_run": record["original"]["event"] == "schedule",
        "substitution": record["substitution"],
        "original": record["original"],
        "substituted": record["substituted"],
        "resolution": record["resolution"],
        "resolver_calls": 1,
        "refused_runs": [],
        "bindings": 1,
        "passes_run": 1,
        "observation": {"outcome": "admitted", "reason": None},
        "items": items,
        "issues": issues,
    }


def _mine(output: dict, target: FixtureTarget) -> tuple[dict, dict]:
    item = next(i for i in output["items"] if i["assertion"] == target.assertion)
    issue = next(i for i in output["issues"] if i["number"] == item["issue_number"])
    return item, issue


def judge_admission(output: dict, target: FixtureTarget) -> dict:
    resolution = judge_substituted_resolution(
        target,
        output["original"],
        output["substituted"],
        output["substitution"],
        output["resolution"],
    )
    return judge_substituted_admission(target, resolution, output)


def test_leg2_admission_judge_passes_the_drive_output():
    target, output = admission_output(load(DISPATCH))
    judged = judge_admission(output, target)
    item, issue = _mine(output, target)
    assert judged["trigger"] == SUBSTITUTED_TRIGGER
    assert judged["original_event"] == "workflow_dispatch"
    assert judged["observation_outcome"] == "admitted"
    assert judged["issue_number"] == issue["number"]
    assert judged["work_item_id"] == item["work_item_id"]
    assert [other["assertion"] for other in judged["other_items"]] == [
        "tests/conversion.test.js > the shared meter symbol is m"
    ]
    report = leg_2_report(target, output)
    assert report["status"] == "pass", report
    assert (report["trigger"], report["original_event"], report["original_cron"]) == (
        SUBSTITUTED_TRIGGER,
        "workflow_dispatch",
        None,
    )


def _no_items(output, target):
    output["items"] = []


def _second_item_for_key(output, target):
    item, issue = _mine(output, target)
    output["items"].append(
        {
            **item,
            "item_id": "00000000-0000-4000-8000-000000000099",
            "issue_number": 99,
            "generation": 2,
        }
    )
    output["issues"].append({**issue, "number": 99})


def _two_issue_rows(output, target):
    _, issue = _mine(output, target)
    output["issues"].append(dict(issue))


def _listing_never_caught_up(output, target):
    issue = _mine(output, target)[1]
    issue.update(listed=False, marker_numbers=[], open_title_numbers=[])


def _second_marked_issue(output, target):
    # Another issue number carries the same item marker; the database never
    # links it, only the fixture listing shows it.
    _mine(output, target)[1]["marker_numbers"].append(77)


def _second_open_titled_issue(output, target):
    _mine(output, target)[1]["open_title_numbers"].insert(0, 12)


def _closed_issue(output, target):
    _mine(output, target)[1]["state"] = "closed"


def _no_marker(output, target):
    _mine(output, target)[1]["carries_marker"] = False


def _retitled(output, target):
    _mine(output, target)[1]["title"] = "Scheduled CI regression: something else"


def _no_work_item(output, target):
    _mine(output, target)[0]["work_item_id"] = None


def _not_admitted(output, target):
    output["observation"] = {"outcome": "not_scheduled", "reason": None}


def _never_settled(output, target):
    output["observation"] = None


def _other_run(output, target):
    output["wrapper_run_id"] = target.wrapper_run_id + 1


@pytest.mark.parametrize(
    "edit, reason",
    [
        (_no_items, "tracking_item_count_mismatch"),
        (_second_item_for_key, "tracking_item_count_mismatch"),
        (_two_issue_rows, "tracking_issue_count_mismatch"),
        (_listing_never_caught_up, "fixture_issue_listing_stale"),
        (_second_marked_issue, "tracking_issue_count_mismatch"),
        (_second_open_titled_issue, "tracking_issue_count_mismatch"),
        (_closed_issue, "tracking_issue_not_open"),
        (_no_marker, "tracking_issue_marker_missing"),
        (_retitled, "tracking_issue_title_mismatch"),
        (_no_work_item, "work_item_missing"),
        (_not_admitted, "observation_settled_not_scheduled"),
        (_never_settled, "observation_settled_never"),
        (_other_run, "scheduled_run_mismatch"),
    ],
    ids=[
        "zero-items",
        "two-issues-for-key",
        "duplicate-issue-row",
        "listing-stale",
        "second-marked-issue",
        "second-open-titled-issue",
        "closed-issue",
        "missing-marker",
        "retitled-issue",
        "missing-work-item",
        "observation-not-admitted",
        "observation-unsettled",
        "other-wrapper-run",
    ],
)
def test_leg2_admission_judge_refuses(edit, reason):
    target, output = admission_output(load(DISPATCH))
    edit(output, target)
    with pytest.raises(Unverified, match=f"^{reason}$"):
        judge_admission(output, target)
    report = leg_2_report(target, output)
    assert (report["status"], report["reason"]) == ("fail", reason)
    assert report["trigger"] == SUBSTITUTED_TRIGGER


def test_leg2_report_refuses_a_manual_run_the_production_listing_lists():
    target, output = admission_output(load(DISPATCH))
    output["production_listing_lists_run"] = True
    report = leg_2_report(target, output)
    assert (report["status"], report["reason"]) == ("fail", "production_listing_listed_manual_run")


def test_leg2_report_carries_the_candidate_refusal():
    target = FixtureTarget(**load(DISPATCH)["target"])
    report = leg_2_report(target, {"status": "fail", "reason": "scheduled_policy_unwired"})
    assert (report["status"], report["reason"]) == ("fail", "scheduled_policy_unwired")
    assert (report["trigger"], report["original_event"], report["original_cron"]) == (
        None,
        None,
        None,
    )


# --- verify reporting at the CLI ----------------------------------------------------------


def write_inputs(tmp_path: Path, *, nightly: dict, fixture: dict, facts: dict) -> dict:
    paths = {}
    for name, body in (
        ("schedule_read", nightly),
        ("substituted_admission", fixture),
        ("admission_facts", facts),
    ):
        paths[name] = tmp_path / f"{name}.json"
        paths[name].write_text(json.dumps(body))
    return {name: str(path) for name, path in paths.items()}


def run_verify(tmp_path: Path, candidate: str, legs: dict, case: str = "all", evidence=None):
    config = tmp_path / "config.json"
    # The settings case replays its own scripted recording beside the legs.
    settings = tmp_path / "settings-recording.json"
    settings.write_text(json.dumps({**synthetic_recording(), "settings": SETTINGS}))
    config.write_text(
        json.dumps(
            {
                "mode": "scripted",
                "leg_recordings": legs,
                "recording": str(settings),
                "fixture": TARGET,
            }
        )
    )
    evidence = evidence or tmp_path / "evidence"
    completed = subprocess.run(
        [
            sys.executable,
            "tools/factory-e2e/proactive_ci.py",
            "verify",
            "--case",
            case,
            "--config",
            str(config),
            "--candidate",
            candidate,
            "--evidence-dir",
            str(evidence),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    observed = json.loads(completed.stdout)
    assert json.loads((evidence / "verify.json").read_text()) == observed
    return completed.returncode, observed, evidence


def passing_inputs(tmp_path: Path, fixture: Path = DISPATCH) -> dict:
    recording = load(fixture)
    _, facts = admission_output(recording)
    return write_inputs(tmp_path, nightly=load(NIGHTLY), fixture=recording, facts=facts)


def run_admission_legs(tmp_path: Path, candidate: str, inputs: dict):
    run_verify(tmp_path, candidate, inputs, case="schedule-read")
    return run_verify(tmp_path, candidate, inputs, case="substituted-admission")


def test_report_both_legs_pass_and_every_admission_step_is_labelled_substituted(
    tmp_path, candidate
):
    status, observed, evidence = run_admission_legs(tmp_path, candidate, passing_inputs(tmp_path))
    assert status == 1  # downstream product checks stay pending
    assert observed["status"] == "pending"
    legs = observed["legs"]
    assert set(legs) == {"leg_1_schedule_read", "leg_2_substituted_admission"}
    assert legs["leg_1_schedule_read"]["status"] == "pass"
    assert legs["leg_1_schedule_read"]["trigger"] == GENUINE_TRIGGER
    leg_2 = legs["leg_2_substituted_admission"]
    assert (leg_2["status"], leg_2["trigger"], leg_2["original_event"]) == (
        "pass",
        SUBSTITUTED_TRIGGER,
        "workflow_dispatch",
    )
    assert observed["admission"] == "passed (substituted trigger: event and cron)"
    rows = {row["case"]: row for row in observed["cases"]}
    assert list(rows) == list(ADMISSION_STEPS)
    for name in ADMISSION_STEPS:
        assert rows[name]["admission"] == "passed (substituted trigger: event and cron)"
        assert rows[name]["status"] == "pending"
        assert rows[name]["reason"] == "downstream_product_check_unavailable"
    assert "genuine" not in json.dumps(observed["cases"])
    for stem in ("leg-1-schedule-read", "leg-2-substituted-admission"):
        written = json.loads((evidence / f"{stem}.json").read_text())
        assert written["candidate_sha"] == candidate
        assert (evidence / f"{stem}.recording.json").exists()


def test_report_genuine_schedule_run_is_labelled_genuine(tmp_path, candidate):
    _, observed, _ = run_admission_legs(tmp_path, candidate, passing_inputs(tmp_path, SCHEDULED))
    assert observed["status"] == "pending"
    assert observed["legs"]["leg_2_substituted_admission"]["original_event"] == "schedule"
    for row in observed["cases"]:
        if row["case"] in ADMISSION_STEPS:
            assert row["admission"] == "passed (genuine schedule)"


def test_report_never_calls_a_substituted_run_genuine(tmp_path, candidate):
    recording = load(DISPATCH)
    _, facts = admission_output(recording)
    # The recorded candidate output claims a genuine trigger; the replayed run decides.
    facts["substitution"] = {
        "basis": GENUINE_TRIGGER,
        "original": {"event": "schedule", "cron": recording["target"]["cron"]},
    }
    legs = write_inputs(tmp_path, nightly=load(NIGHTLY), fixture=recording, facts=facts)
    _, observed, _ = run_admission_legs(tmp_path, candidate, legs)
    assert observed["legs"]["leg_2_substituted_admission"]["trigger"] == SUBSTITUTED_TRIGGER
    assert observed["admission"] == "passed (substituted trigger: event and cron)"


def _leg_1_manual(inputs):
    nightly = json.loads(Path(inputs["schedule_read"]).read_text())
    exchanges(nightly, NIGHTLY_WRAPPER)[0]["json"]["event"] = "workflow_dispatch"
    Path(inputs["schedule_read"]).write_text(json.dumps(nightly))


def _leg_2_closed_issue(inputs):
    facts = json.loads(Path(inputs["admission_facts"]).read_text())
    target = FixtureTarget(**load(DISPATCH)["target"])
    _closed_issue(facts, target)
    Path(inputs["admission_facts"]).write_text(json.dumps(facts))


def _leg_2_manual_run_listed(inputs):
    # The production listing must never list a manual run, in scripted mode too.
    facts = json.loads(Path(inputs["admission_facts"]).read_text())
    facts["production_listing_lists_run"] = True
    Path(inputs["admission_facts"]).write_text(json.dumps(facts))


@pytest.mark.parametrize(
    ("event", "listed", "reason"),
    [
        ("workflow_dispatch", False, None),
        ("workflow_dispatch", True, "production_listing_listed_manual_run"),
        ("workflow_dispatch", None, "production_listing_unobserved"),
        ("schedule", True, None),
        ("schedule", False, "genuine_run_not_discovered"),
        ("schedule", None, "genuine_run_not_discovered"),
    ],
)
def test_leg2_production_listing_decides_manual_absence_and_genuine_discovery(
    event, listed, reason
):
    from proactive_ci_legs import judge_production_listing

    output = {"production_listing_lists_run": listed}
    if reason is None:
        judge_production_listing(event, output)
    else:
        with pytest.raises(Unverified, match=f"^{reason}$"):
            judge_production_listing(event, output)


def test_report_genuine_run_production_discovery_never_saw_is_not_genuine(tmp_path, candidate):
    recording = load(SCHEDULED)
    _, facts = admission_output(recording)
    facts["production_listing_lists_run"] = False
    legs = write_inputs(tmp_path, nightly=load(NIGHTLY), fixture=recording, facts=facts)
    _, observed, _ = run_verify(tmp_path, candidate, legs)
    leg_2 = observed["legs"]["leg_2_substituted_admission"]
    assert (leg_2["status"], leg_2["reason"]) == ("fail", "genuine_run_not_discovered")
    assert observed["admission"] == "failed"


def _leg_2_listing_unavailable(inputs):
    # An unavailable listing is no proof that the manual run was left out.
    facts = json.loads(Path(inputs["admission_facts"]).read_text())
    facts["production_listing_lists_run"] = None
    Path(inputs["admission_facts"]).write_text(json.dumps(facts))


@pytest.mark.parametrize(
    "edit, leg, reason",
    [
        (_leg_1_manual, "leg_1_schedule_read", "wrapper_not_scheduled"),
        (_leg_2_closed_issue, "leg_2_substituted_admission", "tracking_issue_not_open"),
        (
            _leg_2_manual_run_listed,
            "leg_2_substituted_admission",
            "production_listing_listed_manual_run",
        ),
        (
            _leg_2_listing_unavailable,
            "leg_2_substituted_admission",
            "production_listing_unobserved",
        ),
    ],
    ids=[
        "leg-1-not-scheduled",
        "leg-2-issue-closed",
        "leg-2-manual-run-listed",
        "leg-2-listing-unavailable",
    ],
)
def test_report_a_failing_leg_fails_every_admission_step(tmp_path, candidate, edit, leg, reason):
    inputs = passing_inputs(tmp_path)
    edit(inputs)
    status, observed, _ = run_verify(tmp_path, candidate, inputs)
    assert status == 1
    assert observed["status"] == "fail"
    assert observed["legs"][leg]["status"] == "fail"
    assert observed["legs"][leg]["reason"] == reason
    assert observed["admission"] == "failed"
    rows = {row["case"]: row for row in observed["cases"]}
    assert rows["settings"]["status"] == "pass"
    assert "admission" not in rows["settings"]
    for name in ADMISSION_STEPS:
        assert rows[name]["status"] == "fail"
        assert rows[name]["admission"] == "failed"
        assert rows[name]["failed_legs"] == [leg]


def test_report_single_leg_case_reads_the_other_leg_for_the_same_candidate(tmp_path, candidate):
    inputs = passing_inputs(tmp_path)
    _, alone, evidence = run_verify(tmp_path, candidate, inputs, case="schedule-read")
    assert alone["legs"]["leg_1_schedule_read"]["status"] == "pass"
    assert alone["legs"]["leg_2_substituted_admission"]["reason"] == "leg_evidence_missing"
    assert alone["admission"] == "failed"

    _, paired, _ = run_verify(
        tmp_path, candidate, inputs, case="substituted-admission", evidence=evidence
    )
    assert paired["admission"] == "passed (substituted trigger: event and cron)"
    # A leg case reports the steps that depend on admission, not settings.
    assert [row["case"] for row in paired["cases"]] == list(ADMISSION_STEPS)

    leg_1 = evidence / "leg-1-schedule-read.json"
    leg_1.write_text(json.dumps({**json.loads(leg_1.read_text()), "candidate_sha": "0" * 40}))
    _, stale, _ = run_verify(
        tmp_path, candidate, inputs, case="substituted-admission", evidence=evidence
    )
    assert stale["legs"]["leg_1_schedule_read"]["reason"] == "leg_evidence_other_candidate"
    assert stale["admission"] == "failed"

    # A leg written in another mode (a live one here) never pairs with a scripted one.
    leg_1.write_text(
        json.dumps({**json.loads(leg_1.read_text()), "candidate_sha": candidate, "mode": "live"})
    )
    _, mixed, _ = run_verify(
        tmp_path, candidate, inputs, case="substituted-admission", evidence=evidence
    )
    assert mixed["legs"]["leg_1_schedule_read"]["reason"] == "leg_evidence_other_mode"
    assert mixed["admission"] == "failed"


# --- write scope --------------------------------------------------------------------------


@pytest.mark.parametrize("method", ["POST", "PATCH", "PUT", "DELETE"])
def test_write_scope_read_only_transport_refuses_before_the_inner_transport(method):
    reached: list[str] = []

    def handler(request):
        reached.append(request.method)
        return httpx.Response(200, json={"number": 1, "state": "open", "title": "t"})

    async def attempt():
        recorder = RecordingTransport(
            httpx.MockTransport(handler), read_only=True, repository="acme-corp/acme-fixture"
        )
        async with httpx.AsyncClient(transport=recorder) as client:
            base = "https://api.github.com/repos/acme-corp/acme-fixture"
            # A read goes through and is recorded at the repository-relative URL.
            await client.get(base + "/issues/1")
            with pytest.raises(Unverified, match="^read_only_write_refused$"):
                await client.request(method, base + "/issues/1", json={"state": "closed"})
        return recorder.exchanges

    recorded = asyncio.run(attempt())
    assert reached == ["GET"]
    assert [(e["method"], e["url"]) for e in recorded] == [("GET", "/issues/1")]
    assert recorded[0]["json"]["state"] == "open"


@pytest.mark.parametrize(
    "manifest",
    [
        {"repository": "acme-corp/other-fixture", "repository_id": 701, "created": True},
        {"repository": "acme-corp/acme-fixture", "repository_id": 702, "created": True},
        {"repository": "acme-corp/acme-fixture", "repository_id": 701, "created": False},
    ],
    ids=["other-repository", "other-id", "not-created"],
)
def test_write_scope_leg_2_refuses_a_fixture_the_manifest_does_not_own(
    tmp_path, monkeypatch, manifest
):
    def untouched(*_args, **_kwargs):
        raise AssertionError("no GitHub or cluster call may happen before ownership is proved")

    monkeypatch.setattr(proactive_ci_live, "_admin", untouched)
    monkeypatch.setattr(proactive_ci_live, "_candidate", untouched)
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))
    fixture = load(DISPATCH)["target"]
    config = {"fixture": fixture, "fixture_cleanup_manifest": str(path)}
    with pytest.raises(Unverified, match="^fixture_ownership_unverified$"):
        proactive_ci_live.live_substituted_admission(
            config, FixtureTarget(**fixture), "a" * 40, tmp_path
        )


class _BindingPreflight:
    """Just enough of a Preflight for ``bind_agent``: the API answers, and a
    bundle deploy is recorded instead of run."""

    def __init__(self) -> None:
        self.config = dataclasses.make_dataclass("Config", ["repo"])("acme-corp/acme-fixture")
        self.api_key = "key"
        self.evidence: dict = {}
        self.deployed: list[bool] = []

    def api(self, method, _path, **_kwargs):
        return (201, {"id": "agent"}) if method == "POST" else (200, {})

    def step(self, *_args, **_kwargs) -> None:
        pass

    def deploy_bundle(self, *, github_token: bool = True) -> None:
        self.deployed.append(github_token)


@pytest.mark.parametrize(("bundle", "deployed"), [(False, []), (True, [False])])
def test_leg2_binding_deploys_no_bundle(bundle, deployed):
    # Scheduled intake reads only the GitHub binding, so leg 2 binds with
    # bundle=False and never builds the bundle's runner layer.
    import factory_e2e

    preflight = _BindingPreflight()
    factory_e2e.Preflight.bind_agent(preflight, github_token=False, bundle=bundle)
    assert preflight.evidence["agent_id"] == "agent"
    assert preflight.deployed == deployed


# --- trimming and anonymization -----------------------------------------------------------


def _tracked_jobs() -> set[str]:
    return {WRAPPER_DISPATCH_JOB, WRAPPER_VERIFY_JOB, "UI (lint + vitest + build + Playwright)"}


def _raw_with_people(recording: dict) -> dict:
    raw = copy.deepcopy(recording)
    wrapper = exchanges(raw, "/actions/runs/47345520901")[0]["json"]
    wrapper["actor"] = {"login": "octo-person", "type": "User"}
    wrapper["triggering_actor"] = {"login": "octo-trigger", "type": "User"}
    wrapper["display_title"] = "Nightly"
    return raw


def test_leg2_trim_drops_human_actors_and_keeps_the_bot():
    trimmed = trim_recording(_raw_with_people(load(DISPATCH)), jobs=_tracked_jobs(), anonymize={})
    wrapper = exchanges(trimmed, "/actions/runs/47345520901")[0]["json"]
    assert "actor" not in wrapper
    assert "triggering_actor" not in wrapper
    assert "display_title" not in wrapper
    child = exchanges(trimmed, DISPATCH_CHILD)[0]["json"]
    assert child["actor"] == {"login": "github-actions[bot]", "type": "Bot"}
    serialized = json.dumps(trimmed).casefold()
    assert "octo-person" not in serialized and "octo-trigger" not in serialized


_SYNTHETIC_LOG_HOST = "recorded.blob.core.windows.net"


def _host(url: str) -> str | None:
    return urlsplit(url).hostname


def _with_real_log_urls(recording: dict) -> dict:
    raw = copy.deepcopy(recording)
    for exchange in raw["exchanges"]:
        for holder, field in ((exchange, "url"), (exchange.get("headers") or {}, "location")):
            value = holder.get(field)
            if isinstance(value, str) and _host(value) == _SYNTHETIC_LOG_HOST:
                holder[field] = value.replace(
                    "recorded.blob.core.windows.net/actions-results/recorded/job-",
                    "examplestorage.blob.core.windows.net/actions-results/"
                    "00000000-0000-4000-8000-00000000abcd/workflow-job-run-",
                )
    return raw


def test_leg2_trim_replaces_private_log_storage_paths():
    raw = _with_real_log_urls(load(DISPATCH))
    assert "examplestorage" in json.dumps(raw)
    trimmed = trim_recording(raw, jobs=_tracked_jobs(), anonymize={})
    text = json.dumps(trimmed)
    assert "examplestorage" not in text and "00000000-0000-4000-8000-00000000abcd" not in text
    redirects = [e for e in trimmed["exchanges"] if e["status"] == 302]
    blobs = [e for e in trimmed["exchanges"] if _host(e["url"]) == _SYNTHETIC_LOG_HOST]
    assert redirects and len(blobs) == len(redirects)
    # Each redirect points at exactly the URL its recorded GET was made to.
    assert [e["headers"]["location"] for e in redirects] == [e["url"] for e in blobs]
    assert trimmed == load(DISPATCH) | {"exchanges": trimmed["exchanges"]}


def test_leg2_trim_refuses_a_log_body_with_no_redirect():
    raw = _with_real_log_urls(load(DISPATCH))
    raw["exchanges"] = [e for e in raw["exchanges"] if e["status"] != 302]
    with pytest.raises(Unverified, match="^recording_log_blob_unlinked$"):
        trim_recording(raw, jobs=_tracked_jobs(), anonymize={})


def test_leg2_trim_refuses_when_a_human_login_survives():
    raw = _raw_with_people(load(DISPATCH))
    exchanges(raw, DISPATCH_ANNOTATIONS)[0]["json"][1]["message"] += " (reported by Octo-Trigger)"
    with pytest.raises(Unverified, match="^recording_human_login_retained$"):
        trim_recording(raw, jobs=_tracked_jobs(), anonymize={})


def test_leg2_trim_anonymizes_repository_path_owner_and_id():
    trimmed = trim_recording(
        load(DISPATCH),
        jobs=_tracked_jobs(),
        anonymize={
            "acme-corp/acme-fixture": "zeta-org/zeta-fixture",
            "acme-corp": "zeta-org",
            "701": "702",
        },
    )
    serialized = json.dumps(trimmed)
    assert "acme-corp" not in serialized
    assert "zeta-org/zeta-fixture" in serialized
    assert exchanges(trimmed, DISPATCH_CHILD)[0]["json"]["repository"] == {"id": 702}
    # Identifiers that merely contain the id are untouched.
    assert exchanges(trimmed, DISPATCH_CHILD)[0]["json"]["id"] == 47345566295


def test_leg2_trim_redacts_signed_log_queries():
    raw = copy.deepcopy(load(DISPATCH))
    for exchange in raw["exchanges"]:
        location = (exchange.get("headers") or {}).get("location")
        if location:
            exchange["headers"]["location"] = location.split("?")[0] + "?sig=s3cr3t&se=1"
        if urlsplit(exchange["url"]).scheme == "https":
            exchange["url"] = exchange["url"].split("?")[0] + "?sig=s3cr3t&se=1"
    trimmed = trim_recording(raw, jobs=_tracked_jobs(), anonymize={})
    assert "s3cr3t" not in json.dumps(trimmed)
    assert trimmed["exchanges"] == load(DISPATCH)["exchanges"]


def test_leg1_trim_keeps_public_identities_and_drops_human_logins():
    raw = copy.deepcopy(load(NIGHTLY))
    for exchange in exchanges(raw, NIGHTLY_WRAPPER):
        exchange["json"]["actor"] = {"login": "octo-scheduler", "type": "User"}
        exchange["json"]["triggering_actor"] = {"login": "octo-scheduler", "type": "User"}
    trimmed = trim_recording(raw, jobs=_tracked_jobs(), anonymize={})
    serialized = json.dumps(trimmed)
    assert "octo-scheduler" not in serialized
    # The real nightly keeps its public identities.
    assert trimmed["repository"]["path"] == "curie-eng/curie"
    assert exchanges(trimmed, NIGHTLY_WRAPPER)[0]["json"]["repository"] == {"id": 1290031396}
    assert trimmed["exchanges"] == load(NIGHTLY)["exchanges"]


def _line(text: str) -> str:
    return f"{STAMP} {text}"


def test_leg1_trim_log_keeps_the_env_echo_identical():
    from curie_api.forges.github.scheduled_runs import env_echo

    raw = "\n".join(
        [
            "﻿" + _line("##[group]Runner Image Provisioner"),
            _line("Image: ubuntu-24.04"),
            _line("##[endgroup]"),
            _line("##[group]Run set -euo pipefail"),
            _line(f"{ESC}set -euo pipefail\x1b[0m"),
            _line(f"{ESC}echo second script line\x1b[0m"),
            _line("shell: /usr/bin/bash -e {0}"),
            _line("env:"),
            _line("  GH_TOKEN: ***"),
            _line("  SCHEDULE: 15 12 * * *"),
            _line("  TARGET_REF: main"),
            _line("  NIGHTLY: true"),
            _line("##[endgroup]"),
            _line("output between groups"),
            _line("##[group]Run echo no env"),
            _line(f"{ESC}echo no env\x1b[0m"),
            _line("shell: /usr/bin/bash -e {0}"),
            _line("##[endgroup]"),
            _line("##[group]Run echo conflicting"),
            _line("env:"),
            _line("  NIGHTLY: false"),
            _line("##[endgroup]"),
            _line("##[group]Run echo unterminated"),
            _line("env:"),
            _line("  TARGET_REF: next"),
            "",
        ]
    )
    trimmed = trim_log(raw)
    assert env_echo(trimmed) == env_echo(raw)
    assert env_echo(raw)["NIGHTLY"] is None  # the conflicting group survives the trim
    assert env_echo(raw)["TARGET_REF"] == "main"
    assert trimmed.startswith("﻿")
    for dropped in ("Runner Image", "second script line", "output between", "echo no env", "next"):
        assert dropped not in trimmed
    assert trim_log(trimmed) == trimmed
    for path in (NIGHTLY, DISPATCH, SCHEDULED):
        for exchange in load(path)["exchanges"]:
            if "text" in exchange:
                assert trim_log(exchange["text"]) == exchange["text"]
                assert env_echo(trim_log(exchange["text"])) == env_echo(exchange["text"])


def test_leg2_trim_fidelity_refuses_a_recording_that_replays_differently():
    from curie_api.forges import types

    recording = load(DISPATCH)
    target, record = asyncio.run(_record(recording))
    repository = types.RepositoryRef(
        types.GITHUB, "github.com", str(target.repository_id), target.repository
    )
    source = scheduled_source(target, repository)
    asyncio.run(assert_faithful(source, repository, record["original"], recording))
    edited = copy.deepcopy(recording)
    for job in exchanges(edited, DISPATCH_CHILD_JOBS)[0]["json"]["jobs"]:
        if job["name"] == target.job:
            job["conclusion"] = "success"
    with pytest.raises(Unverified, match="^recording_not_faithful$"):
        asyncio.run(assert_faithful(source, repository, record["original"], edited))


# --- the fixture artifact -----------------------------------------------------------------


def test_leg2_scheduled_marker_matches_intake():
    import uuid

    from curie_api.factory_scheduled_intake import MARKER_PREFIX, marker

    assert proactive_ci_live._SCHEDULED_MARKER == f"<!-- {MARKER_PREFIX}:"
    assert marker(uuid.uuid4()).startswith(proactive_ci_live._SCHEDULED_MARKER)


class _FixtureIssues:
    """`Candidate.github` over a fixture holding: issue 40 open with the
    scheduled marker, opened by a bot during the leg; 41 already closed with
    it; 77 open without it; 60 marked but opened by the bot before the leg; 61
    marked, opened during the leg by a person; 42 marked and open, reported
    by nothing the listing selects; and pull request 50 carrying the marker."""

    def __init__(self, repository: str) -> None:
        self.repo = f"/repos/{repository}"
        marked = "Scheduled CI regression\n\n" + proactive_ci_live._SCHEDULED_MARKER + "x -->"
        bot = {"login": "acme-app[bot]", "type": "Bot"}
        person = {"login": "someone", "type": "User"}
        during, before = "2026-12-04T13:05:00Z", "2026-12-04T12:00:00Z"

        def issue(number, state, body, user=bot, created=during):
            return {
                "number": number,
                "state": state,
                "body": body,
                "user": user,
                "created_at": created,
            }

        self.issues = {
            40: issue(40, "open", marked),
            41: issue(41, "closed", marked),
            42: issue(42, "open", marked, created=before),
            60: issue(60, "open", marked, created=before),
            61: issue(61, "open", marked, user=person),
            77: issue(77, "open", "an unrelated issue"),
        }
        self.listing = [
            self.issues[40],
            self.issues[60],
            self.issues[61],
            self.issues[77],
            {**issue(50, "open", marked), "pull_request": {}},
        ]
        self.calls: list[tuple[str, str, object]] = []

    def github(self, method, path, *, token, body=None):
        assert token == "app-token"
        assert path.startswith(self.repo + "/issues")
        self.calls.append((method, path, body))
        if method == "GET" and path.startswith(self.repo + "/issues?"):
            return 200, [dict(issue) for issue in self.listing]
        number = int(path[len(self.repo + "/issues/") :].split("/")[0])
        if method == "GET":
            return 200, dict(self.issues[number])
        if method == "POST" and path.endswith("/comments"):
            return 201, {"id": 9000 + number}
        if method == "PATCH":
            self.issues[number]["state"] = body["state"]
            return 200, dict(self.issues[number])
        raise AssertionError((method, path))


@pytest.mark.parametrize("recording", [DISPATCH, SCHEDULED], ids=["substituted", "genuine"])
def test_write_scope_leg2_labels_each_tracking_issue_before_closing_it(monkeypatch, recording):
    from proactive_ci_legs import leg_2_trigger_fields

    target, output = admission_output(load(recording))
    trigger = leg_2_trigger_fields(target, output)
    monkeypatch.setattr(proactive_ci_live, "_app_token", lambda _candidate, _target: "app-token")
    fixture = _FixtureIssues(target.repository)
    outcome: dict = {}
    closed = proactive_ci_live._close_tracking_issues(
        fixture, target, "2026-12-04T13:00:00Z", [41, 77], trigger, outcome
    )
    # A pre-existing marked issue (60) and a person's (61) are never touched.
    assert closed == {"closed_issues": [40, 41]}
    assert outcome["tracking_issue_comments"] == [{"issue": 40, "comment_id": 9040}]
    writes = [(method, path) for method, path, _ in fixture.calls if method != "GET"]
    repo = fixture.repo
    # One comment, then the close, on the marked open issue only.
    assert writes == [("POST", f"{repo}/issues/40/comments"), ("PATCH", f"{repo}/issues/40")]
    text = next(body["body"] for method, _, body in fixture.calls if method == "POST")
    assert str(target.wrapper_run_id) in text
    if recording == DISPATCH:
        assert f'"{SUBSTITUTED_TRIGGER}"' in text
        assert "original event `workflow_dispatch`, original cron `none`" in text
        assert "not a production schedule admission" in text
        assert GENUINE_TRIGGER not in text
    else:
        assert f'"{GENUINE_TRIGGER}"' in text
        assert f"original event `schedule`, original cron `{target.cron}`" in text
        assert "substituted" not in text


def test_write_scope_leg2_gives_a_genuine_only_issue_the_genuine_note(monkeypatch):
    from proactive_ci_legs import leg_2_trigger_fields

    target, output = admission_output(load(DISPATCH))
    trigger = leg_2_trigger_fields(target, output)
    monkeypatch.setattr(proactive_ci_live, "_app_token", lambda _candidate, _target: "app-token")
    fixture = _FixtureIssues(target.repository)
    outcome: dict = {}
    genuine_run = 47346643470
    # 40 came from both passes (leg 2 opened it); 42 only from the genuine pass.
    closed = proactive_ci_live._close_tracking_issues(
        fixture,
        target,
        "2026-12-04T13:00:00Z",
        [40],
        trigger,
        outcome,
        {40: genuine_run, 42: genuine_run},
    )
    assert closed == {"closed_issues": [40, 42]}
    notes = {
        int(path.split("/")[-2]): body["body"]
        for method, path, body in fixture.calls
        if method == "POST"
    }
    assert f'"{SUBSTITUTED_TRIGGER}"' in notes[40]
    assert str(target.wrapper_run_id) in notes[40]
    assert f'"{GENUINE_TRIGGER}"' in notes[42]
    assert str(genuine_run) in notes[42]
    assert "substituted" not in notes[42]


class _CleanupCluster:
    """A candidate for `_clean_candidate`: the owned names, a real teardown
    stack and a cluster that holds no namespace or PriorityClass."""

    def __init__(self, workdir: Path, calls: list) -> None:
        import factory_e2e as fe

        self.namespace = "test-acme-fixture"
        self.config = type("C", (), {"kube_context": "scratch-cluster"})()
        self.workdir = workdir
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.teardown = fe.Teardown()
        self.run_id = None
        self.calls = calls

    def publication_namespace(self):
        return self.namespace + "-publication"

    def _namespace_absent(self, _name):
        return True

    def delete_namespaces(self):
        self.calls.append(("namespaces", self.run_id))

    def kubectl(self, *args):
        assert args[:2] == ("get", "priorityclass")
        return ""


@pytest.mark.parametrize("registry_removed", [True, False], ids=["recovered", "registry-remains"])
def test_cleanup_recovers_the_leg_2_install_journal(tmp_path, monkeypatch, registry_removed):
    # Leg 2's install journals under leg-2-install/; cleanup must read it, and
    # a registry it cannot remove fails cleanup instead of passing it.
    config = {
        "fixture": load(DISPATCH)["target"],
        "install": {
            "priority_classes": ["acme-platform", "acme-sandbox"],
            "registry_port": 56160,
        },
    }
    journal_dir = tmp_path / proactive_ci_live.LEG_2_INSTALL
    journal_dir.mkdir()
    journal_path = journal_dir / "candidate-resources.json"
    journal_path.write_text(
        json.dumps(
            {
                "candidate": "a" * 40,
                "namespace": "test-acme-fixture",
                "run_id": "run-2",
                "registry": "test-acme-fixture-registry",
                "context": "scratch-cluster",
                "priority_classes": ["acme-platform", "acme-sandbox"],
                "image_refs": ["localhost:56160/factory-e2e-x/curie-api@sha256:" + "0" * 64],
            }
        )
    )
    calls: list = []
    made: list = []

    def candidate(_config, _target, _sha, directory):
        made.append(directory)
        return _CleanupCluster(tmp_path / f"work-{len(made)}", calls)

    def registry(_config, name, owner):
        calls.append(("registry", name, owner))
        if not registry_removed:
            raise Unverified("candidate_registry_not_removed")
        return {"registry_absent": True}

    monkeypatch.setattr(proactive_ci_live, "_candidate", candidate)
    monkeypatch.setattr(proactive_ci_live, "_delete_registry", registry)
    monkeypatch.setattr(
        proactive_ci_live, "_remove_image", lambda _c, ref: calls.append(("image", ref))
    )
    monkeypatch.setattr(
        proactive_ci_live,
        "_delete_priorities",
        lambda _cand, names: calls.append(("priorities", tuple(names))),
    )
    if registry_removed:
        proactive_ci_live._clean_candidate(config, "a" * 40, tmp_path)
        assert json.loads(journal_path.read_text())["cleanup_verified"] is True
    else:
        with pytest.raises(Unverified, match="^candidate_cluster_cleanup_unverified$"):
            proactive_ci_live._clean_candidate(config, "a" * 40, tmp_path)
        assert "cleanup_verified" not in json.loads(journal_path.read_text())
    assert made[0] == journal_dir
    assert ("registry", "test-acme-fixture-registry", "run-2") in calls
    assert ("namespaces", "run-2") in calls


def test_cleanup_recovers_an_unfinished_leg_2_install_before_a_finished_root_one(
    tmp_path, monkeypatch
):
    # The root install finished (run-1); leg 2's was interrupted (run-2) and
    # still holds the shared registry name. The run-1 ownership check refuses
    # that registry, so run-2's journal must remove it first.
    config = {
        "fixture": load(DISPATCH)["target"],
        "install": {
            "priority_classes": ["acme-platform", "acme-sandbox"],
            "registry_port": 56160,
        },
    }
    base = {
        "candidate": "a" * 40,
        "namespace": "test-acme-fixture",
        "registry": "test-acme-fixture-registry",
        "context": "scratch-cluster",
        "priority_classes": ["acme-platform", "acme-sandbox"],
        "image_refs": [],
    }
    root = tmp_path / "candidate-resources.json"
    root.write_text(json.dumps({**base, "run_id": "run-1", "cleanup_verified": True}))
    leg_dir = tmp_path / proactive_ci_live.LEG_2_INSTALL
    leg_dir.mkdir()
    (leg_dir / "candidate-resources.json").write_text(json.dumps({**base, "run_id": "run-2"}))
    calls: list = []
    held_by = ["run-2"]

    def candidate(_config, _target, _sha, _directory):
        return _CleanupCluster(tmp_path / f"work-{len(calls)}-{id(_directory)}", calls)

    def registry(_config, name, owner):
        calls.append(("registry", owner))
        if held_by and held_by[0] != owner:
            raise Unverified("candidate_registry_owner_mismatch")
        held_by.clear()
        return {"registry_absent": True}

    monkeypatch.setattr(proactive_ci_live, "_candidate", candidate)
    monkeypatch.setattr(proactive_ci_live, "_delete_registry", registry)
    monkeypatch.setattr(proactive_ci_live, "_delete_priorities", lambda *_a: None)
    proactive_ci_live._clean_candidate(config, "a" * 40, tmp_path)
    assert [c for c in calls if c[0] == "registry"] == [
        ("registry", "run-2"),
        ("registry", "run-1"),
    ]
    assert not held_by
    assert json.loads((leg_dir / "candidate-resources.json").read_text())["cleanup_verified"]


# --- the in-candidate drive's preconditions ------------------------------------------------


class _Engine:
    disposed = False

    async def dispose(self):
        self.disposed = True


def _drive_stubs(monkeypatch, *, cron, policy):
    """Stub the candidate's settings, credentials and database so `drive` runs
    up to its first GitHub read; the scheduled intake module stays real except
    for `policy_settings`, whose argument is recorded."""

    import curie_api.code_host_trust as trust
    import curie_api.config as config
    import curie_api.db as db
    import curie_api.forges.github.tracker as tracker
    import curie_api.forges.hosts as hosts
    import curie_api.forges.registry as registry
    from curie_api import factory_scheduled_intake as intake
    from curie_api.config import ScheduledSourceSetting
    from curie_api.github_review_events import FeedbackUnavailable

    target = proactive_ci_admission.AdmissionTarget(**load(DISPATCH)["target"])
    source = ScheduledSourceSetting(
        repository=target.repository,
        repository_id=target.repository_id,
        wrapper_workflow_id=target.wrapper_workflow_id,
        cron=cron,
        target_ref=target.ref,
        child_workflow_id=target.child_workflow_id,
        job=target.job,
        test_step=target.test_step,
    )
    settings = type(
        "S", (), {"factory_scheduled_sources": (source,), "github_app_timeout_seconds": 5}
    )()
    engine, sessionmaker, seen = _Engine(), object(), []

    def unreadable(*_args, **_kwargs):
        raise FeedbackUnavailable("stubbed")

    monkeypatch.setattr(config, "get_settings", lambda: settings)
    monkeypatch.setattr(registry, "forges_registry", lambda _settings: object())
    monkeypatch.setattr(
        hosts,
        "factory_credentials",
        lambda _registry: type("C", (), {"fresh_installation_token": lambda *_: (1, "t")})(),
    )
    monkeypatch.setattr(
        hosts,
        "factory_tracker",
        lambda _registry: type(
            "T", (), {"config": type("K", (), {"api_url": "https://api.github.com"})()}
        )(),
    )
    monkeypatch.setattr(trust, "code_host_verify", lambda _settings: True)
    monkeypatch.setattr(db, "create_engine", lambda: engine)
    monkeypatch.setattr(db, "create_sessionmaker", lambda _engine: sessionmaker)
    monkeypatch.setattr(tracker, "read_repository", unreadable)
    monkeypatch.setattr(intake, "policy_settings", lambda arg: seen.append(arg) or policy)
    return target, engine, sessionmaker, seen


def test_leg2_drive_refuses_a_source_other_than_the_target(monkeypatch):
    target, _engine, _sessionmaker, seen = _drive_stubs(
        monkeypatch, cron="15 6 * * *", policy=object()
    )
    with pytest.raises(proactive_ci_admission.Refused, match="scheduled_source_mismatch"):
        asyncio.run(proactive_ci_admission.drive(target, 1))
    assert seen == []


def test_leg2_drive_never_supplies_a_policy_when_the_store_is_unwired(monkeypatch):
    target, engine, sessionmaker, seen = _drive_stubs(
        monkeypatch, cron=load(DISPATCH)["target"]["cron"], policy=None
    )
    with pytest.raises(proactive_ci_admission.Refused, match="scheduled_policy_unwired"):
        asyncio.run(proactive_ci_admission.drive(target, 1))
    # The production store is asked with the candidate's own sessionmaker.
    assert seen == [sessionmaker]
    assert engine.disposed


def test_leg2_drive_with_a_wired_store_goes_on_to_read_the_repository(monkeypatch):
    target, engine, sessionmaker, seen = _drive_stubs(
        monkeypatch, cron=load(DISPATCH)["target"]["cron"], policy=object()
    )
    with pytest.raises(proactive_ci_admission.Refused, match="candidate_repository_unavailable"):
        asyncio.run(proactive_ci_admission.drive(target, 1))
    assert seen == [sessionmaker]
    assert engine.disposed


def test_leg2_drive_patch_takes_production_wiring_and_the_configured_pilot(monkeypatch):
    # Production intake calls `scheduled_runs` with the configured pilot; the
    # substituted patch must take exactly those arguments and judge under it.
    import contextlib
    import inspect

    import curie_api.config as config
    import curie_api.forges.github.tracker as tracker
    from curie_api import factory_scheduled_intake as intake
    from curie_api.forges import types

    target, engine, _sessionmaker, _seen = _drive_stubs(
        monkeypatch, cron=load(DISPATCH)["target"]["cron"], policy=object()
    )
    production = inspect.signature(intake.scheduled_runs)
    pilot = scheduled_pilot(config.get_settings().factory_scheduled_sources[0])
    repository = types.RepositoryRef(
        types.GITHUB, "github.com", str(target.repository_id), target.repository
    )
    built = []

    async def readable(*_args, **_kwargs):
        return {"id": target.repository_id, "full_name": target.repository}

    async def poll(_sessionmaker, _settings, client, **_kwargs):
        patch = intake.scheduled_runs
        assert inspect.signature(patch).parameters.keys() == production.parameters.keys()
        built.append(
            patch(
                client,
                api="https://api.github.com",
                token="t",
                repository=repository,
                pilot=pilot,
            )
        )

    async def facts(*_args):
        return {"observation": None, "items": []}

    async def bindings(*_args):
        return []

    async def no_issues(*_args, **_kwargs):
        return []

    @contextlib.asynccontextmanager
    async def unlocked(*_args):
        yield

    monkeypatch.setattr(tracker, "read_repository", readable)
    monkeypatch.setattr(intake, "poll_scheduled", poll)
    monkeypatch.setattr(intake, "_bindings", bindings)
    monkeypatch.setattr(proactive_ci_admission, "_database_facts", facts)
    monkeypatch.setattr(proactive_ci_admission, "_issues", no_issues)
    monkeypatch.setattr(proactive_ci_admission, "_poll_lock", unlocked)
    asyncio.run(proactive_ci_admission.drive(target, 1))
    (runs,) = built
    assert isinstance(runs, proactive_ci_admission.SubstitutedRuns)
    assert runs._pilot is pilot
    assert runs._resolver._pilot is pilot and runs._production._pilot is pilot
    # The patch is this process's only, and is undone after the passes.
    assert intake.scheduled_runs.__name__ == "scheduled_runs"
    assert engine.disposed


@pytest.mark.parametrize(
    ("event", "observation", "reason"),
    [
        ("workflow_dispatch", None, "genuine_run_not_scheduled"),
        ("schedule", {"outcome": "admitted", "reason": None}, "genuine_run_already_observed"),
    ],
    ids=["manual-run", "already-observed"],
)
def test_leg2_production_pass_refuses_a_run_it_cannot_call_genuine(
    monkeypatch, event, observation, reason
):
    # A manual run, or one an earlier (substituted) pass already observed,
    # is never reported as a genuine schedule admission.
    import curie_api.forges.github.tracker as tracker

    target, engine, _sessionmaker, _seen = _drive_stubs(
        monkeypatch, cron=load(DISPATCH)["target"]["cron"], policy=object()
    )

    async def readable(*_args, **_kwargs):
        return {"id": target.repository_id, "full_name": target.repository}

    async def wrapper_event(*_args, **_kwargs):
        return event

    async def facts(*_args):
        return {"observation": observation, "items": []}

    monkeypatch.setattr(tracker, "read_repository", readable)
    monkeypatch.setattr(proactive_ci_admission, "_wrapper_event", wrapper_event)
    monkeypatch.setattr(proactive_ci_admission, "_database_facts", facts)
    with pytest.raises(proactive_ci_admission.Refused, match=f"^{reason}$"):
        asyncio.run(proactive_ci_admission.drive(target, 1, production=True))
    assert engine.disposed


@pytest.mark.parametrize(
    ("record", "production", "label"),
    [
        ({"substitution": {"basis": GENUINE_TRIGGER}}, False, GENUINE_TRIGGER),
        ({"substitution": {"basis": SUBSTITUTED_TRIGGER}}, False, SUBSTITUTED_TRIGGER),
        ({}, False, SUBSTITUTED_TRIGGER),
        ({"substitution": {"basis": "something else"}}, False, SUBSTITUTED_TRIGGER),
        ({}, True, GENUINE_TRIGGER),
    ],
    ids=["observed-genuine", "observed-substituted", "unobserved", "unknown-basis", "production"],
)
def test_leg2_drive_output_label_follows_the_observed_basis(record, production, label):
    assert proactive_ci_admission.trigger_label(record, production=production) == label


def test_leg2_refuses_a_genuine_pass_on_its_own_run(tmp_path, monkeypatch):
    def untouched(*_args, **_kwargs):
        raise AssertionError("no candidate may be installed")

    monkeypatch.setattr(proactive_ci_live, "_fixture_owned", lambda _config: None)
    monkeypatch.setattr(proactive_ci_live, "_run_candidate", untouched)
    fixture = load(DISPATCH)["target"]
    config = {"fixture": fixture, "genuine_wrapper_run_id": fixture["wrapper_run_id"]}
    with pytest.raises(Unverified, match="^genuine_run_is_leg_2_run$"):
        proactive_ci_live.live_substituted_admission(
            config, FixtureTarget(**fixture), "a" * 40, tmp_path
        )


def test_leg2_install_evidence_has_its_own_directory(tmp_path, monkeypatch):
    # The settings case writes candidate-install.json and the resource journal
    # at the evidence root; leg 2's install keeps its own.
    seen: list = []

    def run_candidate(_config, _target, _sha, evidence, _work):
        seen.append(evidence)
        return {"status": "fail", "reason": "stubbed"}

    monkeypatch.setattr(proactive_ci_live, "_fixture_owned", lambda _config: None)
    monkeypatch.setattr(proactive_ci_live, "_run_candidate", run_candidate)
    fixture = load(DISPATCH)["target"]
    report, _ = proactive_ci_live.live_substituted_admission(
        {"fixture": fixture}, FixtureTarget(**fixture), "a" * 40, tmp_path
    )
    assert seen == [tmp_path / proactive_ci_live.LEG_2_INSTALL]
    assert seen[0] != tmp_path and seen[0].is_dir()
    assert report["install_evidence"] == proactive_ci_live.LEG_2_INSTALL


def test_leg2_drive_lists_every_issue_carrying_the_item_marker(monkeypatch):
    # The database links issue 40; issue 41 carries the same marker and 12 is
    # an open issue with the same title. Both must show in the pod's facts.
    from curie_api.factory_scheduled_intake import issue_title, marker

    item_id = "00000000-0000-4000-8000-000000000040"
    assertion = "tests/conversion.test.js > one hundred centimeters is one meter"
    tag = marker(uuid.UUID(item_id))
    title = issue_title(assertion)
    listing = [
        {"number": 40, "state": "open", "title": title, "body": f"x {tag}"},
        {"number": 41, "state": "closed", "title": "other", "body": f"y {tag}"},
        {"number": 12, "state": "open", "title": title, "body": "unmarked"},
        {"number": 13, "state": "closed", "title": title, "body": "closed earlier"},
        {"number": 50, "state": "open", "title": title, "body": tag, "pull_request": {}},
    ]

    monkeypatch.setattr(proactive_ci_admission, "_LISTING_RETRY_S", 0)
    lists: list[int] = []

    def handler(request):
        if request.url.path.endswith("/issues"):
            assert request.url.params["state"] == "all"
            lists.append(1)
            # The first listing trails the just-created issue 40.
            return httpx.Response(200, json=listing[1:] if len(lists) == 1 else listing)
        return httpx.Response(200, json=listing[0])

    async def collect():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await proactive_ci_admission._issues(
                client,
                api="https://api.github.test",
                token="t",
                repo="acme-corp/acme-fixture",
                items=[{"item_id": item_id, "issue_number": 40, "assertion": assertion}],
            )

    (issue,) = asyncio.run(collect())
    assert len(lists) == 2
    assert issue["number"] == 40 and issue["carries_marker"] is True
    assert issue["listed"] is True
    assert issue["marker_numbers"] == [40, 41]
    assert issue["open_title_numbers"] == [12, 40]


def test_leg2_drive_reports_a_listing_that_never_shows_the_linked_issue(monkeypatch):
    monkeypatch.setattr(proactive_ci_admission, "_LISTING_RETRY_S", 0)
    item_id = "00000000-0000-4000-8000-000000000040"
    calls: list[int] = []

    def handler(request):
        if request.url.path.endswith("/issues"):
            calls.append(1)
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={"number": 40, "state": "open", "title": "t", "body": ""})

    async def collect():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            return await proactive_ci_admission._issues(
                client,
                api="https://api.github.test",
                token="t",
                repo="acme-corp/acme-fixture",
                items=[{"item_id": item_id, "issue_number": 40, "assertion": "a > b"}],
            )

    (issue,) = asyncio.run(collect())
    # Bounded: the listing is retried, then reported as not showing the issue.
    assert len(calls) == proactive_ci_admission._LISTING_ATTEMPTS
    assert issue["listed"] is False


def test_leg2_drive_reports_structured_intake_reasons_only():
    import logging

    async def capture():
        logger = logging.getLogger("test.scheduled.intake")
        logger.setLevel(logging.WARNING)
        async with proactive_ci_admission._intake_reasons(logger.name) as seen:
            logger.info("idle", extra={"reason": "scheduled_workflow_not_enrolled"})
            logger.info("idle again", extra={"reason": "scheduled_workflow_not_enrolled"})
            logger.info("free text naming octo-person")
            logger.info("odd", extra={"reason": "Not A Reason Code"})
            try:
                raise RuntimeError("provider text")
            except RuntimeError:
                logger.exception("failed")
        return logger, seen

    logger, seen = asyncio.run(capture())
    assert seen.reasons == ["scheduled_workflow_not_enrolled", "exception:RuntimeError"]
    assert seen not in logger.handlers
    assert logger.level == logging.WARNING


class _EnrollingCandidate:
    def __init__(self, *, status: int, workflows: list, bundle_dir: Path) -> None:
        from types import SimpleNamespace

        self.config = SimpleNamespace(bundle_dir=bundle_dir)
        self.evidence = {"agent_id": "agent"}
        self.api_key = "key"
        self.status = status
        self.workflows = workflows
        self.calls: list[tuple[str, str, object]] = []

    def api(self, method, path, *, headers, body=None):
        assert headers == {"X-API-Key": "key"}
        self.calls.append((method, path, body))
        if method == "POST":
            return self.status, {}
        return 200, {"workflows": self.workflows}


def _declared_bundle(tmp_path: Path) -> Path:
    from proactive_ci_bundle import verified_bundle

    return verified_bundle(ROOT, tmp_path, {})


def test_leg2_enrolls_the_wrapper_workflow_and_reads_it_back(tmp_path):
    target = FixtureTarget(**load(DISPATCH)["target"])
    row = {"workflow_id": target.wrapper_workflow_id, "effective": {"level": 3}}
    candidate = _EnrollingCandidate(
        status=201, workflows=[{"workflow_id": 1}, row], bundle_dir=_declared_bundle(tmp_path)
    )
    assert proactive_ci_live._enroll(candidate, target) == row
    method, path, body = candidate.calls[0]
    assert (method, path) == ("POST", "/agents/agent/factory-autonomy/workflows")
    assert body["workflow_id"] == target.wrapper_workflow_id
    assert body["repository"]["project_id"] == str(target.repository_id)


@pytest.mark.parametrize(
    ("status", "listed", "reason"),
    [(409, True, "candidate_enrollment_http_409"), (201, False, "candidate_enrollment_unread")],
)
def test_leg2_enrollment_refuses_a_refused_or_unread_enrollment(tmp_path, status, listed, reason):
    target = FixtureTarget(**load(DISPATCH)["target"])
    workflows = [{"workflow_id": target.wrapper_workflow_id}] if listed else []
    candidate = _EnrollingCandidate(
        status=status, workflows=workflows, bundle_dir=_declared_bundle(tmp_path)
    )
    with pytest.raises(Unverified, match=f"^{reason}$"):
        proactive_ci_live._enroll(candidate, target)


def test_leg2_release_binds_the_fixture_and_names_it_the_only_source():
    target = FixtureTarget(**load(DISPATCH)["target"])
    release = {
        "priorityClasses": {"platform": {}, "sandbox": {}},
        "factory": {"intake": "poll"},
    }
    values = proactive_ci_live._scheduled_values(target)(release)
    assert values["factory"]["intake"] == "webhook"
    (binding,) = values["factory"]["bindings"]
    (repo,) = binding["repos"]
    assert (repo["projectId"], repo["path"]) == (str(target.repository_id), target.repository)
    env = {entry["name"]: entry["value"] for entry in values["api"]["extraEnv"]}
    assert len(env) == len(values["api"]["extraEnv"])
    assert set(env) == {"FACTORY_SCHEDULED_SOURCES", "FACTORY_SCHEDULED_PILOT"}
    (source,) = json.loads(env["FACTORY_SCHEDULED_SOURCES"])
    assert source["repository_id"] == target.repository_id
    # Settings refuse a source outside the pilot at boot.
    pilot = json.loads(env["FACTORY_SCHEDULED_PILOT"])
    assert (pilot["target_ref"], pilot["job"], pilot["test_step"]) == (
        source["target_ref"],
        source["job"],
        source["test_step"],
    )
    assert (pilot["dispatch_job"], pilot["verify_job"]) == (
        WRAPPER_DISPATCH_JOB,
        WRAPPER_VERIFY_JOB,
    )


class _FixtureBranches:
    """`Candidate.github` over fixture branches: main existed before the leg;
    the leg saw a factory branch and someone else's branch appear."""

    def __init__(self, repository: str) -> None:
        self.repo = f"/repos/{repository}"
        self.names = ["main", "curie/item-1", "someone-else"]
        self.calls: list[tuple[str, str]] = []

    def github(self, method, path, *, token, body=None):
        assert token == "app-token"
        self.calls.append((method, path))
        if method == "GET" and path.startswith(self.repo + "/branches?"):
            return 200, [{"name": name} for name in self.names]
        if method == "DELETE" and path.startswith(self.repo + "/git/refs/heads/"):
            self.names.remove(path[len(self.repo + "/git/refs/heads/") :])
            return 204, None
        raise AssertionError((method, path))


def test_write_scope_leg2_deletes_only_new_factory_branches_on_the_fixture(monkeypatch):
    target = FixtureTarget(**load(DISPATCH)["target"])
    monkeypatch.setattr(proactive_ci_live, "_app_token", lambda _candidate, _target: "app-token")
    fixture = _FixtureBranches(target.repository)
    outcome: dict = {}
    result = proactive_ci_live._delete_new_branches(fixture, target, {"main"}, outcome)
    assert result == {
        "deleted_branches": ["curie/item-1"],
        "new_branches": ["curie/item-1", "someone-else"],
    }
    assert outcome["deleted_branches"] == ["curie/item-1"]
    deletes = [path for method, path in fixture.calls if method == "DELETE"]
    assert deletes == [f"{fixture.repo}/git/refs/heads/curie/item-1"]
    assert fixture.names == ["main", "someone-else"]


@pytest.mark.parametrize(
    ("model", "refusal"),
    [
        ("live", None),
        ("scripted", None),
        ("scripted", "scheduled_nightly_exact_head_unverified"),
        ("scripted", "scheduled_repair_scope_mismatch"),
    ],
)
def test_live_scheduled_repair_uses_the_exact_head_and_model_mode(
    tmp_path,
    monkeypatch,
    model,
    refusal,
):
    from contextlib import contextmanager
    from types import SimpleNamespace

    import proactive_ci_live as live
    from proactive_ci_budget import RelayRoute
    from proactive_ci_observation import Unverified, write_observation
    from proactive_ci_relay_live import SessionRelay

    recording = read_object(SCHEDULED)
    target = FixtureTarget(**recording["target"])
    _, output = admission_output(recording)
    output["items"] = [item for item in output["items"] if item["assertion"] == target.assertion]
    output["resolution"]["admissions"] = [
        row for row in output["resolution"]["admissions"] if row["assertion"] == target.assertion
    ]
    model_spec = SessionRelay(
        RelayRoute(
            "https://model.example.com",
            "claude-fixture",
            "fake-token",
            {"X-Api-Key": "fake-upstream"},
            max_tokens=8,
            stream_only=True,
        ),
        8,
        2,
    )
    transcript = tmp_path / "transcript.json"
    write_observation(transcript, {"version": 1, "exchanges": []})
    config = {
        "fixture": TARGET,
        "ledger": "unused",
        "verdict_timeout_seconds": 3600,
        "scheduled_repair": {
            "model_mode": model,
            "transcript": str(transcript),
        },
    }
    calls = []
    head = "c" * 40
    item_id = output["items"][0]["work_item_id"]
    relay_usage = {"overrun": False, "in_flight_output_allowance": 0, "observed_output_tokens": 4}

    key_ref = tmp_path / "test-app-key"
    key_ref.write_text("fixture-only-key")
    secret_ref = tmp_path / "test-webhook-secret"
    secret_ref.write_text("fixture-only-secret")

    class Candidate:
        workdir = tmp_path
        config = live.fe.load_config(
            {
                "CURIE_FACTORY_APP_ID": "1",
                "CURIE_FACTORY_INSTALLATION_ID": "2",
                "CURIE_FACTORY_APP_PRIVATE_KEY_FILE": str(key_ref),
                "CURIE_FACTORY_WEBHOOK_SECRET_FILE": str(secret_ref),
                "CURIE_FACTORY_ACTOR_TOKEN": "fake-token",
                "CURIE_FACTORY_REPO": target.repository,
                "CURIE_FACTORY_MENTION": "fixture-app",
                "CURIE_FACTORY_KUBE_CONTEXT": "fixture-context",
                "CURIE_FACTORY_LAYER_REGISTRY": "registry.example.com",
            },
            context="fixture-context",
        )
        namespace = "fixture"
        candidate = head
        api_key = "fixture-api-key"
        evidence = {"agent_id": "fixture-agent"}
        teardown = live.fe.Teardown()

        def default_branch_head(self):
            return target.head_sha

        def install(self, **kwargs):
            calls.append("install")

        def bind_agent(self, **kwargs):
            calls.append("bind")

        def port_forward(self):
            calls.append("connect")

        def work_item_detail(self, item):
            assert item == item_id
            return {
                "id": item,
                "decision": None,
                "requests": [{"status": "completed", "sequence": 1, "retry_of_request_id": None}],
                "pr": {"number": 42},
            }

        def github(self, method, path, **kwargs):
            assert method == "GET"
            if path.endswith("/pulls/42"):
                return 200, {
                    "head": {"sha": head, "repo": {"id": target.repository_id}},
                    "base": {"ref": target.ref},
                    "state": "open",
                    "draft": False,
                }
            if path.endswith("/pulls/42/files?per_page=100"):
                files = [{"filename": "src/conversion.js", "status": "modified"}]
                if refusal != "scheduled_repair_scope_mismatch":
                    files.append({"filename": "src/scale.js", "status": "added"})
                return 200, files
            if path.endswith("/issues/42/comments?per_page=100"):
                return 200, [
                    {
                        "performed_via_github_app": {"id": 1},
                        "body": f"<!-- curie-scheduled-verification:{head} -->\n"
                        f"Verified scheduled repair at `{head}`.\n"
                        "Full nightly run 91, attempt 1.",
                    }
                ]
            assert path.endswith("/actions/runs/91")
            return 200, {
                "id": 91,
                "run_attempt": 1,
                "event": "workflow_dispatch",
                "workflow_id": target.child_workflow_id,
                "head_sha": target.head_sha
                if refusal == "scheduled_nightly_exact_head_unverified"
                else head,
                "status": "completed",
                "conclusion": "success",
            }

    candidate = Candidate()

    def admit(_candidate, _program, payload, **kwargs):
        if payload["passes"] == 1:
            assert calls[-1] == "admit"
            return {**output, "resolver_calls": 0}, ["kubectl", "exec", "<admission>"]
        assert calls[-2:] == [model, "workers:1"]
        if model == "live":
            assert calls.index("reserve") < calls.index("workers:1")
        calls.append("admit")
        return output, ["kubectl", "exec", "<admission>"]

    @contextmanager
    def running_live(*args, **kwargs):
        calls.append("live")
        yield 8080, relay_usage

    @contextmanager
    def running_scripted(*args, **kwargs):
        calls.append("scripted")
        yield {"served": 4}

    replacements = {
        "_fixture_owned": lambda *a: None,
        "_run_candidate": lambda _config, _target, _sha, _path, run: run(candidate),
        "_relay_pod": lambda *a: "192.0.2.1",
        "_enroll": lambda *a: None,
        "_scheduled_policy": lambda *a: None,
        "_fixture_branches": lambda *a: set(),
        "_app_token": lambda *a: "fake-app-token",
        "_workers": lambda _candidate, count: calls.append(f"workers:{count}"),
        "_scheduled_session": lambda *a: model_spec,
        "_run_in_api": admit,
        "probe_model": lambda *a: None,
        "reserve_session": lambda *a, **kw: calls.append("reserve") or SimpleNamespace(slot=2),
        "running_relay": running_live,
        "running_scripted_model": running_scripted,
    }
    for name, replace in replacements.items():
        monkeypatch.setattr(live, name, replace)

    def wait(what, limit, read, _interval):
        if what == "the scheduled repair's exact-head verdict":
            assert limit == 3600
        return read()

    monkeypatch.setattr(live.fe, "_wait", wait)

    if refusal:
        with pytest.raises(Unverified, match=refusal):
            live.live_scheduled_repair(config, target, head, tmp_path)
    else:
        report = live.live_scheduled_repair(config, target, head, tmp_path)
        assert (report["status"], report["repair_head_sha"], report["outcome"]) == (
            "pass",
            head,
            "verified",
        )
        assert report["model_slot"] == (2 if model == "live" else None)
        assert report["run_ids"][-1] == 91
        assert report["classified_scope"] == "service_structure"
    assert (calls.count("reserve"), calls[-1]) == (int(model == "live"), "workers:0")


@pytest.mark.parametrize(
    ("choice", "reply", "state"),
    [
        ("once", "allow once D-c0ffee11v2 level 4", "allowed_once"),
        ("always", "always allow D-c0ffee11v2 level 4", "always_allowed"),
    ],
)
def test_live_github_decision_posts_the_displayed_reply_to_the_admitted_issue(
    monkeypatch, choice, reply, state
):
    import proactive_ci_live as live

    target = FixtureTarget(**TARGET)
    work_item = "00000000-0000-4000-8000-000000000001"
    decision_id = "c0ffee11-0000-4000-8000-000000000001"
    offer = {
        "id": decision_id,
        "reference": "D-c0ffee11v2",
        "required_level": 4,
        "offered": ["once", "always"],
        "state": "outstanding",
    }
    comment_path = f"/repos/{target.repository}/issues/91/comments"
    path_receipts = []

    class Candidate:
        config = type("ActorConfig", (), {"app_id": "1"})()

        def github(self, method, path, *, token):
            assert (method, path, token) == ("GET", comment_path + "?per_page=100", "app-token")
            return 200, [
                {
                    "body": f"For this work item use `{reply}`",
                    "performed_via_github_app": {"id": 1},
                }
            ]

        def as_actor(self, method, path, body):
            path_receipts.append((method, path, body))
            return 201, {"id": 5}

        def work_item_detail(self, item):
            assert item == work_item
            return {
                "decision": {**offer, "state": state, "outcome": {"surface": "github"}},
                "requests": [{"sequence": 1}, {"sequence": 2}],
            }

    monkeypatch.setattr(live, "_app_token", lambda *_: "app-token")

    def wait(_label, _deadline, predicate, _interval):
        assert predicate()

    monkeypatch.setattr(live.fe, "_wait", wait)
    answer = live._answer_github(
        Candidate(),
        target,
        {"admission": {"issue_number": 91}},
        {"id": work_item, "decision": offer},
        choice,
    )
    assert answer == 5
    assert path_receipts == [("POST", comment_path, {"body": reply})]


def test_live_github_decision_refuses_a_choice_the_offer_does_not_carry(monkeypatch):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    offer = {"reference": "D-c0ffee11v2", "required_level": 4, "offered": ["once"]}
    with pytest.raises(Unverified, match="scheduled_github_offer_invalid"):
        live._answer_github(
            object(),
            FixtureTarget(**TARGET),
            {"admission": {"issue_number": 91}},
            {"decision": offer},
            "always",
        )


@pytest.mark.parametrize(
    ("seed", "level", "expected", "surface"),
    [
        ("github-once", 4, "allowed_once", "github"),
        ("slack-always", 4, "always_allowed", "github"),
        ("unknown", "unknown", "allowed_once", "console"),
    ],
)
def test_live_decisions_use_each_actor_surface_and_continue_once(
    monkeypatch,
    seed,
    level,
    expected,
    surface,
):
    from types import SimpleNamespace

    import proactive_ci_live as live

    target = FixtureTarget(**TARGET)
    prompts = ["once"] if seed == "unknown" else ["once", "always"]
    decision = {
        "id": "offer",
        "reference": "D-feedfacev1",
        "question_version": 1,
        "state": "outstanding",
        "required_level": level,
        "offered": prompts,
    }
    waiting = {"id": "item", "decision": decision, "requests": [{"sequence": 1}]}
    resolved = {
        "id": "item",
        "decision": {
            **decision,
            "state": expected,
            "outcome": {
                "surface": surface,
                "actor": {"id": "701"},
            },
        },
        "requests": [{"sequence": 1}, {"sequence": 2}],
    }
    calls = []

    class Actors:
        bot_id = "fixture-bot"
        config = {"github": {"engineer_id": 701}}

        def refuse_revoked_writer(self, item_id, offer):
            assert item_id == "item" and offer == decision

        def root(self, work_item):
            return "fixture-root" if work_item == "item" else None

        def read_slack(self, root):
            assert root == "fixture-root"
            verdict = "always allowed" if seed == "slack-always" else "allowed once"
            scope = "of unknown scope" if level == "unknown" else "at Autonomous"
            return [
                {
                    "bot_id": self.bot_id,
                    "text": (
                        "This run needs your decision (D-feedfacev1): "
                        f"allow this repair {scope}?"
                    ),
                },
                {"bot_id": self.bot_id, "text": "D-feedfacev1 " + verdict},
            ]

        def reply_slack(self, root, text):
            raise AssertionError("no decision answer is posted in Slack")

        def console(self, item_id, role, vote=None):
            assert item_id == "item"
            if vote is None:
                return resolved if calls else waiting
            assert vote["question_version"] == 1 and vote["displayed_level"] == level
            if role == "reader":
                return 403, {"detail": {"code": "not_eligible"}}
            if surface != "console":
                return 409, {"detail": {"code": "already_decided"}}
            calls.append(("console", vote["choice"]))
            return 200, {"result": "allowed_once"}

    def github(method, path, token):
        if path.endswith("/issues/51"):
            return 200, {"number": 51, "assignees": []}
        assert path.endswith("/issues/51/comments?per_page=100")
        return 200, [
            {
                "body": (
                    "**Curie needs one call (D-feedfacev1): allow this repair of unknown scope?**"
                    if level == "unknown"
                    else "**Curie needs one call (D-feedfacev1): allow this repair "
                    "at Autonomous?**"
                ),
                "performed_via_github_app": {"id": 1},
            }
        ]

    candidate = SimpleNamespace(
        config=SimpleNamespace(app_id="1"),
        github=github,
        work_item_detail=lambda _: waiting,
    )

    def wait(_label, _bound, probe, _interval):
        result = probe()
        assert result
        return result

    monkeypatch.setattr(live.fe, "_wait", wait)
    monkeypatch.setattr(live, "_app_token", lambda *_: "fake-token")
    monkeypatch.setattr(
        live, "_answer_github", lambda *args: calls.append(("github", args[-1])) or 12
    )
    observed, settle = live._decision_turn(
        candidate, Actors(), target, {"admission": {"issue_number": 51}}, waiting, seed
    )
    observed.update(settle())
    assert len(calls) == 1 and calls[0][0] == surface
    assert observed["decision_state"] == expected
    assert observed["reader_refused"]
    if seed == "slack-always":
        # The writer answers over GitHub, and the row says the Slack answer
        # itself was not observed.
        assert calls == [("github", "always")]
        assert observed["actor_role"] == "github_collaborator"
        assert observed["substituted"] == "slack answer via github"
        assert observed["pending_observations"] == ["slack_answer_transport"]
    else:
        assert "substituted" not in observed and "pending_observations" not in observed
    if surface != "console":
        assert observed["duplicate"] == "already_decided"


@pytest.mark.parametrize("seed", ["github-once", "slack-always", "unknown"])
def test_live_scripted_decision_plan_requires_a_resume_transcript(tmp_path, monkeypatch, seed):
    """A scripted decision case resumes on a second script, so a plan without
    one is refused before any install, not as a KeyError mid-run."""
    import proactive_ci_live as live
    from proactive_ci_fixture import SEEDS
    from proactive_ci_observation import Unverified

    started = []
    monkeypatch.setattr(live, "_fixture_owned", lambda *_: None)
    monkeypatch.setattr(live, "_run_candidate", lambda *a: started.append(a) or {"status": "pass"})
    plan = {"seed": seed, "model_mode": "scripted", "transcript": "first.json"}
    if seed == "slack-always":
        plan["followup"] = {"model_mode": "scripted", "transcript": "raised.json"}
    target = FixtureTarget(**{**TARGET, "assertion": SEEDS[seed].assertion})

    with pytest.raises(Unverified, match="scheduled_resume_transcript_missing"):
        live.live_scheduled_repair({"scheduled_repair": plan}, target, "c" * 40, tmp_path)
    assert not started


def test_live_slack_always_answers_over_github_and_settles_after_the_workers_resume(monkeypatch):
    """The slack-always writer answers over GitHub, which a worker applies, so the
    decision turn answers while the workers are held and settles afterwards."""
    from types import SimpleNamespace

    import proactive_ci_live as live

    decision = {
        "id": "offer",
        "reference": "D-feedfacev1",
        "question_version": 1,
        "state": "outstanding",
        "required_level": 4,
        "offered": ["once", "always"],
    }
    waiting = {"id": "item", "decision": decision, "requests": [{"sequence": 1}]}
    resolved = {
        "id": "item",
        "decision": {
            **decision,
            "state": "always_allowed",
            "outcome": {"surface": "github", "actor": {"id": "701"}},
        },
        "requests": [{"sequence": 1}, {"sequence": 2}],
    }
    workers = {"running": False, "answered": False}

    class Actors:
        bot_id = "fixture-bot"
        config = {"github": {"engineer_id": 701}}

        def refuse_revoked_writer(self, item_id, offer):
            pass

        def root(self, work_item):
            return "fixture-root"

        def read_slack(self, root):
            return [{"bot_id": self.bot_id, "text": (
                "This run needs your decision (D-feedfacev1): "
                "allow this repair at Autonomous?"
            )}]

        def reply_slack(self, root, text):
            raise AssertionError("no decision answer is posted in Slack")

        def console(self, item_id, role, vote=None):
            if vote is None:
                return resolved if workers["answered"] and workers["running"] else waiting
            if role == "reader":
                return 403, {"detail": {"code": "not_eligible"}}
            return 409, {"detail": {"code": "already_decided"}}

    def github(method, path, token):
        if path.endswith("/issues/51"):
            return 200, {"number": 51, "assignees": []}
        return 200, [
            {
                "body": "**Curie needs one call (D-feedfacev1): allow this repair "
                "at Autonomous?**",
                "performed_via_github_app": {"id": 1},
            }
        ]

    candidate = SimpleNamespace(
        config=SimpleNamespace(app_id="1"),
        github=github,
        work_item_detail=lambda _: waiting,
    )

    def wait(label, _bound, probe, _interval):
        result = probe()
        assert result, f"{label} never settled while the workers were held"
        return result

    monkeypatch.setattr(live.fe, "_wait", wait)
    monkeypatch.setattr(live, "_app_token", lambda *_: "fake-token")
    monkeypatch.setattr(live, "_answer_github", lambda *args: workers.update(answered=True) or 12)
    observed, settle = live._decision_turn(
        candidate,
        Actors(),
        FixtureTarget(**TARGET),
        {"admission": {"issue_number": 51}},
        waiting,
        "slack-always",
    )
    assert workers["answered"] and observed["decision_state"] == "always_allowed"
    workers["running"] = True
    assert settle() == {"duplicate": "already_decided"}


@pytest.mark.parametrize(
    ("seed", "changed_base", "gap", "allowed"),
    [
        ("raised-level", False, False, True),
        ("raised-level", True, False, False),
        ("raised-level", False, True, False),
        ("ineffective", False, True, True),
        ("ineffective", True, True, False),
    ],
)
def test_live_fixture_reset_only_advances_the_owned_registered_seed(
    monkeypatch, seed, changed_base, gap, allowed
):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    old_head, seed_head = "1" * 40, "2" * 40
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    seen = []
    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": {seed: seed_head}}, repo, wrapper),
    )
    reads = {
        f"{repo}/git/ref/heads/main": {"object": {"sha": "3" * 40 if changed_base else old_head}},
        f"{repo}/git/commits/{seed_head}": {
            "sha": seed_head,
            "parents": [{"sha": "4" * 40 if gap else old_head}],
        },
        f"{repo}/actions/runs/20": {
            "id": 20,
            "head_sha": seed_head,
            "head_branch": "main",
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "failure",
        },
    }

    def requests(method, path, body=None):
        if method == "GET":
            return reads[path]
        seen.append((method, path, body))
        if method == "PATCH":
            return {"object": {"sha": seed_head}}
        return {"workflow_run_id": 20}

    def wait(label, seconds, probe, interval):
        assert probe()

    monkeypatch.setattr(live, "_admin", requests)
    monkeypatch.setattr(live.fe, "_wait", wait)
    if not allowed:
        with pytest.raises(Unverified, match="fixture_seed_base_moved"):
            live._reset_fixture_ref({"fixture": TARGET}, old_head, seed, seed_head)
        assert not seen
    else:
        run = live._reset_fixture_ref({"fixture": TARGET}, old_head, seed, seed_head)
        assert run == 20
        assert seen == [
            ("PATCH", f"{repo}/git/refs/heads/main", {"sha": seed_head, "force": False}),
            (
                "POST",
                wrapper + "/dispatches",
                {
                    "ref": "main",
                    "inputs": {"ref": "main", "nightly": "true"},
                    "return_run_details": True,
                },
            ),
        ]


def test_live_fixture_reset_waits_for_a_just_dispatched_run_to_become_readable(monkeypatch):
    """GitHub can answer 404 for a run it just reported dispatching, so the
    seed reset keeps polling until the run reads back instead of failing."""
    import proactive_ci_live as live

    old_head, seed_head = "1" * 40, "2" * 40
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": {"raised-level": seed_head}}, repo, wrapper),
    )
    run = {
        "id": 20,
        "head_sha": seed_head,
        "head_branch": "main",
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "failure",
    }
    run_reads = [None, run]
    reads = {
        f"{repo}/git/ref/heads/main": {"object": {"sha": old_head}},
        f"{repo}/git/commits/{seed_head}": {"sha": seed_head, "parents": [{"sha": old_head}]},
    }

    def requests(method, path, body=None):
        if method == "GET":
            if path == f"{repo}/actions/runs/20":
                return run_reads.pop(0)
            return reads[path]
        if method == "PATCH":
            return {"object": {"sha": seed_head}}
        return {"workflow_run_id": 20}

    def wait(label, seconds, probe, interval):
        while not probe():
            pass

    monkeypatch.setattr(live, "_admin", requests)
    monkeypatch.setattr(live.fe, "_wait", wait)
    assert live._reset_fixture_ref({"fixture": TARGET}, old_head, "raised-level", seed_head) == 20
    assert run_reads == []


def test_live_fixture_reset_redispatches_a_retried_follow_up_without_moving_the_ref(
    monkeypatch,
):
    """A failed follow-up can leave the fixture at its registered head; the retry
    dispatches a fresh wrapper run and moves nothing."""
    import proactive_ci_live as live

    head = "2" * 40
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": {"raised-level": head}}, repo, wrapper),
    )
    run = {
        "id": 21,
        "head_sha": head,
        "head_branch": "main",
        "event": "workflow_dispatch",
        "status": "completed",
        "conclusion": "failure",
    }
    methods = []

    def requests(method, path, body=None):
        methods.append(method)
        if method == "GET":
            if path == f"{repo}/actions/runs/21":
                return run
            if path == f"{repo}/git/ref/heads/main":
                return {"object": {"sha": head}}
            return {"sha": head, "parents": [{"sha": "1" * 40}]}
        assert method == "POST"
        return {"workflow_run_id": 21}

    monkeypatch.setattr(live, "_admin", requests)
    monkeypatch.setattr(live.fe, "_wait", lambda _l, _s, probe, _i: probe())
    assert live._reset_fixture_ref({"fixture": TARGET}, head, "raised-level", head) == 21
    assert "PATCH" not in methods


def test_live_fixture_reset_still_refuses_a_ref_that_moved_to_another_head(monkeypatch):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    head = "2" * 40
    repo = f"/repos/{TARGET['repository']}"
    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": {"raised-level": head}}, repo, repo),
    )

    def requests(method, path, body=None):
        assert method == "GET"
        if path.endswith("/git/ref/heads/main"):
            return {"object": {"sha": "9" * 40}}
        return {"sha": head, "parents": [{"sha": "1" * 40}]}

    monkeypatch.setattr(live, "_admin", requests)
    with pytest.raises(Unverified, match="fixture_seed_base_moved"):
        live._reset_fixture_ref({"fixture": TARGET}, head, "raised-level", head)


def test_live_fixture_head_reads_the_default_branch_and_refuses_an_unreadable_one(monkeypatch):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    repo = f"/repos/{TARGET['repository']}"
    monkeypatch.setattr(live, "_fixture_owned", lambda _: ({"default_branch": "main"}, repo, repo))
    monkeypatch.setattr(live, "_admin", lambda *_: {"object": {"sha": "3" * 40}})
    assert live.fixture_head({"fixture": TARGET}) == "3" * 40
    monkeypatch.setattr(live, "_admin", lambda *_: None)
    with pytest.raises(Unverified, match="fixture_head_unreadable"):
        live.fixture_head({"fixture": TARGET})


@pytest.mark.parametrize(
    ("reads", "reason"),
    [
        ([None] * 3, "fixture_seed_wrapper_unreadable"),
        (
            [
                {
                    "id": 20,
                    "head_sha": "2" * 40,
                    "head_branch": "main",
                    "event": "workflow_dispatch",
                    "status": "in_progress",
                }
            ]
            * 3,
            "fixture_seed_wrapper_incomplete",
        ),
    ],
)
def test_live_fixture_reset_names_a_wrapper_run_that_never_settles(monkeypatch, reads, reason):
    """A run that never reads back, or never completes, ends the seed reset
    with a named stage failure instead of an escaping timeout."""
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    old_head, seed_head = "1" * 40, "2" * 40
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": {"raised-level": seed_head}}, repo, wrapper),
    )
    run_reads = list(reads)
    fixed = {
        f"{repo}/git/ref/heads/main": {"object": {"sha": old_head}},
        f"{repo}/git/commits/{seed_head}": {"sha": seed_head, "parents": [{"sha": old_head}]},
    }

    def requests(method, path, body=None):
        if method == "GET":
            return run_reads.pop(0) if path == f"{repo}/actions/runs/20" else fixed[path]
        if method == "PATCH":
            return {"object": {"sha": seed_head}}
        return {"workflow_run_id": 20}

    def wait(label, seconds, probe, interval):
        while run_reads:
            assert not probe()
        raise live.fe.PreflightFailed(f"timed out after {seconds}s waiting for {label}")

    monkeypatch.setattr(live, "_admin", requests)
    monkeypatch.setattr(live.fe, "_wait", wait)
    with pytest.raises(Unverified, match=reason):
        live._reset_fixture_ref({"fixture": TARGET}, old_head, "raised-level", seed_head)


def test_live_campaign_records_an_unreadable_seed_run_as_its_rows(tmp_path, monkeypatch):
    """A seed run that never reads back after the fixture ref advanced ends
    as named failed rows in the report, not as an escaping timeout."""
    import proactive_ci
    import proactive_ci_live as live

    base, service, github_once = TARGET["head_sha"], "e" * 40, "a" * 40
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    seeds = {"service": service, "github-once": github_once}
    parents = {service: base, github_once: service}
    state = {"main": base, "runs": {}}

    def requests(method, path, body=None):
        if method == "PATCH":
            state["main"] = body["sha"]
            return {"object": {"sha": body["sha"]}}
        if method == "POST":
            run_id = 30 + len(state["runs"])
            state["runs"][run_id] = state["main"]
            return {"workflow_run_id": run_id}
        if path == f"{repo}/git/ref/heads/main":
            return {"object": {"sha": state["main"]}}
        if "/git/commits/" in path:
            head = path.rsplit("/", 1)[1]
            return {"sha": head, "parents": [{"sha": parents[head]}]}
        run_id = int(path.rsplit("/", 1)[1])
        if state["runs"][run_id] == github_once:
            return None
        return {
            "id": run_id,
            "head_sha": state["runs"][run_id],
            "head_branch": "main",
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "failure",
        }

    def wait(label, seconds, probe, interval):
        for _ in range(3):
            if probe():
                return True
        raise live.fe.PreflightFailed(f"timed out after {seconds}s waiting for {label}")

    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": seeds}, repo, wrapper),
    )
    monkeypatch.setattr(live, "_admin", requests)
    monkeypatch.setattr(live.fe, "_wait", wait)
    monkeypatch.setattr(proactive_ci, "run_leg", lambda *_: {"status": "pass", "event": "schedule"})
    monkeypatch.setattr(
        proactive_ci, "_verify_settings", lambda *_: {"status": "pass", "case": "settings"}
    )
    monkeypatch.setattr(
        live,
        "live_scheduled_repair",
        lambda config, target, *_: recorded_repair(config["scheduled_repair"]["seed"], target),
    )
    monkeypatch.setattr(live, "live_scheduled_exclusions", lambda *_: {"status": "pass"})
    monkeypatch.setattr(live, "live_false_success", lambda *_: {"status": "pass"})
    config = {
        "mode": "live",
        "sandbox_npm_egress": True,
        "fixture": TARGET,
        "campaign_seeds": {
            "service": {"head_sha": service},
            "github-once": {"head_sha": github_once},
            "slack-always": {"head_sha": "d" * 40},
            "unknown": {"head_sha": "f" * 40},
        },
    }

    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")

    rows = {row["case"]: row for row in report["cases"]}
    assert state["main"] == github_once
    for name in ("github-once", "duplicate", "permissions"):
        assert (rows[name]["status"], rows[name]["reason"]) == (
            "fail",
            "fixture_seed_wrapper_unreadable",
        )


def campaign_config():
    return {
        "mode": "live",
        "sandbox_npm_egress": True,
        "fixture": TARGET.copy(),
        "campaign_seeds": {
            "service": {"head_sha": "e" * 40},
            "github-once": {"head_sha": "a" * 40},
            "slack-always": {"head_sha": "d" * 40, "followup": {"head_sha": "1" * 40}},
            "unknown": {"head_sha": "f" * 40},
        },
    }


def recorded_repair(seed, target):
    scope, actor, decision = {
        "service": ("service_structure", "factory_app", None),
        "github-once": ("shared_contract", "github_collaborator", "allowed_once"),
        "slack-always": ("shared_contract", "github_collaborator", "always_allowed"),
        "unknown": ("unknown", "linked_console_engineer", "allowed_once"),
    }[seed]
    run = target.wrapper_run_id
    report = {
        "status": "pass",
        "outcome": "verified",
        "run_ids": [run, run + 1, run + 2],
        "nightly_run_id": run + 2,
        "fixture_head_sha": target.head_sha,
        "classified_scope": scope,
        "actor_role": actor,
        "model_mode": "live",
    }
    if decision:
        report.update(decision_state=decision, decision_reference="D-abcdef01v1", answer_id="1")
    if seed == "slack-always":
        report.update(
            substituted="slack answer via github", pending_observations=["slack_answer_transport"]
        )
        report["followup"] = {
            "model_mode": "live",
            "fixture_head_sha": "1" * 40,
            "run_ids": [931, 932, 933],
            "nightly_run_id": 933,
            "classified_scope": "shared_contract",
            "outcome": "verified_without_another_decision",
        }
    return report


def stub_campaign(monkeypatch, repair=None, *, remove_seed=None):
    import proactive_ci

    timeline = []

    def stage(_config, fixture, before, name, head, assertion):
        if remove_seed and name == "unknown":
            remove_seed()
        assert fixture.head_sha == before
        timeline.append((name, before))
        return dataclasses.replace(
            fixture, head_sha=head, wrapper_run_id=900 + len(timeline) * 10, assertion=assertion
        )

    def success(config, target, _candidate, _evidence, on_seed=None):
        return recorded_repair(config["scheduled_repair"]["seed"], target)

    def control(name):
        def judge(_config, target, _candidate, evidence):
            assert evidence.name == name
            timeline.append((name, target.head_sha))
            return {"status": "pass"}

        return judge

    monkeypatch.setattr(proactive_ci, "run_leg", lambda *_: {"status": "pass", "event": "schedule"})
    monkeypatch.setattr(
        proactive_ci, "_verify_settings", lambda *_: {"status": "pass", "case": "settings"}
    )
    monkeypatch.setattr(proactive_ci_live, "staged_fixture", stage)
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_repair", repair or success)
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_exclusions", control("exclusions"))
    monkeypatch.setattr(proactive_ci_live, "live_false_success", control("false-success"))
    return timeline


@pytest.mark.parametrize(("case", "missing"), [("all", False), ("scope", False), ("all", True)])
def test_live_campaign_judges_recorded_seeds(tmp_path, monkeypatch, case, missing):
    import proactive_ci

    def remove_seed():
        (tmp_path / "service" / "scheduled-repair.json").unlink(missing_ok=True)

    timeline = stub_campaign(monkeypatch, remove_seed=remove_seed if missing else None)
    report = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, case)
    rows = {row["case"]: row for row in report["cases"]}
    assert report["status"] == ("fail" if missing else "pass")
    if missing:
        assert rows["scope"]["status"] == "fail"
        assert rows["scope"]["reason"] == "scheduled_seed_evidence_missing_service"
    else:
        assert rows["scope"]["status"] == "pass"
        assert len(rows["scope"]["run_ids"]) == 12
        assert rows["scope"]["actor_role"] == ["factory_app", "github_collaborator"]
    if case == "scope":
        assert list(rows) == ["scope"]
        assert [name for name, _ in timeline] == ["service", "github-once", "slack-always"]
    else:
        assert list(rows) == list(proactive_ci.CASES)
        assert sum(row["status"] == "pass" for row in rows.values()) == (10 if missing else 11)
        assert rows["unknown"]["run_ids"] == [950, 951, 952]
        assert rows["unknown"]["actor_role"] == "linked_console_engineer"
        assert [name for name, _ in timeline] == [
            "exclusions",
            "service",
            "github-once",
            "slack-always",
            "unknown",
            "false-success",
        ]


@pytest.mark.parametrize("product_change", [False, True])
def test_live_campaign_resume(tmp_path, monkeypatch, product_change):
    import sqlite3

    import proactive_ci
    import proactive_ci_scope
    from proactive_ci_budget import reserve_session
    from test_proactive_ci_budget import _DELETE_GUARD, _TABLE, _UPDATE_GUARD

    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)

    def commit(path, content):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(
            [
                "git",
                "-C",
                str(repo),
                "-c",
                "user.name=Example",
                "-c",
                "user.email=test@example.com",
                "commit",
                "-qm",
                "Fixture commit",
            ],
            check=True,
        )
        return subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", "HEAD"], text=True
        ).strip()

    original = commit(repo / "product.py", "1")
    next_head = commit(
        repo / ("product.py" if product_change else "tools/factory-e2e/harness.py"), "2"
    )
    monkeypatch.setattr(proactive_ci_scope, "ROOT", repo)
    ledger = tmp_path / "ledger.db"
    with sqlite3.connect(ledger) as db:
        db.executescript(
            _TABLE.replace("BETWEEN 1 AND 3", "BETWEEN 1 AND 20") + _UPDATE_GUARD + _DELETE_GUARD
        )
        db.execute(
            "INSERT INTO reservation(slot,purpose,candidate,token_limit) VALUES (2,?,?,?)",
            ("rehearsal", original, 8192),
        )
    config = campaign_config()
    evidence = tmp_path / "campaign"
    evidence.mkdir()
    slots = {"service": [3], "github-once": [4, 5], "slack-always": [6, 7, 8], "unknown": [9, 10]}

    def repair(config, target, candidate, _evidence, on_seed=None):
        seed = config["scheduled_repair"]["seed"]
        for slot in slots[seed]:
            reserve_session(ledger, candidate, seed, 8192, expected_slot=slot)
        if seed == "unknown" and candidate == original:
            return {"status": "fail", "reason": "scheduled_console_answer_unverified"}
        return recorded_repair(seed, target)

    timeline = stub_campaign(monkeypatch, repair)
    first = proactive_ci.execute("verify", original, config, evidence, "all")
    assert first["status"] == "fail"
    assert {row["case"]: row["status"] for row in first["cases"]}["unknown"] == "fail"
    assert timeline[-1][0] == "false-success"
    timeline.clear()
    slots["unknown"] = [11, 12]
    # The fixture owner restages the retry from the restored default branch.
    config["fixture"]["head_sha"] = "2" * 40
    config["campaign_seeds"]["unknown"]["head_sha"] = "3" * 40

    if product_change:
        with pytest.raises(Unverified, match="scheduled_seed_candidate_product_diff_service"):
            proactive_ci.execute("verify", next_head, config, evidence, "all")
        assert not timeline
    else:
        second = proactive_ci.execute("verify", next_head, config, evidence, "all")
        assert second["status"] == "pass"
        rows = {row["case"]: row for row in second["cases"]}
        assert rows["repair"]["recorded_candidate_sha"] == original
        assert rows["unknown"]["candidate_sha"] == next_head
        assert timeline == [
            ("exclusions", "2" * 40),
            ("unknown", "2" * 40),
            ("false-success", "3" * 40),
        ]

    with sqlite3.connect(ledger) as db:
        second_slots = db.execute(
            "SELECT slot, purpose FROM reservation WHERE candidate = ?", (next_head,)
        ).fetchall()
    assert second_slots == ([] if product_change else [(11, "unknown"), (12, "unknown")])
    if not product_change:
        from proactive_ci_budget import BudgetRefusal

        with pytest.raises(BudgetRefusal, match="session_reservation_refused"):
            reserve_session(ledger, next_head, "over the limit", 8192, expected_slot=13)


def test_live_campaign_runs_every_later_seed_and_control_after_a_failed_seed(tmp_path, monkeypatch):
    import proactive_ci

    def failed(*_, **__):
        return {"status": "fail", "reason": "scheduled_turn_failed"}

    timeline = stub_campaign(monkeypatch, failed)
    report = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}
    assert rows["scope"]["status"] == "fail"
    assert rows["false-success"]["status"] == "pass"
    # Each seed is its own stage: a failed one never skips the seeds after it.
    assert [name for name, _ in timeline] == [
        "exclusions",
        "service",
        "github-once",
        "slack-always",
        "raised-level",
        "unknown",
        "false-success",
    ]
    for name in ("nightly", "github-once", "slack-always", "unknown"):
        assert (rows[name]["status"], rows[name]["reason"]) == ("fail", "scheduled_turn_failed")


def test_slack_always_evidence_needs_the_substitution_label_and_its_own_follow_up_stage(
    tmp_path,
):
    import proactive_ci_scope as scope
    from proactive_ci_observation import Unverified

    candidate = "c" * 40
    fixture = FixtureTarget(**{**TARGET, "head_sha": "d" * 40})
    config = campaign_config()
    row = recorded_repair("slack-always", fixture)
    follow = row.pop("followup")

    scope.record_seed(tmp_path, "slack-always", candidate, fixture, row)
    seed = scope.read_seed(tmp_path, "slack-always", candidate, config, fixture)
    assert seed["substituted"] == "slack answer via github"
    assert seed["pending_observations"] == ["slack_answer_transport"]
    assert scope.read_followup(tmp_path, candidate, config, fixture) is None

    for broken in (
        {key: value for key, value in row.items() if key != "substituted"},
        {**row, "pending_observations": []},
        {**row, "actor_role": "linked_slack_engineer"},
    ):
        scope.record_seed(tmp_path, "slack-always", candidate, fixture, broken)
        with pytest.raises(Unverified, match="scheduled_seed_evidence_invalid"):
            scope.read_seed(tmp_path, "slack-always", candidate, config, fixture)

    scope.record_seed(tmp_path, "raised-level", candidate, fixture, {**follow, "status": "pass"})
    assert scope.read_followup(tmp_path, candidate, config, fixture)["run_ids"] == [931, 932, 933]
    scope.record_seed(
        tmp_path, "raised-level", candidate, fixture, {**follow, "status": "pass", "outcome": "x"}
    )
    with pytest.raises(Unverified, match="scheduled_seed_evidence_invalid_raised_level"):
        scope.read_followup(tmp_path, candidate, config, fixture)


def test_live_slack_always_case_runs_only_that_seed_and_reports_it_with_the_scope_row(
    tmp_path, monkeypatch
):
    import shutil

    import proactive_ci

    timeline = stub_campaign(monkeypatch)
    first = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "scope")
    assert first["status"] == "pass"
    for stage in ("slack-always", "raised-level"):
        shutil.rmtree(tmp_path / stage)
    timeline.clear()
    config = campaign_config()
    config["fixture"]["head_sha"] = "a" * 40

    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "slack-always")

    assert [row["case"] for row in report["cases"]] == ["slack-always", "scope"]
    assert report["status"] == "pass"
    assert [name for name, _ in timeline] == ["slack-always"]
    assert (tmp_path / "raised-level" / "scheduled-repair.json").exists()


def test_live_campaign_records_the_seed_before_a_failing_raised_level_follow_up(
    tmp_path, monkeypatch
):
    """A follow-up failure leaves the slack-always seed recorded and unfinished only
    in its own stage, and later seeds still run."""
    import proactive_ci
    from proactive_ci_observation import Unverified

    def repair(config, target, _candidate, _evidence, on_seed=None):
        seed = config["scheduled_repair"]["seed"]
        row = recorded_repair(seed, target)
        follow = row.pop("followup", None)
        if follow is not None:
            on_seed(row)
            raise Unverified("scheduled_workflow_increase_unverified")
        return row

    timeline = stub_campaign(monkeypatch, repair)
    monkeypatch.setattr(proactive_ci_live, "fixture_head", lambda _config: "1" * 40)
    report = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}

    assert (rows["slack-always"]["status"], rows["slack-always"]["reason"]) == (
        "fail",
        "scheduled_workflow_increase_unverified",
    )
    assert rows["unknown"]["status"] == "pass"
    assert (tmp_path / "slack-always" / "scheduled-repair.json").exists()
    assert not (tmp_path / "raised-level").exists()
    assert rows["scope"]["reason"] == "scheduled_seed_evidence_missing_raised_level"
    assert [name for name, _ in timeline][-2:] == ["unknown", "false-success"]


def test_live_campaign_retries_only_the_raised_level_stage_of_a_recorded_seed(
    tmp_path, monkeypatch
):
    import proactive_ci
    from proactive_ci_observation import Unverified

    attempts = []

    def first(config, target, _candidate, _evidence, on_seed=None):
        seed = config["scheduled_repair"]["seed"]
        row = recorded_repair(seed, target)
        if row.pop("followup", None) is not None:
            on_seed(row)
            raise Unverified("scheduled_workflow_increase_unverified")
        return row

    stub_campaign(monkeypatch, first)
    monkeypatch.setattr(proactive_ci_live, "fixture_head", lambda _config: "d" * 40)
    proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "all")

    def forbidden(*_, **__):
        raise AssertionError("a recorded seed must not run again")

    def follow_up(config, target, candidate, evidence):
        attempts.append((config["scheduled_repair"]["seed"], target.head_sha, evidence.name))
        return {
            **recorded_repair("slack-always", target)["followup"],
            "policy": "restored_from_recorded_seed",
            "status": "pass",
            "run_ids": [931, 932, 933],
        }

    timeline = stub_campaign(monkeypatch, forbidden)
    monkeypatch.setattr(proactive_ci_live, "live_raised_level", follow_up)
    report = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}

    assert attempts == [("slack-always", "d" * 40, "raised-level")]
    assert rows["slack-always"]["status"] == "pass"
    assert rows["scope"]["status"] == "pass"
    assert [name for name, _ in timeline] == ["exclusions", "false-success"]

    # Once recorded, the stage is read, not run again.
    monkeypatch.setattr(proactive_ci_live, "live_raised_level", forbidden)
    again = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "all")
    assert again["status"] == "pass"


def contextmanager_factory(fn):
    from contextlib import contextmanager

    return contextmanager(fn)


class FakeFixtureRepo:
    """An in-memory fixture repository behind the real ref, commit and dispatch calls.

    The ref is fast-forward only and every dispatch finishes red, so tests drive
    the real ``_reset_fixture_ref`` chain instead of stubbing the staging."""

    def __init__(self, monkeypatch, parents, head, seeds):
        import proactive_ci_live as live

        self.repo = f"/repos/{TARGET['repository']}"
        self.parents = dict(parents)
        self.head = head
        self.staged = []
        self.runs = {}
        manifest = {"default_branch": "main", "seeds": seeds}
        wrapper = f"{self.repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
        monkeypatch.setattr(live, "_fixture_owned", lambda _: (manifest, self.repo, wrapper))
        monkeypatch.setattr(live, "_admin", self.request)
        monkeypatch.setattr(
            live.fe, "_wait", lambda _l, _s, probe, _i: probe() or pytest.fail("run not ready")
        )

    def request(self, method, path, body=None):
        if method == "GET" and path == f"{self.repo}/git/ref/heads/main":
            return {"object": {"sha": self.head}}
        if method == "GET" and "/git/commits/" in path:
            sha = path.rsplit("/", 1)[1]
            if sha not in self.parents:
                return None
            parent = self.parents[sha]
            return {"sha": sha, "parents": [{"sha": parent}] if parent else []}
        if method == "PATCH" and path == f"{self.repo}/git/refs/heads/main":
            assert body["force"] is False and self.parents[body["sha"]] == self.head
            self.head = body["sha"]
            self.staged.append(self.head)
            return {"object": {"sha": self.head}}
        if method == "POST" and path.endswith("/dispatches"):
            run_id = 1000 + len(self.runs)
            self.runs[run_id] = self.head
            return {"workflow_run_id": run_id}
        if method == "GET" and "/actions/runs/" in path:
            run_id = int(path.rsplit("/", 1)[1])
            return {
                "id": run_id,
                "head_sha": self.runs[run_id],
                "head_branch": "main",
                "event": "workflow_dispatch",
                "status": "completed",
                "conclusion": "failure",
            }
        raise AssertionError((method, path))


def _seed_chain():
    base, service, once, always, follow, unknown = ("b", "e", "a", "d", "1", "f")
    parents = {c * 40: None for c in base}
    for child, parent in ((service, base), (once, service), (always, once), (follow, always)):
        parents[child * 40] = parent * 40
    parents[unknown * 40] = follow * 40
    seeds = {
        "service": service * 40,
        "github-once": once * 40,
        "slack-always": always * 40,
        "raised-level": follow * 40,
        "unknown": unknown * 40,
    }
    return parents, seeds


@pytest.mark.parametrize("seed_fails", [False, True])
def test_live_campaign_stages_later_seeds_on_the_real_chain_after_a_failed_follow_up(
    tmp_path, monkeypatch, seed_fails
):
    """A slack-always stage that fails before it stages the follow-up (the seed
    itself, or the follow-up ahead of its reset) still leaves the ref where the
    next registered seed's parent expects it."""
    import proactive_ci
    from proactive_ci_observation import Unverified

    parents, seeds = _seed_chain()
    repo = FakeFixtureRepo(monkeypatch, parents, "b" * 40, seeds)
    real_stage = proactive_ci_live.staged_fixture
    real_head = proactive_ci_live.fixture_head

    def repair(config, target, _candidate, _evidence, on_seed=None):
        seed = config["scheduled_repair"]["seed"]
        row = recorded_repair(seed, target)
        if row.pop("followup", None) is not None:
            if seed_fails:
                raise Unverified("scheduled_turn_failed")
            on_seed(row)
            raise Unverified("scheduled_workflow_increase_unverified")
        return row

    stub_campaign(monkeypatch, repair)
    monkeypatch.setattr(proactive_ci_live, "staged_fixture", real_stage)
    monkeypatch.setattr(proactive_ci_live, "fixture_head", real_head)
    config = campaign_config()
    config["fixture"]["head_sha"] = "b" * 40
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}

    assert rows["slack-always"]["status"] == "fail"
    assert rows["unknown"]["status"] == "pass"
    assert rows["false-success"]["status"] == "pass"
    assert repo.staged == ["e" * 40, "a" * 40, "d" * 40, "1" * 40, "f" * 40]
    assert not (tmp_path / "raised-level").exists()


def test_live_follow_up_is_staged_before_anything_in_its_stage_can_fail(monkeypatch, tmp_path):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    parents, seeds = _seed_chain()
    repo = FakeFixtureRepo(monkeypatch, parents, "d" * 40, seeds)
    config = {
        "fixture": TARGET,
        "scheduled_repair": {
            "head_sha": "d" * 40,
            "followup": {"model_mode": "scripted", "head_sha": "1" * 40},
        },
    }
    target = FixtureTarget(**{**TARGET, "head_sha": "d" * 40})

    def unreadable(_candidate):
        raise Unverified("scheduled_workflow_increase_unverified")

    monkeypatch.setattr(live, "_policy_readback", unreadable)
    with pytest.raises(Unverified, match="scheduled_workflow_increase_unverified"):
        live._raised_level_repair(
            config, object(), target, "c" * 40, tmp_path, None, [], {"version": 1}, None
        )
    assert repo.head == "1" * 40 and repo.staged == ["1" * 40]


def test_live_follow_up_restaged_on_a_restored_ref_is_accepted_and_staged(monkeypatch, tmp_path):
    """After a clean the ref sits on a restore commit. The follow-up is restaged
    as a new commit on it with the original tree, and the retry accepts that."""
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    parents, seeds = _seed_chain()
    restore, restaged = "7" * 40, "2" * 40
    parents[restore] = "1" * 40
    parents[restaged] = restore
    seeds["raised-level"] = restaged
    repo = FakeFixtureRepo(monkeypatch, parents, restore, seeds)
    config = {"fixture": TARGET, "scheduled_repair": {"head_sha": "d" * 40}}

    live._followup_stageable(config, restore, restaged)
    live._followup_stageable(config, restaged, restaged)
    with pytest.raises(Unverified, match="scheduled_raised_level_base_mismatch"):
        live._followup_stageable(config, "9" * 40, restaged)
    with pytest.raises(Unverified, match="scheduled_raised_level_base_mismatch"):
        live._followup_stageable(config, "d" * 40, restaged)

    assert live._reset_fixture_ref(config, restore, "raised-level", restaged) >= 1000
    assert repo.head == restaged and repo.staged == [restaged]


def test_live_campaign_retries_a_restaged_follow_up_after_a_clean(tmp_path, monkeypatch):
    """verify --case all with the follow-up failing, clean, then verify again:
    the recorded seeds are reused and only the restaged follow-up runs."""
    import proactive_ci
    from proactive_ci_scope import record_seed

    parents, seeds = _seed_chain()
    restore, restaged = "7" * 40, "2" * 40
    parents[restore] = "1" * 40
    parents[restaged] = restore
    seeds["raised-level"] = restaged
    FakeFixtureRepo(monkeypatch, parents, restore, seeds)
    candidate = "c" * 40
    config = campaign_config()
    config["fixture"]["head_sha"] = restore
    config["campaign_seeds"]["slack-always"]["followup"]["head_sha"] = restaged
    fixture = FixtureTarget(**config["fixture"])
    for seed in ("service", "github-once", "slack-always"):
        head = config["campaign_seeds"][seed]["head_sha"]
        row = recorded_repair(seed, dataclasses.replace(fixture, head_sha=head))
        row.pop("followup", None)
        record_seed(tmp_path, seed, candidate, fixture, row)

    def forbidden(*_, **__):
        raise AssertionError("a recorded seed must not run again")

    attempts = []

    def run(candidate_config, target, sha, evidence, install):
        attempts.append((target.head_sha, evidence.name))
        return {
            **recorded_repair("slack-always", target)["followup"],
            "fixture_head_sha": restaged,
            "status": "pass",
            "run_ids": [931, 932, 933],
        }

    stub_campaign(monkeypatch, forbidden)
    monkeypatch.setattr(proactive_ci_live, "_run_candidate", run)
    report = proactive_ci.execute("verify", candidate, config, tmp_path, "scope")
    rows = {row["case"]: row for row in report["cases"]}

    assert attempts == [(restore, "raised-level")]
    assert rows["scope"]["status"] == "pass"


def test_live_raised_level_installs_and_relays_with_one_session(monkeypatch, tmp_path):
    """The relay must answer to the key the candidate was installed with, so a
    live retry builds one session, not one for the install and one for the relay."""
    from contextlib import contextmanager

    import proactive_ci_live as live
    from proactive_ci_budget import RelayRoute
    from proactive_ci_relay_live import SessionRelay

    parents, seeds = _seed_chain()
    repo = FakeFixtureRepo(monkeypatch, parents, "d" * 40, seeds)
    follow = {"model_mode": "live", "head_sha": "1" * 40}
    config = {"fixture": TARGET, "scheduled_repair": {"head_sha": "d" * 40, "followup": follow}}
    target = FixtureTarget(**{**TARGET, "head_sha": "d" * 40})
    built = []
    installed = []
    relayed = []

    class Stop(Exception):
        pass

    def session(_config, _target, _sha):
        # The slot grant binds the follow-up's own assertion, not the ref's.
        from proactive_ci_fixture import SEEDS

        assert _target.assertion == SEEDS["raised-level"].assertion
        built.append(1)
        route = RelayRoute(
            "https://model.example.com",
            "claude-fixture",
            f"token-{len(built)}",
            {"X-Api-Key": "fake-upstream"},
            max_tokens=8,
            stream_only=True,
        )
        return SessionRelay(route, 8, 4)

    @contextmanager
    def model(_config, _candidate, spec, _evidence, **_kwargs):
        relayed.append(spec.route.access_token)
        raise Stop
        yield

    wrapper = TARGET["wrapper_workflow_id"]
    policies = iter(
        [
            {"version": 3, "default": {}},
            {
                "version": 4,
                "default": {},
                "workflows": [
                    {"workflow_id": wrapper, "effective": {"level": 4, "source": "override"}}
                ],
            },
        ]
    )

    class Candidate:
        evidence = {"agent_id": "agent"}
        api_key = "key"
        teardown = type("T", (), {"push": lambda self, *a: None})()

        def api(self, *_args, **_kwargs):
            return 200, {
                "workflows": [
                    {"workflow_id": wrapper, "effective": {"level": 4, "source": "override"}}
                ]
            }

    monkeypatch.setattr(live, "_scheduled_session", session)
    monkeypatch.setattr(live, "_scheduled_model", model)
    monkeypatch.setattr(
        live,
        "_install_scheduled",
        lambda _c, _cfg, _t, spec, _n: installed.append(spec) or (None, None),
    )
    monkeypatch.setattr(live, "_policy_readback", lambda _c: next(policies))
    monkeypatch.setattr(live, "_fixture_branches", lambda *_: set())
    monkeypatch.setattr(
        live, "_run_candidate", lambda cfg, tgt, sha, evidence, run: run(Candidate())
    )
    with pytest.raises(Stop):
        live.live_raised_level(config, target, "c" * 40, tmp_path)

    assert built == [1]
    assert [spec.route.access_token for spec in installed] == relayed == ["token-1"]
    assert repo.staged == ["1" * 40]


def test_cleanup_recovers_a_crashed_raised_level_install_journal(tmp_path, monkeypatch):
    config = {
        "fixture": load(DISPATCH)["target"],
        "install": {"priority_classes": ["acme-platform", "acme-sandbox"], "registry_port": 56160},
    }
    journal_dir = tmp_path / "raised-level"
    journal_dir.mkdir()
    journal_path = journal_dir / "candidate-resources.json"
    journal_path.write_text(
        json.dumps(
            {
                "candidate": "a" * 40,
                "namespace": "test-acme-fixture",
                "run_id": "run-3",
                "registry": "test-acme-fixture-registry",
                "context": "scratch-cluster",
                "priority_classes": ["acme-platform", "acme-sandbox"],
                "image_refs": [],
            }
        )
    )
    calls: list = []
    monkeypatch.setattr(
        proactive_ci_live,
        "_candidate",
        lambda _c, _t, _s, _d: _CleanupCluster(tmp_path / "work", calls),
    )
    monkeypatch.setattr(
        proactive_ci_live, "_delete_registry", lambda _c, _n, owner: calls.append(owner) or {}
    )
    monkeypatch.setattr(proactive_ci_live, "_delete_priorities", lambda *_a: None)
    proactive_ci_live._clean_candidate(config, "a" * 40, tmp_path)
    assert "run-3" in calls
    assert json.loads(journal_path.read_text())["cleanup_verified"] is True


def _restaged_after_clean(monkeypatch, tmp_path, *, follow_row):
    """Recorded service, github-once and slack-always seeds on a restored ref,
    the follow-up restaged on it, and ``follow_row`` as the retry's outcome."""
    import proactive_ci
    from proactive_ci_scope import record_seed

    parents, seeds = _seed_chain()
    restore, restaged = "7" * 40, "2" * 40
    parents[restore] = "1" * 40
    parents[restaged] = restore
    parents["f" * 40] = restaged
    seeds["raised-level"] = restaged
    repo = FakeFixtureRepo(monkeypatch, parents, restore, seeds)
    candidate = "c" * 40
    config = campaign_config()
    config["fixture"]["head_sha"] = restore
    config["campaign_seeds"]["slack-always"]["followup"]["head_sha"] = restaged
    fixture = FixtureTarget(**config["fixture"])
    for seed in ("service", "github-once", "slack-always"):
        head = config["campaign_seeds"][seed]["head_sha"]
        row = recorded_repair(seed, dataclasses.replace(fixture, head_sha=head))
        row.pop("followup", None)
        record_seed(tmp_path, seed, candidate, fixture, row)

    def repair(config, target, _candidate, _evidence, on_seed=None):
        seed = config["scheduled_repair"]["seed"]
        assert seed == "unknown", "a recorded seed must not run again"
        return recorded_repair(seed, target)

    real_stage = proactive_ci_live.staged_fixture
    real_head = proactive_ci_live.fixture_head
    stub_campaign(monkeypatch, repair)
    monkeypatch.setattr(proactive_ci_live, "staged_fixture", real_stage)
    monkeypatch.setattr(proactive_ci_live, "fixture_head", real_head)
    monkeypatch.setattr(proactive_ci_live, "live_raised_level", lambda *_: follow_row)
    return proactive_ci, repo, config, candidate


@pytest.mark.parametrize(
    "reason", ["candidate_cleanup_unverified", "scheduled_raised_level_policy_restore_unverified"]
)
def test_live_campaign_does_not_record_or_pass_a_failed_follow_up_stage(
    tmp_path, monkeypatch, reason
):
    proactive_ci, _, config, candidate = _restaged_after_clean(
        monkeypatch, tmp_path, follow_row={"status": "fail", "reason": reason}
    )
    report = proactive_ci.execute("verify", candidate, config, tmp_path, "scope")
    rows = {row["case"]: row for row in report["cases"]}

    assert rows["scope"]["status"] == "fail"
    assert not (tmp_path / "raised-level").exists()


def test_live_campaign_stages_the_restaged_follow_up_for_the_seeds_after_a_failed_retry(
    tmp_path, monkeypatch
):
    """A failed retry on a restored ref leaves the restaged follow-up unstaged.
    The unknown seed is registered on it, so the ref must pass through it."""
    proactive_ci, repo, config, candidate = _restaged_after_clean(
        monkeypatch,
        tmp_path,
        follow_row={"status": "fail", "reason": "candidate_cleanup_unverified"},
    )
    report = proactive_ci.execute("verify", candidate, config, tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}

    assert rows["slack-always"]["status"] == "fail"
    assert rows["slack-always"]["reason"] == "candidate_cleanup_unverified"
    assert rows["unknown"]["status"] == "pass"
    assert repo.staged == ["2" * 40, "f" * 40]


def test_follow_up_evidence_must_carry_the_planned_model_mode(tmp_path):
    import proactive_ci_scope as scope
    from proactive_ci_observation import Unverified

    candidate = "c" * 40
    fixture = FixtureTarget(**{**TARGET, "head_sha": "d" * 40})
    config = campaign_config()
    config["campaign_seeds"]["slack-always"]["followup"]["model_mode"] = "live"
    follow = recorded_repair("slack-always", fixture)["followup"]
    for mode in ("scripted", None):
        row = {"status": "pass", **follow}
        row.pop("model_mode")
        if mode:
            row["model_mode"] = mode
        scope.record_seed(tmp_path, "raised-level", candidate, fixture, row)
        with pytest.raises(Unverified, match="scheduled_seed_evidence_invalid_raised_level"):
            scope.read_followup(tmp_path, candidate, config, fixture)
    scope.record_seed(tmp_path, "raised-level", candidate, fixture, {"status": "pass", **follow})
    assert scope.read_followup(tmp_path, candidate, config, fixture)["model_mode"] == "live"


def test_inline_raised_level_repair_records_its_model_mode(monkeypatch, tmp_path):
    import proactive_ci_legs
    import proactive_ci_live as live

    parents, seeds = _seed_chain()
    FakeFixtureRepo(monkeypatch, parents, "d" * 40, seeds)
    wrapper = TARGET["wrapper_workflow_id"]
    policy = {
        "version": 4,
        "default": {},
        "workflows": [{"workflow_id": wrapper, "effective": {"level": 4, "source": "override"}}],
    }
    config = {
        "fixture": TARGET,
        "scheduled_repair": {
            "head_sha": "d" * 40,
            "followup": {"model_mode": "live", "head_sha": "1" * 40},
        },
    }
    admitted = {
        "status": "pass",
        "admission": {"issue_number": 1, "work_item_id": "w", "other_items": []},
        "resolution": {"child_id": 5},
    }

    @contextmanager_factory
    def model(*_a, **_k):
        yield {}

    monkeypatch.setattr(live, "_policy_readback", lambda _c: policy)
    monkeypatch.setattr(live, "_scheduled_model", model)
    monkeypatch.setattr(live, "_workers", lambda *_: None)
    monkeypatch.setattr(live, "_run_in_api", lambda *_a, **_k: ("out", "cmd"))
    monkeypatch.setattr(proactive_ci_legs, "leg_2_report", lambda *_: admitted)
    monkeypatch.setattr(live, "_scheduled_wait_for_turn", lambda *_a, **_k: None)
    monkeypatch.setattr(live, "_scheduled_verdict", lambda *_a, **_k: {"nightly_run_id": 7})
    target = FixtureTarget(**{**TARGET, "head_sha": "d" * 40})
    session = SimpleNamespace(slot=4)

    row = live._raised_level_repair(
        config,
        object(),
        target,
        "c" * 40,
        tmp_path,
        None,
        [],
        {"version": 3, "default": {}},
        None,
        session,
    )
    assert row["model_mode"] == "live"


def test_live_raised_level_restores_the_seed_policy_and_runs_only_the_follow_up(
    tmp_path, monkeypatch
):
    import proactive_ci_live as live
    from proactive_ci_fixture import SEEDS

    seed_head, follow_head = "d" * 40, "1" * 40
    target = FixtureTarget(
        **{**TARGET, "head_sha": seed_head, "assertion": SEEDS["slack-always"].assertion}
    )
    config = {
        "scheduled_repair": {
            "seed": "slack-always",
            "head_sha": seed_head,
            "model_mode": "scripted",
            "followup": {"model_mode": "scripted", "head_sha": follow_head},
        }
    }
    calls = []

    class Candidate:
        evidence = {"agent_id": "agent"}
        api_key = "key"

        def api(self, method, path, headers, body):
            calls.append((method, path, body["override"]))
            return 200, {
                "workflows": [
                    {
                        "workflow_id": target.wrapper_workflow_id,
                        "effective": {"level": 4, "source": "override"},
                    }
                ]
            }

    parents, seeds = _seed_chain()
    FakeFixtureRepo(monkeypatch, parents, seed_head, seeds)
    monkeypatch.setattr(
        live, "_run_candidate", lambda cfg, tgt, sha, evidence, run: run(Candidate())
    )
    monkeypatch.setattr(live, "_install_scheduled", lambda *a: (None, None))
    monkeypatch.setattr(live, "_policy_readback", lambda _c: {"version": 3})
    monkeypatch.setattr(live, "_fixture_branches", lambda *_: set())
    monkeypatch.setattr(
        live,
        "_raised_level_repair",
        lambda *a: {"fixture_head_sha": follow_head, "run_ids": [1, 2, 3]},
    )
    candidate_teardown = []
    Candidate.teardown = type("T", (), {"push": lambda self, *a: candidate_teardown.append(a[0])})()

    row = live.live_raised_level(config, target, "c" * 40, tmp_path)

    assert calls == [("PUT", "/agents/agent/factory-autonomy/workflow", 4)]
    assert row["status"] == "pass" and row["policy"] == "restored_from_recorded_seed"
    assert row["outcome"] == "verified_without_another_decision"
    assert len(candidate_teardown) == 2


def test_live_raised_level_refuses_a_fixture_that_is_not_the_follow_up_or_its_parent(
    tmp_path, monkeypatch
):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    parents, seeds = _seed_chain()
    FakeFixtureRepo(monkeypatch, parents, "9" * 40, seeds)
    config = {
        "scheduled_repair": {
            "head_sha": "d" * 40,
            "followup": {"model_mode": "scripted", "head_sha": "1" * 40},
        }
    }
    target = FixtureTarget(**{**TARGET, "head_sha": "9" * 40})
    with pytest.raises(Unverified, match="scheduled_raised_level_base_mismatch"):
        live.live_raised_level(config, target, "c" * 40, tmp_path)


def test_live_campaign_reads_exclusions_before_any_seed_turns_the_target_red(tmp_path, monkeypatch):
    """already_fixed judges the newest completed child run on the target ref.

    Every staged seed leaves a red run there, so the exclusion replay must
    observe the green baseline first, and the service seed is staged from it.
    """
    import proactive_ci

    timeline = stub_campaign(monkeypatch)
    report = proactive_ci.execute("verify", "c" * 40, campaign_config(), tmp_path, "all")

    rows = {row["case"]: row for row in report["cases"]}
    assert rows["exclusions"]["status"] == "pass"
    assert timeline[:2] == [
        ("exclusions", TARGET["head_sha"]),
        ("service", TARGET["head_sha"]),
    ]


CANDIDATE = "c" * 40
APP_TOKEN = "xapp-example-token"
BOT_TOKEN = "xoxb-example-bot"
WRITER_TOKEN = "xoxp-example-writer"
TEAM = "T0EXAMPLE1"
BOT_USER = "U0EXAMPLE2"
WRITER_USER = "U0EXAMPLE3"
APP_ID = "A0EXAMPLE4"
CHANNEL = "C0EXAMPLE5"
CONTROLS = ("ineffective", "skipped", "weakened")
SLOTS = {"service": (3,), "github-once": (4, 5), "slack-always": (6, 7, 8), "unknown": (9, 10)}


def proxy_shape(**changes):
    return {
        "schema": 1,
        "generated_at": datetime.now(UTC).isoformat(),
        "parsed": True,
        "route_shape": {"request-retry": "int", "providers": [{"name": "str"}]},
        "payload_rules_present": False,
        "max_tokens_rewrite": False,
        **changes,
    }


@pytest.fixture
def prepared_campaign(tmp_path, monkeypatch):
    directory = tmp_path / "evidence"
    directory.mkdir()
    ledger = tmp_path / "ledger.db"
    with sqlite3.connect(ledger) as db:
        db.executescript(
            _TABLE.replace("BETWEEN 1 AND 3", "BETWEEN 1 AND 12") + _UPDATE_GUARD + _DELETE_GUARD
        )
    for i in (1, 2):
        reserve_session(ledger, CANDIDATE, "rehearsal", 8192, expected_slot=i)

    def file(name, content):
        path = tmp_path / name
        path.write_text(content)
        return str(path)

    config = campaign_config()
    fixture = config["fixture"]
    config.update(
        install={
            "context": "example-cluster",
            "namespace": "test-example",
            "docker_context": "example",
        },
        github={
            "engineer_token_ref": file("engineer", "example"),
            "engineer_id": 43,
            "reader_id": 42,
            "admin_login": "example-admin",
        },
        slack={
            "channel": CHANNEL,
            "team_id": TEAM,
            "writer_user_id": WRITER_USER,
            "app_token_ref": file("app", APP_TOKEN),
            "bot_token_ref": file("bot", BOT_TOKEN),
            "writer_token_ref": file("writer", WRITER_TOKEN),
        },
        ledger=str(ledger),
        fixture_cleanup_manifest=str(tmp_path / "manifest.json"),
        exclusion_runs={
            "wrong_branch": 60,
            "failed_before_tests": 61,
            "already_fixed": 62,
            "cron_not_selected": 63,
        },
        false_success_runs={
            name: {"head_sha": str(index) * 40} for index, name in enumerate(CONTROLS, 2)
        },
        campaign_preflight={
            "rehearsed_config_ref": str(tmp_path / "rehearsed.json"),
            "rehearsal_report_ref": str(tmp_path / "rehearsal.json"),
            "campaign_end_utc": (datetime.now(UTC) + timedelta(hours=3)).isoformat(),
            "slack_app_id": APP_ID,
            "proxy": {
                "shape_ref": file("proxy-shape.json", json.dumps(proxy_shape())),
                "baseline_shape_ref": file("proxy-baseline.json", json.dumps(proxy_shape())),
            },
            "route_probe": {"namespace": "example", "pod": "probe", "container": "python"},
        },
    )
    plans = config["campaign_seeds"]
    heads = {seed: plan["head_sha"] for seed, plan in plans.items()}
    heads["raised-level"] = plans["slack-always"]["followup"]["head_sha"]
    heads.update({name: val["head_sha"] for name, val in config["false_success_runs"].items()})
    baseline = fixture["head_sha"]
    commits = {baseline: {"sha": baseline, "tree": {"sha": "9" * 40}}}
    before = baseline
    for index, seed in enumerate(
        ("service", "github-once", "slack-always", "raised-level", "unknown", *CONTROLS), 20
    ):
        head = heads[seed]
        commits[head] = {
            "sha": head,
            "tree": {"sha": f"{index:040x}"},
            "parents": [{"sha": before}],
        }
        before = head

    manifest = {
        "created": True,
        "repository": fixture["repository"],
        "repository_id": fixture["repository_id"],
        "plan": {"workflow": ".github/workflows/wrapper.yaml"},
        "seed_head": baseline,
        "default_branch": fixture["ref"],
        "required_check": fixture["job"],
        "seeds": heads,
    }
    write_observation(Path(config["fixture_cleanup_manifest"]), manifest)
    rehearsed = copy.deepcopy(config)
    for plan in rehearsed["campaign_seeds"].values():
        plan["model_mode"] = "scripted"
    write_observation(Path(config["campaign_preflight"]["rehearsed_config_ref"]), rehearsed)
    write_observation(
        Path(config["campaign_preflight"]["rehearsal_report_ref"]),
        {
            "phase": "verify",
            "status": "pass",
            "candidate_sha": CANDIDATE,
            "time_utc": datetime.now(UTC).isoformat(),
            "config_sha256": proactive_ci_preflight.fingerprint(rehearsed),
            "cases": [{"case": name, "status": "pass"} for name in proactive_ci.CASES],
        },
    )
    route = {
        "base_url": "https://model.example.com",
        "allowed_models": ["claude-example"],
        "max_tokens": 4096,
        "stream_only": True,
        "upstream_header_refs": {"Authorization": file("upstream", "Bearer example")},
    }

    def authorize(seed, slot, plan):
        plan.update(
            slot=slot,
            token_limit=8192,
            route=route,
            authorization_ref=str(tmp_path / f"grant-{slot}.json"),
        )
        write_observation(
            Path(plan["authorization_ref"]),
            {
                "candidate": CANDIDATE,
                "repository_id": fixture["repository_id"],
                "namespace": "test-example",
                "wrapper_workflow_id": fixture["wrapper_workflow_id"],
                "fixture_head_sha": heads[seed],
                "assertion": SEEDS[seed].assertion,
                "slot": slot,
                "model": "claude-example",
                "base_url": route["base_url"],
                "max_tokens": 4096,
                "token_limit": 8192,
            },
        )

    for seed, slots in SLOTS.items():
        plan = plans[seed]
        plan["model_mode"] = "live"
        authorize(seed, slots[0], plan)
        if len(slots) > 1:
            plan["resume"] = {}
            authorize(seed, slots[1], plan["resume"])
    authorize("raised-level", 8, plans["slack-always"]["followup"])

    replies = {
        "model_route": True,
        "pods": [],
        "docker_env": [],
        "slack_app": {"ok": True, "app_id": APP_ID},
        "bot_team_id": TEAM,
        "member": True,
        "permissions": dict.fromkeys(
            ("checks", "statuses", "actions", "contents", "pull_requests", "issues"), "write"
        ),
        "child": {
            "id": 70,
            "workflow_id": fixture["child_workflow_id"],
            "head_branch": fixture["ref"],
            "head_sha": baseline,
            "status": "completed",
            "conclusion": "success",
        },
        "issues": [],
        "pulls": [],
        "branches": [],
        "rules": [],
        "required": [fixture["job"]],
        "ref_head": baseline,
        "reader_permission": "read",
        "engineer_expiration": datetime.now(UTC) + timedelta(days=4),
    }
    repo = f"/repos/{fixture['repository']}"

    def admin(method, path, body=None):
        assert method == "GET" and body is None
        if path == "/user":
            return {"id": 44, "login": "example-admin"}
        if path == "/user/42":
            return {"id": 42, "login": "example-reader"}
        relative = path.removeprefix(repo)
        if relative.startswith("/git/commits/"):
            return commits.get(relative.rsplit("/", 1)[1])
        if relative.startswith("/actions/runs/") and relative.endswith("?per_page=100"):
            return {"jobs": [{"name": fixture["job"], "conclusion": "success"}]}
        if relative.startswith("/actions/runs/"):
            run_id = int(relative.rsplit("/", 1)[1])
            if run_id == replies.get("missing_exclusion"):
                return None
            return {"id": run_id, "workflow_id": fixture["wrapper_workflow_id"]}
        if relative.startswith("/actions/workflows/") and "/runs?" in relative:
            return {"workflow_runs": [replies["child"]]}
        return {
            "": {
                "id": fixture["repository_id"],
                "permissions": {"admin": True},
                "owner": {"id": 44},
                "default_branch": fixture["ref"],
            },
            f"/actions/workflows/{fixture['wrapper_workflow_id']}": {
                "path": manifest["plan"]["workflow"]
            },
            f"/branches/{fixture['ref']}": {
                "commit": {"sha": replies["ref_head"]},
                "protection": {"required_status_checks": {"contexts": replies["required"]}},
            },
            f"/rules/branches/{fixture['ref']}": replies["rules"],
            "/git/matching-refs/heads/curie/": replies["branches"],
            "/issues?state=open&per_page=1": replies["issues"],
            "/pulls?state=open&per_page=1": replies["pulls"],
            "/collaborators/example-reader/permission": {
                "user": {"id": 42},
                "permission": replies["reader_permission"],
            },
        }[relative]

    def app(method, path):
        assert method == "GET"
        return (
            (200, {"suspended_at": None, "permissions": replies["permissions"]})
            if path.startswith("/app/")
            else (200, {"id": 71})
        )

    def kubectl(*args):
        if args[:2] == ("get", "pods"):
            return json.dumps({"items": replies["pods"]})
        assert args[2:5] == ("get", "secret", "example-app")
        return json.dumps({"data": {"token": base64.b64encode(APP_TOKEN.encode()).decode()}})

    docker_context = config["install"]["docker_context"]
    cluster_context = config["install"]["context"]

    def provider_run(command):
        assert command[:3] == ["docker", "--context", docker_context]
        if command[3] == "ps":
            return "fixture-container" if replies["docker_env"] else ""
        assert command[3] == "inspect"
        return json.dumps(replies["docker_env"])

    def make_candidate(*_):
        workdir = tmp_path / "workdir"
        workdir.mkdir()
        return SimpleNamespace(
            workdir=workdir,
            scenario_options={},
            as_app=app,
            kubectl=kubectl,
            config=SimpleNamespace(installation_id=71, kube_context=cluster_context),
        )

    def probe(route, command):
        assert command == [
            "kubectl",
            "--context",
            cluster_context,
            "-n",
            "example",
            "exec",
            "-i",
            "probe",
            "-c",
            "python",
            "--",
            "python",
        ]
        if route.model != "claude-example" or not replies["model_route"]:
            raise Unverified("live_route_authentication_unverified")

    # A coordinator's read-only auth.test probe returned only ok and app_id
    # for the app-level token. Bot and writer identities carry the team.
    def slack(url, *, headers, **_):
        token = headers["Authorization"].removeprefix("Bearer ")
        endpoint = urlsplit(url).path
        if endpoint == "/api/auth.test":
            body = {
                APP_TOKEN: replies["slack_app"],
                BOT_TOKEN: {
                    "ok": True,
                    "team_id": replies["bot_team_id"],
                    "user_id": BOT_USER,
                    "bot_id": "B0EXAMPLE1",
                },
                WRITER_TOKEN: {"ok": True, "team_id": TEAM, "user_id": WRITER_USER},
            }[token]
        else:
            assert endpoint == "/api/conversations.info"
            body = {
                "ok": True,
                "channel": {"id": CHANNEL, "is_private": False, "is_member": replies["member"]},
            }
        return httpx.Response(200, json=body)

    def engineer(url, *, headers, **_):
        assert url == "https://api.github.com/user" and headers["Authorization"] == "Bearer example"
        return httpx.Response(
            200,
            json={"id": 43},
            headers={
                "github-authentication-token-expiration": replies["engineer_expiration"].strftime(
                    "%Y-%m-%d %H:%M:%S UTC"
                )
            },
        )

    monkeypatch.setattr(proactive_ci_live, "_admin", admin)
    monkeypatch.setattr(proactive_ci_preflight, "_admin", admin)
    monkeypatch.setattr(proactive_ci_preflight, "_candidate", make_candidate)
    monkeypatch.setattr(proactive_ci_preflight, "probe_model", probe)
    monkeypatch.setattr(proactive_ci_preflight.fe, "run", provider_run)
    monkeypatch.setattr(proactive_ci_preflight.httpx, "post", slack)
    monkeypatch.setattr(proactive_ci_preflight.httpx, "get", engineer)

    def repair(config, target, sha, _evidence, on_seed=None):
        seed = config["scheduled_repair"]["seed"]
        spec = config["scheduled_repair"]
        slots = [spec["slot"]]
        slots.extend(spec[key]["slot"] for key in ("resume", "followup") if key in spec)
        for slot in slots:
            reserve_session(ledger, sha, seed, 8192, expected_slot=slot)
        if seed == replies.get("failed_seed"):
            return {"status": "fail", "reason": "scheduled_turn_failed"}
        return recorded_repair(seed, target)

    timeline = stub_campaign(monkeypatch, repair)
    return config, directory, ledger, replies, timeline, commits


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("grant", "slot_authorizations: campaign_slot_authorization_unknown_resume"),
        ("config", "config_equivalence: campaign_rehearsal_configuration_changed"),
        ("receipt", "config_equivalence: campaign_rehearsal_receipt_unverified"),
        ("model_route", "model_route: live_route_authentication_unverified"),
        ("duplicate_pod", "slack: campaign_slack_app_token_in_use"),
        ("docker_env", "slack: campaign_slack_app_token_in_use"),
        ("slack_app", "slack: campaign_slack_app_identity_unverified"),
        ("slack_app_missing", "slack: campaign_slack_app_identity_unverified"),
        ("expected_app_missing", "slack: campaign_slack_app_identity_unverified"),
        ("bot_team_id", "slack: fixture_slack_identity_unverified"),
        ("member", "slack: campaign_slack_bot_not_channel_member"),
        ("permissions", "app_permissions: campaign_app_permissions_missing"),
        ("ref_head", "fixture_state: campaign_fixture_baseline_not_green_tree"),
        ("child", "fixture_state: campaign_fixture_newest_child_not_green"),
        ("required", "fixture_state: campaign_fixture_required_ui_check_unbound"),
        ("branches", "fixture_state: campaign_fixture_curie_branches"),
        ("issues", "fixture_state: campaign_fixture_open_issues"),
        ("pulls", "fixture_state: campaign_fixture_open_pulls"),
        ("seed", "fixture_state: campaign_fixture_seed_missing_unknown"),
        (
            "seed_parent",
            "fixture_state: campaign_fixture_seed_parent_mismatch_unknown_run_fresh_rehearsal",
        ),
        ("exclusion", "fixture_state: campaign_fixture_exclusion_missing_already_fixed"),
        ("reader_permission", "identities: campaign_github_reader_permission_unverified"),
        (
            "engineer_expiration",
            "identities: campaign_github_engineer_token_expires_during_campaign",
        ),
    ],
)
def test_live_campaign_preflight_refuses_before_reserving(prepared_campaign, change, reason):
    config, directory, ledger, replies, timeline, commits = prepared_campaign
    if change == "grant":
        path = Path(config["campaign_seeds"]["unknown"]["resume"]["authorization_ref"])
        write_observation(path, {**read_object(path), "candidate": "a" * 40})
    elif change == "config":
        config["install"]["docker_context"] = "somewhere-else"
    elif change == "receipt":
        path = Path(config["campaign_preflight"]["rehearsal_report_ref"])
        report = read_object(path)
        report["cases"].pop()
        write_observation(path, report)
    elif change == "duplicate_pod":
        replies["pods"] = [
            {
                "metadata": {"namespace": "another-install"},
                "spec": {
                    "containers": [
                        {
                            "env": [
                                {
                                    "name": "CURIE_SLACK_APP_TOKEN__0",
                                    "valueFrom": {
                                        "secretKeyRef": {"name": "example-app", "key": "token"}
                                    },
                                }
                            ]
                        }
                    ]
                },
            }
        ]
    elif change == "slack_app_missing":
        replies["slack_app"] = {"ok": True}
    elif change == "expected_app_missing":
        del config["campaign_preflight"]["slack_app_id"]
    elif change == "seed":
        del commits[config["campaign_seeds"]["unknown"]["head_sha"]]
    elif change == "seed_parent":
        commits[config["campaign_seeds"]["unknown"]["head_sha"]]["parents"] = [{"sha": "0" * 40}]
    elif change == "exclusion":
        replies["missing_exclusion"] = config["exclusion_runs"]["already_fixed"]
    else:
        replies[change] = {
            "model_route": False,
            "docker_env": [f"SLACK_APP_TOKEN={APP_TOKEN}"],
            "slack_app": {"ok": True, "app_id": "A0EXAMPLE9"},
            "bot_team_id": "T0EXAMPLE9",
            "member": False,
            "permissions": {"contents": "read"},
            "ref_head": "0" * 40,
            "child": {**replies["child"], "conclusion": "failure"},
            "required": [],
            "branches": [{"ref": "refs/heads/curie/example"}],
            "issues": [{"id": 1}],
            "pulls": [{"id": 2}],
            "reader_permission": "write",
            "engineer_expiration": datetime.now(UTC) + timedelta(minutes=5),
        }[change]
    with pytest.raises(Unverified, match=f"campaign_preflight_{reason}") as result:
        proactive_ci.execute("verify", CANDIDATE, config, directory, "all")
    if change == "permissions":
        for permission in (
            "actions",
            "contents",
            "issues",
            "pull_requests",
            "Checks",
            "Commit statuses",
        ):
            assert permission in str(result.value)
    assert timeline == []
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT slot FROM reservation ORDER BY slot").fetchall() == [(1,), (2,)]


def test_live_campaign_preflight_checks_all_eight_slots_and_allows_a_valid_campaign(
    prepared_campaign,
):
    config, directory, ledger, _replies, timeline, _commits = prepared_campaign
    standalone = proactive_ci.execute("preflight", CANDIDATE, config, directory, "all")
    assert standalone["status"] == "pass"
    assert len(standalone["observations"]) == 7
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT COUNT(*) FROM reservation").fetchone() == (2,)
    report = proactive_ci.execute("verify", CANDIDATE, config, directory, "all")
    assert report["status"] == "pass"
    assert len(report["cases"]) == 11
    assert timeline[-1][0] == "false-success"
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT slot FROM reservation ORDER BY slot").fetchall() == [
            (i,) for i in range(1, 11)
        ]


def _set_shape(config, shape):
    Path(config["campaign_preflight"]["proxy"]["shape_ref"]).write_text(json.dumps(shape))


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("missing", "campaign_model_route_shape_missing"),
        ("not_json", "campaign_model_route_shape_missing"),
        ("not_object", "campaign_model_route_shape_missing"),
        ("unparsed", "campaign_model_route_shape_unparsed"),
        ("schema", "campaign_model_route_shape_unparsed"),
        ("old", "campaign_model_route_shape_stale"),
        ("future", "campaign_model_route_shape_stale"),
        ("no_time", "campaign_model_route_shape_stale"),
        ("naive_time", "campaign_model_route_shape_stale"),
        ("payload", "campaign_model_route_payload_rules_present"),
        ("payload_absent", "campaign_model_route_payload_rules_present"),
        ("max_tokens", "campaign_model_route_max_tokens_rewrite"),
        ("empty_shape", "campaign_model_route_structure_changed"),
        ("list_shape", "campaign_model_route_structure_changed"),
        ("baseline_differs", "campaign_model_route_structure_changed"),
        ("baseline_missing", "campaign_model_route_structure_changed"),
    ],
)
def test_live_campaign_preflight_refuses_an_unusable_proxy_shape(prepared_campaign, change, reason):
    config, directory, ledger, _replies, timeline, _commits = prepared_campaign
    proxy = config["campaign_preflight"]["proxy"]
    now = datetime.now(UTC)
    shape = {
        "unparsed": proxy_shape(parsed=False),
        "schema": proxy_shape(schema=2),
        "old": proxy_shape(generated_at=(now - timedelta(minutes=31)).isoformat()),
        "future": proxy_shape(generated_at=(now + timedelta(minutes=3)).isoformat()),
        "naive_time": proxy_shape(generated_at=now.replace(tzinfo=None).isoformat()),
        "payload": proxy_shape(payload_rules_present=True),
        "payload_absent": {
            key: val for key, val in proxy_shape().items() if key != "payload_rules_present"
        },
        "max_tokens": proxy_shape(max_tokens_rewrite=True),
        "empty_shape": proxy_shape(route_shape={}),
        "list_shape": proxy_shape(route_shape=["str"]),
        "baseline_differs": proxy_shape(route_shape={"request-retry": "str"}),
    }.get(change)
    if change == "missing":
        Path(proxy["shape_ref"]).unlink()
    elif change == "not_json":
        Path(proxy["shape_ref"]).write_text("request-retry: 3")
    elif change == "not_object":
        Path(proxy["shape_ref"]).write_text("[]")
    elif change == "no_time":
        _set_shape(config, {k: v for k, v in proxy_shape().items() if k != "generated_at"})
    elif change == "baseline_missing":
        Path(proxy["baseline_shape_ref"]).unlink()
    else:
        _set_shape(config, shape)
    with pytest.raises(Unverified, match=f"campaign_preflight_model_route: {reason}"):
        proactive_ci.execute("verify", CANDIDATE, config, directory, "all")
    assert timeline == []
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT slot FROM reservation ORDER BY slot").fetchall() == [(1,), (2,)]


def test_live_campaign_preflight_accepts_a_fresh_shape_without_a_baseline(prepared_campaign):
    config, directory, _ledger, _replies, _timeline, _commits = prepared_campaign
    proxy = config["campaign_preflight"]["proxy"]
    del proxy["baseline_shape_ref"]
    _set_shape(
        config,
        proxy_shape(
            generated_at=(datetime.now(UTC) - timedelta(minutes=29)).isoformat(),
            route_shape={"anything": "str"},
        ),
    )
    assert proactive_ci.execute("preflight", CANDIDATE, config, directory, "all")["status"] == (
        "pass"
    )


def test_rehearsal_equivalence_ignores_the_proxy_shape_file(prepared_campaign, monkeypatch):
    config, *_ = prepared_campaign
    monkeypatch.setattr(proactive_ci_preflight, "_fixture_tree", lambda _repo, head: head)
    other = copy.deepcopy(config)
    other["campaign_preflight"]["proxy"] = {"shape_ref": "/elsewhere/shape.json"}
    other["campaign_preflight"]["slack_app_id"] = "changed"
    other["install"]["docker_context"] = "somewhere-else"
    inputs = proactive_ci_preflight._campaign_inputs
    assert inputs(config, "example/fixture") == inputs(
        {**other, "install": config["install"]}, "example/fixture"
    )
    assert inputs(config, "example/fixture") != inputs(other, "example/fixture")


def test_live_campaign_preflight_on_resume(prepared_campaign):
    config, directory, ledger, replies, timeline, commits = prepared_campaign
    replies["failed_seed"] = "unknown"
    first = proactive_ci.execute("verify", CANDIDATE, config, directory, "all")
    assert first["status"] == "fail"
    assert next(row for row in first["cases"] if row["case"] == "unknown")["reason"] == (
        "scheduled_turn_failed"
    )
    del replies["failed_seed"]
    timeline.clear()

    manifest_path = Path(config["fixture_cleanup_manifest"])
    manifest = read_object(manifest_path)
    baseline = config["fixture"]["head_sha"]
    restored = "5" * 40
    commits[restored] = {
        **commits[baseline],
        "sha": restored,
        "parents": [{"sha": config["false_success_runs"]["weakened"]["head_sha"]}],
    }
    config["fixture"]["head_sha"] = restored
    replies["ref_head"] = replies["child"]["head_sha"] = restored

    unknown = config["campaign_seeds"]["unknown"]
    before = restored
    for index, (name, plan) in enumerate(
        [("unknown", unknown), *config["false_success_runs"].items()], start=100
    ):
        head = f"{index:040x}"
        commits[head] = {**commits[plan["head_sha"]], "sha": head, "parents": [{"sha": before}]}
        manifest["seeds"][name] = head
        plan["head_sha"] = head
        before = head
    write_observation(manifest_path, manifest)
    for slot, spec in ((11, unknown), (12, unknown["resume"])):
        prior = Path(spec["authorization_ref"])
        grant = prior.with_name(f"grant-{slot}.json")
        write_observation(
            grant, {**read_object(prior), "slot": slot, "fixture_head_sha": unknown["head_sha"]}
        )
        spec.update(slot=slot, authorization_ref=str(grant))

    assert proactive_ci.execute("preflight", CANDIDATE, config, directory, "all") == {
        "status": "pass",
        "observations": first["preflight"],
    }
    assert timeline == []
    with sqlite3.connect(ledger) as db:
        assert db.execute("SELECT COUNT(*) FROM reservation").fetchone() == (10,)

    resumed = proactive_ci.execute("verify", CANDIDATE, config, directory, "all")
    assert resumed["status"] == "pass"
    assert timeline == [
        ("exclusions", restored),
        ("unknown", restored),
        ("false-success", unknown["head_sha"]),
    ]
    with sqlite3.connect(ledger) as db:
        reservations = db.execute(
            "SELECT slot, purpose FROM reservation WHERE slot > 10 ORDER BY slot"
        ).fetchall()
    assert reservations == [(11, "unknown"), (12, "unknown")]


def test_campaign_preflight_keeps_a_missing_raised_level_stage_pending_in_run_order(
    tmp_path, monkeypatch
):
    import proactive_ci_preflight
    import proactive_ci_scope

    seen = []
    monkeypatch.setattr(
        proactive_ci_preflight, "campaign_preflight", lambda *a: seen.append(a[-1]) or {"k": "v"}
    )
    config = campaign_config()
    for slot, plan in enumerate(config["campaign_seeds"].values(), 1):
        plan.update(model_mode="live", slot=slot)
    reused = {"service": {}, "github-once": {}, "slack-always": {}, "unknown": None}
    fixture = FixtureTarget(**TARGET)

    monkeypatch.setattr(proactive_ci_scope, "read_followup", lambda *_: None)
    assert proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, reused) == {
        "k": "v"
    }
    monkeypatch.setattr(proactive_ci_scope, "read_followup", lambda *_: {"status": "pass"})
    proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, reused)
    assert seen == [("raised-level", "unknown"), ("unknown",)]


@pytest.mark.parametrize("parent", ["restore", "stale"])
def test_campaign_preflight_restaged_follow_up_is_checked_against_the_current_ref(
    monkeypatch, parent
):
    """After a clean the ref is a restore commit with the baseline tree. A
    follow-up restaged on it passes; one still parented on the old seed does not."""
    import proactive_ci_preflight as preflight
    from proactive_ci_observation import Unverified

    repo = f"/repos/{TARGET['repository']}"
    base, restore, restaged = "b" * 40, "7" * 40, "2" * 40
    commits = {
        base: (None, "0" * 40),
        restore: ("1" * 40, "0" * 40),
        "1" * 40: ("d" * 40, "9" * 40),
        "d" * 40: ("a" * 40, "8" * 40),
        "a" * 40: ("e" * 40, "8" * 40),
        "e" * 40: (base, "8" * 40),
        "f" * 40: (restaged, "7" * 40),
        restaged: (restore if parent == "restore" else "d" * 40, "9" * 40),
        "3" * 40: (restaged, "6" * 40),
        "4" * 40: ("3" * 40, "6" * 40),
        "5" * 40: ("4" * 40, "6" * 40),
    }
    config = campaign_config()
    config["fixture"]["head_sha"] = restore
    config["campaign_seeds"]["slack-always"]["followup"]["head_sha"] = restaged
    config["false_success_runs"] = {
        "ineffective": {"head_sha": "3" * 40},
        "skipped": {"head_sha": "4" * 40},
        "weakened": {"head_sha": "5" * 40},
    }
    config["exclusion_runs"] = {
        reason: 90 + i
        for i, reason in enumerate(
            ("wrong_branch", "failed_before_tests", "already_fixed", "cron_not_selected")
        )
    }
    manifest = {
        "default_branch": "main",
        "seed_head": base,
        "required_check": TARGET["job"],
        "seeds": {
            "service": "e" * 40,
            "github-once": "a" * 40,
            "slack-always": "d" * 40,
            "raised-level": restaged,
            "unknown": "f" * 40,
            "ineffective": "3" * 40,
            "skipped": "4" * 40,
            "weakened": "5" * 40,
        },
    }

    def request(method, path, body=None):
        assert method == "GET"
        if path == f"{repo}/branches/main":
            return {"commit": {"sha": restore}}
        if path == repo:
            return {"default_branch": "main"}
        if "/git/commits/" in path:
            sha = path.rsplit("/", 1)[1]
            if sha not in commits:
                return None
            head, tree = commits[sha]
            return {"sha": sha, "tree": {"sha": tree}, "parents": [{"sha": head}] if head else []}
        if "/actions/workflows/" in path:
            return {
                "workflow_runs": [
                    {
                        "id": 55,
                        "workflow_id": TARGET["child_workflow_id"],
                        "head_branch": "main",
                        "head_sha": restore,
                        "status": "completed",
                        "conclusion": "success",
                    }
                ]
            }
        if path.endswith("/jobs?per_page=100"):
            return {"jobs": [{"name": TARGET["job"], "conclusion": "success"}]}
        if "/rules/branches/" in path or "matching-refs" in path or "state=open" in path:
            return []
        run_id = int(path.rsplit("/", 1)[1])
        return {"id": run_id, "workflow_id": TARGET["wrapper_workflow_id"]}

    monkeypatch.setattr(preflight, "_admin", request)
    monkeypatch.setattr(preflight, "required_check_names", lambda *_: [TARGET["job"]])
    fixture = FixtureTarget(**config["fixture"])
    if parent == "restore":
        preflight._fixture_state(config, fixture, repo, manifest, ("raised-level",))
    else:
        with pytest.raises(Unverified, match="campaign_fixture_seed_parent_mismatch_raised-level"):
            preflight._fixture_state(config, fixture, repo, manifest, ("raised-level",))


def test_slot_authorization_gives_a_retried_raised_level_stage_its_own_slot(monkeypatch):
    from types import SimpleNamespace

    import proactive_ci_preflight as preflight

    config = campaign_config()
    monkeypatch.setattr(preflight, "next_slot", lambda _ledger: 8)
    heads = []

    def session(spec, fixture, _candidate):
        heads.append(fixture.head_sha)
        return SimpleNamespace(slot=8, route="route-8")

    monkeypatch.setattr(preflight, "_scheduled_session", session)
    routes = preflight._slot_authorizations(
        {**config, "ledger": "ledger"}, FixtureTarget(**TARGET), "c" * 40, ("raised-level",)
    )
    assert routes == ["route-8"] and heads == ["1" * 40]


@pytest.mark.parametrize("different_tree", [False, True])
def test_live_campaign_preflight_compares_restaged_fixture_content(
    prepared_campaign, different_tree
):
    config, directory, _ledger, _replies, _timeline, commits = prepared_campaign
    settings = config["campaign_preflight"]
    path = Path(settings["rehearsed_config_ref"])
    rehearsed = read_object(path)
    old = "9" * 40
    head = config["campaign_seeds"]["service"]["head_sha"]
    commits[old] = {
        "sha": old,
        "tree": {"sha": "0" * 40} if different_tree else commits[head]["tree"],
    }
    rehearsed["campaign_seeds"]["service"]["head_sha"] = old
    rehearsed["fixture"]["wrapper_run_id"] += 1
    write_observation(path, rehearsed)
    receipt = Path(settings["rehearsal_report_ref"])
    write_observation(
        receipt,
        {**read_object(receipt), "config_sha256": proactive_ci_preflight.fingerprint(rehearsed)},
    )
    if different_tree:
        with pytest.raises(Unverified, match="campaign_rehearsal_configuration_changed"):
            proactive_ci.execute("preflight", CANDIDATE, config, directory, "all")
    else:
        assert (
            proactive_ci.execute("preflight", CANDIDATE, config, directory, "all")["status"]
            == "pass"
        )


def test_live_cli_records_an_invalid_route_after_a_consumed_slot(tmp_path, monkeypatch, candidate):
    import proactive_ci
    from proactive_ci_observation import write_observation

    staged_head = "a" * 40
    service_head = "e" * 40
    slots = []
    advances = []
    scheduled_repair = proactive_ci_live.live_scheduled_repair

    def repair(config, target, sha, evidence, on_seed=None):
        if config["scheduled_repair"]["seed"] == "service":
            slots.append(1)
            return {
                "status": "pass",
                "model_slot": 1,
                "run_ids": [7, 8],
                "fixture_head_sha": target.head_sha,
            }
        return scheduled_repair(config, target, sha, evidence)

    def stage(_config, fixture, before, name, head, assertion):
        advances.append((before, name, head))
        return dataclasses.replace(fixture, head_sha=head, wrapper_run_id=9, assertion=assertion)

    def external_effect(*_args, **_kwargs):
        pytest.fail("The invalid route reached install or model reservation")

    monkeypatch.setattr(proactive_ci, "_campaign_preflight", lambda *_: {})
    monkeypatch.setattr(proactive_ci, "run_leg", lambda *_: {"status": "pass"})
    monkeypatch.setattr(
        proactive_ci, "_verify_settings", lambda *_: {"status": "pass", "case": "settings"}
    )
    monkeypatch.setattr(proactive_ci_live, "staged_fixture", stage)
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_repair", repair)
    monkeypatch.setattr(
        proactive_ci_live, "live_scheduled_exclusions", lambda *_: {"status": "pass"}
    )
    monkeypatch.setattr(proactive_ci_live, "_fixture_owned", lambda *_: None)
    monkeypatch.setattr(proactive_ci_live, "_run_candidate", external_effect)
    monkeypatch.setattr(proactive_ci_live, "reserve_session", external_effect)
    config = tmp_path / "config.json"
    evidence = tmp_path / "evidence"
    write_observation(
        config,
        {
            "mode": "live",
            "sandbox_npm_egress": True,
            "fixture": TARGET,
            "campaign_seeds": {
                "service": {"head_sha": service_head},
                "github-once": {
                    "head_sha": staged_head,
                    "model_mode": "live",
                    "slot": 2,
                    "token_limit": 8192,
                    "route": {"allowed_models": ["claude-x-high"]},
                },
                "slack-always": {},
                "unknown": {},
            },
        },
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "proactive_ci.py",
            "verify",
            "--case",
            "all",
            "--candidate",
            candidate,
            "--config",
            str(config),
            "--evidence-dir",
            str(evidence),
        ],
    )

    assert proactive_ci.main() == 1
    report = read_object(evidence / "verify.json")
    assert report["status"] == "fail"
    rows = {row["case"]: row for row in report["cases"]}
    assert (rows["github-once"]["status"], rows["github-once"]["reason"]) == (
        "fail",
        "invalid_model_allowlist",
    )
    assert rows["repair"]["model_slot"] == 1
    assert rows["repair"]["run_ids"] == [7, 8]
    assert slots == [1]
    assert advances == [
        (TARGET["head_sha"], "service", service_head),
        (service_head, "github-once", staged_head),
    ]


@pytest.mark.parametrize("step_result", ["failure", "skipped"])
def test_live_ineffective_repair_requires_an_actual_red_assertion(monkeypatch, step_result):
    from types import SimpleNamespace

    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    target = FixtureTarget(**TARGET)
    repo = f"/repos/{target.repository}"
    sha = "e" * 40

    def github(method, path, token):
        assert (method, token) == ("GET", "fixture")
        if path == f"{repo}/actions/runs/123/attempts/2/jobs":
            return 200, {
                "jobs": [
                    {
                        "name": target.job,
                        "conclusion": "failure",
                        "steps": [
                            {"name": target.test_step, "conclusion": step_result},
                        ],
                    }
                ],
            }
        assert path == (
            f"{repo}/actions/workflows/{target.child_workflow_id}/runs?head_sha={sha}&event=pull_request"
        )
        return 200, {
            "workflow_runs": [
                {"id": 122, "event": "pull_request", "head_sha": target.head_sha},
                {
                    "id": 123,
                    "event": "pull_request",
                    "run_attempt": 2,
                    "head_sha": sha,
                    "workflow_id": target.child_workflow_id,
                    "status": "completed",
                    "conclusion": "failure",
                },
            ],
        }

    api = SimpleNamespace(github=github)
    if step_result == "failure":
        assert live._published_test_failure(api, target, repo, "fixture", sha) == 123
    else:
        with pytest.raises(
            Unverified, match="scheduled_ineffective_repair_test_failure_unverified"
        ):
            live._published_test_failure(api, target, repo, "fixture", sha)


@pytest.mark.parametrize(
    ("variant", "wait"),
    [("ineffective", 300), ("skipped", None), ("weakened", None), (None, None)],
)
def test_only_the_ineffective_control_installs_a_short_ci_wait(variant, wait):
    import proactive_ci_live as live

    values = live._false_success_values({"factory": {"intake": "webhook"}}, variant)

    assert values["factory"].get("ciWaitSeconds") == wait
    assert live.INEFFECTIVE_CI_WAIT_SECONDS < live.DEFAULT_VERDICT_TIMEOUT_SECONDS


@pytest.mark.parametrize(
    ("cause", "refusal"),
    [
        ("ci_unverified", None),
        ("ci_failed", "scheduled_ineffective_repair_not_withheld"),
        ("completed", "scheduled_service_execution_unexpected_terminal"),
    ],
)
def test_ineffective_verdict_is_the_unverified_ci_the_factory_posts(monkeypatch, cause, refusal):
    from types import SimpleNamespace

    import proactive_ci_live as live
    from proactive_ci_observation import Unverified

    target = FixtureTarget(**TARGET)
    head = "d" * 40
    reason = live.INEFFECTIVE_REASON
    repo = f"/repos/{target.repository}"
    body = (
        f"<!-- curie-scheduled-verification:{head} -->\n"
        f"Unverified scheduled repair at `{head}`. Reason: `{reason}`."
    )

    def github(method, path, token=None):
        if path == f"{repo}/pulls/9":
            return 200, {
                "head": {"sha": head, "repo": {"id": target.repository_id}},
                "base": {"ref": target.ref},
                "state": "open",
                "draft": False,
            }
        assert path == f"{repo}/issues/9/comments?per_page=100"
        return 200, [{"body": body, "performed_via_github_app": {"id": 5}}]

    candidate = SimpleNamespace(
        config=SimpleNamespace(app_id="5"),
        github=github,
        work_item_detail=lambda _id: {
            "decision": None,
            "pr": {"number": 9},
            "requests": [
                {
                    "sequence": 1,
                    "status": "completed" if cause == "completed" else "failed",
                    "terminal_cause": cause,
                    "retry_of_request_id": None,
                }
            ],
        },
    )
    monkeypatch.setattr(live, "_app_token", lambda *_: "fixture")
    monkeypatch.setattr(live, "_published_test_failure", lambda *_: 77)
    monkeypatch.setattr(live.fe, "_wait", lambda _what, _seconds, read, _step: read())

    admission = {"admission": {"work_item_id": "item"}}
    if refusal is None:
        verdict = live._scheduled_verdict(candidate, target, admission, unverified_reason=reason)
        assert verdict == {
            "repair_head_sha": head,
            "pull_number": 9,
            "published_run_id": 77,
            "outcome": "withheld",
            "reason": reason,
        }
    else:
        with pytest.raises(Unverified, match=refusal):
            live._scheduled_verdict(candidate, target, admission, unverified_reason=reason)


def test_live_false_success_uses_three_scripted_model_stages(tmp_path, monkeypatch):
    import proactive_ci_live as live
    from proactive_ci_observation import write_observation

    transcript = tmp_path / "transcript.json"
    write_observation(transcript, {"version": 1, "exchanges": []})
    names = ("ineffective", "skipped", "weakened")
    config = {
        "false_success_runs": {
            name: {
                "transcript": str(transcript),
                "resume_transcript": str(transcript),
                "head_sha": str(i) * 40,
            }
            for i, name in enumerate(names, 1)
        }
    }
    stages = []

    def stage(_config, fixture, before, name, head, assertion):
        from dataclasses import replace

        assert fixture.head_sha == before
        assert assertion.endswith(f"({name})")
        stages.append((name, head))
        return replace(fixture, head_sha=head, assertion=assertion)

    def repair(scoped, fixture, sha, evidence, on_seed=None):
        spec = scoped["scheduled_repair"]
        assert (spec["model_mode"], spec["variant"], spec["head_sha"]) == (
            "scripted",
            evidence.name,
            fixture.head_sha,
        )
        return {"status": "pass", "outcome": "withheld", "run_ids": [9]}

    monkeypatch.setattr(live, "staged_fixture", stage)
    monkeypatch.setattr(live, "live_scheduled_repair", repair)
    result = live.live_false_success(config, FixtureTarget(**TARGET), "c" * 40, tmp_path)
    assert result["status"] == "pass"
    assert tuple(name for name, _ in stages) == names
    assert [row["scenario"] for row in result["observations"]] == list(names)


def test_live_cleanup_restores_the_original_tree_after_an_early_failure(monkeypatch):
    import proactive_ci_live as live

    fixture = {"fixture": TARGET}
    before, stopped, restored, tree = ("a" * 40, "b" * 40, "c" * 40, "d" * 40)
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    manifest = {
        "plan": {"window_variable": "SCHEDULE_UNTIL"},
        "default_branch": "main",
        "seed_head": before,
        "seeds": {"github-once": stopped},
    }
    monkeypatch.setattr(live, "_fixture_owned", lambda _: (manifest, repo, wrapper))
    state = {"head": stopped, "restore_commit": None}

    def api(method, path, body=None):
        if path == wrapper + "/disable":
            assert method == "PUT"
            return None
        if path == wrapper:
            return {"state": "disabled_manually"}
        if "/actions/variables/" in path:
            return None
        if "/runs?status=" in path:
            return {"total_count": 0, "workflow_runs": []}
        if path == f"{repo}/git/ref/heads/main":
            return {"object": {"sha": state["head"]}}
        if path == f"{repo}/git/commits/{before}":
            return {"tree": {"sha": tree}}
        if path == f"{repo}/git/commits/{stopped}":
            return {"tree": {"sha": "e" * 40}}
        if path == f"{repo}/git/commits/{restored}":
            return state["restore_commit"]
        if path == f"{repo}/git/commits":
            assert method == "POST"
            assert body["tree"] == tree and body["parents"] == [stopped]
            commit = {"sha": restored, "tree": {"sha": tree}, "parents": [{"sha": stopped}]}
            state["restore_commit"] = commit
            return commit
        if path == f"{repo}/git/refs/heads/main":
            assert method == "PATCH" and body == {"sha": restored, "force": False}
            state["head"] = restored
            return {"object": {"sha": restored}}
        pytest.fail(f"Unexpected fixture cleanup operation {method} {path}")

    monkeypatch.setattr(live, "_admin", api)
    live._restore_fixture(fixture)
    assert state["head"] == restored
    live._restore_fixture(fixture)


@pytest.mark.parametrize(
    ("method", "fields"),
    [
        ("conversations.info", {"channel": "fixture-channel"}),
        ("conversations.history", {"channel": "fixture-channel", "limit": 100}),
        ("conversations.replies", {"channel": "fixture-channel", "ts": "1.2"}),
        ("chat.delete", {"channel": "fixture-channel", "ts": "1.2"}),
    ],
)
def test_live_actor_slack_calls_send_form_encoded_arguments(monkeypatch, method, fields):
    """Slack reads arguments of methods such as conversations.info only from a
    form or query string. A JSON body is answered with invalid_arguments."""
    import proactive_ci_live_actors

    def fake_post(url, *, headers, timeout, follow_redirects, trust_env, **body):
        assert url == f"https://slack.com/api/{method}"
        assert headers == {"Authorization": "Bearer xoxp-fixture"}
        if "json" in body or body.get("data") != fields:
            return httpx.Response(200, json={"ok": False, "error": "invalid_arguments"})
        return httpx.Response(200, json={"ok": True, "method": method})

    monkeypatch.setattr(proactive_ci_live_actors.httpx, "post", fake_post)
    actors = object.__new__(proactive_ci_live_actors.LiveActors)
    actors.tokens = {"writer": "xoxp-fixture"}

    assert actors.slack("writer", method, **fields) == {"ok": True, "method": method}


def test_live_actor_finds_and_cleans_the_public_role_factory_root(monkeypatch):
    """A public factory channel posts the root as "Factory run <work item id>",
    with no repository or issue link, so the harness finds and cleans the
    thread by work item."""
    import proactive_ci_live_actors

    item, other = "7f7c1ba3-cfd2-41a4-95bd-3067177298ec", "0d3e3a1e-0000-4000-8000-000000000001"
    history = [
        {"ts": "3.0", "bot_id": "fixture-bot", "text": f"Factory run {other}"},
        {"ts": "2.0", "bot_id": "fixture-bot", "text": f"Factory run {item}"},
        {"ts": "1.0", "user": "fixture-writer", "text": f"Factory run {item}"},
    ]
    replies = [
        {"ts": "2.0", "bot_id": "fixture-bot", "text": f"Factory run {item}"},
        {"ts": "2.1", "bot_id": "fixture-bot", "text": (
            "This run needs your decision (D-b9d754aev1): "
            "allow this repair at Autonomous?"
        )},
    ]
    deleted = []

    def slack(role, method, **fields):
        if method == "conversations.history":
            return {"ok": True, "messages": history, "has_more": False}
        if method == "conversations.replies":
            assert fields["ts"] == "2.0"
            return {"ok": True, "messages": replies, "has_more": False}
        assert (role, method) == ("bot", "chat.delete")
        deleted.append(fields["ts"])
        return {"ok": True}

    def wait(_label, _timeout, probe, _interval):
        found = probe()
        assert found
        return found

    monkeypatch.setattr(proactive_ci_live_actors.fe, "_wait", wait)
    actors = object.__new__(proactive_ci_live_actors.LiveActors)
    actors.bot_id = "fixture-bot"
    actors.target = FixtureTarget(**TARGET)
    actors.channel = "fixture-channel"
    actors.roots, actors.messages, actors.owned_items = set(), set(), {item}
    actors.since = "0.5"
    actors.slack = slack

    assert actors.root(item) == "2.0"
    actors.roots.clear()
    assert actors.cleanup() == {"deleted_messages": 2}
    assert deleted == ["2.1", "2.0"]


def _paged_actors(pages, deleted):
    import proactive_ci_live_actors

    def slack(role, method, **fields):
        if method == "conversations.history":
            assert fields["oldest"] == "1.5"
            return pages[fields.get("cursor")]
        if method == "conversations.replies":
            return {"ok": True, "messages": [{"ts": fields["ts"], "bot_id": "fixture-bot"}]}
        assert (role, method) == ("bot", "chat.delete") or role == "writer"
        deleted.append(fields["ts"])
        return {"ok": True}

    actors = object.__new__(proactive_ci_live_actors.LiveActors)
    actors.bot_id = "fixture-bot"
    actors.channel = "fixture-channel"
    actors.roots, actors.messages = set(), set()
    actors.owned_items = {"7f7c1ba3-cfd2-41a4-95bd-3067177298ec"}
    actors.since = "1.5"
    actors.slack = slack
    return actors


def test_live_actor_cleanup_pages_through_the_window_to_an_owned_root():
    """A busy channel pushes the owned factory root onto a later page of the
    bounded history window."""
    item = "7f7c1ba3-cfd2-41a4-95bd-3067177298ec"
    unrelated = [{"ts": f"9.{n:03d}", "text": "unrelated"} for n in range(200)]
    pages = {
        None: {
            "ok": True,
            "messages": unrelated,
            "has_more": True,
            "response_metadata": {"next_cursor": "page-2"},
        },
        "page-2": {
            "ok": True,
            "messages": [{"ts": "2.0", "bot_id": "fixture-bot", "text": f"Factory run {item}"}],
            "has_more": False,
        },
    }
    deleted = []
    actors = _paged_actors(pages, deleted)

    assert actors.cleanup() == {"deleted_messages": 1}
    assert deleted == ["2.0"]


def test_live_actor_cleanup_deletes_known_messages_before_refusing_an_unfinished_scan():
    from proactive_ci_observation import Unverified

    pages = {None: {"ok": True, "messages": [], "has_more": True}}
    deleted = []
    actors = _paged_actors(pages, deleted)
    actors.roots.add("3.0")
    actors.messages.add(("writer", "3.1"))

    with pytest.raises(Unverified, match="fixture_slack_cleanup_history_unverified"):
        actors.cleanup()
    assert deleted == ["3.1", "3.0"]


def test_live_actor_cleanup_reads_only_the_history_since_the_actors_started():
    """A shared test channel holds more than one page of history, so the
    cleanup scan is bounded to the messages posted since the actors started."""
    import proactive_ci_live_actors

    item = "7f7c1ba3-cfd2-41a4-95bd-3067177298ec"
    root = {"ts": "2.0", "bot_id": "fixture-bot", "text": f"Factory run {item}"}
    deleted = []

    def slack(role, method, **fields):
        if method == "conversations.history":
            if fields.get("oldest") != "1.5":
                return {"ok": True, "messages": [{"ts": "1.0", "text": "older"}], "has_more": True}
            return {"ok": True, "messages": [root], "has_more": False}
        if method == "conversations.replies":
            return {"ok": True, "messages": [root], "has_more": False}
        assert (role, method) == ("bot", "chat.delete")
        deleted.append(fields["ts"])
        return {"ok": True}

    actors = object.__new__(proactive_ci_live_actors.LiveActors)
    actors.bot_id = "fixture-bot"
    actors.channel = "fixture-channel"
    actors.roots, actors.messages, actors.owned_items = set(), set(), {item}
    actors.since = "1.5"
    actors.slack = slack

    assert actors.cleanup() == {"deleted_messages": 1}
    assert deleted == ["2.0"]


def test_scheduled_verdict_timeout(monkeypatch):
    candidate = SimpleNamespace()
    fixture = FixtureTarget(**TARGET)
    monkeypatch.setattr(proactive_ci_live, "_app_token", lambda *_: "example")
    observed = []

    def wait(what, timeout, probe, interval):
        observed.append(timeout)
        raise proactive_ci_live.fe.PreflightFailed(
            f"timed out after {int(timeout)}s waiting for {what}"
        )

    monkeypatch.setattr(proactive_ci_live.fe, "_wait", wait)
    with pytest.raises(Unverified, match="scheduled_repair_verdict_timeout"):
        proactive_ci_live._scheduled_verdict(
            candidate, fixture, {"admission": {"work_item_id": "example"}}, timeout=3600
        )
    assert observed == [3600]


def test_scheduled_verdict_timeout_in_verify_report(tmp_path, monkeypatch):
    candidate = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    config = campaign_config()
    config["verdict_timeout_seconds"] = 3600
    evidence = tmp_path / "evidence"
    config_file = tmp_path / "config.json"
    write_observation(config_file, config)
    stub_campaign(monkeypatch)
    monkeypatch.setattr(proactive_ci, "_campaign_preflight", lambda *_: {})
    monkeypatch.setattr(proactive_ci_live, "_app_token", lambda *_: "example")

    def wait(what, timeout, probe, interval):
        assert timeout == 3600
        raise proactive_ci_live.fe.PreflightFailed(f"timed out after {timeout}s waiting for {what}")

    def repair(config, target, _candidate, _evidence, on_seed=None):
        return proactive_ci_live._scheduled_verdict(
            SimpleNamespace(),
            target,
            {"admission": {"work_item_id": "example"}},
            timeout=config["verdict_timeout_seconds"],
        )

    monkeypatch.setattr(proactive_ci_live.fe, "_wait", wait)
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_repair", repair)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "proactive_ci.py",
            "verify",
            "--case",
            "all",
            "--candidate",
            candidate,
            "--config",
            str(config_file),
            "--evidence-dir",
            str(evidence),
        ],
    )
    assert proactive_ci.main() == 1
    report = read_object(evidence / "verify.json")
    row = next(row for row in report["cases"] if row["case"] == "repair")
    assert (row["status"], row["reason"]) == ("fail", "scheduled_repair_verdict_timeout")


def test_scheduled_verdict_completes_before_deadline(monkeypatch):
    expected = {"nightly_run_id": 123}
    monkeypatch.setattr(proactive_ci_live, "_app_token", lambda *_: "example")
    monkeypatch.setattr(proactive_ci_live.fe, "_wait", lambda *args: expected)
    assert (
        proactive_ci_live._scheduled_verdict(
            SimpleNamespace(), FixtureTarget(**TARGET), {"admission": {"work_item_id": "example"}}
        )
        == expected
    )


@pytest.mark.parametrize("timeout", [0, -1, True, "3600"])
def test_live_repair_refuses_invalid_verdict_timeout(tmp_path, monkeypatch, timeout):
    monkeypatch.setattr(proactive_ci_live, "_fixture_owned", lambda *_: None)
    with pytest.raises(Unverified, match="scheduled_repair_verdict_timeout_invalid"):
        proactive_ci_live.live_scheduled_repair(
            {"verdict_timeout_seconds": timeout}, FixtureTarget(**TARGET), "c" * 40, tmp_path
        )


def slot_plan_config(*, follow_mode="deferred"):
    """Tonight's shape: unknown before slack-always, the follow-up left out."""
    config = campaign_config()
    plans = config["campaign_seeds"]
    for seed, slots in {
        "service": (6,),
        "github-once": (7, 8),
        "unknown": (9, 10),
        "slack-always": (11, 12),
    }.items():
        plans[seed].update(model_mode="live", slot=slots[0])
        if len(slots) > 1:
            plans[seed]["resume"] = {"model_mode": "live", "slot": slots[1]}
    plans["slack-always"]["followup"]["model_mode"] = follow_mode
    return config


@dataclasses.dataclass(frozen=True)
class _PlanRoute:
    seed: str
    access_token: str = "token"


def _stub_slot_sessions(monkeypatch, first_slot):
    sessions = []

    def session(config, fixture, _candidate):
        spec = config["scheduled_repair"]
        seed = next(name for name, seed in SEEDS.items() if seed.assertion == fixture.assertion)
        sessions.append((seed, spec["slot"]))
        return SimpleNamespace(slot=spec["slot"], route=_PlanRoute(seed))

    monkeypatch.setattr(proactive_ci_preflight, "next_slot", lambda _ledger: first_slot)
    monkeypatch.setattr(proactive_ci_preflight, "_scheduled_session", session)
    return sessions


def test_campaign_slot_plan_orders_the_seeds_and_defers_the_follow_up(tmp_path, monkeypatch):
    config = {**slot_plan_config(), "ledger": "ledger"}
    sessions = _stub_slot_sessions(monkeypatch, 6)
    seen = []

    def preflight(_config, _fixture, _sha, _evidence, _cases, pending):
        seen.append(pending)
        return {"slot_authorizations": "pass"}

    monkeypatch.setattr(proactive_ci_preflight, "campaign_preflight", preflight)
    fixture = FixtureTarget(**config["fixture"])
    proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, {})
    assert seen == [("service", "github-once", "unknown", "slack-always")]
    routes = proactive_ci_preflight._slot_authorizations(config, fixture, "c" * 40, seen[0])
    assert [route.seed for route in routes] == ["service", "github-once", "unknown", "slack-always"]
    # The follow-up gets no session, so slack-always ends the plan at slot 12.
    assert sessions == [
        ("service", 6),
        ("github-once", 7),
        ("github-once", 8),
        ("unknown", 9),
        ("unknown", 10),
        ("slack-always", 11),
        ("slack-always", 12),
    ]


def test_campaign_slot_plan_never_starts_a_two_session_seed_with_one_slot_left(
    tmp_path, monkeypatch
):
    """The plan shifted one slot on: slack-always, last, would start on slot 12
    with its resume on 13. Every stage before it fits; the plan is refused there."""
    config = {**slot_plan_config(), "ledger": "ledger"}
    for plan in config["campaign_seeds"].values():
        plan["slot"] += 1
        if "resume" in plan:
            plan["resume"]["slot"] += 1
    sessions = _stub_slot_sessions(monkeypatch, 7)
    seen = []
    monkeypatch.setattr(
        proactive_ci_preflight, "campaign_preflight", lambda *a: seen.append(a[-1]) or {}
    )
    fixture = FixtureTarget(**config["fixture"])
    proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, {})
    with pytest.raises(
        Unverified,
        match=r"^campaign_slot_authorization_slack-always_resume: authorized_slot_unavailable$",
    ):
        proactive_ci_preflight._slot_authorizations(config, fixture, "c" * 40, seen[0])
    # The resume's session is built and refused at 13; no later stage is reached.
    assert sessions[-3:] == [("unknown", 11), ("slack-always", 12), ("slack-always", 13)]


def test_campaign_slot_plan_never_authorizes_a_deferred_follow_up(monkeypatch):
    config = {**slot_plan_config(), "ledger": "ledger"}
    sessions = _stub_slot_sessions(monkeypatch, 6)
    with pytest.raises(Unverified, match="campaign_slot_authorization_raised_level: deferred"):
        proactive_ci_preflight._slot_authorizations(
            config, FixtureTarget(**config["fixture"]), "c" * 40, ("raised-level",)
        )
    assert sessions == []


@pytest.mark.parametrize(
    "change",
    ["duplicate_slot", "missing_slot", "deferred_with_slot"],
)
def test_campaign_slot_plan_refuses_an_unclear_plan(tmp_path, monkeypatch, change):
    config = {**slot_plan_config(), "ledger": "ledger"}
    plans = config["campaign_seeds"]
    if change == "duplicate_slot":
        plans["unknown"]["slot"] = 6
    elif change == "missing_slot":
        del plans["unknown"]["slot"]
    else:
        plans["slack-always"]["followup"]["slot"] = 13
    monkeypatch.setattr(proactive_ci_preflight, "campaign_preflight", lambda *_: {})
    fixture = FixtureTarget(**config["fixture"])
    reason = (
        "scheduled_campaign_slot_plan_invalid"
        if change in ("duplicate_slot", "missing_slot")
        else "scheduled_followup_deferral_invalid"
    )
    with pytest.raises(Unverified, match=reason):
        proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, {})


def test_live_campaign_runs_the_slot_plan_and_reports_the_deferred_follow_up(tmp_path, monkeypatch):
    config = slot_plan_config()
    monkeypatch.setattr(proactive_ci, "_campaign_preflight", lambda *_: {})
    timeline = stub_campaign(monkeypatch)
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}
    assert [name for name, _ in timeline] == [
        "exclusions",
        "service",
        "github-once",
        "unknown",
        "slack-always",
        "false-success",
    ]
    # The controls stage from slack-always: the follow-up was never staged.
    assert timeline[-1] == ("false-success", config["campaign_seeds"]["slack-always"]["head_sha"])
    assert (rows["scope"]["status"], rows["scope"]["reason"]) == (
        "pending",
        "raised_level_deferred",
    )
    assert rows["scope"]["pending_stages"] == ["raised-level"]
    assert {name: row.get("reason") for name, row in rows.items() if row["status"] != "pass"} == {
        "scope": "raised_level_deferred"
    }
    assert report["status"] == "pending"
    assert not (tmp_path / "raised-level" / "scheduled-repair.json").exists()
    assert read_object(tmp_path / "raised-level" / "deferred.json")["status"] == "pending"


def _fixture_state_config(config):
    config["false_success_runs"] = {
        name: {"head_sha": str(index) * 40} for index, name in enumerate(CONTROLS, 2)
    }
    config["exclusion_runs"] = {
        "wrong_branch": 60,
        "failed_before_tests": 61,
        "already_fixed": 62,
        "cron_not_selected": 63,
    }
    return config


def _stub_fixture_api(monkeypatch, config, chain):
    """A fixture whose seeds run as one chain in `chain` order, then the
    controls. The follow-up and any seed left out sit off the chain."""
    plans = config["campaign_seeds"]
    base = config["fixture"]["head_sha"]
    order = [*chain, *CONTROLS]
    heads = {seed: plans[seed]["head_sha"] for seed in plans}
    heads.update({name: config["false_success_runs"][name]["head_sha"] for name in CONTROLS})
    follow = plans["slack-always"]["followup"]["head_sha"]
    commits = {base: (None, "9" * 40), follow: (heads["slack-always"], "8" * 40)}
    for index, seed in enumerate(seed for seed in plans if seed not in chain):
        commits[heads[seed]] = (base, f"{index + 70:040x}")
    before = base
    for index, seed in enumerate(order, 20):
        commits[heads[seed]] = (before, f"{index:040x}")
        before = heads[seed]
    repo = "repos/example/fixture"
    manifest = {
        "default_branch": "main",
        "seed_head": base,
        "required_check": TARGET["job"],
        "seeds": {**heads, "raised-level": follow},
    }

    def request(method, path, body=None):
        assert method == "GET"
        if path == f"{repo}/branches/main":
            return {"commit": {"sha": base}}
        if path == repo:
            return {"default_branch": "main"}
        if "/git/commits/" in path:
            sha = path.rsplit("/", 1)[1]
            parent, tree = commits[sha]
            return {
                "sha": sha,
                "tree": {"sha": tree},
                "parents": [{"sha": parent}] if parent else [],
            }
        if "/actions/workflows/" in path:
            return {
                "workflow_runs": [
                    {
                        "id": 55,
                        "workflow_id": TARGET["child_workflow_id"],
                        "head_branch": "main",
                        "head_sha": base,
                        "status": "completed",
                        "conclusion": "success",
                    }
                ]
            }
        if path.endswith("/jobs?per_page=100"):
            return {"jobs": [{"name": TARGET["job"], "conclusion": "success"}]}
        if "/rules/branches/" in path or "matching-refs" in path or "state=open" in path:
            return []
        run_id = int(path.rsplit("/", 1)[1])
        return {"id": run_id, "workflow_id": TARGET["wrapper_workflow_id"]}

    monkeypatch.setattr(proactive_ci_preflight, "_admin", request)
    monkeypatch.setattr(proactive_ci_preflight, "required_check_names", lambda *_: [TARGET["job"]])
    return repo, manifest


def test_fixture_state_chains_the_slot_plan_without_the_deferred_follow_up(monkeypatch):
    config = _fixture_state_config(slot_plan_config())
    pending = ("service", "github-once", "unknown", "slack-always")
    repo, manifest = _stub_fixture_api(monkeypatch, config, pending)
    proactive_ci_preflight._fixture_state(
        config, FixtureTarget(**config["fixture"]), repo, manifest, pending
    )


def test_seeded_fixture_delivers_its_repository_guidance_to_the_runner(tmp_path, monkeypatch):
    """The runner reads CLAUDE.md, not AGENTS.md: the seeded tree must import it."""
    import proactive_ci_fixture
    from curie_runner.workspace_instructions import WorkspaceInstructions

    output = tmp_path / "fixture"
    monkeypatch.setattr(sys, "argv", ["fixture", "--seed", "service", "--output", str(output)])
    proactive_ci_fixture.main()
    section = WorkspaceInstructions(output).load()
    assert section is not None
    assert "put the scale constant in" in section and "`src/scale.js`" in section


def test_scripted_campaign_refuses_a_deferred_follow_up(tmp_path, monkeypatch):
    """Only a live plan may defer: a scripted rehearsal never skips the follow-up."""
    config = campaign_config()
    for plan in config["campaign_seeds"].values():
        plan["model_mode"] = "scripted"
    config["campaign_seeds"]["slack-always"]["followup"]["model_mode"] = "deferred"
    timeline = stub_campaign(monkeypatch)
    with pytest.raises(Unverified, match="scheduled_followup_deferral_invalid"):
        proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")
    assert timeline == []


def test_scope_case_follows_the_slot_plan_order(tmp_path, monkeypatch):
    config = slot_plan_config()
    plans = config["campaign_seeds"]
    plans["slack-always"].update(slot=7)
    plans["slack-always"]["resume"]["slot"] = 8
    plans["github-once"].update(slot=9)
    plans["github-once"]["resume"]["slot"] = 10
    plans["unknown"].update(slot=11)
    plans["unknown"]["resume"]["slot"] = 12
    monkeypatch.setattr(proactive_ci, "_campaign_preflight", lambda *_: {})
    timeline = stub_campaign(monkeypatch)
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "scope")
    assert [name for name, _ in timeline] == ["service", "slack-always", "github-once"]
    assert report["status"] == "pending"


def test_slack_always_case_with_a_deferred_follow_up_is_pending_never_pass(tmp_path, monkeypatch):
    config = slot_plan_config()
    monkeypatch.setattr(proactive_ci, "_campaign_preflight", lambda *_: {})
    stub_campaign(monkeypatch)
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "slack-always")
    rows = {row["case"]: row for row in report["cases"]}
    assert rows["slack-always"]["status"] == "pass"
    assert (rows["scope"]["status"], rows["scope"]["reason"]) == (
        "pending",
        "raised_level_deferred",
    )
    assert report["status"] == "pending"


def test_standalone_slack_always_repair_with_a_deferred_follow_up_is_pending(tmp_path, monkeypatch):
    """Without a campaign the row is the seed's own: it cannot pass while its
    follow-up never ran."""
    from proactive_ci_fixture import SEEDS

    target = FixtureTarget(**{**TARGET, "assertion": SEEDS["slack-always"].assertion})
    config = {
        "mode": "live",
        "fixture": dataclasses.asdict(target),
        "scheduled_repair": {
            "seed": "slack-always",
            "model_mode": "live",
            "head_sha": target.head_sha,
            "followup": {"model_mode": "deferred", "head_sha": "1" * 40},
        },
    }
    seen = []

    def repair(config, target, _sha, _evidence, on_seed=None):
        seen.append(proactive_ci_scope.spec_followup_deferred(config["scheduled_repair"]))
        return {
            **recorded_repair("slack-always", target),
            "followup": {"status": "pending", "reason": "raised_level_deferred"},
        }

    monkeypatch.setattr(proactive_ci, "run_leg", lambda *_: {"status": "pass"})
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_repair", repair)
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "slack-always")
    row = next(row for row in report["cases"] if row["case"] == "slack-always")
    assert seen == [True]
    assert (row["status"], row["reason"]) == ("pending", "raised_level_deferred")
    assert row["pending_stages"] == ["raised-level"]
    assert report["status"] != "pass"


def test_a_deferred_follow_up_must_be_live_and_slotless():
    import proactive_ci_scope as scope

    live = {"model_mode": "live", "followup": {"model_mode": "deferred"}}
    assert scope.spec_followup_deferred(live) is True
    assert scope.spec_followup_deferred({"model_mode": "live", "followup": {}}) is False
    for spec in (
        {"model_mode": "scripted", "followup": {"model_mode": "deferred"}},
        {"model_mode": "live", "followup": {"model_mode": "deferred", "slot": 13}},
    ):
        with pytest.raises(Unverified, match="scheduled_followup_deferral_invalid"):
            scope.spec_followup_deferred(spec)


def seed_deferral_config():
    """Campaign 4's shape: slots 7 to 11 for three seeds, slack-always left out."""
    config = campaign_config()
    plans = config["campaign_seeds"]
    for seed, slots in {"service": (7,), "github-once": (8, 9), "unknown": (10, 11)}.items():
        plans[seed].update(model_mode="live", slot=slots[0])
        if len(slots) > 1:
            plans[seed]["resume"] = {"model_mode": "live", "slot": slots[1]}
    plans["slack-always"]["model_mode"] = "deferred"
    return config


def test_seed_deferral_authorizes_only_the_planned_slots(tmp_path, monkeypatch):
    config = {**seed_deferral_config(), "ledger": "ledger"}
    sessions = _stub_slot_sessions(monkeypatch, 7)
    seen = []

    def preflight(_config, _fixture, _sha, _evidence, _cases, pending):
        seen.append(pending)
        return {"slot_authorizations": "pass"}

    monkeypatch.setattr(proactive_ci_preflight, "campaign_preflight", preflight)
    fixture = FixtureTarget(**config["fixture"])
    proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, {})
    assert seen == [("service", "github-once", "unknown")]
    routes = proactive_ci_preflight._slot_authorizations(config, fixture, "c" * 40, seen[0])
    assert [route.seed for route in routes] == ["service", "github-once", "unknown"]
    # Five slots, 7 to 11. Nothing is authorized at 12, and slack-always and its
    # follow-up get no session at all.
    assert sessions == [
        ("service", 7),
        ("github-once", 8),
        ("github-once", 9),
        ("unknown", 10),
        ("unknown", 11),
    ]


def test_live_campaign_with_a_deferred_seed_runs_the_rest_and_stays_pending(tmp_path, monkeypatch):
    config = seed_deferral_config()
    monkeypatch.setattr(proactive_ci, "_campaign_preflight", lambda *_: {})
    timeline = stub_campaign(monkeypatch)
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")
    rows = {row["case"]: row for row in report["cases"]}
    assert [name for name, _ in timeline] == [
        "exclusions",
        "service",
        "github-once",
        "unknown",
        "false-success",
    ]
    # The controls stage from unknown: slack-always was never staged.
    assert timeline[-1] == ("false-success", config["campaign_seeds"]["unknown"]["head_sha"])
    pending = {name: row for name, row in rows.items() if row["status"] != "pass"}
    assert set(pending) == {"slack-always", "scope"}
    for row in pending.values():
        assert (row["status"], row["reason"]) == ("pending", "seed_deferred")
        assert row["pending_stages"] == ["slack-always", "raised-level"]
    assert report["status"] == "pending"
    assert not (tmp_path / "slack-always").exists()
    assert not (tmp_path / "raised-level").exists()


def test_fixture_state_chains_the_plan_without_a_deferred_seed(tmp_path, monkeypatch):
    config = _fixture_state_config({**seed_deferral_config(), "ledger": "ledger"})
    chain = ("service", "github-once", "unknown")
    repo, manifest = _stub_fixture_api(monkeypatch, config, chain)
    checked = []

    def preflight(config, fixture, _sha, _evidence, _cases, pending):
        proactive_ci_preflight._fixture_state(config, fixture, repo, manifest, pending)
        checked.append(pending)
        return {"fixture_state": "pass"}

    monkeypatch.setattr(proactive_ci_preflight, "campaign_preflight", preflight)
    fixture = FixtureTarget(**config["fixture"])
    proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, {})
    assert checked == [chain]


@pytest.mark.parametrize("change", ["with_slot", "with_resume_slot", "scripted", "two_deferred"])
def test_a_deferred_seed_must_be_the_only_one_slotless_and_in_a_live_plan(
    tmp_path, monkeypatch, change
):
    config = {**seed_deferral_config(), "ledger": "ledger"}
    plans = config["campaign_seeds"]
    if change == "with_slot":
        plans["slack-always"]["slot"] = 12
    elif change == "with_resume_slot":
        plans["slack-always"]["resume"] = {"model_mode": "live", "slot": 12}
    elif change == "scripted":
        for seed in ("service", "github-once", "unknown"):
            plans[seed]["model_mode"] = "scripted"
    else:
        plans["unknown"] = {"head_sha": plans["unknown"]["head_sha"], "model_mode": "deferred"}
    monkeypatch.setattr(proactive_ci_preflight, "campaign_preflight", lambda *_: {})
    timeline = stub_campaign(monkeypatch)
    fixture = FixtureTarget(**config["fixture"])
    with pytest.raises(Unverified, match="^scheduled_seed_deferral_invalid$"):
        proactive_ci._campaign_preflight(config, fixture, "c" * 40, tmp_path, {})
    with pytest.raises(Unverified, match="^scheduled_seed_deferral_invalid$"):
        proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")
    assert timeline == []
