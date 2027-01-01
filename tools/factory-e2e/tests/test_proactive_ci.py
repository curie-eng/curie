"""Script the acceptance driver at its CLI boundary and hold the fixture to the real nightly."""

import asyncio
import copy
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path
from xml.etree import ElementTree

import pytest
import yaml
from curie_internal.factory_scope import ChangedPath, classify_changes, load_catalog
from proactive_ci import CASES, ROOT
from proactive_ci_observation import FixtureTarget, Unverified, judge_fixture, read_object
from proactive_ci_settings import browser_observations, console_path_allowed

FIXTURE = ROOT / "tools/factory-e2e/fixtures/proactive-ci"
REAL_WRAPPER = ROOT / ".github/workflows/nightly-kind.yaml"
REAL_CI = ROOT / ".github/workflows/ci.yaml"
# The fixture's selected cron stands in for the real main nightly cron; the
# other two are the real next nightly and a real main non-nightly cron.
CRON_COUNTERPART = {
    "7,22,37,52 * * * *": "15 6 * * *",
    "30 9 * * *": "30 9 * * *",
    "15 0 * * *": "15 0 * * *",
}

# Synthetic identities. The response shapes follow the recorded public nightly
# (wrapper 47051389100, child 47051415522): wrapper attempt jobs named as in
# nightly-kind.yaml, step env echo lines in the job logs, a bot-dispatched child
# named "CI", and Vitest's GitHub Actions failure annotation titled
# "<file> > <test name>" on the required job's check run.
REPOSITORY = {"id": 701}
FIXTURE_HEAD = "b" * 40
JOB = "UI (lint + vitest + build + Playwright)"
ASSERTION = "tests/conversion.test.js > one hundred centimeters is one meter"
SHARED_ASSERTION = "tests/conversion.test.js > the shared meter symbol is m"
TARGET = {
    "repository": "acme-corp/acme-fixture",
    "repository_id": REPOSITORY["id"],
    "ref": "main",
    "head_sha": FIXTURE_HEAD,
    "wrapper_workflow_id": 711,
    "child_workflow_id": 712,
    "cron": "7,22,37,52 * * * *",
    "job": JOB,
    "test_step": "Unit tests (vitest)",
    "assertion": ASSERTION,
    "wrapper_run_id": 801,
}
# The driver points this at the recorded fixture run under
# apps/api/tests/fixtures/scheduled_nightly/ once the fixture has run. That file
# carries a "target" object (the FixtureTarget fields) and "required_checks"
# (the fixture branch's required check names) beside source, repository and
# exchanges. None replays the synthetic recording below.
FIXTURE_RECORDING: Path | None = None
LOG_BLOB = "https://productionresultssa0.blob.core.windows.net/actions-results/{}.txt?sig=recorded"
ESC = "\x1b[36;1m"


def _log(stamp, script, env):
    lines = [f"{stamp} ##[group]Run {script[0]}"]
    lines += [f"{stamp} {ESC}{line}\x1b[0m" for line in script]
    lines += [f"{stamp} shell: /usr/bin/bash -e {{0}}", f"{stamp} env:"]
    lines += [f"{stamp}   GH_TOKEN: ***", f"{stamp}   GH_REPO: acme-corp/acme-fixture"]
    lines += [f"{stamp}   {key}: {value}" for key, value in env.items()]
    lines.append(f"{stamp} ##[endgroup]")
    return lines


def synthetic_recording(cron=TARGET["cron"]):
    stamp = "2026-12-03T06:37:04.3151932Z"
    dispatch_log = "\n".join(
        [
            *_log(
                stamp,
                ["set -euo pipefail", "  SCHEDULE: 15 0 * * *"],
                {"EVENT_NAME": "schedule", "SCHEDULE": cron, "INPUT_REF": "", "INPUT_NIGHTLY": ""},
            ),
            *_log(stamp, ["set -euo pipefail"], {"TARGET_REF": "main", "NIGHTLY": "true"}),
        ]
    )
    verify_log = "\n".join(_log(stamp, ["python3 - <<'PY'"], {"CI_RUN_ID": "802"}))
    window = {"started_at": "2026-12-03T06:37:01Z", "completed_at": "2026-12-03T06:37:11Z"}

    def job(job_id, name, conclusion, steps, run_id=801, **times):
        return {
            "id": job_id,
            "run_id": run_id,
            "run_attempt": 1,
            "name": name,
            "status": "completed",
            "conclusion": conclusion,
            "head_sha": FIXTURE_HEAD,
            "started_at": times.get("started_at", "2026-12-03T06:36:50Z"),
            "completed_at": times.get("completed_at", "2026-12-03T06:37:00Z"),
            "steps": [
                {"number": number, "name": step, "status": "completed", "conclusion": result}
                for number, (step, result) in enumerate(steps, 1)
            ],
        }

    run = {"repository": REPOSITORY, "head_branch": "main", "status": "completed"}
    wrapper_jobs = [
        job(
            810,
            "Check the schedule window",
            "success",
            [("Compare the window with the clock", "success")],
        ),
        job(
            811,
            "Dispatch scheduled kind CI",
            "success",
            [("Select the target ref", "success"), ("Dispatch the CI workflow", "success")],
            **window,
        ),
        job(
            812,
            "Verify scheduled kind CI",
            "failure",
            [("Wait for the dispatched CI result", "failure")],
            started_at="2026-12-03T06:37:14Z",
            completed_at="2026-12-03T06:41:00Z",
        ),
    ]
    ui_steps = [
        ("Set up job", "success"),
        ("Run actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "success"),
        ("Install dependencies", "success"),
        ("Lint", "success"),
        ("Unit tests (vitest)", "failure"),
        ("Build", "skipped"),
        ("E2E (Playwright, stackless)", "skipped"),
        ("Post Run actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "success"),
        ("Complete job", "success"),
    ]
    child = {
        **run,
        "id": 802,
        "workflow_id": 712,
        "name": "CI",
        "display_title": "CI",
        "event": "workflow_dispatch",
        "actor": {"login": "github-actions[bot]", "type": "Bot"},
        "run_attempt": 1,
        "conclusion": "failure",
        "head_sha": FIXTURE_HEAD,
        "created_at": "2026-12-03T06:37:08Z",
    }

    def annotation(title, line):
        return {
            "path": "tests/conversion.test.js",
            "start_line": line,
            "end_line": line,
            "annotation_level": "failure",
            "title": title,
            "message": "AssertionError: expected values to be strictly equal",
        }

    exchanges = [
        (
            "/actions/runs/801",
            {
                **run,
                "id": 801,
                "workflow_id": 711,
                "event": "schedule",
                "run_attempt": 1,
                "conclusion": "failure",
                "head_sha": FIXTURE_HEAD,
                "created_at": "2026-12-03T06:36:40Z",
            },
        ),
        (
            "/actions/runs/801/attempts/1/jobs?per_page=30&page=1",
            {"total_count": len(wrapper_jobs), "jobs": wrapper_jobs},
        ),
        ("/actions/runs/802", child),
        (
            "/actions/runs/802/attempts/1/jobs?per_page=30&page=1",
            {"total_count": 1, "jobs": [job(901, JOB, "failure", ui_steps, run_id=802)]},
        ),
        (
            "/check-runs/901/annotations?per_page=100&page=1",
            [
                annotation(ASSERTION, 5),
                annotation(SHARED_ASSERTION, 9),
                {
                    "path": ".github",
                    "start_line": 1,
                    "end_line": 1,
                    "annotation_level": "failure",
                    "title": "",
                    "message": "Process completed with exit code 1.",
                },
            ],
        ),
        (
            "/actions/workflows/712/runs?branch=main&status=completed&per_page=20",
            {"total_count": 1, "workflow_runs": [child]},
        ),
    ]
    recorded = [
        {"method": "GET", "url": url, "status": 200, "json": body} for url, body in exchanges
    ]
    for job_id, name, text in ((811, "dispatch", dispatch_log), (812, "verify", verify_log)):
        blob = LOG_BLOB.format(name)
        recorded += [
            {
                "method": "GET",
                "url": f"/actions/jobs/{job_id}/logs",
                "status": 303,
                "headers": {"location": blob},
            },
            {"method": "GET", "url": blob, "status": 200, "text": text},
        ]
    return {
        "source": {
            "workflow_id": 711,
            "cron": cron,
            "target_ref": "main",
            "child_workflow_id": 712,
            "job": JOB,
            "test_step": "Unit tests (vitest)",
        },
        "repository": {"kind": "github", "host": "github.com", "project_id": "701"},
        "exchanges": recorded,
        "required_checks": [JOB, "Lint"],
    }


def fixture_recording():
    """The scripted target and recording, from FIXTURE_RECORDING when set."""
    if FIXTURE_RECORDING is None:
        return dict(TARGET), synthetic_recording()
    recorded = json.loads(FIXTURE_RECORDING.read_text())
    return recorded.pop("target"), recorded


@pytest.fixture
def candidate() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def run_phase(
    tmp_path, candidate, phase, recording=None, case=None, target=None, overrides=None
):
    if recording is None:
        target, recording = fixture_recording()
    sources = tmp_path / "recording.json"
    sources.write_text(json.dumps(recording))
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps({
            "mode": "scripted",
            "recording": str(sources),
            "fixture": target or TARGET,
            **(overrides or {}),
        })
    )
    evidence = tmp_path / "evidence"
    completed = subprocess.run(
        [
            sys.executable,
            "tools/factory-e2e/proactive_ci.py",
            phase,
            "--config",
            str(config),
            "--candidate",
            candidate,
            "--evidence-dir",
            str(evidence),
            *(["--case", case] if case is not None else []),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    observation = json.loads(completed.stdout)
    assert json.loads((evidence / f"{phase}.json").read_text()) == observation
    return completed.returncode, observation


# Scripted judgment: the recording replays through the production resolver
# (apps/api/src/curie_api/forges/github/scheduled_runs.py) at the HTTP boundary.


def test_scripted_smoke_admits_the_seeded_assertion(tmp_path, candidate):
    target, _recording = fixture_recording()
    status, observed = run_phase(tmp_path, candidate, "smoke")
    assert status == 0, observed
    assert observed["scope"] == "scripted_scheduled_observation"
    assert observed["candidate_sha"] == candidate
    assert observed["wrapper_id"] == target["wrapper_run_id"]
    assert observed["cron"] == target["cron"]
    assert observed["target_ref"] == target["ref"]
    assert observed["fixture_head_sha"] == target["head_sha"]
    assert observed["job"] == target["job"]
    assert observed["assertion"] == target["assertion"]
    assert observed["work_item_key"].startswith("scheduled-ci:v1:")
    assert target["assertion"] in observed["admitted_assertions"]


def _edit_log(recording, name, old, new):
    blob = LOG_BLOB.format(name)
    for exchange in recording["exchanges"]:
        if exchange["url"] == blob:
            assert old in exchange["text"]
            exchange["text"] = exchange["text"].replace(old, new)


def _edit_json(recording, url, edit):
    for exchange in recording["exchanges"]:
        if exchange["url"] == url:
            edit(exchange["json"])


@pytest.mark.parametrize(
    ("edit", "reason"),
    [
        (
            lambda r: _edit_json(
                r, "/actions/runs/801", lambda run: run.update(event="workflow_dispatch")
            ),
            "scheduled_exclusion_not_scheduled",
        ),
        (
            lambda r: _edit_json(r, "/actions/runs/801", lambda run: run.update(run_attempt=2)),
            "scheduled_exclusion_wrapper_rerun",
        ),
        (
            lambda r: _edit_log(
                r, "dispatch", "SCHEDULE: 7,22,37,52 * * * *", "SCHEDULE: 15 0 * * *"
            ),
            "scheduled_exclusion_cron_not_selected",
        ),
        (
            lambda r: _edit_json(
                r,
                "/check-runs/901/annotations?per_page=100&page=1",
                lambda rows: rows.__setitem__(slice(0, 2), []),
            ),
            "scheduled_exclusion_no_assertion",
        ),
        (
            lambda r: _edit_json(
                r,
                "/actions/runs/801",
                lambda run: run.update(status="in_progress", conclusion=None),
            ),
            "wrapper_pending",
        ),
        (
            lambda r: r["exchanges"].pop(),
            "recording_request_unmatched",
        ),
        (
            lambda r: r.update(required_checks=["Lint"]),
            "required_check_not_bound",
        ),
    ],
    ids=["manual", "rerun", "other-cron", "untitled", "wrapper-pending", "unrecorded", "unbound"],
)
def test_scripted_smoke_refuses_what_the_resolver_excludes(tmp_path, candidate, edit, reason):
    recording = copy.deepcopy(synthetic_recording())
    edit(recording)
    status, observed = run_phase(tmp_path, candidate, "smoke", recording, target=TARGET)
    assert status == 1
    assert observed["reason"] == reason


def test_scripted_smoke_refuses_the_recorded_manual_dispatch(tmp_path, candidate):
    recorded = json.loads(
        (
            ROOT / "apps/api/tests/fixtures/scheduled_nightly/fixture-manual-dispatch.json"
        ).read_text()
    )
    run = recorded["exchanges"][0]["json"]
    target = {
        "repository": recorded["repository"]["path"],
        "repository_id": int(recorded["repository"]["project_id"]),
        "ref": "main",
        "head_sha": run["head_sha"],
        "wrapper_workflow_id": recorded["source"]["workflow"]["workflow_id"],
        "child_workflow_id": recorded["source"]["child_workflow_id"],
        "cron": recorded["source"]["cron"],
        "job": JOB,
        "test_step": recorded["source"]["test_step"],
        "assertion": ASSERTION,
        "wrapper_run_id": run["id"],
    }
    recording = {"exchanges": recorded["exchanges"], "required_checks": [JOB]}
    status, observed = run_phase(tmp_path, candidate, "smoke", recording, target=target)
    assert status == 1
    assert observed["reason"] == "scheduled_exclusion_not_scheduled"


# Pure judgment over the resolver's result types.


def _admission(assertion=ASSERTION, **changes):
    from curie_api.factory_autonomy import ChildRun, FailingTest, ScheduledAdmission, WrapperRun
    from curie_api.forges.types import RepositoryRef

    fields = {
        "repository": RepositoryRef("github", "github.com", "701", TARGET["repository"]),
        "wrapper": WrapperRun(711, 801, 1, TARGET["cron"]),
        "target_ref": "main",
        "child": ChildRun(712, 802, 1),
        "head_sha": FIXTURE_HEAD,
        "failing_test": FailingTest(JOB, assertion),
        "work_item_key": "scheduled-ci:v1:" + assertion,
    }
    return ScheduledAdmission(**{**fields, **changes})


REQUIRED = frozenset({JOB, "Lint"})


def test_judgment_admits_the_seeded_assertion_beside_the_shared_one():
    observed = judge_fixture(
        FixtureTarget(**TARGET), REQUIRED, (_admission(), _admission(SHARED_ASSERTION))
    )
    assert observed["assertion"] == ASSERTION
    assert observed["child_id"] == 802
    assert observed["admitted_assertions"] == [ASSERTION, SHARED_ASSERTION]


@pytest.mark.parametrize(
    ("result", "reason"),
    [
        (lambda: (_admission(SHARED_ASSERTION),), "original_assertion_unadmitted"),
        (lambda: (_admission(head_sha="c" * 40),), "scheduled_admission_mismatch"),
        (lambda: (_admission(target_ref="next"),), "scheduled_admission_mismatch"),
        (lambda: (_admission(), _admission()), "scheduled_admission_duplicate"),
        (lambda: (), "scheduled_result_malformed"),
    ],
    ids=["other-test", "other-head", "other-ref", "duplicate", "empty"],
)
def test_judgment_refuses_a_wrong_admission(result, reason):
    with pytest.raises(Unverified, match=f"^{reason}$"):
        judge_fixture(FixtureTarget(**TARGET), REQUIRED, result())


@pytest.mark.parametrize("required", [frozenset(), frozenset({"UI", "Lint"})])
def test_judgment_fails_when_the_job_is_not_a_required_check(required):
    # The live observation reads the branch's required checks independently of
    # the resolver; an admission from an unbound job never passes.
    with pytest.raises(Unverified, match="^required_check_not_bound$"):
        judge_fixture(FixtureTarget(**TARGET), required, (_admission(),))


def test_judgment_reports_the_exclusion_reason():
    from curie_api.factory_autonomy import ScheduledExclusion
    from curie_api.forges.types import RepositoryRef

    exclusion = ScheduledExclusion(
        RepositoryRef("github", "github.com", "701", TARGET["repository"]), 801, "already_fixed"
    )
    with pytest.raises(Unverified, match="^scheduled_exclusion_already_fixed$"):
        judge_fixture(FixtureTarget(**TARGET), REQUIRED, exclusion)


# Structure: the fixture workflows mirror the real nightly. Each assertion names
# the fixture edit that breaks it.


def _workflow(path):
    return yaml.safe_load(path.read_text())


def _steps(job):
    return {step["name"]: step for step in job["steps"] if "name" in step}


def test_wrapper_mirrors_the_real_job_and_step_names_and_env_keys():
    fixture, real = _workflow(FIXTURE / "nightly.yml"), _workflow(REAL_WRAPPER)
    for job_id in ("dispatch", "verify"):
        ours, theirs = fixture["jobs"][job_id], real["jobs"][job_id]
        # Renaming either job, in either file, breaks this.
        assert ours["name"] == theirs["name"]
        # Renaming, adding or reordering a step breaks this.
        assert [s.get("name") for s in ours["steps"]] == [s.get("name") for s in theirs["steps"]]
        # Adding or dropping a job env key (echoed in every step) breaks this.
        assert set(ours.get("env", {})) == set(theirs.get("env", {}))
        # Adding or dropping a step env key breaks this.
        for mine, real_step in zip(ours["steps"], theirs["steps"], strict=True):
            assert set(mine.get("env", {})) == set(real_step.get("env", {})), mine["name"]
    assert fixture["jobs"]["dispatch"]["outputs"] == real["jobs"]["dispatch"]["outputs"]
    assert fixture["jobs"]["verify"]["needs"] == "dispatch"
    # Changing the dispatch inputs (ref choice, nightly boolean) breaks this.
    assert fixture[True]["workflow_dispatch"] == real[True]["workflow_dispatch"]
    # Adding a run-name breaks this.
    assert "run-name" not in fixture and "run-name" not in real
    # A report job is optional; the fixture writes nothing.
    assert set(fixture["jobs"]) == {"window", "dispatch", "verify"}


def test_wrapper_dispatches_only_the_nightly_input_like_the_real_wrapper():
    ours = _steps(_workflow(FIXTURE / "nightly.yml")["jobs"]["dispatch"])[
        "Dispatch the CI workflow"
    ]
    theirs = _steps(_workflow(REAL_WRAPPER)["jobs"]["dispatch"])["Dispatch the CI workflow"]
    # Any edit of the dispatch script other than the child file name breaks this.
    assert ours["run"] == theirs["run"].replace("/ci.yaml/", "/ui.yml/")
    # Sending another input (a wrapper id, an attempt) breaks this.
    assert re.findall(r"inputs\[(\w+)\]", ours["run"]) == ["nightly"]
    assert "return_run_details=true" in ours["run"]


def _select(script, **env):
    handle, name = tempfile.mkstemp(prefix="github-output-")
    os.close(handle)
    output = Path(name)
    try:
        completed = subprocess.run(
            ["bash", "-c", script],
            env={"PATH": os.environ["PATH"], "GITHUB_OUTPUT": str(output), **env},
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        return completed.returncode, output.read_text()
    finally:
        output.unlink()


def test_wrapper_maps_each_cron_to_a_ref_like_the_real_wrapper():
    fixture, real = _workflow(FIXTURE / "nightly.yml"), _workflow(REAL_WRAPPER)
    ours = _steps(fixture["jobs"]["dispatch"])["Select the target ref"]["run"]
    theirs = _steps(real["jobs"]["dispatch"])["Select the target ref"]["run"]
    crons = [row["cron"] for row in fixture[True]["schedule"]]
    # Adding a schedule without a counterpart, or dropping one, breaks this.
    assert sorted(crons) == sorted(CRON_COUNTERPART)
    assert set(CRON_COUNTERPART.values()) <= {row["cron"] for row in real[True]["schedule"]}
    # Mapping a fixture cron to another ref or nightly flag than its
    # counterpart (for example the selected cron to next) breaks this.
    for cron, counterpart in CRON_COUNTERPART.items():
        selected = _select(ours, EVENT_NAME="schedule", SCHEDULE=cron)
        assert selected == _select(theirs, EVENT_NAME="schedule", SCHEDULE=counterpart), cron
        assert selected[0] == 0
    assert _select(ours, EVENT_NAME="schedule", SCHEDULE=TARGET["cron"]) == (
        0,
        "ref=main\nnightly=true\n",
    )
    for ref, nightly in (("main", "true"), ("next", "false"), ("other", "true")):
        manual = {"EVENT_NAME": "workflow_dispatch", "INPUT_REF": ref, "INPUT_NIGHTLY": nightly}
        assert _select(ours, **manual) == _select(theirs, **manual)
    assert _select(ours, EVENT_NAME="schedule", SCHEDULE="1 2 * * *")[0] != 0


def _verify(script, tmp_path, conclusion):
    bin_dir = tmp_path / f"bin-{conclusion}"
    bin_dir.mkdir()
    run = json.dumps({"id": 802, "status": "completed", "conclusion": conclusion})
    gh = bin_dir / "gh"
    gh.write_text(f"#!/bin/sh\nprintf 'HTTP/2.0 200 OK\\r\\n\\r\\n%s' '{run}'\n")
    gh.chmod(0o755)
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "CI_RUN_ID": "802",
        "GH_REPO": "acme-corp/acme-fixture",
    }
    completed = subprocess.run(
        ["bash", "-c", script], env=env, capture_output=True, text=True, timeout=30, check=False
    )
    return completed.returncode


def test_verify_turns_the_wrapper_red_when_the_child_is_red(tmp_path):
    ours = _steps(_workflow(FIXTURE / "nightly.yml")["jobs"]["verify"])
    theirs = _steps(_workflow(REAL_WRAPPER)["jobs"]["verify"])
    script = ours["Wait for the dispatched CI result"]["run"]
    # Any edit of the verify script breaks this.
    assert script == theirs["Wait for the dispatched CI result"]["run"]
    # Exiting zero on a red child (a green wrapper over a red child) breaks this.
    assert _verify(script, tmp_path, "failure") != 0
    assert _verify(script, tmp_path, "cancelled") != 0
    assert _verify(script, tmp_path, "success") == 0


def test_wrapper_dispatches_on_schedule_only_inside_the_window():
    fixture = _workflow(FIXTURE / "nightly.yml")
    # Dropping the gate from the dispatch job breaks this.
    assert fixture["jobs"]["dispatch"]["needs"] == "window"
    assert fixture["jobs"]["dispatch"]["if"] == "${{ needs.window.outputs.open == 'true' }}"
    script = fixture["jobs"]["window"]["steps"][0]["run"]
    env = fixture["jobs"]["window"]["steps"][0]["env"]
    assert env["WINDOW_END"] == "${{ vars.SCHEDULE_UNTIL }}"
    # Opening the window without a future SCHEDULE_UNTIL breaks this.
    for event, window, expected in (
        ("schedule", "", "false"),
        ("schedule", "1", "false"),
        ("schedule", "not-a-time", "false"),
        ("schedule", "9999999999", "true"),
        ("workflow_dispatch", "", "true"),
    ):
        assert _select(script, EVENT_NAME=event, WINDOW_END=window) == (0, f"open={expected}\n")


def test_child_mirrors_the_real_ui_job():
    fixture, real = _workflow(FIXTURE / "ui.yml"), _workflow(REAL_CI)
    # Renaming the workflow or adding a run-name breaks this.
    assert fixture["name"] == real["name"] == "CI"
    assert "run-name" not in fixture and "run-name" not in real
    # Adding, dropping or retyping a dispatch input breaks this.
    assert fixture[True]["workflow_dispatch"] == real[True]["workflow_dispatch"]
    ours, theirs = fixture["jobs"]["ui"], real["jobs"]["ui"]
    # Renaming the job breaks this.
    assert ours["name"] == theirs["name"] == JOB
    names = [step["name"] for step in ours["steps"] if "name" in step]
    real_names = [step["name"] for step in theirs["steps"] if "name" in step]
    # Renaming a step, adding one the real job lacks, or reordering breaks this.
    assert names == [name for name in real_names if name in names]
    assert names == [
        "Install dependencies",
        "Lint",
        TARGET["test_step"],
        "Build",
        "E2E (Playwright, stackless)",
    ]


def test_child_reports_vitest_failures_only_as_annotations():
    child = _workflow(FIXTURE / "ui.yml")
    for path in (FIXTURE / "ui.yml", FIXTURE / "nightly.yml"):
        for job in _workflow(path)["jobs"].values():
            for step in job["steps"]:
                # Any artifact upload breaks this.
                assert "upload-artifact" not in step.get("uses", ""), path.name
    steps = _steps(child["jobs"]["ui"])
    # A reporter flag or output file (which drops the GitHub annotations) breaks this.
    assert steps[TARGET["test_step"]]["run"] == "npm test"
    package = json.loads((FIXTURE / "package.json").read_text())
    real_package = json.loads((ROOT / "apps/ui/package.json").read_text())
    assert package["scripts"]["test"] == real_package["scripts"]["test"] == "vitest run"
    runs = [step.get("run", "") for step in child["jobs"]["ui"]["steps"]]
    for text in ((FIXTURE / "vitest.config.js").read_text(), *runs):
        assert "--reporter" not in text and "outputFile" not in text and "reporters" not in text


def test_child_skips_build_and_e2e_after_a_vitest_failure():
    steps = _steps(_workflow(FIXTURE / "ui.yml")["jobs"]["ui"])
    # An `if` on Build or E2E (such as success() || vitest failed) breaks this.
    for name in ("Build", "E2E (Playwright, stackless)"):
        assert "if" not in steps[name]
    # continue-on-error on the test step would also let Build run.
    for step in _workflow(FIXTURE / "ui.yml")["jobs"]["ui"]["steps"]:
        assert "continue-on-error" not in step


def test_fixture_seeds_the_annotated_failure():
    tests = (FIXTURE / "tests/conversion.test.js").read_text()
    test_file, test_name = ASSERTION.split(" > ")
    # Renaming the test or its file breaks the expected annotation title.
    assert test_file == "tests/conversion.test.js"
    assert f"test('{test_name}'" in tests
    # Fixing the seeded bug breaks this.
    assert "centimeters / 10" in (FIXTURE / "src/conversion.js").read_text()


def test_downstream_cases_are_incomplete(tmp_path, candidate):
    # Settings proves itself; with no leg recordings neither admission leg is
    # proved, so every step that needs an admission fails and names both legs.
    recording = {**synthetic_recording(), "settings": SETTINGS}
    status, observed = run_phase(tmp_path, candidate, "verify", recording, case="all")
    assert status == 1
    assert observed["status"] == "fail"
    assert [row["case"] for row in observed["cases"]] == list(CASES)
    assert {leg["status"] for leg in observed["legs"].values()} == {"fail"}
    rows = {row["case"]: row for row in observed["cases"]}
    assert rows["settings"]["status"] == "pass"
    assert "admission" not in rows["settings"]
    for name in CASES[1:]:
        assert rows[name]["status"] == "fail"
        assert rows[name]["admission"] == "failed"
        assert rows[name]["failed_legs"] == [
            "leg_1_schedule_read",
            "leg_2_substituted_admission",
        ]


@pytest.mark.parametrize(
    ("case", "outcomes"),
    [
        ("repair", {
            "effective": "verified",
            "head_line_missing": "withheld",
            "base_line_missing": "withheld",
            "count_changed": "withheld",
            "head_changed": "withheld",
        }),
        ("false-success", {
            "ineffective": "withheld",
            "skipped": "withheld",
            "weakened": "withheld",
            "stale-input": "excluded",
        }),
    ],
)
def test_repair_verification_acceptance_records_the_result_of_every_control(
    tmp_path, candidate, case, outcomes
):
    result, observed = run_phase(tmp_path, candidate, "verify", synthetic_recording(), case=case)
    assert result == 0, observed
    row, = observed["cases"]
    assert row["candidate_sha"] == candidate
    rows = row["observations"]
    assert {entry["scenario"]: entry["outcome"] for entry in rows} == outcomes
    for entry in rows:
        assert entry["command"] == ["npm", "test"]
        assert entry["run_ids"]
        assert entry["actor_role"] == "factory"
        assert len(entry["fixture_head_sha"]) == 40


def test_repair_verification_reads_the_ci_report_when_a_coding_agent_runs_it(
    tmp_path, candidate, monkeypatch
):
    # Vitest 4 leaves passing files out of its default report in this environment.
    monkeypatch.setenv("AI_AGENT", "example")
    result, observed = run_phase(
        tmp_path, candidate, "verify", synthetic_recording(), case="repair"
    )
    assert result == 0, observed


def test_repair_verification_changes_the_vitest_count_with_colour(
    tmp_path, candidate, monkeypatch
):
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("FORCE_COLOR", "1")
    result, observed = run_phase(
        tmp_path, candidate, "verify", synthetic_recording(), case="repair"
    )
    assert result == 0, observed
    (row,) = observed["cases"]
    count_control = next(
        entry for entry in row["observations"] if entry["scenario"] == "count_changed"
    )
    assert (count_control["outcome"], count_control["reason"]) == (
        "withheld",
        "test_file_counts_changed",
    )


# The settings case, recorded in the shapes the factory autonomy API returns
# (apps/api/src/curie_api/schemas/factory_autonomy.py) and the browser program
# prints (tools/factory-e2e/proactive_ci_settings_browser.py). Two console
# sessions act: operator a edits the workflow, operator b the default.
def _readback(version, default, default_by, override, effective, workflow_by):
    return {
        "version": version,
        "default": {
            "level": default,
            "updated_by": None if default_by is None else {"id": "session:2", "login": default_by},
            "updated_at": None if default_by is None else "2026-12-04T00:00:00Z",
        },
        "workflows": [
            {
                "repository": {
                    "kind": "github",
                    "host": "github.com",
                    "project_id": "701",
                    "path": TARGET["repository"],
                },
                "workflow_id": TARGET["wrapper_workflow_id"],
                "override": override,
                "effective": effective,
                "enrolled_at": "2026-12-04T00:00:00Z",
                "updated_by": {"id": "session:1", "login": workflow_by},
                "updated_at": "2026-12-04T00:00:00Z",
            }
        ],
        "levels": [],
        "always_ask": "Architectural and unknown scope always ask, even at Autonomous.",
    }


def _panel(step, version, default, select, effective, changed, conflict=None):
    return {
        "step": step,
        "version": f"version {version}",
        "default": default,
        "default_changed": "Not changed yet",
        "workflow_select": select,
        "workflow_effective": effective,
        "workflow_changed": changed,
        "conflict": conflict,
    }


SETTINGS = {
    "enrolled": _readback(1, 2, None, 3, {"level": 3, "source": "override"}, "platform key"),
    "browser": {
        "status": "pass",
        "steps": [
            _panel("seeded", 1, "2", "3", "Trusted (explicit)", "platform key"),
            _panel(
                "override_reloaded",
                2,
                "2",
                "4",
                "Autonomous (explicit)",
                "settings-operator-a, now",
            ),
            _panel(
                "inherit_reloaded",
                3,
                "2",
                "inherit",
                "Guided (inherited)",
                "settings-operator-a, now",
            ),
            _panel(
                "stale_form_loaded", 3, "2", "inherit", "Guided (inherited)", "settings-operator-a"
            ),
            _panel(
                "second_session_saved",
                4,
                "3",
                "inherit",
                "Trusted (inherited)",
                "settings-operator-a",
            ),
            _panel(
                "stale_save_refused",
                4,
                "3",
                "inherit",
                "Trusted (inherited)",
                "settings-operator-a",
                conflict="This policy changed since you loaded it.",
            )
            | {
                # Shape recorded from a deployed console's stale workflow save.
                "stale_put": {
                    "status": 409,
                    "sent_expected_version": 3,
                    "code": "policy_version_conflict",
                    "current_version": 4,
                }
            },
        ],
    },
    "final": _readback(
        4,
        3,
        "settings-operator-b",
        "inherit",
        {"level": 3, "source": "default"},
        "settings-operator-a",
    ),
}


def test_scripted_settings_passes_on_the_recorded_console_round_trip(tmp_path, candidate):
    recording = {**synthetic_recording(), "settings": SETTINGS}
    status, observed = run_phase(tmp_path, candidate, "verify", recording, case="settings")
    assert status == 0
    assert observed["status"] == "pass"
    (row,) = observed["cases"]
    assert row["case"] == "settings"
    assert row["status"] == "pass"
    assert row["actor_role"] == "console_operator"
    assert row["judgments"]["stale_save"] == "refused, current value shown"
    assert row["judgments"]["versions"] == {"enrolled": 1, "final": 4}


def _step(settings, name):
    return next(row for row in settings["browser"]["steps"] if row["step"] == name)


def _stale_write_applied(settings):
    settings["final"]["workflows"][0]["override"] = 1
    settings["final"]["workflows"][0]["effective"] = {"level": 1, "source": "override"}


def _fourth_write(settings):
    settings["final"]["version"] = 5


def _no_conflict(settings):
    _step(settings, "stale_save_refused")["conflict"] = None


def _stale_value_kept(settings):
    _step(settings, "stale_save_refused")["workflow_select"] = "1"


def _stale_put_never_sent(settings):
    del _step(settings, "stale_save_refused")["stale_put"]


def _stale_put_accepted(settings):
    _step(settings, "stale_save_refused")["stale_put"]["status"] = 200


def _stale_put_sent_current_version(settings):
    _step(settings, "stale_save_refused")["stale_put"]["sent_expected_version"] = 4


def _override_lost_on_reload(settings):
    _step(settings, "override_reloaded")["workflow_effective"] = "Trusted (explicit)"


def _inherit_not_restored(settings):
    _step(settings, "inherit_reloaded")["workflow_effective"] = "Autonomous (explicit)"


def _wrong_default_actor(settings):
    settings["final"]["default"]["updated_by"]["login"] = "settings-operator-a"


def _not_seeded(settings):
    settings["enrolled"]["workflows"][0]["override"] = "inherit"


def _browser_failed(settings):
    settings["browser"] = {"status": "fail", "reason": "TimeoutError", "steps": []}


@pytest.mark.parametrize(
    ("mutate", "reason"),
    [
        (_stale_write_applied, "settings_api_stale_write_applied"),
        (_fourth_write, "settings_api_version"),
        (_no_conflict, "settings_ui_conflict_missing"),
        (_stale_value_kept, "settings_ui_conflict_select_not_current"),
        (_stale_put_never_sent, "settings_stale_put_not_refused"),
        (_stale_put_accepted, "settings_stale_put_not_refused"),
        (_stale_put_sent_current_version, "settings_stale_put_version"),
        (_override_lost_on_reload, "settings_ui_override"),
        (_inherit_not_restored, "settings_ui_inherit"),
        (_wrong_default_actor, "settings_api_default_actor"),
        (_not_seeded, "settings_pilot_seed"),
        (_browser_failed, "settings_browser_TimeoutError"),
    ],
)
def test_scripted_settings_refuses_each_unproved_step(tmp_path, candidate, mutate, reason):
    settings = copy.deepcopy(SETTINGS)
    mutate(settings)
    recording = {**synthetic_recording(), "settings": settings}
    status, observed = run_phase(tmp_path, candidate, "verify", recording, case="settings")
    assert status == 1
    (row,) = observed["cases"]
    assert row["status"] == "fail"
    assert row["reason"] == reason


def test_scripted_settings_without_observations_fails_closed(tmp_path, candidate):
    status, observed = run_phase(tmp_path, candidate, "verify", case="settings")
    assert status == 1
    (row,) = observed["cases"]
    assert row == {**row, "status": "fail", "reason": "settings_observation_unavailable"}


def test_wrong_curie_candidate_is_refused(tmp_path):
    status, observed = run_phase(tmp_path, "0" * 40, "smoke")
    assert status == 1
    assert observed["reason"] == "candidate_head_mismatch"


@pytest.mark.parametrize(
    ("authorized_candidate", "stream_only", "reason"),
    [
        (False, True, "live_slot_authorization_mismatch"),
        (True, False, "invalid_live_relay_limits"),
    ],
    ids=("wrong-candidate", "non-streaming"),
)
def test_live_rehearsal_refuses_invalid_start_config(
    tmp_path, candidate, authorized_candidate, stream_only, reason
):
    approval = tmp_path / "approval.json"
    approval.write_text(json.dumps({
        "candidate": candidate if authorized_candidate else "0" * 40,
        "repository_id": TARGET["repository_id"],
        "namespace": "test-acme-fixture",
        "issue_number": 9,
        "slot": 1,
        "model": "claude-fixture",
        "base_url": "https://example.com",
        "max_tokens": 4,
        "token_limit": 10,
    }))
    key = tmp_path / "relay-key"
    key.write_text("fixture-key")
    status, observed = run_phase(
        tmp_path, candidate, "verify", case="relay-rehearsal", overrides={
            "mode": "live",
            "sandbox_npm_egress": True,
            "install": {"namespace": "test-acme-fixture"},
            "repair": {
                "slot": 1, "issue_number": 9, "token_limit": 10,
                "route": {
                    "base_url": "https://example.com",
                    "allowed_models": ["claude-fixture"],
                    "upstream_header_refs": {"X-Api-Key": str(key)},
                    "max_tokens": 4, "stream_only": stream_only,
                },
                "authorization_ref": str(approval),
            },
        },
    )
    assert status == 1
    assert observed["reason"] == reason
    assert not (tmp_path / "evidence" / "sessions").exists()


def test_relay_config_does_not_dispatch_scheduled_repair_acceptance(tmp_path, candidate):
    status, observed = run_phase(
        tmp_path, candidate, "verify", case="repair", overrides={"mode": "live", "repair": {}},
    )
    assert status == 1
    # No relay dispatch: the repair step reports only its unproved admission.
    assert observed["status"] == "fail"
    assert observed["cases"][0]["case"] == "repair"
    assert observed["cases"][0]["admission"] == "failed"
    assert observed["cases"][0]["reason"] == "scheduled_admission_unproved"


@pytest.mark.parametrize("successor", [False, True])
def test_rehearsal_holds_worker_and_checks_publication_and_retry_history(monkeypatch, successor):
    from proactive_ci_live import _run_repair_turn

    events = []

    class Candidate:
        release = "acme-fixture"
        namespace = "test-acme-fixture"

        def kubectl(self, *args):
            if args[2] == "scale":
                events.append(args[-1])
            return ""

        def work_item_detail(self, item_id):
            assert item_id == "item"
            events.append("read")
            active = "--replicas=0" not in events
            requests = [{"sequence": 1, "status": "running", "retry_of_request_id": None}]
            if successor and not active:
                requests.append({"sequence": 2, "status": "waiting", "retry_of_request_id": "old"})
            return {
                "id": item_id,
                "state": "awaiting_approval",
                "pr": None,
                "publication": {"approval_status": "pending"},
                "requests": requests,
            }

    if successor:
        with pytest.raises(Unverified, match="rehearsal_request_history_unverified"):
            _run_repair_turn(Candidate(), "item")
    else:
        assert _run_repair_turn(Candidate(), "item") == {
            "request_status": "running",
            "publication_approval_pending": True,
        }
    assert events == ["--replicas=1", "read", "--replicas=0", "read"]


def test_candidate_uses_unique_configured_priority_classes():
    from proactive_ci_live import _priority_names, _priority_values

    names = _priority_names({"install": {"priority_classes": ["acme-platform", "acme-sandbox"]}})
    values = {
        "priorityClasses": {
            kind: {"create": False, "name": name}
            for kind, name in zip(("platform", "sandbox"), names, strict=True)
        }
    }
    applied = _priority_values(values)
    assert applied["priorityClasses"] == {
        "platform": {"create": True, "name": "acme-platform"},
        "sandbox": {"create": True, "name": "acme-sandbox"},
    }


@pytest.mark.parametrize("reserved", ["curie-platform", "curie-sandbox"])
def test_candidate_refuses_shared_priority_class_names(reserved):
    from proactive_ci_live import _priority_names

    with pytest.raises(Unverified, match="invalid_candidate_priority_classes"):
        _priority_names({"install": {"priority_classes": ["acme-fixture", reserved]}})


def test_candidate_cleanup_refuses_to_delete_another_releases_priority_class():
    from proactive_ci_live import _delete_priorities

    calls = []

    class SharedCluster:
        namespace = "test-acme-fixture"
        release = "acme-fixture"

        def kubectl(self, *args):
            calls.append(args)
            return json.dumps(
                {
                    "metadata": {
                        "name": args[2],
                        "annotations": {
                            "meta.helm.sh/release-name": "acme-shared",
                            "meta.helm.sh/release-namespace": "acme-shared",
                        },
                    }
                }
            )

    with pytest.raises(Unverified, match="candidate_priority_class_owner_mismatch"):
        _delete_priorities(SharedCluster(), ["acme-platform"])
    assert calls == [("get", "priorityclass", "acme-platform", "--ignore-not-found", "-o", "json")]


@pytest.mark.parametrize("in_progress", [False, True])
def test_cleanup_ignores_completed_history_and_still_cleans_candidate(
    tmp_path,
    monkeypatch,
    in_progress,
):
    import proactive_ci_live as live

    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    manifest = tmp_path / "restore.json"
    manifest.write_text(
        json.dumps(
            {
                "repository": TARGET["repository"],
                "repository_id": TARGET["repository_id"],
                "created": True,
                "plan": {
                    "workflow": ".github/workflows/nightly.yml",
                    "window_variable": "SCHEDULE_UNTIL",
                },
                "default_branch": TARGET["ref"],
                "seed_head": FIXTURE_HEAD,
            }
        )
    )
    config = {
        "fixture_cleanup_manifest": str(manifest),
        "fixture": TARGET,
        "github": {"admin_login": "acme-admin"},
        "install": {"priority_classes": ["acme-platform", "acme-sandbox"]},
    }
    workflow_state = "active"
    variable_present = True

    def github(method, path):
        nonlocal workflow_state, variable_present
        if path == "/user":
            return {"id": 92, "login": "acme-admin"}
        if path == repo:
            return {
                "id": TARGET["repository_id"],
                "owner": {"id": 92},
                "permissions": {"admin": True},
            }
        if path == wrapper:
            return {"path": ".github/workflows/nightly.yml", "state": workflow_state}
        if path == wrapper + "/disable" and method == "PUT":
            workflow_state = "disabled_manually"
            return None
        if path == repo + "/actions/variables/SCHEDULE_UNTIL":
            if method == "DELETE":
                variable_present = False
            return {"value": "1"} if variable_present else None
        if path.startswith(repo + "/actions/workflows/") and "/runs?" in path:
            if "status=" not in path:
                return {"total_count": 300, "workflow_runs": [{"status": "completed"}] * 100}
            pending = in_progress and "status=in_progress" in path
            return {
                "total_count": int(pending),
                "workflow_runs": [{"status": "in_progress"}] if pending else [],
            }
        if path == f"{repo}/git/ref/heads/{TARGET['ref']}":
            return {"object": {"sha": FIXTURE_HEAD}}
        raise AssertionError((method, path))

    namespaces_checked = []
    workspace = tmp_path / "work"
    workspace.mkdir()

    class CandidateCluster:
        namespace = "test-acme-fixture"
        workdir = workspace

        def publication_namespace(self):
            return self.namespace + "-publication"

        def _namespace_absent(self, name):
            namespaces_checked.append(name)
            return True

        def kubectl(self, *args):
            assert args[:2] == ("get", "priorityclass")
            return ""

    monkeypatch.setattr(live, "_admin", github)
    monkeypatch.setattr(live, "_candidate", lambda *_args: CandidateCluster())
    if in_progress:
        with pytest.raises(Unverified, match="fixture_runs_pending"):
            live.clean_fixture(config, "a" * 40, tmp_path)
    else:
        assert live.clean_fixture(config, "a" * 40, tmp_path)["status"] == "pass"
    assert workflow_state == "disabled_manually"
    assert not variable_present
    assert namespaces_checked == ["test-acme-fixture", "test-acme-fixture-publication"]
    assert not workspace.exists()


def test_candidate_after_interrupted_install_removes_only_its_annotated_crd(monkeypatch):
    import factory_e2e as fe
    from proactive_ci_live import Candidate

    candidate = Candidate.__new__(Candidate)
    candidate.namespace = "test-acme-fixture"
    candidate.release = "acme-fixture"
    candidate.run_id = "000000000001"
    candidate.created_crds = []
    crds = {"owned.example.com": candidate.run_id, "foreign.example.com": "000000000002"}

    def kubectl(*args):
        if args[:2] == ("get", "namespace"):
            return ""
        if args == ("get", "crd", "-l", fe.OWNER_LABEL, "-o", "json"):
            return json.dumps(
                {
                    "items": [
                        {"metadata": {"name": name, "annotations": {fe.RUN_ANNOTATION: owner}}}
                        for name, owner in crds.items()
                    ],
                }
            )
        if args[:2] == ("delete", "crd"):
            del crds[args[2]]
            return ""
        if args[:2] == ("get", "crd"):
            return args[2] if args[2] in crds else ""
        assert args[:2] == ("get", "clusterroles,clusterrolebindings,priorityclasses")
        return '{"items":[]}'

    monkeypatch.setattr(candidate, "kubectl", kubectl)
    assert candidate.delete_namespaces()["verified_absent"]
    assert list(crds) == ["foreign.example.com"]


@pytest.mark.parametrize(
    ("browser", "allowed"),
    [
        ({"console_address": "127.0.0.1"}, True),
        ({"console_address": "::1"}, True),
        ({"console_address": "localhost"}, True),
        ({"console_address": "192.0.2.10"}, False),
        ({"console_address": "192.0.2.10", "console_network": "plain"}, False),
        ({"console_address": "192.0.2.10", "console_network": "encrypted"}, True),
        ({}, False),
    ],
)
def test_the_console_path_is_loopback_or_declared_encrypted(browser, allowed):
    assert console_path_allowed(browser) is allowed


def test_a_failed_launcher_cannot_pass_on_printed_observations():
    passing = json.dumps({"status": "pass", "steps": []})
    with pytest.raises(Unverified, match="settings_browser_exit_3"):
        browser_observations("noise\n" + passing + "\n", 3)
    assert browser_observations(passing, 0)["status"] == "pass"
    # A failing run keeps its own observations, so the judge names its step.
    failed = json.dumps({"status": "fail", "reason": "TimeoutError"})
    assert browser_observations(failed, 1)["reason"] == "TimeoutError"
    with pytest.raises(Unverified, match="settings_browser_output_unavailable"):
        browser_observations("no json here", 0)


def test_seed_fixture_admits_only_the_failed_assertion_and_classifies_its_repair(tmp_path):
    from proactive_ci_verification import scripted_seeds
    from test_proactive_ci_legs import SCHEDULED

    recording = read_object(SCHEDULED)
    target = FixtureTarget(**recording["target"])
    recording["required_checks"] = [JOB]
    rows = asyncio.run(scripted_seeds(tmp_path / "repo", target, recording))
    assert [
        (row["seed"], row["scope"], row["required_level"], row["changed_paths"]) for row in rows
    ] == [
        ("service", "service_structure", 3, ["src/conversion.js", "src/scale.js"]),
        ("github-once", "shared_contract", 4, ["shared/units.js"]),
        ("slack-always", "shared_contract", 4, ["shared/units.js"]),
        ("raised-level", "shared_contract", 4, ["shared/units.js"]),
        ("unknown", "unknown", None, ["label.js"]),
    ]
    assert len({row["fixture_head_sha"] for row in rows}) == 5
    assert len({row["assertion"].split(" > ")[0] for row in rows}) == 5
    assert all(row["admitted_assertions"] == [row["assertion"]] for row in rows)


def test_seed_boundaries_are_read_by_the_production_classifier():
    async def read(path):
        file = FIXTURE / path
        return file.read_text() if file.is_file() else None

    catalog = asyncio.run(load_catalog(read))
    assert (
        classify_changes(
            catalog,
            [ChangedPath("src/conversion.js", "modified"), ChangedPath("src/scale.js", "added")],
        ).required
        == 3
    )
    assert classify_changes(catalog, [ChangedPath("shared/units.js", "modified")]).required == 4
    outside = classify_changes(catalog, [ChangedPath("label.js", "modified")])
    assert (outside.category, outside.required) == ("unknown", None)


def test_matrix_dispatches_every_case_with_passing_admission(monkeypatch, tmp_path):
    import proactive_ci
    import proactive_ci_verification
    from proactive_ci_admission import SUBSTITUTED_TRIGGER

    monkeypatch.setitem(sys.modules, "proactive_ci_scope", None)

    monkeypatch.setattr(
        proactive_ci, "_verify_settings", lambda *_: {"status": "pass", "case": "settings"}
    )
    monkeypatch.setattr(
        proactive_ci,
        "run_leg",
        lambda *_: {
            "status": "pass",
            "trigger": SUBSTITUTED_TRIGGER,
            "original_event": "workflow_dispatch",
        },
    )
    visited = []

    def verification(mode, config, candidate, evidence, name):
        visited.append(name)
        return {"status": "pass", "case": name, "observations": ["exact_head"]}

    monkeypatch.setattr(proactive_ci_verification, "verification_case", verification)
    report = proactive_ci.verify("scripted", "c" * 40, {}, tmp_path, "all")
    assert visited == ["repair", "false-success"]
    cases = {row["case"]: row for row in report["cases"]}
    assert cases["repair"]["observations"] == ["exact_head"]
    assert cases["false-success"]["observations"] == ["exact_head"]
    for name in ("scope", "unknown"):
        assert cases[name]["reason"] == "scope_publication_judge_unavailable"


def test_matrix_dispatched_scope_judges_use_the_same_candidate(monkeypatch, tmp_path):
    from types import ModuleType

    import proactive_ci
    import proactive_ci_cases
    import proactive_ci_verification
    from proactive_ci_admission import GENUINE_TRIGGER

    monkeypatch.setattr(
        proactive_ci,
        "run_leg",
        lambda *_: {"status": "pass", "trigger": GENUINE_TRIGGER, "original_event": "schedule"},
    )
    monkeypatch.setattr(
        proactive_ci,
        "_verify_settings",
        lambda *_: {"status": "pass", "case": "settings"},
    )
    monkeypatch.setattr(
        proactive_ci_verification, "verification_case", lambda *_: {"status": "pass"}
    )
    monkeypatch.setattr(
        proactive_ci_cases,
        "scripted_cases",
        lambda names, *_: dict.fromkeys(
            (name for name in names if name in proactive_ci_cases.PROBES), {"status": "pass"}
        ),
    )
    scope = ModuleType("proactive_ci_scope")
    seen = {}

    def judge(mode, _config, candidate, evidence, name):
        seen[name] = mode, candidate, evidence
        return {"status": "fail" if name == "unknown" else "pass"}

    scope.scope_case = judge
    monkeypatch.setitem(sys.modules, scope.__name__, scope)
    report = proactive_ci.verify("scripted", "c" * 40, {}, tmp_path, "all")
    assert seen == {name: ("scripted", "c" * 40, tmp_path) for name in ("scope", "unknown")}
    assert report["status"] == "fail"
    assert [row["case"] for row in report["cases"] if row["status"] == "fail"] == ["unknown"]


@pytest.mark.parametrize(
    "removed",
    [
        None,
        "settings",
        "nightly",
        "repair",
        "github-once",
        "slack-always",
        "duplicate",
        "exclusions",
        "false-success",
        "permissions",
    ],
)
def test_matrix_refuses_a_missing_observation(tmp_path, monkeypatch, removed):
    import proactive_ci
    import proactive_ci_cases
    import proactive_ci_verification
    from proactive_ci_observation import write_observation
    from test_proactive_ci_legs import passing_inputs

    leg_recordings = passing_inputs(tmp_path)
    recording = synthetic_recording()
    if removed != "settings":
        recording["settings"] = SETTINGS
    recording_path = tmp_path / "recording.json"
    write_observation(recording_path, recording)
    config = {
        "mode": "scripted",
        "fixture": TARGET,
        "leg_recordings": leg_recordings,
        "recording": str(recording_path),
    }
    monkeypatch.setitem(sys.modules, "proactive_ci_scope", None)
    original = proactive_ci_verification.verification_case

    def verify(mode, config, candidate, evidence, name):
        if name == removed:
            return original(
                mode,
                {**config, "recording": str(tmp_path / "absent.json")},
                candidate,
                evidence,
                name,
            )
        return {
            "status": "pass",
            "observations": [{"scenario": "effective", "outcome": "verified"}],
        }

    monkeypatch.setattr(proactive_ci_verification, "verification_case", verify)
    real_subprocess = subprocess.run

    def witnesses(command, **kwargs):
        if "pytest" not in command:
            return real_subprocess(command, **kwargs)
        probes = set().union(*proactive_ci_cases.PROBES.values())
        if removed in proactive_ci_cases.PROBES:
            probes.remove(proactive_ci_cases.PROBES[removed][0])
        root = ElementTree.Element("testsuite")
        for module, name in probes:
            ElementTree.SubElement(
                root, "testcase", name=name, classname=f"apps.api.tests.{module}"
            )
        ElementTree.ElementTree(root).write(Path(command[-1]))
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(proactive_ci_cases.subprocess, "run", witnesses)
    report = proactive_ci.verify("scripted", "c" * 40, config, tmp_path, "all")
    cases = {row["case"]: row for row in report["cases"]}
    assert cases["scope"]["status"] == "pending"
    assert cases["unknown"]["status"] == "pending"
    if removed is None:
        assert report["status"] == "pass"
        assert sum(row["status"] == "pass" for row in cases.values()) == 9
        return
    assert report["status"] == "fail"
    assert cases[removed]["status"] == "fail"
    assert cases["settings" if removed != "settings" else "repair"]["status"] == "pass"


def test_scheduled_repair_checks_name_the_missing_actions_write_permission():
    from types import SimpleNamespace

    import factory_e2e as fe
    import proactive_ci_live as live

    granted = {"checks": "read", "statuses": "read", "actions": "read"}
    candidate = SimpleNamespace(
        config=SimpleNamespace(installation_id=1),
        as_app=lambda method, path, body=None: (200, {"permissions": granted}),
    )
    candidate.check_app = lambda **kwargs: fe.Preflight.check_app(candidate, **kwargs)
    # The operator-facing code names the permission to raise, not a generic
    # identity failure.
    with pytest.raises(Unverified, match="fixture_app_actions_write_missing"):
        live._checks(candidate, {}, None)
    granted.pop("statuses")
    granted["actions"] = "write"
    with pytest.raises(Unverified, match="fixture_app_ci_permission_missing"):
        live._checks(candidate, {}, None)


class _EnrollmentCandidate:
    """A candidate whose API records enrollment writes instead of calling a server."""

    def __init__(self, bundle_dir: Path) -> None:
        from types import SimpleNamespace

        self.config = SimpleNamespace(bundle_dir=bundle_dir)
        self.evidence = {"agent_id": "agent"}
        self.api_key = "key"
        self.calls: list[tuple[str, str, object]] = []
        self.enrollments: dict[int, dict] = {}

    def api(self, method, path, *, headers, body=None):
        assert headers == {"X-API-Key": "key"}
        self.calls.append((method, path, body))
        if method == "POST":
            assert path == "/agents/agent/factory-autonomy/workflows"
            row = {
                "workflow_id": body["workflow_id"],
                "effective": {"level": 3, "source": "override"},
            }
            self.enrollments[body["workflow_id"]] = row
            return 201, {}
        assert path == "/agents/agent/factory-autonomy"
        return 200, {"workflows": list(self.enrollments.values())}


def _declared_bundle(tmp_path: Path) -> Path:
    from proactive_ci_bundle import DECLARATION

    bundle = tmp_path / "declared-bundle"
    checks = bundle / "verification" / "checks.json"
    checks.parent.mkdir(parents=True)
    checks.write_text(json.dumps(DECLARATION))
    return bundle


def test_enrollment_declaration_missing_refuses_before_enrollment(tmp_path):
    from proactive_ci_live import _enroll

    bundle = tmp_path / "no-declaration"
    bundle.mkdir()
    candidate = _EnrollmentCandidate(bundle)
    with pytest.raises(Unverified, match="^verification_declaration_missing$"):
        _enroll(candidate, FixtureTarget(**TARGET))
    assert candidate.calls == []
    assert candidate.enrollments == {}


@pytest.mark.parametrize(
    "damage",
    [
        "directory",
        "malformed-json",
        "invalid-declaration",
        "empty-checks",
        "omitted-checks",
        "deeply-nested",
        "permission-metadata",
        "permission-open",
    ],
)
def test_enrollment_declaration_unreadable_refuses_before_enrollment(
    tmp_path, monkeypatch, damage
):
    from proactive_ci_bundle import DECLARATION
    from proactive_ci_live import _enroll

    bundle = tmp_path / damage
    checks = bundle / "verification" / "checks.json"
    if damage == "directory":
        checks.mkdir(parents=True)
    else:
        checks.parent.mkdir(parents=True)
        if damage == "malformed-json":
            checks.write_text("{not json")
        elif damage == "invalid-declaration":
            checks.write_text('{"checks": [{}]}')
        elif damage == "empty-checks":
            checks.write_text('{"checks": []}')
        elif damage == "omitted-checks":
            checks.write_text('{"lockfile_installs": true}')
        elif damage == "deeply-nested":
            checks.write_text("[" * 10000 + "]" * 10000)
        else:
            checks.write_text(json.dumps(DECLARATION))
        if damage == "permission-metadata":
            real_exists = Path.exists

            def denied_exists(self, _checks=checks, _real=real_exists):
                if self == _checks:
                    raise PermissionError("metadata denied")
                return _real(self)

            monkeypatch.setattr(Path, "exists", denied_exists)
        elif damage == "permission-open":
            real_open = Path.open

            def denied_open(self, *args, _checks=checks, _real=real_open, **kwargs):
                if self == _checks:
                    raise PermissionError("open denied")
                return _real(self, *args, **kwargs)

            monkeypatch.setattr(Path, "open", denied_open)
    candidate = _EnrollmentCandidate(bundle)
    with pytest.raises(Unverified, match="^verification_declaration_missing$"):
        _enroll(candidate, FixtureTarget(**TARGET))
    assert candidate.calls == []
    assert candidate.enrollments == {}


@pytest.mark.parametrize("case", ["missing", "unreadable"])
def test_scheduled_install_declaration_unreadable_refuses_before_deployment(
    tmp_path, monkeypatch, case
):
    from dataclasses import dataclass

    import proactive_ci_live as live

    @dataclass
    class Config:
        model: str = "fixture-model"
        model_base_url: str | None = None
        model_api_key: str | None = None
        bundle_dir: Path = ROOT / "examples" / "dark-factory"

    class Candidate:
        def __init__(self) -> None:
            self.config = Config()
            self.workdir = tmp_path
            self.calls: list[str] = []

        def default_branch_head(self) -> str:
            return TARGET["head_sha"]

        def install(self, **kwargs) -> None:
            self.calls.append("install")

        def port_forward(self) -> None:
            self.calls.append("port_forward")

        def bind_agent(self, **kwargs) -> None:
            self.calls.append("bind_agent")

    candidate = Candidate()
    monkeypatch.setattr(live, "_relay_pod", lambda *args: "192.0.2.1")
    monkeypatch.setattr(live, "_enroll", lambda *args: candidate.calls.append("enroll"))
    config: dict = {}
    if case == "missing":
        config["verification_declaration"] = False
    else:
        bundle = tmp_path / "unreadable-bundle"
        (bundle / "verification" / "checks.json").mkdir(parents=True)
        monkeypatch.setattr(live, "verified_bundle", lambda *args: bundle)
    with pytest.raises(Unverified, match="^verification_declaration_missing$"):
        live._install_scheduled(candidate, config, FixtureTarget(**TARGET), None, False)
    assert candidate.calls == []


def test_enrollment_declared_enrolls_and_missing_is_refused(tmp_path):
    from proactive_ci_live import _enroll

    target = FixtureTarget(**TARGET)
    absent = tmp_path / "absent"
    absent.mkdir()
    refused = _EnrollmentCandidate(absent)
    with pytest.raises(Unverified, match="^verification_declaration_missing$"):
        _enroll(refused, target)
    assert refused.calls == []
    assert refused.enrollments == {}

    candidate = _EnrollmentCandidate(_declared_bundle(tmp_path))
    row = _enroll(candidate, target)
    assert row == {
        "workflow_id": target.wrapper_workflow_id,
        "effective": {"level": 3, "source": "override"},
    }
    assert candidate.enrollments[target.wrapper_workflow_id] == row
    method, path, body = candidate.calls[0]
    assert (method, path) == ("POST", "/agents/agent/factory-autonomy/workflows")
    assert body["workflow_id"] == target.wrapper_workflow_id
    assert body["repository"]["project_id"] == str(target.repository_id)
    assert [call[:2] for call in candidate.calls] == [
        ("POST", "/agents/agent/factory-autonomy/workflows"),
        ("GET", "/agents/agent/factory-autonomy"),
    ]


@contextmanager
def _isolated_enrollment_api():
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    calls: list[tuple[str, str, object]] = []
    records: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            return

        def _reply(self, status: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length)) if length else None
            calls.append(("POST", self.path, body))
            if self.path != "/agents/agent/factory-autonomy/workflows":
                self._reply(404, {})
                return
            assert self.headers.get("X-API-Key") == "key"
            row = {"workflow_id": body["workflow_id"], "effective": {"level": 3}}
            records.append(row)
            self._reply(201, {})

        def do_GET(self):
            calls.append(("GET", self.path, None))
            if self.path == "/agents/agent/factory-autonomy":
                self._reply(200, {"workflows": records})
                return
            self._reply(404, {})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", calls, records
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def _enrollment_preflight(tmp_path: Path, url: str, bundle_dir: Path):
    from dataclasses import dataclass

    import factory_e2e as fe

    @dataclass
    class Config:
        kube_context: str
        bundle_dir: Path
        model_api_key: str | None = None

    candidate = fe.Preflight(
        Config("test", bundle_dir),
        repo_root=ROOT,
        candidate="c" * 40,
        namespace="test-enrollment",
        evidence_path=tmp_path / "evidence.json",
        admission_timeout=1,
    )
    candidate.api_url = url
    candidate.api_key = "key"
    candidate.evidence["agent_id"] = "agent"
    return candidate


def test_enrollment_refusal_and_readback_against_an_isolated_api(tmp_path):
    import proactive_ci_live as live

    target = FixtureTarget(**TARGET)
    with _isolated_enrollment_api() as (url, calls, records):
        missing_bundle = tmp_path / "missing-bundle"
        missing_bundle.mkdir()
        missing = _enrollment_preflight(tmp_path, url, missing_bundle)
        try:
            with pytest.raises(Unverified, match="^verification_declaration_missing$"):
                live._enroll(missing, target)
            assert calls == [] and records == []
        finally:
            shutil.rmtree(missing.workdir, ignore_errors=True)

        valid = _enrollment_preflight(tmp_path, url, _declared_bundle(tmp_path))
        try:
            row = live._enroll(valid, target)
            assert row == {"workflow_id": target.wrapper_workflow_id, "effective": {"level": 3}}
            assert records == [row]
            assert [call[0] for call in calls] == ["POST", "GET"]
        finally:
            shutil.rmtree(valid.workdir, ignore_errors=True)


class _StopAfterEnrollment(Exception):
    pass


@pytest.mark.parametrize("caller", ["substituted_admission", "exclusions"])
def test_enrollment_callers_select_declared_bundle_against_isolated_api(
    tmp_path, monkeypatch, caller
):
    import proactive_ci_live as live

    target = FixtureTarget(**TARGET)
    real_enroll = live._enroll
    with _isolated_enrollment_api() as (url, calls, records):

        def run_candidate(_config, _target, _sha, _evidence, run):
            candidate = _enrollment_preflight(
                tmp_path, url, ROOT / "examples" / "dark-factory"
            )
            candidate.install = lambda **kwargs: None
            candidate.port_forward = lambda: None
            candidate.bind_agent = lambda **kwargs: None
            try:
                return run(candidate)
            finally:
                shutil.rmtree(candidate.workdir, ignore_errors=True)

        def stop_workers(*_args):
            raise _StopAfterEnrollment

        monkeypatch.setattr(live, "_fixture_owned", lambda *_args: None)
        monkeypatch.setattr(live, "_run_candidate", run_candidate)
        monkeypatch.setattr(live, "_workers", stop_workers)

        for enabled in (False, True):
            calls.clear()
            records.clear()
            seen: list[dict] = []

            def captured(candidate, target, _seen=seen):
                row = real_enroll(candidate, target)
                _seen.append(row)
                return row

            monkeypatch.setattr(live, "_enroll", captured)
            config: dict = {}
            if caller == "exclusions":
                config["exclusion_runs"] = {
                    "wrong_branch": 1,
                    "failed_before_tests": 2,
                    "already_fixed": 3,
                    "cron_not_selected": 4,
                }
            if not enabled:
                config["verification_declaration"] = False

            def invoke(config=config):
                if caller == "substituted_admission":
                    return live.live_substituted_admission(config, target, "c" * 40, tmp_path)
                return live.live_scheduled_exclusions(config, target, "c" * 40, tmp_path)

            if enabled:
                with pytest.raises(_StopAfterEnrollment):
                    invoke()
                assert seen == [
                    {"workflow_id": target.wrapper_workflow_id, "effective": {"level": 3}}
                ]
                assert records == seen
                assert [call[0] for call in calls] == ["POST", "GET"]
            else:
                with pytest.raises(Unverified, match="^verification_declaration_missing$"):
                    invoke()
                assert seen == []
                assert calls == [] and records == []
