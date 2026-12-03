"""Script the acceptance driver at its CLI boundary."""

import copy
import io
import json
import subprocess
import sys
import zipfile

import pytest
from proactive_ci import CASES, ROOT
from proactive_ci_observation import Unverified, unpack_artifact

# Synthetic identities in the shape of GitHub's workflow runs, workflow jobs,
# and Vitest's JSON reporter. The manual fixture run confirmed these job fields:
# https://docs.github.com/en/rest/actions/workflow-runs#get-a-workflow-run
# https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run-attempt
REPOSITORY = {"id": 701}
FIXTURE_HEAD = "b" * 40
ASSERTION = "one hundred centimeters is one meter"
TARGET = {
    "repository": "acme-corp/acme-fixture",
    "repository_id": REPOSITORY["id"],
    "ref": "main",
    "head_sha": FIXTURE_HEAD,
    "wrapper_workflow_id": 711,
    "child_workflow_id": 712,
    "cron": "7,22,37,52 * * * *",
    "job": "UI",
    "assertion": ASSERTION,
    "wrapper_run_id": 801,
}
RUN = {
    "head_branch": "main",
    "head_sha": FIXTURE_HEAD,
    "head_repository": REPOSITORY,
    "repository": REPOSITORY,
    "run_attempt": 1,
    "status": "completed",
}
RECORDING = {
    "wrapper": {**RUN, "id": 801, "workflow_id": 711, "event": "schedule", "conclusion": "success"},
    "dispatch": {
        "repository_id": 701,
        "wrapper_id": 801,
        "wrapper_attempt": 1,
        "event": "schedule",
        "cron": TARGET["cron"],
        "target_ref": "main",
        "child_id": 802,
    },
    "child": {
        **RUN,
        "id": 802,
        "workflow_id": 712,
        "event": "workflow_dispatch",
        "conclusion": "failure",
        "display_title": "Fixture UI CI (wrapper 801 attempt 1)",
    },
    "jobs": {
        "total_count": 1,
        "jobs": [
            {
                "id": 901,
                "run_id": 802,
                "run_attempt": 1,
                "head_sha": FIXTURE_HEAD,
                "name": "UI",
                "conclusion": "failure",
                "steps": [
                    {"name": name, "conclusion": result}
                    for name, result in [
                        ("Lint", "success"),
                        ("Vitest", "failure"),
                        ("Build", "success"),
                        ("Playwright", "success"),
                    ]
                ],
            }
        ],
    },
    "vitest": {
        "success": False,
        "testResults": [
            {"assertionResults": [{"fullName": ASSERTION, "status": "failed"}]},
        ],
    },
    "checks": [{"name": "UI", "head_sha": FIXTURE_HEAD, "reported_state": "failure"}],
}


@pytest.fixture
def candidate() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def run_phase(tmp_path, candidate, phase, recording=RECORDING, case=None):
    sources = tmp_path / "recording.json"
    sources.write_text(json.dumps(recording))
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps({"mode": "scripted", "recording": str(sources), "fixture": TARGET})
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
        timeout=10,
        check=False,
    )
    observation = json.loads(completed.stdout)
    assert json.loads((evidence / f"{phase}.json").read_text()) == observation
    return completed.returncode, observation


def test_scripted_smoke_reports_only_the_authenticated_run_shape(tmp_path, candidate):
    status, observed = run_phase(tmp_path, candidate, "smoke")
    assert status == 0
    assert observed["scope"] == "scripted_scheduled_observation"
    assert observed["wrapper_id"] == 801
    assert observed["child_id"] == 802
    assert observed["job_id"] == 901
    assert observed["candidate_sha"] == candidate
    assert observed["fixture_head_sha"] == FIXTURE_HEAD
    assert observed["event"] == "schedule"
    assert observed["original_assertion"] == "failed"


@pytest.mark.parametrize(
    ("part", "field", "value", "reason"),
    [
        ("wrapper", "event", "workflow_dispatch", "wrapper_event_mismatch"),
        ("dispatch", "cron", "7 6 * * *", "dispatch_receipt_mismatch"),
        ("child", "head_sha", "c" * 40, "fixture_head_mismatch"),
        ("child", "run_attempt", 2, "child_dispatch_mismatch"),
        ("child", "status", "queued", "run_pending"),
        ("jobs", "total_count", 2, "incomplete_attempt_jobs"),
        ("vitest", "testResults", [], "original_assertion_unverified"),
    ],
)
def test_scripted_smoke_refuses_unproved_source(tmp_path, candidate, part, field, value, reason):
    recording = copy.deepcopy(RECORDING)
    recording[part][field] = value
    status, observed = run_phase(tmp_path, candidate, "smoke", recording)
    assert status == 1
    assert observed["reason"] == reason


def test_downstream_cases_are_incomplete(tmp_path, candidate):
    status, observed = run_phase(tmp_path, candidate, "verify", case="all")
    assert status == 1
    assert observed["status"] == "pending"
    assert [row["case"] for row in observed["cases"]] == list(CASES)
    assert {row["status"] for row in observed["cases"]} == {"pending"}


def test_wrong_curie_candidate_is_refused(tmp_path):
    status, observed = run_phase(tmp_path, "0" * 40, "smoke")
    assert status == 1
    assert observed["reason"] == "candidate_head_mismatch"


@pytest.mark.parametrize("name", ("dispatch.json", "../dispatch.json"))
def test_artifact_is_read_without_extracting_paths(name):
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr(name, '{"child_id": 802}')
    if name == "dispatch.json":
        assert unpack_artifact(data.getvalue(), name) == {"child_id": 802}
    else:
        with pytest.raises(Unverified, match="unexpected_artifact_members"):
            unpack_artifact(data.getvalue(), "dispatch.json")


def test_autonomy_interfaces_publish_the_workflow_policy_levels():
    from curie_api.factory_autonomy import (
        INITIAL_FACTORY_LEVEL,
        PILOT_CI_OVERRIDE,
        AutonomyLevel,
        WorkflowOverride,
    )

    def policy_selection(override: WorkflowOverride) -> AutonomyLevel:
        return INITIAL_FACTORY_LEVEL if override == "inherit" else override

    assert list(AutonomyLevel) == [0, 1, 2, 3, 4]
    assert policy_selection("inherit") == 2
    assert policy_selection(PILOT_CI_OVERRIDE) == 3
    assert policy_selection(AutonomyLevel.OFF) == 0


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
