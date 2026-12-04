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
from proactive_ci_settings import browser_observations, console_path_allowed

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
    "checks": [
        {
            "name": "UI",
            "head_sha": FIXTURE_HEAD,
            "reported_state": "failure",
            "check_id": "901",
            "native": True,
        },
    ],
}


@pytest.fixture
def candidate() -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def run_phase(tmp_path, candidate, phase, recording=RECORDING, case=None, overrides=None):
    sources = tmp_path / "recording.json"
    sources.write_text(json.dumps(recording))
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps({
            "mode": "scripted", "recording": str(sources), "fixture": TARGET, **(overrides or {}),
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


def test_scripted_smoke_rejects_a_rerun_of_the_scheduled_wrapper(tmp_path, candidate):
    recording = copy.deepcopy(RECORDING)
    recording["wrapper"]["run_attempt"] = 2
    recording["dispatch"]["wrapper_attempt"] = 2
    recording["child"]["display_title"] = "Fixture UI CI (wrapper 801 attempt 2)"
    status, observed = run_phase(tmp_path, candidate, "smoke", recording)
    assert status == 1
    assert observed["reason"] == "wrapper_rerun_ineligible"


def test_scripted_smoke_rejects_a_same_head_failure_from_another_child(tmp_path, candidate):
    recording = copy.deepcopy(RECORDING)
    check = recording["checks"][0]
    recording["checks"] = [
        {**check, "check_id": "902"},
        {**check, "reported_state": "in_progress"},
    ]
    status, observed = run_phase(tmp_path, candidate, "smoke", recording)
    assert status == 1
    assert observed["reason"] == "candidate_ci_observation_missing"


def test_downstream_cases_are_incomplete(tmp_path, candidate):
    recording = {**RECORDING, "settings": SETTINGS}
    status, observed = run_phase(tmp_path, candidate, "verify", recording, case="all")
    assert status == 1
    assert observed["status"] == "pending"
    assert [row["case"] for row in observed["cases"]] == list(CASES)
    rows = {row["case"]: row["status"] for row in observed["cases"]}
    assert rows.pop("settings") == "pass"
    assert set(rows.values()) == {"pending"}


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
    recording = {**RECORDING, "settings": SETTINGS}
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
    recording = {**RECORDING, "settings": settings}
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
    assert observed["status"] == "pending"
    assert observed["cases"][0]["case"] == "repair"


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
    tmp_path, monkeypatch, in_progress,
):
    import proactive_ci_live as live

    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    manifest = tmp_path / "restore.json"
    manifest.write_text(json.dumps({
        "repository": TARGET["repository"],
        "repository_id": TARGET["repository_id"],
        "created": True,
        "plan": {"workflow": ".github/workflows/nightly.yml", "window_variable": "SCHEDULE_UNTIL"},
        "default_branch": TARGET["ref"],
        "seed_head": FIXTURE_HEAD,
    }))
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
                "id": TARGET["repository_id"], "owner": {"id": 92}, "permissions": {"admin": True}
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
            return json.dumps({
                "items": [
                    {"metadata": {"name": name, "annotations": {fe.RUN_ANNOTATION: owner}}}
                    for name, owner in crds.items()
                ],
            })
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
