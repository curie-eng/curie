"""Exercise each acceptance seed at the real Vitest and scheduled resolver boundaries."""

import asyncio
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree

import pytest
from curie_internal.factory_scope import ChangedPath, classify_changes, load_catalog
from proactive_ci_observation import FixtureTarget, read_object
from test_proactive_ci import JOB
from test_proactive_ci_legs import SCHEDULED


def test_seed_fixture_admits_only_the_failed_assertion_and_classifies_its_repair(tmp_path):
    from proactive_ci_verification import scripted_seeds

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
    from test_proactive_ci import FIXTURE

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
    from test_proactive_ci import SETTINGS, TARGET, synthetic_recording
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
    from test_proactive_ci import TARGET
    from test_proactive_ci_legs import SCHEDULED, admission_output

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
    monkeypatch.setattr(live.fe, "_wait", lambda _what, _limit, read, _interval: read())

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


def test_live_github_once_posts_the_displayed_decision_to_the_admitted_issue(monkeypatch):
    import proactive_ci_live as live
    from test_proactive_ci import TARGET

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
                    "body": "For this work item use `allow once D-c0ffee11v2 level 4`",
                    "performed_via_github_app": {"id": 1},
                }
            ]

        def as_actor(self, method, path, body):
            path_receipts.append((method, path, body))
            return 201, {"id": 5}

        def work_item_detail(self, item):
            assert item == work_item
            return {
                "decision": {**offer, "state": "allowed_once", "outcome": {"surface": "github"}},
                "requests": [{"sequence": 1}, {"sequence": 2}],
            }

    monkeypatch.setattr(live, "_app_token", lambda *_: "app-token")

    def wait(_label, _deadline, predicate, _interval):
        assert predicate()

    monkeypatch.setattr(live.fe, "_wait", wait)
    reply = live._answer_github_once(
        Candidate(),
        target,
        {"admission": {"issue_number": 91}},
        {"id": work_item, "decision": offer},
    )
    assert reply == 5
    assert path_receipts == [("POST", comment_path, {"body": "allow once D-c0ffee11v2 level 4"})]


@pytest.mark.parametrize(
    ("seed", "level", "expected", "surface"),
    [
        ("github-once", 4, "allowed_once", "github"),
        ("slack-always", 4, "always_allowed", "slack"),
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
    from test_proactive_ci import TARGET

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

        def root(self, issue):
            return "fixture-root" if issue == 51 else None

        def read_slack(self, root):
            assert root == "fixture-root"
            verdict = "always allowed" if surface == "slack" else "allowed once"
            return [
                {"bot_id": self.bot_id, "text": "D-feedfacev1 needs a decision"},
                {"bot_id": self.bot_id, "text": "D-feedfacev1 " + verdict},
            ]

        def reply_slack(self, root, text):
            calls.append(("slack", text))
            assert root == "fixture-root"
            return "fake-comment-id"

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
                "body": "D-feedfacev1 needs a decision",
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
        live, "_answer_github_once", lambda *_: calls.append(("github", "once")) or 12
    )
    observed = live._decision_turn(
        candidate, Actors(), target, {"admission": {"issue_number": 51}}, waiting, seed
    )
    assert len(calls) == 1 and calls[0][0] == surface
    assert observed["decision_state"] == expected
    assert observed["reader_refused"]
    if surface != "console":
        assert observed["duplicate"] == "already_decided"


@pytest.mark.parametrize("changed_base", [False, True])
def test_live_fixture_reset_only_advances_the_owned_registered_seed(monkeypatch, changed_base):
    import proactive_ci_live as live
    from proactive_ci_observation import Unverified
    from test_proactive_ci import TARGET

    old_head, seed_head = "1" * 40, "2" * 40
    repo = f"/repos/{TARGET['repository']}"
    wrapper = f"{repo}/actions/workflows/{TARGET['wrapper_workflow_id']}"
    seen = []
    monkeypatch.setattr(
        live,
        "_fixture_owned",
        lambda _: ({"default_branch": "main", "seeds": {"raised-level": seed_head}}, repo, wrapper),
    )
    reads = {
        f"{repo}/git/ref/heads/main": {"object": {"sha": "3" * 40 if changed_base else old_head}},
        f"{repo}/git/commits/{seed_head}": {"sha": seed_head, "parents": [{"sha": old_head}]},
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
    if changed_base:
        with pytest.raises(Unverified, match="fixture_seed_base_moved"):
            live._reset_fixture_ref({"fixture": TARGET}, old_head, "raised-level", seed_head)
        assert not seen
    else:
        run = live._reset_fixture_ref({"fixture": TARGET}, old_head, "raised-level", seed_head)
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


def test_live_matrix_reuses_the_seed_proofs_for_every_case(tmp_path, monkeypatch):
    import proactive_ci
    import proactive_ci_live
    from test_proactive_ci import TARGET

    advances = []
    observed = []

    def seed(_config, fixture, before, name, head, assertion):
        from dataclasses import replace

        advances.append((before, name, head))
        assert fixture.head_sha == before
        return replace(
            fixture, head_sha=head, wrapper_run_id=900 + len(advances), assertion=assertion
        )

    def repair(config, target, candidate, evidence):
        name = config["scheduled_repair"]["seed"]
        observed.append(name)
        report = {"status": "pass", "run_ids": [7, 8], "fixture_head_sha": target.head_sha}
        if name == "slack-always":
            report["followup"] = {"fixture_head_sha": "1" * 40, "run_ids": [10, 11]}
        return report

    def cases(name):
        def case(_config, target, _candidate, evidence):
            assert (target.head_sha, evidence.name) == ("f" * 40, name)
            observed.append(name)
            return {"status": "pass"}

        return case

    monkeypatch.setattr(proactive_ci, "run_leg", lambda *_: {"status": "pass", "event": "schedule"})
    monkeypatch.setattr(
        proactive_ci, "_verify_settings", lambda *_: {"status": "pass", "case": "settings"}
    )
    monkeypatch.setattr(proactive_ci_live, "staged_fixture", seed)
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_repair", repair)
    monkeypatch.setattr(proactive_ci_live, "live_scheduled_exclusions", cases("exclusions"))
    monkeypatch.setattr(proactive_ci_live, "live_false_success", cases("false-success"))
    config = {
        "mode": "live",
        "fixture": TARGET,
        "campaign_seeds": {
            "service": {},
            "github-once": {"head_sha": "a" * 40},
            "slack-always": {"head_sha": "d" * 40},
            "unknown": {"head_sha": "f" * 40},
        },
    }
    report = proactive_ci.execute("verify", "c" * 40, config, tmp_path, "all")
    assert report["status"] == "pass"
    assert [row["case"] for row in report["cases"]] == list(proactive_ci.CASES)
    assert all(row["status"] == "pass" for row in report["cases"])
    assert observed == [
        "service",
        "github-once",
        "slack-always",
        "unknown",
        "exclusions",
        "false-success",
    ]
    assert advances[-1] == ("1" * 40, "unknown", "f" * 40)


@pytest.mark.parametrize("step_result", ["failure", "skipped"])
def test_live_ineffective_repair_requires_an_actual_red_assertion(monkeypatch, step_result):
    from types import SimpleNamespace

    import proactive_ci_live as live
    from proactive_ci_observation import Unverified
    from test_proactive_ci import TARGET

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


def test_live_false_success_uses_three_scripted_model_stages(tmp_path, monkeypatch):
    import proactive_ci_live as live
    from proactive_ci_observation import write_observation
    from test_proactive_ci import TARGET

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

    def repair(scoped, fixture, sha, evidence):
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
    from test_proactive_ci import TARGET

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
