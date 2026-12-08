"""Campaign preflight through verify, using a private ledger and provider responses."""

import base64
import copy
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import httpx
import proactive_ci
import proactive_ci_live
import proactive_ci_preflight as preflight
import pytest
from proactive_ci_budget import reserve_session
from proactive_ci_fixture import SEEDS
from proactive_ci_observation import Unverified, read_object, write_observation
from test_proactive_ci_budget import _DELETE_GUARD, _TABLE, _UPDATE_GUARD
from test_proactive_ci_legs import campaign_config, recorded_repair, stub_campaign

CANDIDATE = "c" * 40
APP_TOKEN = "xapp-example-token"
BOT_TOKEN = "xoxb-example-bot"
WRITER_TOKEN = "xoxp-example-writer"
TEAM = "T0EXAMPLE1"
BOT_USER = "U0EXAMPLE2"
WRITER_USER = "U0EXAMPLE3"
APP_USER = "U0EXAMPLE4"
CHANNEL = "C0EXAMPLE5"
CONTROLS = ("ineffective", "skipped", "weakened")
SLOTS = {"service": (3,), "github-once": (4, 5), "slack-always": (6, 7, 8), "unknown": (9, 10)}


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
            "slack_app_user_id": APP_USER,
            "proxy": {
                "context": "example-proxy",
                "namespace": "example",
                "pod": "proxy",
                "container": "proxy",
                "config_path": "/config/proxy.yaml",
                "baseline_ref": file("proxy-baseline.yaml", "request-retry: 3"),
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
            "config_sha256": preflight.fingerprint(rehearsed),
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
        "proxy": "request-retry: 3",
        "model_route": True,
        "pods": [],
        "docker_env": [],
        "slack_app": {"ok": True, "team_id": TEAM, "user_id": APP_USER},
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

    proxy_context = config["campaign_preflight"]["proxy"]["context"]
    docker_context = config["install"]["docker_context"]
    cluster_context = config["install"]["context"]

    def provider_run(command):
        if command[0] == "kubectl":
            assert command[:3] == ["kubectl", "--context", proxy_context]
            return replies["proxy"]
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

    # Response fields follow Slack's auth.test and conversations.info references.
    def slack(url, *, headers, **_):
        token = headers["Authorization"].removeprefix("Bearer ")
        endpoint = urlsplit(url).path
        if endpoint == "/api/auth.test":
            body = {
                APP_TOKEN: replies["slack_app"],
                BOT_TOKEN: {
                    "ok": True,
                    "team_id": TEAM,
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
    monkeypatch.setattr(preflight, "_admin", admin)
    monkeypatch.setattr(preflight, "_candidate", make_candidate)
    monkeypatch.setattr(preflight, "probe_model", probe)
    monkeypatch.setattr(preflight.fe, "run", provider_run)
    monkeypatch.setattr(preflight.httpx, "post", slack)
    monkeypatch.setattr(preflight.httpx, "get", engineer)

    def repair(config, target, sha, _evidence):
        seed = config["scheduled_repair"]["seed"]
        for slot in SLOTS[seed]:
            reserve_session(ledger, sha, seed, 8192, expected_slot=slot)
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
        ("proxy", "model_route: campaign_model_route_payload_rules_present"),
        ("duplicate_pod", "slack: campaign_slack_app_token_in_use"),
        ("docker_env", "slack: campaign_slack_app_token_in_use"),
        ("slack_app", "slack: campaign_slack_app_identity_unverified"),
        ("member", "slack: campaign_slack_bot_not_channel_member"),
        ("permissions", "app_permissions: campaign_app_permissions_missing"),
        ("ref_head", "fixture_state: campaign_fixture_baseline_not_green_tree"),
        ("child", "fixture_state: campaign_fixture_newest_child_not_green"),
        ("required", "fixture_state: campaign_fixture_required_ui_check_unbound"),
        ("branches", "fixture_state: campaign_fixture_curie_branches"),
        ("issues", "fixture_state: campaign_fixture_open_issues"),
        ("pulls", "fixture_state: campaign_fixture_open_pulls"),
        ("seed", "fixture_state: campaign_fixture_seed_missing_unknown"),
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
    elif change == "seed":
        del commits[config["campaign_seeds"]["unknown"]["head_sha"]]
    elif change == "exclusion":
        replies["missing_exclusion"] = config["exclusion_runs"]["already_fixed"]
    else:
        replies[change] = {
            "model_route": False,
            "proxy": "payload:\n  override: [example]",
            "docker_env": [f"SLACK_APP_TOKEN={APP_TOKEN}"],
            "slack_app": {"ok": True, "team_id": "T0EXAMPLE9", "user_id": APP_USER},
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
        receipt, {**read_object(receipt), "config_sha256": preflight.fingerprint(rehearsed)}
    )
    if different_tree:
        with pytest.raises(Unverified, match="campaign_rehearsal_configuration_changed"):
            proactive_ci.execute("preflight", CANDIDATE, config, directory, "all")
    else:
        assert (
            proactive_ci.execute("preflight", CANDIDATE, config, directory, "all")["status"]
            == "pass"
        )
