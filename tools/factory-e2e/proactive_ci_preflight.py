"""Read-only checks before a scheduled campaign can reserve a model session."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlencode

import factory_e2e as fe
import httpx
import yaml
from personal_two_owner_support import required_check_names
from proactive_ci_budget import MAX_CAMPAIGN_SLOTS, BudgetRefusal, RelayRoute, next_slot
from proactive_ci_fixture import SEEDS
from proactive_ci_live import Candidate, _admin, _candidate, _fixture_owned, _scheduled_session
from proactive_ci_live_actors import LiveActors
from proactive_ci_observation import FixtureTarget, Unverified, positive_id, read_object
from proactive_ci_relay_live import probe_model
from proactive_ci_scope import FOLLOWUP, LIVE_SEEDS, followup_deferred, require_same_candidate

_MODEL_KEYS = {"model_mode", "slot", "token_limit", "route", "authorization_ref", "resume"}
_EXCLUSIONS = ("wrong_branch", "failed_before_tests", "already_fixed", "cron_not_selected")
_CONTROLS = ("ineffective", "skipped", "weakened")
_WRITE_PERMISSIONS = ("actions", "contents", "pull_requests", "issues")
_SHAPE_MAX_AGE = timedelta(minutes=30)
_SHAPE_FUTURE = timedelta(minutes=2)


def fingerprint(config: dict[str, Any]) -> str:
    canonical = json.dumps(config, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _slot_authorizations(
    config: dict[str, Any], fixture: FixtureTarget, candidate: str, pending: tuple[str, ...]
) -> list[RelayRoute]:
    slot = next_slot(Path(config["ledger"]))
    deferred = followup_deferred(config["campaign_seeds"])
    routes: list[RelayRoute] = []
    for seed in pending:
        if seed == FOLLOWUP and deferred:
            raise Unverified("campaign_slot_authorization_raised_level: deferred")
        if seed == FOLLOWUP:
            # A retried follow-up is its own stage with its own slot and route.
            follow = config["campaign_seeds"]["slack-always"]["followup"]
            stages = [("raised_level", follow, follow["head_sha"], SEEDS["raised-level"].assertion)]
        else:
            plan = config["campaign_seeds"][seed]
            stages = [(seed, plan, plan["head_sha"], SEEDS[seed].assertion)]
            if seed != "service":
                stages.append(
                    (f"{seed}_resume", plan["resume"], plan["head_sha"], SEEDS[seed].assertion)
                )
        if seed == "slack-always" and not deferred:
            follow = plan["followup"]
            stages.append(
                ("raised_level", follow, follow["head_sha"], SEEDS["raised-level"].assertion)
            )
        route = None
        for name, spec, head, assertion in stages:
            try:
                session = _scheduled_session(
                    {**config, "scheduled_repair": spec},
                    replace(fixture, head_sha=head, assertion=assertion),
                    candidate,
                )
                if slot > MAX_CAMPAIGN_SLOTS or session.slot != slot:
                    raise Unverified("authorized_slot_unavailable")
                if (
                    route is not None
                    and replace(session.route, access_token=route.access_token) != route
                ):
                    raise Unverified("scheduled_resume_relay_mismatch")
            except (Unverified, KeyError, TypeError, ValueError, OSError) as error:
                reason = str(error) if isinstance(error, Unverified) else "input_unavailable"
                raise Unverified(f"campaign_slot_authorization_{name}: {reason}") from None
            if route is None:
                route = session.route
                routes.append(route)
            slot += 1
    return routes


def _fixture_tree(repo: str, head: str) -> str:
    if not isinstance(head, str) or re.fullmatch(r"[a-f0-9]{40}", head) is None:
        raise Unverified("campaign_fixture_commit_invalid")
    commit = _admin("GET", f"{repo}/git/commits/{head}") or {}
    tree = (commit.get("tree") or {}).get("sha")
    if (
        commit.get("sha") != head
        or not isinstance(tree, str)
        or not re.fullmatch(r"[a-f0-9]{40}", tree)
    ):
        raise Unverified("campaign_fixture_commit_missing")
    return tree


def _campaign_inputs(config: dict[str, Any], repo: str) -> dict[str, Any]:
    def content(spec: dict[str, Any]) -> dict[str, Any]:
        return {**spec, "head_sha": _fixture_tree(repo, spec["head_sha"])}

    plans = {}
    for seed, spec in config["campaign_seeds"].items():
        plan = {key: value for key, value in content(spec).items() if key not in _MODEL_KEYS}
        if "followup" in plan:
            plan["followup"] = {
                key: value
                for key, value in content(plan["followup"]).items()
                if key not in _MODEL_KEYS
            }
        plans[seed] = plan
    fixture = content(config["fixture"])
    # A fast-forward restore keeps the baseline tree but assigns a new
    # commit. The baseline wrapper is not used to run any campaign seed.
    fixture.pop("wrapper_run_id")
    return {
        **{key: value for key, value in config.items() if key != "campaign_preflight"},
        "fixture": fixture,
        "campaign_seeds": plans,
        "false_success_runs": {
            name: content(spec) for name, spec in config["false_success_runs"].items()
        },
    }


def _rehearsal(config: dict[str, Any], candidate: str, repo: str, cases: tuple[str, ...]) -> None:
    inputs = config["campaign_preflight"]
    rehearsed = read_object(Path(inputs["rehearsed_config_ref"]))
    report = read_object(Path(inputs["rehearsal_report_ref"]))
    require_same_candidate(report.get("candidate_sha"), candidate, "rehearsal")
    ran_at = datetime.fromisoformat(report["time_utc"])
    rows = report.get("cases")
    if (
        report.get("phase") != "verify"
        or report.get("status") != "pass"
        or report.get("config_sha256") != fingerprint(rehearsed)
        or not timedelta(0) <= datetime.now(UTC) - ran_at <= timedelta(hours=6)
        or not isinstance(rows, list)
        or [row.get("case") for row in rows] != list(cases)
        or any(row.get("status") != "pass" for row in rows)
        or any(
            plan.get("model_mode") != "scripted" for plan in rehearsed["campaign_seeds"].values()
        )
    ):
        raise Unverified("campaign_rehearsal_receipt_unverified")
    if _campaign_inputs(config, repo) != _campaign_inputs(rehearsed, repo):
        raise Unverified("campaign_rehearsal_configuration_changed")


def _proxy_shape(inputs: dict[str, Any]) -> None:
    """Accept the proxy config's shape attestation, never the config itself."""
    proxy = inputs["proxy"]
    try:
        attested = json.loads(Path(proxy["shape_ref"]).read_text())
    except (OSError, ValueError):
        raise Unverified("campaign_model_route_shape_missing") from None
    if not isinstance(attested, dict):
        raise Unverified("campaign_model_route_shape_missing")
    if attested.get("schema") != 1 or attested.get("parsed") is not True:
        raise Unverified("campaign_model_route_shape_unparsed")
    try:
        made = datetime.fromisoformat(attested["generated_at"])
        age = datetime.now(UTC) - made
    except (KeyError, TypeError, ValueError):
        raise Unverified("campaign_model_route_shape_stale") from None
    if not -_SHAPE_FUTURE <= age <= _SHAPE_MAX_AGE:
        raise Unverified("campaign_model_route_shape_stale")
    if attested.get("payload_rules_present") is not False:
        raise Unverified("campaign_model_route_payload_rules_present")
    if attested.get("max_tokens_rewrite") is not False:
        raise Unverified("campaign_model_route_max_tokens_rewrite")
    shape = attested.get("route_shape")
    if not isinstance(shape, dict) or not shape:
        raise Unverified("campaign_model_route_structure_changed")
    if proxy.get("baseline_shape_ref"):
        try:
            baseline = json.loads(Path(proxy["baseline_shape_ref"]).read_text())
        except (OSError, ValueError):
            raise Unverified("campaign_model_route_structure_changed") from None
        if not isinstance(baseline, dict) or baseline.get("route_shape") != shape:
            raise Unverified("campaign_model_route_structure_changed")


def _model_route(candidate: Candidate, config: dict[str, Any], routes: list[RelayRoute]) -> None:
    inputs = config["campaign_preflight"]
    _proxy_shape(inputs)
    probe = inputs["route_probe"]
    command = [
        "kubectl",
        "--context",
        candidate.config.kube_context,
        "-n",
        probe["namespace"],
        "exec",
        "-i",
        probe["pod"],
        "-c",
        probe["container"],
        "--",
        "python",
    ]
    for route in routes:
        if not re.fullmatch(r"claude-[a-z0-9]+(?:-[a-z0-9]+)*", route.model):
            raise Unverified("campaign_model_route_model_not_unprefixed")
        probe_model(route, command)


def _is_app_token(name: str) -> bool:
    return name == "SLACK_APP_TOKEN" or name.startswith("CURIE_SLACK_APP_TOKEN__")


def _check_exclusivity(candidate: Candidate, config: dict[str, Any], token: str) -> None:
    digest = hashlib.sha256(token.encode()).digest()

    def compare(value: bytes) -> None:
        if hashlib.sha256(value.strip()).digest() == digest:
            raise Unverified("campaign_slack_app_token_in_use")

    pods = json.loads(
        candidate.kubectl(
            "get", "pods", "-A", "--field-selector=status.phase=Running", "-o", "json"
        )
    )
    for pod in pods["items"]:
        namespace = pod["metadata"]["namespace"]
        for container in pod["spec"]["containers"]:
            for env in container.get("env", ()):
                if not _is_app_token(env["name"]):
                    continue
                if "value" in env and "$(" not in env["value"]:
                    compare(env["value"].encode())
                    continue
                ref = env.get("valueFrom", {}).get("secretKeyRef")
                if ref is None:
                    raise Unverified("campaign_slack_app_token_inventory_unverified")
                secret = json.loads(
                    candidate.kubectl("-n", namespace, "get", "secret", ref["name"], "-o", "json")
                )
                compare(base64.b64decode(secret["data"][ref["key"]], validate=True))
            for source in container.get("envFrom", ()):
                prefix = source.get("prefix", "")
                ref = source.get("secretRef")
                if ref is None:
                    continue
                secret = json.loads(
                    candidate.kubectl("-n", namespace, "get", "secret", ref["name"], "-o", "json")
                )
                for key, encoded in secret.get("data", {}).items():
                    if _is_app_token(prefix + key):
                        compare(base64.b64decode(encoded, validate=True))

    docker = ["docker", "--context", config["install"]["docker_context"]]
    ids = fe.run([*docker, "ps", "--quiet"]).split()
    if ids:
        output = fe.run([*docker, "inspect", "--format", "{{json .Config.Env}}", *ids])
        for line in output.splitlines():
            for assignment in json.loads(line) or ():
                key, _, value = assignment.partition("=")
                if _is_app_token(key):
                    compare(value.encode())


def _slack(candidate: Candidate, fixture: FixtureTarget, config: dict[str, Any]) -> None:
    actors = LiveActors(candidate, fixture, config)
    expected_app_id = config["campaign_preflight"].get("slack_app_id")
    app = actors.slack("app", "auth.test")
    if (
        not isinstance(expected_app_id, str)
        or not expected_app_id
        or app.get("app_id") != expected_app_id
    ):
        raise Unverified("campaign_slack_app_identity_unverified")
    info = actors.slack("bot", "conversations.info", channel=actors.channel).get("channel") or {}
    if info.get("id") != actors.channel or info.get("is_member") is not True:
        raise Unverified("campaign_slack_bot_not_channel_member")
    _check_exclusivity(candidate, config, actors.tokens["app"])


def _app_permissions(candidate: Candidate, repo: str) -> None:
    path = f"/app/installations/{candidate.config.installation_id}"
    status, installation = candidate.as_app("GET", path)
    if status != 200 or not isinstance(installation, dict) or "suspended_at" not in installation:
        raise Unverified("campaign_app_installation_unverified")
    missing = fe.missing_ci_read_permissions(installation)
    permissions = installation.get("permissions") or {}
    missing.extend(
        f"{permission}: write"
        for permission in _WRITE_PERMISSIONS
        if permissions.get(permission) != "write"
    )
    if installation["suspended_at"] is not None:
        missing.append("installation active")
    status, selected = candidate.as_app("GET", repo + "/installation")
    if (
        status != 200
        or not isinstance(selected, dict)
        or selected.get("id") != candidate.config.installation_id
    ):
        missing.append("fixture repository selected")
    if missing:
        raise Unverified("campaign_app_permissions_missing: " + ", ".join(missing))


def _fixture_state(
    config: dict[str, Any],
    fixture: FixtureTarget,
    repo: str,
    manifest: dict[str, Any],
    pending: tuple[str, ...],
) -> None:
    branch_name = quote(fixture.ref, safe="")
    branch = _admin("GET", f"{repo}/branches/{branch_name}") or {}
    if (
        manifest["default_branch"] != fixture.ref
        or (_admin("GET", repo) or {}).get("default_branch") != fixture.ref
        or (branch.get("commit") or {}).get("sha") != fixture.head_sha
        or _fixture_tree(repo, fixture.head_sha) != _fixture_tree(repo, manifest["seed_head"])
    ):
        raise Unverified("campaign_fixture_baseline_not_green_tree")
    runs_query = urlencode({"branch": fixture.ref, "status": "completed", "per_page": 1})
    listing = (
        _admin("GET", f"{repo}/actions/workflows/{fixture.child_workflow_id}/runs?{runs_query}")
        or {}
    )
    hits = listing.get("workflow_runs")
    if not isinstance(hits, list) or len(hits) != 1:
        raise Unverified("campaign_fixture_newest_child_unavailable")
    newest = hits[0]
    if (
        newest.get("workflow_id") != fixture.child_workflow_id
        or newest.get("head_branch") != fixture.ref
        or newest.get("head_sha") != fixture.head_sha
        or newest.get("status") != "completed"
        or newest.get("conclusion") != "success"
    ):
        raise Unverified("campaign_fixture_newest_child_not_green")
    rules = _admin("GET", f"{repo}/rules/branches/{branch_name}")
    jobs = (
        _admin("GET", f"{repo}/actions/runs/{positive_id(newest.get('id'))}/jobs?per_page=100")
        or {}
    )
    named = [job for job in jobs.get("jobs", []) if job.get("name") == fixture.job]
    if (
        not isinstance(rules, list)
        or manifest.get("required_check") != fixture.job
        or fixture.job not in required_check_names(rules, branch)
        or len(named) != 1
        or named[0].get("conclusion") != "success"
    ):
        raise Unverified("campaign_fixture_required_ui_check_unbound")
    for path, reason in (
        ("git/matching-refs/heads/curie/", "curie_branches"),
        ("issues?state=open&per_page=1", "open_issues"),
        ("pulls?state=open&per_page=1", "open_pulls"),
    ):
        if _admin("GET", f"{repo}/{path}") != []:
            raise Unverified(f"campaign_fixture_{reason}")

    plans = config["campaign_seeds"]
    expected = {seed: plans[seed]["head_sha"] for seed in LIVE_SEEDS}
    expected["raised-level"] = plans["slack-always"]["followup"]["head_sha"]
    expected.update({name: config["false_success_runs"][name]["head_sha"] for name in _CONTROLS})
    # A deferred follow-up is not staged, so the seed after slack-always is
    # registered as its child.
    deferred = followup_deferred(plans)
    order = []
    for seed in pending:
        if seed != FOLLOWUP:
            order.append(seed)
        if seed in ("slack-always", FOLLOWUP) and not deferred:
            order.append("raised-level")
    before = fixture.head_sha
    for seed in (*order, *_CONTROLS):
        head = expected[seed]
        if not isinstance(head, str) or not re.fullmatch(r"[a-f0-9]{40}", head):
            raise Unverified(f"campaign_fixture_seed_invalid_{seed}")
        commit = _admin("GET", f"{repo}/git/commits/{head}") or {}
        if commit.get("sha") != head or manifest["seeds"].get(seed) != head:
            raise Unverified(f"campaign_fixture_seed_missing_{seed}")
        if [parent.get("sha") for parent in commit.get("parents", [])] != [before]:
            raise Unverified(f"campaign_fixture_seed_parent_mismatch_{seed}_run_fresh_rehearsal")
        before = head
    for seed in expected.keys() - {*order, *_CONTROLS}:
        _fixture_tree(repo, expected[seed])
    for reason in _EXCLUSIONS:
        run_id = positive_id(config["exclusion_runs"][reason])
        run = _admin("GET", f"{repo}/actions/runs/{run_id}") or {}
        if run.get("id") != run_id or run.get("workflow_id") != fixture.wrapper_workflow_id:
            raise Unverified(f"campaign_fixture_exclusion_missing_{reason}")


def _identities(config: dict[str, Any], repo: str) -> None:
    github = config["github"]
    reader = positive_id(github["reader_id"])
    if reader == github["engineer_id"]:
        raise Unverified("campaign_github_reader_matches_engineer")
    user = _admin("GET", f"/user/{reader}") or {}
    login = user.get("login")
    if user.get("id") != reader or not isinstance(login, str) or not login:
        raise Unverified("campaign_github_reader_identity_unverified")
    permission = _admin("GET", f"{repo}/collaborators/{quote(login, safe='')}/permission") or {}
    if (permission.get("user") or {}).get("id") != reader or permission.get("permission") not in (
        "read",
        "none",
        "triage",
    ):
        raise Unverified("campaign_github_reader_permission_unverified")
    token = Path(github["engineer_token_ref"]).read_text().strip()
    response = httpx.get(
        "https://api.github.com/user",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
        timeout=20,
        follow_redirects=False,
        trust_env=False,
    )
    if response.status_code != 200 or response.json().get("id") != github["engineer_id"]:
        raise Unverified("campaign_github_engineer_identity_unverified")
    expiration = response.headers.get("github-authentication-token-expiration", "")
    if expiration.endswith(" UTC"):
        expiration = expiration.removesuffix(" UTC") + "+00:00"
    try:
        expires = datetime.fromisoformat(expiration)
    except ValueError:
        raise Unverified("campaign_github_engineer_token_expiration_unverified") from None
    end = datetime.fromisoformat(config["campaign_preflight"]["campaign_end_utc"])
    if expires.tzinfo is None:
        raise Unverified("campaign_github_engineer_token_expiration_unverified")
    if not datetime.now(UTC) < end < expires:
        raise Unverified("campaign_github_engineer_token_expires_during_campaign")


def _fact(name: str, check: Callable[[], Any]) -> Any:
    try:
        return check()
    except (Unverified, BudgetRefusal) as error:
        raise Unverified(f"campaign_preflight_{name}: {error}") from None
    except (
        fe.ConfigError,
        fe.PreflightFailed,
        httpx.HTTPError,
        yaml.YAMLError,
        OSError,
        subprocess.SubprocessError,
        KeyError,
        AttributeError,
        TypeError,
        ValueError,
    ):
        raise Unverified(f"campaign_preflight_{name}_unavailable") from None


def campaign_preflight(
    config: dict[str, Any],
    fixture: FixtureTarget,
    sha: str,
    evidence: Path,
    cases: tuple[str, ...],
    pending: tuple[str, ...],
) -> dict[str, str]:
    routes = _fact(
        "slot_authorizations", lambda: _slot_authorizations(config, fixture, sha, pending)
    )
    manifest, repo, _ = _fact("fixture_ownership", lambda: _fixture_owned(config))
    _fact("fixture_state", lambda: _fixture_state(config, fixture, repo, manifest, pending))
    _fact("config_equivalence", lambda: _rehearsal(config, sha, repo, cases))
    candidate = _fact("candidate_configuration", lambda: _candidate(config, fixture, sha, evidence))
    try:
        _fact("model_route", lambda: _model_route(candidate, config, routes))
        _fact("slack", lambda: _slack(candidate, fixture, config))
        _fact("app_permissions", lambda: _app_permissions(candidate, repo))
        _fact("identities", lambda: _identities(config, repo))
    finally:
        shutil.rmtree(candidate.workdir)
    return dict.fromkeys(
        (
            "slot_authorizations",
            "config_equivalence",
            "model_route",
            "slack",
            "app_permissions",
            "fixture_state",
            "identities",
        ),
        "pass",
    )
