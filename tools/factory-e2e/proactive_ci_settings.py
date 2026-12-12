"""Settings acceptance: factory autonomy set and read back on a deployed console.

The live case installs the candidate with no model provider, binds the
fixture repository in the install's forges configuration, creates a factory
agent and enrolls the fixture's scheduled wrapper workflow as the pilot. A browser then
drives the deployed console panel (``proactive_ci_settings_browser.py``)
through a caller-configured launcher, and the platform key reads the policy
back from the API after the browser is done. ``judge_settings`` decides the
case from those observations; the scripted mode replays recorded ones.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

from proactive_ci_observation import FixtureTarget, Unverified

ROOT = Path(__file__).resolve().parents[2]
BROWSER_PROGRAM = "tools/factory-e2e/proactive_ci_settings_browser.py"
AGENT_NAME = "acme-settings-factory"
SUBJECT_A = "settings-operator-a"
SUBJECT_B = "settings-operator-b"
BINDING = "acme-settings"
# Guided is the initial default; Trusted is the pilot seed; the second
# session raises the default to Trusted while the first holds a stale form.
INITIAL_DEFAULT = 2
PILOT_SEED = 3
SECOND_DEFAULT = "3"


def _require(condition: bool, reason: str) -> None:
    if not condition:
        raise Unverified(reason)


def _workflow(readback: dict[str, Any], workflow_id: int) -> dict[str, Any]:
    rows = [row for row in readback.get("workflows", []) if row.get("workflow_id") == workflow_id]
    _require(len(rows) == 1, "settings_workflow_missing")
    return rows[0]


def _shown_version(text: Any) -> int | None:
    # The panel renders "version N".
    match = re.fullmatch(r"version (\d+)", text) if isinstance(text, str) else None
    return int(match.group(1)) if match else None


def _has(text: Any, *parts: str) -> bool:
    return isinstance(text, str) and all(part in text for part in parts)


def judge_settings(
    enrolled: dict[str, Any],
    browser: dict[str, Any],
    final: dict[str, Any],
    workflow_id: int,
) -> dict[str, Any]:
    """Decide the settings case, or raise ``Unverified`` naming the first gap."""

    seeded = _workflow(enrolled, workflow_id)
    _require(
        enrolled.get("default", {}).get("level") == INITIAL_DEFAULT, "settings_initial_default"
    )
    _require(seeded.get("override") == PILOT_SEED, "settings_pilot_seed")
    _require(
        seeded.get("effective") == {"level": PILOT_SEED, "source": "override"},
        "settings_pilot_effective",
    )

    _require(browser.get("status") == "pass", "settings_browser_" + str(browser.get("reason")))
    steps = {row.get("step"): row for row in browser.get("steps", [])}
    expected = (
        "seeded",
        "override_reloaded",
        "inherit_reloaded",
        "stale_form_loaded",
        "second_session_saved",
        "stale_save_refused",
    )
    _require(all(name in steps for name in expected), "settings_browser_steps_missing")

    _require(_has(steps["seeded"]["workflow_effective"], "Trusted", "explicit"), "settings_ui_seed")
    override = steps["override_reloaded"]
    _require(override["workflow_select"] == "4", "settings_ui_override_select")
    _require(_has(override["workflow_effective"], "Autonomous", "explicit"), "settings_ui_override")
    _require(_has(override["workflow_changed"], SUBJECT_A), "settings_ui_override_actor")
    inherit = steps["inherit_reloaded"]
    _require(inherit["workflow_select"] == "inherit", "settings_ui_inherit_select")
    _require(_has(inherit["workflow_effective"], "Guided", "inherited"), "settings_ui_inherit")
    _require(steps["stale_form_loaded"]["conflict"] is None, "settings_ui_conflict_before_save")
    _require(steps["second_session_saved"]["default"] == SECOND_DEFAULT, "settings_ui_second_save")
    refused = steps["stale_save_refused"]
    _require(refused["conflict"] is not None, "settings_ui_conflict_missing")
    _require(refused["default"] == SECOND_DEFAULT, "settings_ui_conflict_current_default")
    _require(refused["workflow_select"] == "inherit", "settings_ui_conflict_select_not_current")
    _require(_has(refused["workflow_effective"], "Trusted", "inherited"), "settings_ui_conflict")
    # The refusal came from the API: the stale form sent the version it was
    # loaded at and the API answered with the conflict and a newer version.
    stale_put = refused.get("stale_put") or {}
    _require(
        stale_put.get("status") == 409 and stale_put.get("code") == "policy_version_conflict",
        "settings_stale_put_not_refused",
    )
    stale_version = _shown_version(steps["stale_form_loaded"].get("version"))
    _require(
        stale_version is not None and stale_put.get("sent_expected_version") == stale_version,
        "settings_stale_put_version",
    )

    row = _workflow(final, workflow_id)
    default = final.get("default", {})
    _require(default.get("level") == int(SECOND_DEFAULT), "settings_api_default")
    _require(
        (default.get("updated_by") or {}).get("login") == SUBJECT_B, "settings_api_default_actor"
    )
    _require(row.get("override") == "inherit", "settings_api_stale_write_applied")
    _require(
        row.get("effective") == {"level": int(SECOND_DEFAULT), "source": "default"},
        "settings_api_effective",
    )
    _require((row.get("updated_by") or {}).get("login") == SUBJECT_A, "settings_api_workflow_actor")
    # Override, restore and the second session's default: exactly three
    # writes after enrollment. A fourth would be the refused stale save.
    _require(final.get("version") == enrolled.get("version", 0) + 3, "settings_api_version")
    _require(stale_put.get("current_version") == final.get("version"), "settings_stale_put_current")
    return {
        "pilot_seed": "Trusted (explicit)",
        "override_after_reload": override["workflow_effective"],
        "inherit_after_reload": inherit["workflow_effective"],
        "stale_save": "refused, current value shown",
        "final_default": f"{default.get('level')} by {SUBJECT_B}",
        "final_workflow": f"{row['effective']['level']} ({row['effective']['source']})",
        "versions": {"enrolled": enrolled.get("version"), "final": final.get("version")},
    }


def scripted_settings(recording: dict[str, Any], target: FixtureTarget) -> dict[str, Any]:
    settings = recording["settings"]
    judgments = judge_settings(
        settings["enrolled"], settings["browser"], settings["final"], target.wrapper_workflow_id
    )
    return {"status": "pass", "scope": "scripted_settings_judgment", "judgments": judgments}


def settings_values(target: FixtureTarget) -> Any:
    """Helm values that bind the fixture repository, for enrollment to accept it."""

    from proactive_ci_live import _priority_values

    def transform(values: dict[str, Any]) -> dict[str, Any]:
        values = _priority_values(values)
        values.setdefault("api", {}).setdefault("extraEnv", []).append(
            {
                "name": "FACTORY_SCHEDULED_PILOT",
                "value": json.dumps(
                    {
                        "target_ref": target.ref,
                        "job": target.job,
                        "test_step": target.test_step,
                        "dispatch_job": "Dispatch scheduled kind CI",
                        "verify_job": "Verify scheduled kind CI",
                    }
                ),
            }
        )
        values["factory"]["bindings"] = [
            {
                "name": BINDING,
                "tracker": "github",
                "trackerScopeId": str(target.repository_id),
                "repos": [
                    {
                        "alias": "fixture",
                        "codeHost": "github",
                        "projectId": str(target.repository_id),
                        "path": target.repository,
                    }
                ],
            }
        ]
        return values

    return transform


def console_path_allowed(browser_config: dict[str, Any]) -> bool:
    """Whether the browser may reach the console at ``console_address``.

    The relay's TLS ends next to the browser, so the hop from the browser host
    to the console port-forward carries login codes and the session cookie as
    plain HTTP. A loopback address keeps that hop on one host. Any other
    address needs the operator to state, with ``console_network: "encrypted"``,
    that the network between the two hosts encrypts it (a VPN, for example).
    """

    try:
        loopback = ipaddress.ip_address(browser_config.get("console_address", "")).is_loopback
    except ValueError:
        loopback = browser_config.get("console_address") == "localhost"
    return loopback or browser_config.get("console_network") == "encrypted"


def browser_observations(stdout: str, returncode: int) -> dict[str, Any]:
    """The browser program's last JSON line, refusing a launcher that failed."""

    lines = [line for line in stdout.splitlines() if line.startswith("{")]
    try:
        observed = json.loads(lines[-1])
    except (IndexError, ValueError):
        raise Unverified("settings_browser_output_unavailable") from None
    if not isinstance(observed, dict):
        raise Unverified("settings_browser_output_unavailable")
    # A launcher that printed passing observations and then failed (its own
    # cleanup, say) has not shown a clean run.
    if returncode != 0 and observed.get("status") == "pass":
        raise Unverified(f"settings_browser_exit_{returncode}")
    return observed


def _api(candidate: Any, method: str, path: str, body: Any = None) -> tuple[int, Any]:
    return candidate.api(method, path, headers={"X-API-Key": candidate.api_key}, body=body)


def _readback(candidate: Any, agent_id: str) -> dict[str, Any]:
    status, body = _api(candidate, "GET", f"/agents/{agent_id}/factory-autonomy")
    _require(status == 200 and isinstance(body, dict), "settings_readback_unavailable")
    return body


def _login_code(candidate: Any, subject: str) -> str:
    status, body = _api(candidate, "POST", "/console/login-codes", {"subject": subject})
    code = body.get("code") if isinstance(body, dict) else None
    _require(status in (200, 201) and isinstance(code, str), "settings_login_code_unavailable")
    return code


def _console_forward(candidate: Any, address: str) -> str:
    import factory_e2e as fe

    service = json.loads(
        candidate.kubectl(
            "-n", candidate.namespace, "get", "svc", f"{candidate.release}-ui", "-o", "json"
        )
    )
    port = int(service["spec"]["ports"][0]["port"])
    local = fe._free_port()
    process = subprocess.Popen(
        [
            "kubectl",
            "--context",
            candidate.config.kube_context,
            "-n",
            candidate.namespace,
            "port-forward",
            f"svc/{candidate.release}-ui",
            f"{local}:{port}",
            "--address",
            address,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    candidate.teardown.push("stop console port-forward", lambda: {"stopped": fe._stop(process)})
    # An IPv6 literal needs brackets in a URL; the browser program strips them
    # again for its socket.
    console = f"[{address}]:{local}" if ":" in address else f"{address}:{local}"

    def ready() -> bool:
        try:
            status, _ = fe.http_json("GET", f"http://{console}/", timeout=5)
        except (OSError, ValueError):
            return False
        return status == 200

    fe._wait("the console through port-forward", 120, ready)
    return console


def drive_settings(candidate: Any, config: dict[str, Any], target: FixtureTarget) -> dict[str, Any]:
    browser_config = config["browser"]
    argv = browser_config["argv"]
    _require(
        isinstance(argv, list) and argv and all(isinstance(part, str) for part in argv),
        "settings_browser_launcher_invalid",
    )
    _require(console_path_allowed(browser_config), "settings_console_path_unencrypted")
    candidate.port_forward()
    status, agent = _api(
        candidate,
        "POST",
        "/agents",
        {
            "name": AGENT_NAME,
            "repo_full_name": target.repository,
            "channel": {"kind": "github", "address": target.repository},
        },
    )
    _require(status == 201 and isinstance(agent, dict), f"settings_agent_http_{status}")
    agent_id = str(agent["id"])
    status, _ = _api(
        candidate,
        "POST",
        f"/agents/{agent_id}/factory-autonomy/workflows",
        {
            "repository": {
                "kind": "github",
                "host": "github.com",
                "project_id": str(target.repository_id),
                "path": target.repository,
            },
            "workflow_id": target.wrapper_workflow_id,
        },
    )
    _require(status == 201, f"settings_enrollment_http_{status}")
    enrolled = _readback(candidate, agent_id)
    console = _console_forward(candidate, browser_config["console_address"])
    request = {
        "console": console,
        "agent_name": AGENT_NAME,
        "workflow_id": target.wrapper_workflow_id,
        "code_a": _login_code(candidate, SUBJECT_A),
        "code_b": _login_code(candidate, SUBJECT_B),
        "subject_b": SUBJECT_B,
    }
    completed = subprocess.run(
        argv,
        cwd=ROOT,
        env={**os.environ, "CURIE_SETTINGS_BROWSER_INPUT": json.dumps(request)},
        capture_output=True,
        text=True,
        timeout=1800,
    )
    candidate.evidence["settings_browser_stderr_tail"] = completed.stderr[-2000:]
    browser = browser_observations(completed.stdout, completed.returncode)
    candidate.evidence["settings_browser"] = browser
    final = _readback(candidate, agent_id)
    judgments = judge_settings(enrolled, browser, final, target.wrapper_workflow_id)
    return {
        "status": "pass",
        "scope": "deployed_console_settings",
        "actor_role": "console_operator",
        "external_command": ["<browser launcher>", BROWSER_PROGRAM],
        "run_ids": [],
        "judgments": judgments,
        "browser_steps": browser["steps"],
    }


def live_settings(
    config: dict[str, Any], target: FixtureTarget, sha: str, evidence: Path
) -> dict[str, Any]:
    from proactive_ci_live import _run_candidate

    def run_case(candidate: Any) -> dict[str, Any]:
        candidate.install(egress_cidrs=(), extra_values=settings_values(target))
        return drive_settings(candidate, config, target)

    return _run_candidate(config, target, sha, evidence, run_case)
