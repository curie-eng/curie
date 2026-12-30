"""Run the scripted intake and decision proofs through the product test entry points."""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any
from xml.etree import ElementTree

from proactive_ci_observation import Unverified, positive_id

_ROOT = Path(__file__).resolve().parents[2]
_ADMISSION = "test_scheduled_nightly_admission"
_RESOLVER = "test_scheduled_nightly_resolver"
_SURFACES = "test_factory_decision_surfaces"
_GITHUB = "test_factory_decision_github"
_SLACK = "test_factory_decision_slack"
_CONSOLE = "test_factory_decision_console"
_SCOPE = "test_factory_decision_scope"

PROBES = {
    "nightly": (
        (_ADMISSION, "test_one_admission_starts_one_repair"),
        (_SCOPE, "test_a_scope_the_policy_admits_proceeds_with_no_row"),
    ),
    "github-once": (
        (_SURFACES, "test_one_decision_reads_the_same_on_github_slack_and_the_console"),
        (_GITHUB, "test_allow_once_by_a_write_collaborator_applies[webhook]"),
        (_GITHUB, "test_allow_once_by_a_write_collaborator_applies[poll]"),
        (_SCOPE, "test_allow_once_covers_its_scope_and_another_path_asks_again"),
    ),
    "slack-always": (
        (_SLACK, "test_always_allow_sets_only_this_workflows_override"),
        (_CONSOLE, "test_always_allow_sets_only_that_workflows_level_and_reads_back"),
    ),
    "duplicate": (
        (_ADMISSION, "test_duplicate_poll_adds_nothing"),
        (_SURFACES, "test_a_console_allow_once_is_already_decided_on_slack_and_github"),
        (_SURFACES, "test_a_github_always_allow_is_already_decided_on_the_console_and_slack"),
    ),
    "exclusions": (
        (_RESOLVER, "test_case2_next_nightly_is_not_selected_and_heads_come_from_the_child"),
        (_RESOLVER, "test_wrong_branch"),
        (_RESOLVER, "test_failed_before_tests_setup_failure"),
        (_RESOLVER, "test_already_fixed_by_a_newer_green_head_that_is_ahead"),
        (_RESOLVER, "test_a_known_unselected_cron_survives_a_failed_child_read"),
    ),
    "permissions": (
        (_GITHUB, "test_always_allow_by_a_maintainer_sets_the_workflow_level"),
        (
            _SLACK,
            "test_allow_once_from_a_linked_writer_resumes_the_run_once_and_a_redelivery_replays_it",
        ),
        (
            _SURFACES,
            "test_unrelated_actors_are_refused_everywhere_and_an_eligible_one_decides_once[github]",
        ),
        (
            _SURFACES,
            "test_unrelated_actors_are_refused_everywhere_and_an_eligible_one_decides_once[slack]",
        ),
        (
            _SURFACES,
            "test_unrelated_actors_are_refused_everywhere_and_an_eligible_one_decides_once[console]",
        ),
        (_SLACK, "test_a_link_revoked_between_the_authority_read_and_the_save_writes_nothing"),
        (_CONSOLE, "test_refusal_link_revoked_during_the_provider_read"),
    ),
}
_ROLES = {
    "nightly": "factory_app",
    "github-once": "github_collaborator",
    "slack-always": "linked_slack_engineer",
    "duplicate": "multiple_surfaces",
    "exclusions": "factory_app",
    "permissions": "eligible_and_refused_engineers",
}


def _selector(module: str, name: str) -> str:
    return f"apps/api/tests/{module}.py::{name}"


def _scripted_witnesses(
    cases: tuple[str, ...], evidence: Path
) -> tuple[list[str], dict[tuple[str, str], str]]:
    probes = set().union(*(PROBES[case] for case in cases))
    if not probes:
        raise Unverified("scripted_witnesses_missing")
    command = [sys.executable, "-m", "pytest", "-q", *(_selector(*test) for test in sorted(probes))]
    with tempfile.TemporaryDirectory(prefix="proactive-matrix-", dir=evidence) as scratch:
        receipt = Path(scratch) / "tests.xml"
        result = subprocess.run(
            [*command, "--junitxml", str(receipt)],
            cwd=_ROOT,
            capture_output=True,
            timeout=240,
            check=False,
        )
        try:
            report = ElementTree.parse(receipt)
        except (OSError, ElementTree.ParseError):
            raise Unverified("scripted_witness_receipt_unavailable") from None
        observed = {}
        for test in report.iter("testcase"):
            module = (test.get("classname") or "").rsplit(".", 1)[-1]
            name = test.get("name") or ""
            outcome = "pass" if len(test) == 0 else "fail"
            if (module, name) in observed:
                outcome = "fail"
            observed[module, name] = outcome
        if result.returncode not in (0, 1) or (
            result.returncode == 1 and all(observed.get(probe) == "pass" for probe in probes)
        ):
            raise Unverified("scripted_witness_process_failed")
    return command, observed


def scripted_cases(
    names: tuple[str, ...],
    legs: dict[str, dict[str, Any]],
    repairs: dict[str, dict[str, Any]],
    evidence: Path,
) -> dict[str, dict[str, Any]]:
    cases = tuple(name for name in names if name in PROBES)
    if not cases:
        return {}
    try:
        leg = legs["leg_2_substituted_admission"]
        resolution = leg["resolution"]
        wrapper, child = (positive_id(resolution[key]) for key in ("wrapper_id", "child_id"))
        fixture_sha = resolution["fixture_head_sha"]
        if leg["admission"]["work_item_id"] is None or len(fixture_sha) != 40:
            raise Unverified("scripted_case_admission_missing")
        command, observed = _scripted_witnesses(cases, evidence)
    except Unverified as error:
        return {name: {"status": "fail", "reason": str(error)} for name in cases}
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        return {
            name: {"status": "fail", "reason": "scripted_case_evidence_unavailable"}
            for name in cases
        }

    rows = {}
    for name in cases:
        checks = [
            {"selector": _selector(*probe), "outcome": observed.get(probe, "missing")}
            for probe in PROBES[name]
        ]
        row: dict[str, Any] = {
            "actor_role": _ROLES[name],
            "fixture_head_sha": fixture_sha,
            "run_ids": [wrapper, child],
            "external_command": command,
            "witnesses": checks,
        }
        if name == "nightly":
            verified = [
                item
                for item in repairs.get("repair", {}).get("observations", ())
                if item.get("scenario") == "effective" and item.get("outcome") == "verified"
            ]
            if len(verified) != 1 or repairs["repair"].get("status") != "pass":
                row.update(status="fail", reason="nightly_repair_unverified")
            else:
                row["repair"] = verified[0]
        if name == "exclusions":
            read = legs["leg_1_schedule_read"]
            if read.get("status") != "pass" or not read.get("wrapper_run_id"):
                row.update(status="fail", reason="genuine_schedule_read_unverified")
            else:
                row["genuine_schedule"] = read
        if any(check["outcome"] != "pass" for check in checks):
            row.update(status="fail", reason="scripted_witness_did_not_pass")
        rows[name] = {"status": "pass", **row}
    return rows
