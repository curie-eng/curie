"""Scripted acceptance for the scheduled repair publication gate."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
SCENARIOS = {
    "scope": {
        "test_local_patch_publishes_at_trusted": ("local_multi_file", 1),
        "test_shared_scope_waits_then_once_and_always_take_effect": ("shared_once_and_always", 5),
    },
    "unknown": {
        "test_unknown_consumers_ask_before_publication": ("unknown_consumers", 1),
        "test_unknown_allow_once_publishes_the_machine_snapshot_once": (
            "unknown_index_only_resume",
            2,
        ),
        "test_unavailable_scope_refuses_without_publication": ("classification_unavailable", 1),
    },
}
_TEST_MODULE = "apps/api/tests/test_factory_publication_scope.py"


def _observations(report: Path, case: str) -> list[dict[str, Any]]:
    expected = SCENARIOS[case]
    rows = ET.parse(report).getroot().findall(".//testcase")
    if len(rows) != len(expected) or {row.get("name") for row in rows} != set(expected):
        raise ValueError("scripted scope cases did not all execute")
    observations = []
    for row in rows:
        if any(row.find(tag) is not None for tag in ("failure", "error", "skipped")):
            raise ValueError("scripted scope case did not pass")
        name = row.attrib["name"]
        scenario, run_count = expected[name]
        properties = {
            prop.attrib["name"]: prop.attrib["value"] for prop in row.findall("properties/property")
        }
        head = properties["fixture_head_sha"]
        run_ids = json.loads(properties["run_ids"])
        if (
            properties["scenario"] != scenario
            or re.fullmatch(r"[a-f0-9]{40}", head) is None
            or not isinstance(run_ids, list)
            or len({uuid.UUID(value) for value in run_ids}) != run_count
            or len(run_ids) != run_count
        ):
            raise ValueError("scripted scope case lacks fixture or execution evidence")
        observations.append(
            {
                "scenario": scenario,
                "command": ["python3", "-m", "pytest", f"{_TEST_MODULE}::{name}"],
                "actor_role": (
                    "maintainer_and_factory_worker" if run_count > 1 else "factory_worker"
                ),
                "fixture_head_sha": head,
                "run_ids": run_ids,
                "outcome": "pass",
            }
        )
    return observations


def scope_case(
    mode: str, _config: dict[str, Any], candidate: str, evidence: Path, case: str
) -> dict[str, Any]:
    command = [
        "python3",
        "tools/factory-e2e/proactive_ci.py",
        "verify",
        "--case",
        case,
        "--candidate",
        candidate,
    ]
    row: dict[str, Any] = {
        "case": case,
        "command": command,
        "candidate_sha": candidate,
        "actor_role": "maintainer_and_factory_worker",
        "fixture_head_sha": None,
        "run_ids": [],
    }
    if mode != "scripted":
        return {**row, "status": "pending", "reason": "live_scope_campaign_awaits_merged_candidate"}
    try:
        with tempfile.TemporaryDirectory(prefix=f"{case}-", dir=evidence) as scratch:
            report = Path(scratch) / "report.xml"
            selectors = [f"{_TEST_MODULE}::{name}" for name in SCENARIOS[case]]
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pytest",
                    "-q",
                    "-o",
                    "junit_family=xunit1",
                    "--junitxml",
                    str(report),
                    *selectors,
                ],
                cwd=ROOT,
                env={
                    **os.environ,
                    "CI_REQUIRE_POSTGRES_TESTS": "1",
                    "CI_REQUIRE_VALKEY_TESTS": "1",
                },
                stdout=sys.stderr,
                check=False,
            )
            if result.returncode:
                return {**row, "status": "fail", "reason": "scripted_scope_command_failed"}
            observations = _observations(report, case)
    except (KeyError, TypeError, ValueError, OSError, ET.ParseError):
        return {**row, "status": "fail", "reason": "scripted_scope_evidence_unavailable"}
    return {
        **row,
        "status": "pass",
        "scope": "scripted_publication_gate",
        "fixture_head_sha": observations[0]["fixture_head_sha"],
        "run_ids": [run for observation in observations for run in observation["run_ids"]],
        "observations": observations,
    }
