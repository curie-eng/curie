"""Acceptance driver for scheduled factory CI repairs."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from proactive_ci_observation import (
    FixtureTarget,
    Unverified,
    judge_fixture,
    read_object,
    write_observation,
)
from proactive_ci_settings import scripted_settings

CASES = (
    "settings",
    "nightly",
    "repair",
    "github-once",
    "slack-always",
    "duplicate",
    "exclusions",
    "false-success",
    "scope",
    "permissions",
    "unknown",
)
REHEARSAL = "relay-rehearsal"
ROOT = Path(__file__).resolve().parents[2]


def scripted_smoke(config: dict[str, Any], fixture: FixtureTarget) -> dict[str, Any]:
    recorded = read_object(Path(config["recording"]))
    result = judge_fixture(
        fixture,
        recorded["wrapper"],
        recorded["dispatch"],
        recorded["child"],
        recorded["jobs"],
        recorded["vitest"],
        recorded["checks"],
    )
    return {"status": "pass", "scope": "scripted_scheduled_observation", **result}


def _verify_settings(
    mode: str, config: dict[str, Any], candidate: str, evidence: Path
) -> dict[str, Any]:
    """The settings case: autonomy set and read back on a deployed console."""

    row: dict[str, Any] = {
        "case": "settings",
        "command": [
            "python3",
            "tools/factory-e2e/proactive_ci.py",
            "verify",
            "--case",
            "settings",
            "--candidate",
            candidate,
        ],
        "candidate_sha": candidate,
        "fixture_head_sha": None,
        "run_ids": [],
    }
    fixture = FixtureTarget(**config["fixture"])
    try:
        if mode == "scripted":
            result = scripted_settings(read_object(Path(config["recording"])), fixture)
        else:
            from proactive_ci_settings import live_settings

            result = live_settings(config, fixture, candidate, evidence)
    except Unverified as error:
        result = {"status": "fail", "reason": str(error)}
    except (KeyError, TypeError, ValueError):
        result = {"status": "fail", "reason": "settings_observation_unavailable"}
    return {**row, "actor_role": "console_operator", **result}


def execute(
    phase: str,
    candidate: str,
    config: dict[str, Any],
    evidence: Path,
    case: str,
) -> dict[str, Any]:
    mode = config.get("mode")
    if mode not in ("scripted", "live"):
        raise Unverified("invalid_fixture_mode")
    if phase == "verify":
        if case == REHEARSAL:
            if mode != "live":
                raise Unverified("relay_rehearsal_requires_live_mode")
            from proactive_ci_live import live_repair

            return live_repair(config, FixtureTarget(**config["fixture"]), candidate, evidence)
        cases = CASES if case == "all" else (case,)
        rows = [
            _verify_settings(mode, config, candidate, evidence)
            if name == "settings"
            else {
                "case": name,
                "status": "pending",
                "reason": "downstream_product_check_unavailable",
                "command": [
                    "python3",
                    "tools/factory-e2e/proactive_ci.py",
                    "verify",
                    "--case",
                    name,
                    "--candidate",
                    candidate,
                ],
                "actor_role": None,
                "candidate_sha": candidate,
                "fixture_head_sha": None,
                "run_ids": [],
            }
            for name in cases
        ]
        statuses = {row["status"] for row in rows}
        status = "fail" if "fail" in statuses else "pending" if "pending" in statuses else "pass"
        return {"status": status, "cases": rows}
    if mode == "scripted":
        if phase == "cleanup":
            return {"status": "pass", "scope": "scripted_no_external_resources"}
        fixture = FixtureTarget(**config["fixture"])
        if phase == "preflight":
            read_object(Path(config["recording"]))
            return {"status": "pass", "scope": "scripted_input_validation"}
        return scripted_smoke(config, fixture)

    from proactive_ci_live import clean_fixture, live_preflight, live_smoke

    if phase == "cleanup":
        return clean_fixture(config, candidate, evidence)
    fixture = FixtureTarget(**config["fixture"])
    if phase == "preflight":
        return live_preflight(config, fixture, candidate, evidence)
    return live_smoke(config, fixture, candidate, evidence)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("preflight", "smoke", "verify", "cleanup"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--case", choices=("all", *CASES, REHEARSAL))
    args = parser.parse_args()
    if args.case is not None and args.phase != "verify":
        parser.error("--case requires verify")

    report = {
        "phase": args.phase,
        "candidate_sha": args.candidate,
        "time_utc": datetime.now(UTC).isoformat(),
    }
    try:
        args.evidence_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        candidate = subprocess.check_output(
            ["git", "rev-parse", "--verify", "HEAD^{commit}"],
            cwd=ROOT,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        if args.candidate != candidate:
            raise Unverified("candidate_head_mismatch")
        config = read_object(args.config)
        report.update(execute(args.phase, candidate, config, args.evidence_dir, args.case or "all"))
    except Unverified as error:
        report.update(status="fail", reason=str(error))
    except KeyboardInterrupt:
        report.update(status="fail", reason="interrupted")
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        report.update(status="fail", reason="input_or_environment_unavailable")
    try:
        write_observation(args.evidence_dir / f"{args.phase}.json", report)
    except OSError:
        report.update(status="fail", reason="evidence_write_failed")
    print(json.dumps(report))
    return 0 if report["status"] == "pass" else 1


if __name__ == "__main__":
    sys.exit(main())
