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
from dataclasses import asdict
from pathlib import Path
from typing import Any

from proactive_ci_observation import (
    SLACK_ANSWER_PENDING,
    SLACK_ANSWER_SUBSTITUTION,
    FixtureTarget,
    Unverified,
    read_object,
    write_observation,
)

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


LIVE_SEEDS = {
    "service": ("service_structure", "factory_app", None),
    "github-once": ("shared_contract", "github_collaborator", "allowed_once"),
    "slack-always": ("shared_contract", "github_collaborator", "always_allowed"),
    "unknown": ("unknown", "linked_console_engineer", "allowed_once"),
}
SCOPE_SEEDS = ("service", "github-once", "slack-always")
# The raised-level follow-up is recorded as its own stage beside its seed.
FOLLOWUP = "raised-level"
# A live campaign may leave the follow-up out of its slot plan. It then gets no
# authorization and no session, and its stage is reported pending.
DEFERRED = "deferred"
FOLLOWUP_DEFERRED = "raised_level_deferred"
# A live campaign may also leave one whole seed out of its slot plan. It gets
# no authorization, no stage and no session, and its rows are reported pending.
SEED_DEFERRED = "seed_deferred"


def deferred_seed(plans: dict[str, Any]) -> str | None:
    """The one seed a live campaign's slot plan leaves out, or None.

    Only one seed may be deferred, every other seed must be live, and the
    deferred seed carries no slot for itself, its resume or its follow-up."""

    deferred = [seed for seed, plan in plans.items() if plan.get("model_mode") == DEFERRED]
    if not deferred:
        return None
    plan = plans[deferred[0]]
    if (
        len(deferred) != 1
        or any(p.get("model_mode") != "live" for s, p in plans.items() if s != deferred[0])
        or any(
            (spec or {}).get("slot") is not None
            for spec in (plan, plan.get("resume"), plan.get("followup"))
        )
    ):
        raise Unverified("scheduled_seed_deferral_invalid")
    return deferred[0]


def spec_followup_deferred(spec: dict[str, Any]) -> bool:
    """Whether a slack-always plan leaves its raised-level follow-up out.

    Only a live plan may defer it, and a deferred follow-up carries no slot."""

    follow = spec.get("followup")
    if not isinstance(follow, dict) or follow.get("model_mode") != DEFERRED:
        return False
    if follow.get("slot") is not None or spec.get("model_mode") != "live":
        raise Unverified("scheduled_followup_deferral_invalid")
    return True


def followup_deferred(plans: dict[str, Any]) -> bool:
    """Whether the campaign's slot plan leaves the raised-level follow-up out."""

    skipped = deferred_seed(plans)
    if skipped == "slack-always":
        # A deferred seed never reaches its follow-up.
        return True
    if not spec_followup_deferred(plans.get("slack-always", {})):
        return False
    if any(plan.get("model_mode") != "live" for seed, plan in plans.items() if seed != skipped):
        raise Unverified("scheduled_followup_deferral_invalid")
    return True


def campaign_order(plans: dict[str, Any]) -> tuple[str, ...]:
    """The seeds in the order their sessions run.

    A live campaign runs its seeds in the order of the slots its plan gives
    them, so the plan, not the seed list, decides which seeds the remaining
    slots reach first. A seed the plan defers is left out. Any other campaign
    keeps the seed list's order."""

    if set(plans) != set(LIVE_SEEDS):
        raise Unverified("scheduled_campaign_seed_set_invalid")
    skipped = deferred_seed(plans)
    if skipped is None and any(plan.get("model_mode") != "live" for plan in plans.values()):
        return tuple(LIVE_SEEDS)
    slots = {seed: plans[seed].get("slot") for seed in LIVE_SEEDS if seed != skipped}
    if any(type(slot) is not int for slot in slots.values()) or len(set(slots.values())) != len(
        slots
    ):
        raise Unverified("scheduled_campaign_slot_plan_invalid")
    return tuple(sorted(slots, key=slots.__getitem__))


def _fixture_identity(fixture: FixtureTarget) -> dict[str, Any]:
    return {
        key: value
        for key, value in asdict(fixture).items()
        if key not in ("head_sha", "assertion", "wrapper_run_id")
    }


def record_seed(
    evidence: Path, seed: str, candidate: str, fixture: FixtureTarget, result: dict[str, Any]
) -> None:
    directory = evidence / seed
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    write_observation(
        directory / "scheduled-repair.json",
        {**result, "seed": seed, "candidate_sha": candidate, "fixture": _fixture_identity(fixture)},
    )


def require_same_candidate(prior: str, candidate: str, evidence_name: str) -> None:
    if (
        not isinstance(prior, str)
        or re.fullmatch(r"[a-f0-9]{40}", prior) is None
        or re.fullmatch(r"[a-f0-9]{40}", candidate) is None
    ):
        raise Unverified(f"scheduled_candidate_evidence_invalid_{evidence_name}")
    if prior == candidate:
        return
    diff = subprocess.run(
        ["git", "diff", "--quiet", prior, candidate, "--", ".", ":!tools/factory-e2e"],
        cwd=ROOT,
        capture_output=True,
        check=False,
    )
    if diff.returncode == 1:
        raise Unverified(f"scheduled_seed_candidate_product_diff_{evidence_name}")
    if diff.returncode != 0:
        raise Unverified(f"scheduled_candidate_comparison_unavailable_{evidence_name}")


def _publication_proved(result: dict[str, Any], head: str, scope: str, outcome: str) -> bool:
    runs = result.get("run_ids")
    return (
        isinstance(head, str)
        and re.fullmatch(r"[a-f0-9]{40}", head) is not None
        and result.get("fixture_head_sha") == head
        and result.get("classified_scope") == scope
        and result.get("outcome") == outcome
        and isinstance(runs, list)
        and len(runs) == 3
        and all(type(run) is int and run > 0 for run in runs)
        and len(set(runs)) == 3
        and result.get("nightly_run_id") == runs[-1]
    )


def read_seed(
    evidence: Path, seed: str, candidate: str, config: dict[str, Any], fixture: FixtureTarget
) -> dict[str, Any] | None:
    try:
        result = read_object(evidence / seed / "scheduled-repair.json")
    except FileNotFoundError:
        return None
    except (Unverified, OSError, ValueError):
        raise Unverified(f"scheduled_seed_evidence_unreadable_{seed}") from None
    if result.get("seed") != seed or result.get("fixture") != _fixture_identity(fixture):
        raise Unverified(f"scheduled_seed_fixture_mismatch_{seed}")
    require_same_candidate(result.get("candidate_sha"), candidate, seed)
    plan = config.get("campaign_seeds", {}).get(seed, config.get("scheduled_repair", {}))
    scope, actor, decision = LIVE_SEEDS[seed]
    if (
        result.get("status") != "pass"
        or result.get("actor_role") != actor
        or result.get("decision_state") != decision
        or result.get("model_mode") not in ("live", "scripted")
        or result.get("model_mode") != plan.get("model_mode", result.get("model_mode"))
        or not _publication_proved(
            result, plan.get("head_sha", fixture.head_sha), scope, "verified"
        )
    ):
        raise Unverified(f"scheduled_seed_evidence_invalid_{seed}")
    if seed == "slack-always" and (
        result.get("substituted") != SLACK_ANSWER_SUBSTITUTION
        or result.get("pending_observations") != list(SLACK_ANSWER_PENDING)
    ):
        raise Unverified("scheduled_seed_evidence_invalid_slack_substitution")
    return {key: value for key, value in result.items() if key != "fixture"}


def read_followup(
    evidence: Path, candidate: str, config: dict[str, Any], fixture: FixtureTarget
) -> dict[str, Any] | None:
    """The recorded raised-level stage of a slack-always seed, or None before it ran."""
    try:
        result = read_object(evidence / FOLLOWUP / "scheduled-repair.json")
    except FileNotFoundError:
        return None
    except (Unverified, OSError, ValueError):
        raise Unverified("scheduled_followup_evidence_unreadable") from None
    if result.get("seed") != FOLLOWUP or result.get("fixture") != _fixture_identity(fixture):
        raise Unverified("scheduled_followup_fixture_mismatch")
    require_same_candidate(result.get("candidate_sha"), candidate, FOLLOWUP)
    plan = config.get("campaign_seeds", {}).get("slack-always", config.get("scheduled_repair", {}))
    planned_mode = plan.get("followup", {}).get("model_mode")
    if (
        result.get("status") != "pass"
        or result.get("model_mode") not in ("live", "scripted")
        or (planned_mode is not None and result.get("model_mode") != planned_mode)
        or not _publication_proved(
            result,
            plan.get("followup", {}).get("head_sha"),
            "shared_contract",
            "verified_without_another_decision",
        )
    ):
        raise Unverified("scheduled_seed_evidence_invalid_raised_level")
    return {key: value for key, value in result.items() if key != "fixture"}


def _live_scope(
    config: dict[str, Any], candidate: str, evidence: Path, case: str
) -> dict[str, Any]:
    fixture = FixtureTarget(**config["fixture"])
    plans = config.get("campaign_seeds", {})
    skipped = deferred_seed(plans)
    deferred = followup_deferred(plans)
    seeds = SCOPE_SEEDS if case == "scope" else ("unknown",)
    observations = []
    for seed in seeds:
        if seed == skipped:
            continue
        result = read_seed(evidence, seed, candidate, config, fixture)
        if result is None:
            raise Unverified(f"scheduled_seed_evidence_missing_{seed}")
        observations.append(result)
        if seed == "slack-always" and not deferred:
            follow = read_followup(evidence, candidate, config, fixture)
            if follow is None:
                raise Unverified("scheduled_seed_evidence_missing_raised_level")
            observations.append(follow)
    if skipped in seeds:
        stages = [skipped, FOLLOWUP] if skipped == "slack-always" else [skipped]
        pending = {"reason": SEED_DEFERRED, "pending_stages": stages}
    elif deferred and case == "scope":
        pending = {"reason": FOLLOWUP_DEFERRED, "pending_stages": [FOLLOWUP]}
    else:
        pending = {}
    if not observations:
        return {"status": "pending", **pending, "observations": []}
    return {
        "status": "pending" if pending else "pass",
        **pending,
        "actor_role": (
            list(
                dict.fromkeys(
                    result["actor_role"] for result in observations if "actor_role" in result
                )
            )
            if case == "scope"
            else observations[0]["actor_role"]
        ),
        "scope": "scheduled_fixture_publication_gate",
        "fixture_head_sha": observations[-1]["fixture_head_sha"],
        "run_ids": [run for result in observations for run in result["run_ids"]],
        "observations": observations,
    }


def scope_case(
    mode: str, config: dict[str, Any], candidate: str, evidence: Path, case: str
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
        "actor_role": "maintainer_and_factory_worker" if mode == "scripted" else None,
        "fixture_head_sha": None,
        "run_ids": [],
    }
    if mode == "live":
        try:
            return {**row, **_live_scope(config, candidate, evidence, case)}
        except Unverified as error:
            return {**row, "status": "fail", "reason": str(error)}
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
            return {**row, "status": "fail", "reason": "scheduled_seed_evidence_unavailable"}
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
