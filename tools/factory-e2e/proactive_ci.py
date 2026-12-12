"""Acceptance driver for scheduled factory CI repairs."""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
from collections.abc import Callable
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from proactive_ci_admission import GENUINE_TRIGGER, SUBSTITUTED_TRIGGER
from proactive_ci_observation import (
    FixtureTarget,
    Unverified,
    read_object,
    replay_observation,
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
SCOPE_CASES = ("scope", "unknown")
VERIFICATION_CASES = ("repair", "false-success")
SCOPE_UNAVAILABLE = "scope_publication_judge_unavailable"
# The admission proof's two legs (README "Scheduled CI acceptance"): leg 1 reads
# a genuine schedule run of the real nightly, leg 2 admits a manual fixture run
# with its event and cron substituted.
LEG_CASES = ("schedule-read", "substituted-admission")
LEGS = {
    "schedule-read": ("leg_1_schedule_read", "leg-1-schedule-read"),
    "substituted-admission": ("leg_2_substituted_admission", "leg-2-substituted-admission"),
}
# Every step after settings needs a proved admission.
ADMISSION_STEPS = CASES[1:]
ROOT = Path(__file__).resolve().parents[2]


def scripted_smoke(config: dict[str, Any], fixture: FixtureTarget) -> dict[str, Any]:
    recorded = read_object(Path(config["recording"]))
    result = asyncio.run(replay_observation(fixture, recorded))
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


def _scripted_leg(leg: str, config: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    from proactive_ci_legs import replay_schedule_read, scripted_substituted_admission

    paths = config["leg_recordings"]
    if leg == "schedule-read":
        recording = read_object(Path(paths["schedule_read"]))
        return asyncio.run(replay_schedule_read(recording["nightly"], recording)), recording
    recording = read_object(Path(paths["substituted_admission"]))
    facts = read_object(Path(paths["admission_facts"]))
    report = asyncio.run(scripted_substituted_admission(recording, facts))
    return report, recording


def _live_leg(
    leg: str, candidate: str, config: dict[str, Any], evidence: Path
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if leg == "schedule-read":
        from proactive_ci_legs import live_schedule_read

        return live_schedule_read(config)
    from proactive_ci_live import live_substituted_admission

    fixture = FixtureTarget(**config["fixture"])
    return live_substituted_admission(config, fixture, candidate, evidence)


def run_leg(
    leg: str, mode: str, candidate: str, config: dict[str, Any], evidence: Path
) -> dict[str, Any]:
    """Run one leg, write its report and the recording beside it."""

    key, stem = LEGS[leg]
    recording: dict[str, Any] | None = None
    try:
        if mode == "scripted":
            report, recording = _scripted_leg(leg, config)
        else:
            report, recording = _live_leg(leg, candidate, config, evidence)
    except Unverified as error:
        report = {"status": "fail", "reason": str(error)}
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        report = {"status": "fail", "reason": "leg_input_or_environment_unavailable"}
    report = {**report, "leg": key, "candidate_sha": candidate, "mode": mode}
    if recording is not None:
        name = f"{stem}.recording.json"
        write_observation(evidence / name, recording)
        report["recording"] = name
    write_observation(evidence / f"{stem}.json", report)
    return report


def read_leg(leg: str, candidate: str, evidence: Path, mode: str) -> dict[str, Any]:
    """A leg another verify wrote for this same candidate in this same mode,
    else a failed leg: a scripted replay never stands in for a live leg."""

    key, stem = LEGS[leg]
    path = evidence / f"{stem}.json"
    if not path.exists():
        return {"leg": key, "status": "fail", "reason": "leg_evidence_missing"}
    try:
        report = read_object(path)
    except (Unverified, ValueError, OSError):
        return {"leg": key, "status": "fail", "reason": "leg_evidence_unreadable"}
    if report.get("candidate_sha") != candidate:
        return {"leg": key, "status": "fail", "reason": "leg_evidence_other_candidate"}
    if report.get("mode") != mode:
        return {"leg": key, "status": "fail", "reason": "leg_evidence_other_mode"}
    return report


def admission_label(legs: dict[str, dict[str, Any]]) -> tuple[str, list[str]]:
    """What the two legs prove about admission, and the legs that failed.

    Leg 2 counts as a genuine schedule admission only when its run's event
    really was ``schedule``; a substituted manual run is labelled as one.
    """

    failed = [key for key, report in legs.items() if report.get("status") != "pass"]
    if failed:
        return "failed", failed
    leg_2 = legs["leg_2_substituted_admission"]
    basis, event = leg_2.get("trigger"), leg_2.get("original_event")
    if basis == SUBSTITUTED_TRIGGER and event == "workflow_dispatch":
        return f"passed ({SUBSTITUTED_TRIGGER})", []
    if basis == GENUINE_TRIGGER and event == "schedule":
        return f"passed ({GENUINE_TRIGGER})", []
    return "failed", ["leg_2_substituted_admission"]


def _step(name: str, candidate: str, admission: str, failed: list[str]) -> dict[str, Any]:
    row: dict[str, Any] = {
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
    if name in ADMISSION_STEPS:
        row["admission"] = admission
        if failed:
            # The step's own product check stays unclaimed either way.
            row.update(status="fail", reason="scheduled_admission_unproved", failed_legs=failed)
    return row


def _scope_judgment(
    mode: str,
    config: dict[str, Any],
    candidate: str,
    evidence: Path,
    name: str,
    *,
    observed: dict[str, Any] | None = None,
) -> dict[str, Any]:
    try:
        from proactive_ci_scope import scope_case
    except ModuleNotFoundError as error:
        if error.name != "proactive_ci_scope":
            raise
        verdict = {"status": "pending", "reason": SCOPE_UNAVAILABLE}
    else:
        verdict = scope_case(mode, config, candidate, evidence, name)
    if observed is None:
        return verdict
    return {
        **{key: value for key, value in observed.items() if key not in ("reason", "outcome")},
        **verdict,
        "fixture_head_sha": verdict.get("fixture_head_sha") or observed["fixture_head_sha"],
        "run_ids": verdict.get("run_ids") or observed["run_ids"],
    }


def verify(
    mode: str, candidate: str, config: dict[str, Any], evidence: Path, case: str
) -> dict[str, Any]:
    live_service = (
        mode == "live"
        and "scheduled_repair" in config
        and case
        in (
            "all",
            "nightly",
            "repair",
            "github-once",
            "slack-always",
            "unknown",
            "duplicate",
            "permissions",
        )
    )
    if live_service:
        ran = ("schedule-read",)
    else:
        ran = LEG_CASES if case == "all" else tuple(leg for leg in LEG_CASES if leg == case)
    legs = {
        LEGS[leg][0]: (
            run_leg(leg, mode, candidate, config, evidence)
            if leg in ran
            else read_leg(leg, candidate, evidence, mode)
        )
        for leg in LEG_CASES
    }
    live_repair: dict[str, Any] | None = None
    if live_service and legs["leg_1_schedule_read"].get("status") == "pass":
        from proactive_ci_live import SERVICE_INSTALL, live_scheduled_repair

        try:
            seed = config["scheduled_repair"].get("seed", "service")
            expected_seed = {
                "nightly": "service",
                "repair": "service",
                "github-once": "github-once",
                "slack-always": "slack-always",
                "duplicate": "github-once",
                "permissions": "github-once",
                "unknown": "unknown",
            }
            if case != "all" and expected_seed[case] != seed:
                raise Unverified("scheduled_repair_seed_mismatch")
            fixture = FixtureTarget(**config["fixture"])
            live_repair = live_scheduled_repair(
                config, fixture, candidate, evidence / SERVICE_INSTALL
            )
            follow = live_repair.get("followup")
            if (
                seed == "slack-always"
                and isinstance(follow, dict)
                and follow.get("status") == "pending"
            ):
                # The follow-up never ran, so the row cannot pass on its seed alone.
                live_repair = {
                    **live_repair,
                    "status": "pending",
                    "reason": follow.get("reason"),
                    "pending_stages": ["raised-level"],
                }
            if seed == "unknown" and live_repair["status"] == "pass":
                from proactive_ci_scope import record_seed

                record_seed(evidence, seed, candidate, fixture, live_repair)
        except Unverified as error:
            live_repair = {"status": "fail", "reason": str(error)}
        except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
            live_repair = {"status": "fail", "reason": "scheduled_repair_unavailable"}
        if live_repair.get("leg_2") is not None:
            leg_2 = {
                **live_repair["leg_2"],
                "candidate_sha": candidate,
                "mode": mode,
                "leg": "leg_2_substituted_admission",
            }
            legs["leg_2_substituted_admission"] = leg_2
            write_observation(evidence / "leg-2-substituted-admission.json", leg_2)
    admission, failed = admission_label(legs)
    # A leg case reports the steps that depend on admission; settings does not.
    steps = CASES if case == "all" else ADMISSION_STEPS if case in LEG_CASES else (case,)
    judges: dict[str, dict[str, Any]] = {}
    if live_repair is not None:
        seed = config["scheduled_repair"].get("seed", "service")
        live_rows = {
            "service": ("nightly", "repair"),
            "github-once": ("github-once", "duplicate", "permissions"),
        }.get(seed, (seed,))
        if case != "all" and case not in live_rows:
            judges[case] = {"status": "fail", "reason": "scheduled_repair_seed_mismatch"}
        else:
            judges.update(dict.fromkeys(live_rows, live_repair))
    if mode == "scripted" and not failed and case not in LEG_CASES:
        from proactive_ci_cases import scripted_cases
        from proactive_ci_verification import verification_case

        repairs = {
            name: verification_case(mode, config, candidate, evidence, name)
            for name in VERIFICATION_CASES
            if name in steps or (name == "repair" and "nightly" in steps)
        }
        judges.update(repairs)
        judges.update(scripted_cases(steps, legs, repairs, evidence))
        judges.update(
            {
                name: _scope_judgment(mode, config, candidate, evidence, name)
                for name in SCOPE_CASES
                if name in steps
            }
        )
    if mode == "live" and not failed and case in SCOPE_CASES:
        observed = judges.get(case)
        if observed is None or observed["status"] == "pass":
            judges[case] = _scope_judgment(
                mode, config, candidate, evidence, case, observed=observed
            )

    rows = []
    for name in steps:
        if name == "settings":
            rows.append(_verify_settings(mode, config, candidate, evidence))
            continue
        row = _step(name, candidate, admission, failed)
        if name in judges:
            if judges[name].get("status") == "pass":
                row.pop("reason")
            row.update(judges[name])
        rows.append(row)
    statuses = {
        row["status"]
        for row in rows
        if not (
            mode == "scripted"
            and case == "all"
            and row["case"] in SCOPE_CASES
            and row.get("reason") == SCOPE_UNAVAILABLE
        )
    }
    if any(legs[LEGS[leg][0]].get("status") != "pass" for leg in ran):
        statuses.add("fail")
    status = "fail" if "fail" in statuses else "pending" if "pending" in statuses else "pass"
    return {
        "status": status,
        "legs": legs,
        "admission": admission,
        "cases": rows,
    }


def _campaign_judge(
    name: str,
    judge: Callable[[dict[str, Any], FixtureTarget, str, Path], dict[str, Any]],
    config: dict[str, Any],
    fixture: FixtureTarget,
    candidate: str,
    evidence: Path,
) -> dict[str, Any]:
    directory = evidence / name
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        product = judge(config, fixture, candidate, directory)
    except Unverified as error:
        product = {"status": "fail", "reason": str(error)}
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        product = {"status": "fail", "reason": "scheduled_campaign_control_unavailable"}
    row = {**_step(name, candidate, "scheduled fixture", []), **product}
    if product["status"] == "pass":
        row.pop("reason", None)
    return row


def _reused_seeds(
    config: dict[str, Any], fixture: FixtureTarget, candidate: str, evidence: Path
) -> dict[str, dict[str, Any] | None]:
    """The recorded seed results a campaign reuses. A deferred seed reuses none."""
    from proactive_ci_scope import LIVE_SEEDS, deferred_seed, read_seed

    skipped = deferred_seed(config["campaign_seeds"])
    return {
        seed: None if seed == skipped else read_seed(evidence, seed, candidate, config, fixture)
        for seed in LIVE_SEEDS
    }


def _campaign_preflight(
    config: dict[str, Any],
    fixture: FixtureTarget,
    candidate: str,
    evidence: Path,
    reused: dict[str, dict[str, Any] | None],
) -> dict[str, str]:
    from proactive_ci_scope import (
        FOLLOWUP,
        campaign_order,
        deferred_seed,
        followup_deferred,
        read_followup,
    )

    plans = config["campaign_seeds"]
    # Only a live plan may defer a seed, so a deferral is judged before a
    # scripted plan skips the campaign checks.
    skipped = deferred_seed(plans)
    if not any(plan.get("model_mode") == "live" for plan in plans.values()):
        return {}

    from proactive_ci_preflight import campaign_preflight

    if any(plan.get("model_mode") != "live" for seed, plan in plans.items() if seed != skipped):
        raise Unverified("campaign_preflight_slot_authorizations_mixed_models")
    deferred = followup_deferred(plans)
    # A recorded slack-always seed whose raised-level stage is missing keeps
    # that stage pending, in run order, with a slot of its own, unless the slot
    # plan defers it.
    pending = tuple(
        stage
        for seed in campaign_order(plans)
        for stage in (
            (seed,)
            if reused.get(seed) is None
            else (FOLLOWUP,)
            if seed == "slack-always"
            and not deferred
            and read_followup(evidence, candidate, config, fixture) is None
            else ()
        )
    )
    return campaign_preflight(config, fixture, candidate, evidence, CASES, pending)


def _fixture_at_ref(config: dict[str, Any], fixture: FixtureTarget) -> FixtureTarget:
    """The fixture target at the head its default branch points at now."""
    from proactive_ci_live import fixture_head

    try:
        return replace(fixture, head_sha=fixture_head(config))
    except (Unverified, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        return fixture


def _stage_unreached_followup(
    config: dict[str, Any], plan: dict[str, Any], fixture: FixtureTarget
) -> FixtureTarget:
    """Move the ref onto the registered follow-up when its seed failed first.

    The seeds after it are registered as its descendants, so the ref has to
    pass through it for them to stage. Nothing runs on it: the follow-up stays
    pending and a later retry restages it on the ref after a clean."""
    from proactive_ci_fixture import SEEDS
    from proactive_ci_live import staged_fixture
    from proactive_ci_scope import DEFERRED

    try:
        head = plan["followup"]["head_sha"]
        if fixture.head_sha == head or plan["followup"].get("model_mode") == DEFERRED:
            # A deferred follow-up is not on the staged chain: the seeds after
            # it are registered as children of its seed.
            return fixture
        # The follow-up is registered as a child of whatever the ref is when it
        # runs: its seed's head, or the restore commit of a restaged retry. The
        # staging refuses a ref it is not a direct child of.
        return staged_fixture(
            config, fixture, fixture.head_sha, "raised-level", head, SEEDS["raised-level"].assertion
        )
    except (Unverified, KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        return fixture


def _after_followup(fixture: FixtureTarget, follow: dict[str, Any]) -> FixtureTarget:
    from proactive_ci_fixture import SEEDS

    return replace(
        fixture,
        head_sha=follow["fixture_head_sha"],
        wrapper_run_id=follow["run_ids"][0],
        assertion=SEEDS["raised-level"].assertion,
    )


def _resume_followup(
    row: dict[str, Any],
    fixture: FixtureTarget,
    config: dict[str, Any],
    plan: dict[str, Any],
    candidate: str,
    evidence: Path,
) -> tuple[dict[str, Any], FixtureTarget]:
    """Run only the raised-level stage of a recorded slack-always seed when it is missing."""
    from proactive_ci_live import live_raised_level
    from proactive_ci_scope import FOLLOWUP, followup_deferred, read_followup, record_seed

    try:
        if followup_deferred(config["campaign_seeds"]):
            return row, fixture
        recorded = read_followup(evidence, candidate, config, fixture)
        if recorded is not None:
            return row, fixture
        at = _fixture_at_ref(config, fixture)
        follow = live_raised_level(
            {**config, "fixture": asdict(at), "scheduled_repair": {**plan, "seed": "slack-always"}},
            at,
            candidate,
            evidence / FOLLOWUP,
        )
        if follow.get("status") != "pass":
            # A failed stage is neither recorded nor passed: a record would
            # block every later retry.
            return {
                "status": "fail",
                "reason": follow.get("reason", "scheduled_raised_level_unavailable"),
            }, fixture
        record_seed(evidence, FOLLOWUP, candidate, at, follow)
        return row, _after_followup(at, follow)
    except Unverified as error:
        return {"status": "fail", "reason": str(error)}, fixture
    except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
        return {"status": "fail", "reason": "scheduled_raised_level_unavailable"}, fixture


def verify_live_campaign(
    candidate: str,
    config: dict[str, Any],
    evidence: Path,
    *,
    only_scope: bool = False,
    row_case: str | None = None,
) -> dict[str, Any]:
    from proactive_ci_fixture import SEEDS
    from proactive_ci_live import (
        live_false_success,
        live_scheduled_exclusions,
        live_scheduled_repair,
        staged_fixture,
    )
    from proactive_ci_scope import (
        FOLLOWUP,
        FOLLOWUP_DEFERRED,
        LIVE_SEEDS,
        SCOPE_SEEDS,
        SEED_DEFERRED,
        campaign_order,
        deferred_seed,
        followup_deferred,
        record_seed,
    )

    fixture = FixtureTarget(**config["fixture"])
    plans = config["campaign_seeds"]
    if not isinstance(plans, dict) or set(plans) != set(LIVE_SEEDS):
        raise Unverified("scheduled_campaign_seed_set_invalid")
    order = tuple(seed for seed in campaign_order(plans) if not only_scope or seed in SCOPE_SEEDS)
    deferred = followup_deferred(plans)
    skipped = deferred_seed(plans)
    reused = _reused_seeds(config, fixture, candidate, evidence)
    preflight = _campaign_preflight(config, fixture, candidate, evidence, reused)
    schedule = run_leg("schedule-read", "live", candidate, config, evidence)
    if schedule["status"] != "pass":
        return {
            "status": "fail",
            "reason": "genuine_schedule_read_unverified",
            "schedule": schedule,
        }
    rows: dict[str, dict[str, Any]] = {}
    if not only_scope:
        settings = _verify_settings("live", config, candidate, evidence)
        rows["settings"] = settings
        if settings["status"] != "pass":
            return {"status": "fail", "cases": [settings], "schedule": schedule}
        # already_fixed judges the newest completed child run on the target ref,
        # and every staged seed below leaves a red run there. Replay the
        # exclusions while the fixture still sits on its green baseline.
        rows["exclusions"] = _campaign_judge(
            "exclusions", live_scheduled_exclusions, config, fixture, candidate, evidence
        )
        if rows["exclusions"]["status"] != "pass":
            return {
                "status": "fail",
                "cases": list(rows.values()),
                "schedule": schedule,
                "preflight": preflight,
            }

    seed_rows = {
        "service": ("nightly", "repair"),
        "github-once": ("github-once", "duplicate", "permissions"),
        "slack-always": ("slack-always",),
        "unknown": ("unknown",),
    }
    if skipped is not None and (not only_scope or skipped in SCOPE_SEEDS):
        # A deferred seed is never staged or run: its rows stay pending.
        stages = [skipped, FOLLOWUP] if skipped == "slack-always" else [skipped]
        for name in seed_rows[skipped]:
            rows[name] = {
                **_step(name, candidate, "scheduled fixture", []),
                "reason": SEED_DEFERRED,
                "pending_stages": stages,
            }
    for seed in order:
        prior = reused[seed]
        if prior is not None:
            row = {
                **prior,
                "recorded_candidate_sha": prior["candidate_sha"],
                "candidate_sha": candidate,
            }
        else:
            plan = plans[seed]
            try:
                fixture = staged_fixture(
                    config, fixture, fixture.head_sha, seed, plan["head_sha"], SEEDS[seed].assertion
                )
                row = live_scheduled_repair(
                    {
                        **config,
                        "fixture": asdict(fixture),
                        "scheduled_repair": {**plan, "seed": seed},
                    },
                    fixture,
                    candidate,
                    evidence / seed,
                    on_seed=lambda seed_row, seed=seed, at=fixture: record_seed(
                        evidence, seed, candidate, at, seed_row
                    ),
                )
                follow = row.pop("followup", None)
                if row["status"] == "pass":
                    record_seed(evidence, seed, candidate, fixture, row)
                    if seed == "slack-always" and deferred:
                        # Recorded as deferred, never as a result: a later
                        # campaign that gives it a slot still runs it.
                        (evidence / FOLLOWUP).mkdir(mode=0o700, exist_ok=True)
                        write_observation(
                            evidence / FOLLOWUP / "deferred.json",
                            {
                                "seed": FOLLOWUP,
                                "status": "pending",
                                "reason": FOLLOWUP_DEFERRED,
                                "candidate_sha": candidate,
                            },
                        )
                    elif follow is not None:
                        record_seed(
                            evidence, FOLLOWUP, candidate, fixture, {"status": "pass", **follow}
                        )
                        fixture = _after_followup(fixture, follow)
            except Unverified as error:
                row = {"status": "fail", "reason": str(error)}
            except (KeyError, OSError, TypeError, ValueError, subprocess.SubprocessError):
                row = {"status": "fail", "reason": "scheduled_seed_environment_unavailable"}
        if seed == "slack-always" and row["status"] == "pass" and prior is not None:
            row, fixture = _resume_followup(
                row, fixture, config, plans["slack-always"], candidate, evidence
            )
        for name in seed_rows[seed]:
            rows[name] = {**_step(name, candidate, "scheduled fixture", []), **row}
            if row["status"] == "pass":
                rows[name].pop("reason", None)
        if row["status"] != "pass":
            # A later seed is its own stage; a failed one never skips the rest.
            fixture = _fixture_at_ref(config, fixture)
            if seed == "slack-always":
                fixture = _stage_unreached_followup(config, plans[seed], fixture)

    rows["scope"] = _scope_judgment("live", config, candidate, evidence, "scope")
    if only_scope:
        # A seed case reports its own row beside the scope row it feeds.
        cases = [rows[row_case], rows["scope"]] if row_case else [rows["scope"]]
        return {
            "status": (
                rows["scope"]["status"]
                if row_case is None
                else "fail"
                if any(row["status"] == "fail" for row in cases)
                else "pending"
                if any(row["status"] != "pass" for row in cases)
                else "pass"
            ),
            "cases": cases,
            "schedule": schedule,
            "preflight": preflight,
        }
    if rows.get("unknown", {}).get("status") == "pass":
        rows["unknown"] = _scope_judgment(
            "live", config, candidate, evidence, "unknown", observed=rows["unknown"]
        )
    rows["false-success"] = _campaign_judge(
        "false-success", live_false_success, config, fixture, candidate, evidence
    )

    missing = set(CASES) - rows.keys()
    if missing:
        rows.update(
            {
                name: {
                    **_step(name, candidate, "scheduled fixture", []),
                    "reason": "scheduled_campaign_prior_stage_failed",
                }
                for name in missing
            }
        )
    statuses = {row["status"] for row in rows.values()}
    return {
        "status": "fail" if "fail" in statuses else "pending" if "pending" in statuses else "pass",
        "schedule": schedule,
        "preflight": preflight,
        "cases": [rows[name] for name in CASES],
    }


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
        if (
            mode == "live"
            and case in ("all", "scope", "slack-always")
            and "campaign_seeds" in config
        ):
            # slack-always is judged with the recorded seeds before it, which are
            # reused, and with the scope row that needs them.
            return verify_live_campaign(
                candidate,
                config,
                evidence,
                only_scope=case != "all",
                row_case="slack-always" if case == "slack-always" else None,
            )
        if mode == "live" and case == "false-success" and "false_success_runs" in config:
            from proactive_ci_live import live_false_success

            try:
                observed = live_false_success(
                    config, FixtureTarget(**config["fixture"]), candidate, evidence
                )
            except Unverified as error:
                observed = {"status": "fail", "reason": str(error)}
            row = _step(case, candidate, "scheduled fixture", [])
            row.pop("reason")
            row.update(observed)
            return {"status": row["status"], "cases": [row]}
        if mode == "live" and case == "exclusions" and "exclusion_runs" in config:
            from proactive_ci_live import live_scheduled_exclusions

            schedule = run_leg("schedule-read", mode, candidate, config, evidence)
            row = _step(case, candidate, "schedule read", [])
            if schedule["status"] != "pass":
                row.update(status="fail", reason="genuine_schedule_read_unverified")
            else:
                try:
                    result = live_scheduled_exclusions(
                        config,
                        FixtureTarget(**config["fixture"]),
                        candidate,
                        evidence,
                    )
                except Unverified as error:
                    result = {"status": "fail", "reason": str(error)}
                row.pop("reason")
                row.update(result)
            return {"status": row["status"], "cases": [row], "leg_1_schedule_read": schedule}
        if case == REHEARSAL:
            if mode != "live":
                raise Unverified("relay_rehearsal_requires_live_mode")
            from proactive_ci_live import live_repair

            return live_repair(config, FixtureTarget(**config["fixture"]), candidate, evidence)
        if mode == "scripted" and case in ("repair", "false-success"):
            from proactive_ci_verification import verification_case

            row = verification_case(mode, config, candidate, evidence, case)
            return {"status": row["status"], "cases": [row]}
        return verify(mode, candidate, config, evidence, case)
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
        if "campaign_seeds" in config:
            from proactive_ci_scope import LIVE_SEEDS

            if set(config["campaign_seeds"]) != set(LIVE_SEEDS):
                raise Unverified("scheduled_campaign_seed_set_invalid")
            reused = _reused_seeds(config, fixture, candidate, evidence)
            checks = _campaign_preflight(config, fixture, candidate, evidence, reused)
            if checks:
                return {"status": "pass", "observations": checks}
        return live_preflight(config, fixture, candidate, evidence)
    return live_smoke(config, fixture, candidate, evidence)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("preflight", "smoke", "verify", "cleanup"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--candidate", required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--case", choices=("all", *LEG_CASES, *CASES, REHEARSAL))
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
        if config.get("mode") == "live" and "campaign_seeds" in config:
            from proactive_ci_preflight import fingerprint

            report["config_sha256"] = fingerprint(config)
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
