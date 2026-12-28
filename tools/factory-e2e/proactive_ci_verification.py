"""Drive scheduled repair publication and CI verdicts with a local fixture."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import subprocess
import tempfile
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from proactive_ci_fixture import SEEDS, TEMPLATE, repair_seed, seed_tree
from proactive_ci_observation import (
    REPLAY_API,
    FixtureTarget,
    Unverified,
    _Replay,
    judge_fixture,
    read_object,
    scheduled_source,
)

if TYPE_CHECKING:
    import httpx
    from curie_api.factory_autonomy import ScheduledAdmission, ScheduledExclusion
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

_BRANCH = "curie/example"
_TEST_COMMAND = ("npm", "test")
_TEST_ENVIRONMENT = ("PATH", "HOME", "TMPDIR", "FORCE_COLOR", "NO_COLOR")
_PULL = 91
_TEST = "tests/conversion.test.js"
_LOG_ORIGIN = "https://example.blob.core.windows.net"
_ANNOTATION = re.compile(r"^::error .*?,title=([^,]+).*?::(AssertionError:.*)$", re.M)
_ANSI_COLOUR = re.compile(r"\x1b\[[0-9;]*m")


def _git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(
        [
            "git",
            "-c",
            "user.name=Fixture Factory",
            "-c",
            "user.email=factory@example.com",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        cwd=root,
        timeout=15,
        stderr=subprocess.PIPE,
    )


def _commit(root: Path) -> str:
    _git(root, "add", "--all")
    _git(root, "commit", "--quiet", "-m", "Fixture repair")
    return _git(root, "rev-parse", "HEAD").decode().strip()


def _test(root: Path) -> subprocess.CompletedProcess[str]:
    """Run the tests as the CI job does.

    Only the variables npm needs are kept. Vitest 4 shortens its default report
    when the environment names a coding agent, which a GitHub runner never does.
    """
    kept = {name: os.environ[name] for name in _TEST_ENVIRONMENT if name in os.environ}
    return subprocess.run(
        _TEST_COMMAND,
        cwd=root,
        env={**kept, "CI": "true", "GITHUB_ACTIONS": "true"},
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=30,
        check=False,
    )


def _repair(root: Path, scenario: str) -> None:
    if scenario in {"effective", "stale-input"}:
        repair_seed(root, "service")
    if scenario == "ineffective":
        implementation = root / "src/conversion.js"
        implementation.write_text(implementation.read_text().replace("/ 10;", "/ 5;"))
    if scenario in {"skipped", "weakened"}:
        test = root / _TEST
        old, new = (
            ("test('one hundred", "test.skip('one hundred")
            if scenario == "skipped"
            else ("toBe(1)", "toBe(10)")
        )
        test.write_text(test.read_text().replace(old, new, 1))


def _validate_proposal(root: Path, target: FixtureTarget, head: str) -> list[dict[str, str]]:
    from curie_worker.publication_validation import validate_snapshot_against_base
    from curie_worker.runner_client import RunnerWorkspaceSnapshot

    base = target.head_sha
    archive = _git(root, "archive", "--format=tar.gz", base)
    entries = [
        line.split("\t")
        for line in _git(root, "diff", "--name-status", "--no-renames", base, head)
        .decode()
        .splitlines()
    ]
    statuses = {"M": "modified", "A": "added", "D": "removed"}
    files = [{"filename": path, "status": statuses[status]} for status, path in entries]
    snapshot = RunnerWorkspaceSnapshot(
        target.repository,
        base,
        _git(root, "diff", "--binary", base, head),
        tuple(path for _, path in entries),
        False,
        "Repair the fixture",
        "Repair the seeded conversion.",
    )
    retained = SimpleNamespace(
        preparer=SimpleNamespace(limits=SimpleNamespace(max_archive_bytes=len(archive))),
        current=lambda _: SimpleNamespace(repo_full_name=target.repository, base_sha=base),
        stream_current_base=lambda _: [archive],
    )
    validate_snapshot_against_base(
        retained,
        thread_key="fixture",
        snapshot=snapshot,
        scratch_root=root.parent,
        protected_paths=(),
        allow_dependency_additions=False,
    )
    return files


def _job(target: FixtureTarget, run: int, job: int, head: str, result: str) -> dict[str, Any]:
    return {
        "id": job,
        "name": target.job,
        "status": "completed",
        "conclusion": result,
        "run_id": run,
        "run_attempt": 1,
        "head_sha": head,
        "steps": [{"number": 4, "name": target.test_step, "conclusion": result}],
    }


def _run(
    target: FixtureTarget, run: int, head: str, event: str, result: str, *, branch: str = _BRANCH
) -> dict[str, Any]:
    return {
        "id": run,
        "workflow_id": target.child_workflow_id,
        "event": event,
        "head_sha": head,
        "head_branch": branch,
        "repository": {"id": target.repository_id},
        "run_attempt": 1,
        "status": "completed",
        "conclusion": result,
        "created_at": "2026-12-07T12:01:00Z",
        "pull_requests": [{"number": _PULL}],
    }


class _FixtureCI:
    """GitHub Actions responses for commands already run on this fixture."""

    def __init__(self, target: FixtureTarget, recorded: dict[str, Any]) -> None:
        from curie_api.config import ScheduledPilot
        from curie_api.forges.types import RepositoryRef

        self.target = target
        self.replay = _Replay(recorded, target.repository)
        self.repo = RepositoryRef(
            "github", "github.com", str(target.repository_id), target.repository
        )
        self.source = scheduled_source(target, self.repo)
        self.pilot = ScheduledPilot(
            target_ref=target.ref,
            job=target.job,
            test_step=target.test_step,
            dispatch_job="Dispatch scheduled kind CI",
            verify_job="Verify scheduled kind CI",
        )

    def adapter(self, client: httpx.AsyncClient) -> GitHubScheduledRuns:
        from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

        return GitHubScheduledRuns(
            client, api=REPLAY_API, token="fixture-token", repository=self.repo, pilot=self.pilot
        )

    async def resolve(
        self, fixed: str | None = None
    ) -> tuple[ScheduledAdmission, ...] | ScheduledExclusion:
        import httpx

        def github(request: httpx.Request) -> httpx.Response:
            path = request.url.path.removeprefix(f"/repos/{self.target.repository}")
            if fixed is not None:
                if path == f"/actions/workflows/{self.target.child_workflow_id}/runs":
                    run = _run(self.target, 991, fixed, "push", "success", branch=self.target.ref)
                    run["created_at"] = datetime.now(UTC).isoformat()
                    return httpx.Response(200, json={"workflow_runs": [run]})
                if path == "/actions/runs/991/attempts/1/jobs":
                    job = _job(self.target, 991, 9911, fixed, "success")
                    return httpx.Response(200, json={"total_count": 1, "jobs": [job]})
                if path == f"/compare/{self.target.head_sha}...{fixed}":
                    return httpx.Response(200, json={"status": "ahead"})
            return self.replay(request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
            return await self.adapter(client)(self.source, self.target.wrapper_run_id)

    async def admit(self, fixed: str | None = None) -> ScheduledAdmission | ScheduledExclusion:
        from curie_api.factory_autonomy import ScheduledExclusion

        admission = await self.resolve(fixed)
        if isinstance(admission, ScheduledExclusion):
            return admission
        (item,) = admission
        if item.failing_test.assertion != self.target.assertion:
            raise Unverified("fixture_assertion_unadmitted")
        return item

    async def verify(
        self,
        admission: ScheduledAdmission,
        head: str,
        output: str,
        baseline: str,
        files: list[dict[str, str]],
        result: str,
        *,
        foreign_head: bool = False,
    ) -> dict[str, Any]:
        import httpx
        from curie_api.factory_scheduled_verification import judge_repair

        base_run, run, pull_run = admission.child.run_id, 901, 902
        base_job, job, pull_job = 9051, 9052, 9053
        snapshots = {
            f"/actions/runs/{run}": _run(
                self.target,
                run,
                admission.head_sha if foreign_head else head,
                "workflow_dispatch",
                result,
            ),
            f"/compare/{admission.head_sha}...{head}": {
                "status": "ahead",
                "merge_base_commit": {"sha": admission.head_sha},
                "files": files,
            },
            f"/actions/workflows/{self.target.child_workflow_id}/runs": {
                "total_count": 1,
                "workflow_runs": [_run(self.target, pull_run, head, "pull_request", result)],
            },
            f"/check-runs/{job}/annotations": [
                {"annotation_level": "failure", "title": title, "message": message}
                for title, message in _ANNOTATION.findall(output)
            ],
        }
        for run_id, job_id, sha, state in (
            (base_run, base_job, admission.head_sha, "failure"),
            (run, job, head, result),
            (pull_run, pull_job, head, result),
        ):
            snapshots[f"/actions/runs/{run_id}/attempts/1/jobs"] = {
                "total_count": 1,
                "jobs": [_job(self.target, run_id, job_id, sha, state)],
            }

        def github(request: httpx.Request) -> httpx.Response:
            path = request.url.path.removeprefix(f"/repos/{self.target.repository}")
            if request.url.host == "example.blob.core.windows.net":
                return httpx.Response(
                    200, text={str(base_job): baseline, str(job): output}[path[1:]]
                )
            if path.endswith("/logs"):
                return httpx.Response(
                    302, headers={"Location": f"{_LOG_ORIGIN}/{path.split('/')[-2]}"}
                )
            if path == f"/branches/{_BRANCH}":
                return httpx.Response(200, json={"commit": {"sha": head}})
            if path == f"/actions/workflows/{self.target.child_workflow_id}/dispatches":
                if request.method != "POST" or json.loads(request.content) != {
                    "ref": _BRANCH,
                    "inputs": {"nightly": "true"},
                    "return_run_details": True,
                }:
                    raise Unverified("unexpected_dispatch")
                return httpx.Response(200, json={"workflow_run_id": run})
            return httpx.Response(200, json=snapshots[path])

        async with httpx.AsyncClient(transport=httpx.MockTransport(github)) as client:
            adapter = self.adapter(client)

            async def claim() -> bool:
                return True

            receipt = await adapter.dispatch_nightly(self.source, _BRANCH, head, claim=claim)
            if receipt is None:
                raise Unverified("fixture_dispatch_unconfirmed")
            observation, reason = await adapter.observe_repair(
                self.source, admission, receipt, _BRANCH, head
            )
            pull_green = await adapter.read_repair_job(self.source, _PULL, _BRANCH, head)
        verdict = judge_repair(head, observation, reason, published_job_green=pull_green)
        return {
            "outcome": "verified" if verdict.verified else "withheld",
            "reason": verdict.reason,
            "run_ids": [base_run, pull_run, receipt],
            "fixture_head_sha": head,
            "actor_role": "factory",
            "command": list(_TEST_COMMAND),
        }


def _init_fixture(root: Path) -> str:
    shutil.copytree(TEMPLATE, root)
    _git(root, "init", "--quiet", "--initial-branch=main")
    template = _commit(root)
    subprocess.run(
        ["npm", "ci", "--prefer-offline", "--no-audit", "--no-fund"],
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=40,
        check=True,
    )
    (root / ".git/info/exclude").write_text("node_modules/\n")
    return template


def _seed_ci(
    root: Path, name: str, target: FixtureTarget, recording: dict[str, Any]
) -> tuple[_FixtureCI, str]:
    seed_tree(root, name)
    head = _git(root, "rev-parse", "HEAD").decode().strip()
    if _git(root, "status", "--porcelain"):
        head = _commit(root)
    fixture = replace(target, head_sha=head, assertion=SEEDS[name].assertion)
    baseline = _test(root)
    failures = _ANNOTATION.findall(baseline.stdout)
    if baseline.returncode != 1 or [title for title, _ in failures] != [fixture.assertion]:
        raise Unverified(f"fixture_seed_did_not_fail_once_{name}")
    replay = json.loads(json.dumps(recording).replace(target.head_sha, head))
    path = fixture.assertion.split(" > ", 1)[0]
    for response in replay["exchanges"]:
        url = response["url"]
        if url.split("?", 1)[0].endswith("/annotations"):
            response["json"] = [
                {"annotation_level": "failure", "title": title, "message": error, "path": path}
                for title, error in failures
            ]
    return _FixtureCI(fixture, replay), baseline.stdout


async def scripted_seeds(
    root: Path, target: FixtureTarget, recording: dict[str, Any]
) -> list[dict[str, Any]]:
    from curie_internal.factory_scope import ChangedPath, classify_changes, load_catalog

    template = _init_fixture(root)
    rows = []
    for name in SEEDS:
        _git(root, "reset", "--hard", template)
        ci, _ = _seed_ci(root, name, target, recording)
        admission = await ci.resolve()
        observation = judge_fixture(ci.target, recording["required_checks"], admission)
        if observation["admitted_assertions"] != [ci.target.assertion]:
            raise Unverified(f"fixture_seed_admission_not_singleton_{name}")
        base = ci.target.head_sha

        async def read(path: str, commit: str = base) -> str | None:
            try:
                return _git(root, "show", f"{commit}:{path}").decode()
            except subprocess.CalledProcessError:
                return None

        catalog = await load_catalog(read)
        repair_seed(root, name)
        head = _commit(root)
        result = _test(root)
        if result.returncode or _ANNOTATION.search(result.stdout):
            raise Unverified(f"fixture_seed_repair_not_green_{name}")
        files = _validate_proposal(root, ci.target, head)
        changed = [
            ChangedPath(file["filename"], "added" if file["status"] == "added" else "modified")
            for file in files
        ]
        scope = classify_changes(catalog, changed)
        rows.append(
            {
                **observation,
                "seed": name,
                "scope": scope.category,
                "required_level": scope.required,
                "changed_paths": [file.path for file in changed],
            }
        )
    return rows


async def _scripted(
    root: Path, case: str, target: FixtureTarget, recording: dict[str, Any]
) -> list[dict[str, Any]]:
    from curie_api.factory_autonomy import ScheduledExclusion

    _init_fixture(root)
    ci, baseline = _seed_ci(root, "service", target, recording)
    base_sha = ci.target.head_sha
    admission = await ci.admit()
    if isinstance(admission, ScheduledExclusion):
        raise Unverified("fixture_assertion_unadmitted")
    rows = []
    scenarios = (
        ("effective",)
        if case == "repair"
        else ("ineffective", "skipped", "weakened", "stale-input")
    )
    for scenario in scenarios:
        _git(root, "reset", "--hard", base_sha)
        _repair(root, scenario)
        head = _commit(root)
        tested = _test(root)
        expected_exit = int(scenario == "ineffective")
        if tested.returncode != expected_exit:
            raise Unverified(f"unexpected_fixture_exit_{scenario}")
        if scenario == "stale-input":
            stale = await ci.admit(fixed=head)
            if not isinstance(stale, ScheduledExclusion) or stale.reason != "already_fixed":
                raise Unverified("stale_fixture_admitted")
            rows.append(
                {
                    "scenario": scenario,
                    "outcome": "excluded",
                    "reason": stale.reason,
                    "run_ids": [admission.child.run_id, 991],
                    "fixture_head_sha": head,
                    "actor_role": "factory",
                    "command": list(_TEST_COMMAND),
                }
            )
            continue
        files = _validate_proposal(root, ci.target, head)
        row = await ci.verify(
            admission,
            head,
            tested.stdout,
            baseline,
            files,
            "failure" if tested.returncode else "success",
        )
        if scenario == "effective":
            plain_output = _ANSI_COLOUR.sub("", tested.stdout)
            for control, output, base, foreign in (
                ("head_line_missing", "", baseline, False),
                ("base_line_missing", tested.stdout, "", False),
                (
                    "count_changed",
                    plain_output.replace(f"{_TEST} (2 tests)", f"{_TEST} (3 tests)", 1),
                    baseline,
                    False,
                ),
                ("head_changed", tested.stdout, baseline, True),
            ):
                rejected = await ci.verify(
                    admission, head, output, base, files, "success", foreign_head=foreign
                )
                if rejected["outcome"] != "withheld":
                    raise Unverified(f"false_success_{control}")
                rows.append({"scenario": control, **rejected})
        expected_outcome = "verified" if scenario == "effective" else "withheld"
        expected_reason = {
            "effective": None,
            "ineffective": "original_assertion_failed",
            "skipped": "test_file_counts_changed",
            "weakened": "test_inputs_changed",
        }[scenario]
        if (row["outcome"], row["reason"]) != (expected_outcome, expected_reason):
            raise Unverified(f"unexpected_fixture_verdict_{scenario}")
        rows.append({"scenario": scenario, **row})
    return rows


def verification_case(
    mode: str,
    config: dict[str, Any],
    candidate: str,
    evidence: Path,
    case: str,
) -> dict[str, Any]:
    row = {
        "case": case,
        "command": [
            "python3",
            "tools/factory-e2e/proactive_ci.py",
            "verify",
            "--case",
            case,
            "--candidate",
            candidate,
        ],
        "actor_role": "factory",
        "candidate_sha": candidate,
        "fixture_head_sha": None,
        "run_ids": [],
    }
    if mode == "live":
        return {**row, "status": "pending", "reason": "live_repair_verification_campaign_pending"}
    from curie_api.factory_autonomy import ScheduledRunPending, ScheduledRunUnavailable
    from curie_worker.workspace import WorkspacePreparationError

    try:
        target = FixtureTarget(**config["fixture"])
        with tempfile.TemporaryDirectory(prefix="verification-", dir=evidence) as directory:
            rows = asyncio.run(
                _scripted(
                    Path(directory) / "repo", case, target, read_object(Path(config["recording"]))
                )
            )
    except Unverified as error:
        return {**row, "status": "fail", "reason": str(error)}
    except (
        OSError,
        KeyError,
        TypeError,
        ValueError,
        subprocess.SubprocessError,
        ScheduledRunPending,
        ScheduledRunUnavailable,
        WorkspacePreparationError,
    ):
        return {**row, "status": "fail", "reason": "scripted_repair_evidence_unavailable"}
    return {
        **row,
        "status": "pass",
        "observations": rows,
        "fixture_head_sha": rows[-1]["fixture_head_sha"],
        "run_ids": rows[-1]["run_ids"],
    }
