"""Nightly repair verification through the GitHub Actions boundary."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import uuid4

import httpx
import pytest
import redis.asyncio as redis
from curie_api.factory_autonomy import (
    ChildRun,
    FailingTest,
    FullNightly,
    ScheduledAdmission,
    ScheduledRunUnavailable,
    Verification,
    WrapperRun,
)
from curie_api.factory_scheduled_verification import judge_repair, recorded_dispatch
from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
from curie_api.forges.github.scheduled_test_evidence import (
    TestCounts as Counts,
)
from curie_api.forges.github.scheduled_test_evidence import file_counts, unchanged_test_inputs
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW, connect_or_skip
from test_scheduled_nightly_resolver import API, PILOT, TEST_FILE, TOKEN, _load, _source

HEAD = "d" * 40
BASE = "a" * 40
BRANCH = "curie/example"
RUN_ID = 4301
PULL = 91
# UI job 144064015376, Actions run 47051415522. The job log's original SGR
# sequences are represented here as escapes.
REAL_GREEN_LINE = (
    "2026-12-03T06:38:22.9533480Z  \x1b[32m✓\x1b[39m src/lib/claude_plan_token.test.ts "
    "\x1b[2m(\x1b[22m\x1b[2m3 tests\x1b[22m\x1b[2m)\x1b[22m\x1b[32m 4\x1b[2mms\x1b[22m\x1b[39m"
)
RED_LINE = f" ❯ {TEST_FILE} (3 tests | 1 failed) 4ms"
TITLE = f"{TEST_FILE} > example assertion"


def _actions[Result](
    handle: Callable[[httpx.Request], httpx.Response],
    operation: Callable[[GitHubScheduledRuns], Awaitable[Result]],
) -> Result:
    async def run() -> Result:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            return await operation(
                GitHubScheduledRuns(
                    client, api=API, token=TOKEN, repository=SOURCE.workflow.repository, pilot=PILOT
                )
            )

    return asyncio.run(run())


SOURCE = _source(_load("case1-main-nightly"))


async def _claim_test_dispatch() -> bool:
    return True


@pytest.mark.parametrize("branch_head", [HEAD, "a" * 40])
def test_dispatch_requires_the_published_branch_head(branch_head: str) -> None:
    paths: list[str] = []

    def github(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        paths.append(path)
        if path.endswith(f"/branches/{BRANCH}"):
            assert request.method == "GET"
            return httpx.Response(200, json={"commit": {"sha": branch_head}})
        assert request.method == "POST"
        assert path.endswith(f"/actions/workflows/{SOURCE.child_workflow_id}/dispatches")
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
        # The same dispatch request and receipt as the scheduled wrapper emits.
        assert json.loads(request.content) == {
            "ref": BRANCH,
            "inputs": {"nightly": "true"},
            "return_run_details": True,
        }
        return httpx.Response(200, json={"workflow_run_id": RUN_ID})

    result = _actions(
        github, lambda runs: runs.dispatch_nightly(SOURCE, BRANCH, HEAD, claim=_claim_test_dispatch)
    )
    assert result == (RUN_ID if branch_head == HEAD else None)
    assert len(paths) == (2 if branch_head == HEAD else 1)


def test_recorded_dispatch_survives_a_new_poller_and_binds_to_one_head() -> None:
    connect_or_skip().close()
    request_id = uuid4()
    posted = 0
    branch_head = BASE
    branch_unavailable = True
    dispatch_response_lost = False

    def github(request: httpx.Request) -> httpx.Response:
        nonlocal posted
        if request.method == "GET":
            if branch_unavailable:
                return httpx.Response(503, json={"message": "Try again"})
            return httpx.Response(200, json={"commit": {"sha": branch_head}})
        posted += 1
        if dispatch_response_lost:
            raise httpx.ReadError("response lost")
        return httpx.Response(200, json={"workflow_run_id": RUN_ID + posted})

    async def go() -> None:
        nonlocal branch_head, branch_unavailable, dispatch_response_lost
        async with (
            redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None) as cache,
            httpx.AsyncClient(transport=httpx.MockTransport(github)) as http,
        ):
            try:

                async def poll(head: str, *, may_dispatch: bool) -> int | None:
                    poller = GitHubScheduledRuns(
                        http,
                        api=API,
                        token=TOKEN,
                        repository=SOURCE.workflow.repository,
                        pilot=PILOT,
                    )
                    return await recorded_dispatch(
                        cache,
                        poller,
                        request_id=request_id,
                        source=SOURCE,
                        branch=BRANCH,
                        head_sha=head,
                        may_dispatch=may_dispatch,
                    )

                with pytest.raises(ScheduledRunUnavailable, match="nightly_dispatch_unconfirmed"):
                    await poll(HEAD, may_dispatch=True)
                branch_unavailable = False
                assert await poll(HEAD, may_dispatch=True) is None
                branch_head = HEAD
                assert await poll(HEAD, may_dispatch=True) == RUN_ID + 1
                assert await poll(HEAD, may_dispatch=True) == RUN_ID + 1
                branch_head = BASE
                assert await poll(BASE, may_dispatch=False) is None
                assert await poll(BASE, may_dispatch=True) == RUN_ID + 2
                assert await poll(HEAD, may_dispatch=False) == RUN_ID + 1
                branch_head = "e" * 40
                dispatch_response_lost = True
                with pytest.raises(ScheduledRunUnavailable, match="nightly_dispatch_unconfirmed"):
                    await poll(branch_head, may_dispatch=True)
                assert await poll(branch_head, may_dispatch=True) is None
                assert posted == 3
            finally:
                async for key in cache.scan_iter(
                    match=f"curie:work-item:nightly-dispatch:{request_id}:*"
                ):
                    await cache.delete(key)

    asyncio.run(go())


def _completed_run(**changes: Any) -> dict[str, Any]:
    return {
        "id": RUN_ID,
        "workflow_id": SOURCE.child_workflow_id,
        "event": "workflow_dispatch",
        "head_branch": BRANCH,
        "head_sha": HEAD,
        "repository": {"id": int(SOURCE.workflow.repository.project_id)},
        "status": "completed",
        "conclusion": "failure",
        "run_attempt": 1,
        **changes,
    }


def _nightly_job(job_id: int, name: str, conclusion: str) -> dict[str, Any]:
    return {
        "id": job_id,
        "name": name,
        "run_id": RUN_ID,
        "run_attempt": 1,
        "head_sha": HEAD,
        "status": "completed",
        "conclusion": conclusion,
    }


def _read(
    run: dict[str, Any], jobs: list[dict[str, Any]], *, read_jobs: bool
) -> FullNightly | None:
    visited = False

    def github(request: httpx.Request) -> httpx.Response:
        nonlocal visited
        assert request.method == "GET"
        path = request.url.path
        if path.endswith(f"/actions/runs/{RUN_ID}"):
            return httpx.Response(200, json=run)
        assert path.endswith(f"/actions/runs/{RUN_ID}/attempts/1/jobs")
        assert request.url.params["page"] == "1"
        visited = True
        return httpx.Response(200, json={"total_count": len(jobs), "jobs": jobs})

    result = _actions(github, lambda runs: runs.read_full_nightly(SOURCE, RUN_ID, BRANCH, HEAD))
    assert visited is read_jobs
    return result.evidence if result is not None else None


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("head_sha", "a" * 40),
        ("head_branch", "curie/different"),
        ("workflow_id", 230),
        ("event", "push"),
        ("repository", {"id": 12}),
        ("id", RUN_ID + 1),
        ("status", "in_progress"),
    ],
)
def test_unfinished_or_foreign_nightly_is_not_evidence(field: str, value: object) -> None:
    assert _read(_completed_run(**{field: value}), [], read_jobs=False) is None


@pytest.mark.parametrize("job_result", ["success", "failure", "skipped", None])
def test_full_nightly_keeps_other_failed_jobs_and_the_required_job_state(
    job_result: str | None,
) -> None:
    jobs = [_nightly_job(77, "Example integration job", "failure")]
    if job_result is not None:
        jobs.append(_nightly_job(76, SOURCE.job, job_result))
    result = _read(_completed_run(), jobs, read_jobs=True)
    assert result == FullNightly(
        workflow_id=SOURCE.child_workflow_id,
        run_id=RUN_ID,
        attempt=1,
        head_sha=HEAD,
        origin="factory_dispatch",
        conclusion="failure",
        required_job=job_result or "missing",
        failed_jobs=("Example integration job",),
    )


def test_wrong_head_job_cannot_attest_an_exact_head_run() -> None:
    job = _nightly_job(76, SOURCE.job, "success")
    job["head_sha"] = "a" * 40
    assert _read(_completed_run(), [job], read_jobs=True) is None


def test_an_unrelated_nightly_failure_does_not_replace_the_pr_job_or_hide_the_failure() -> None:
    nightly = FullNightly(
        SOURCE.child_workflow_id,
        RUN_ID,
        1,
        HEAD,
        "factory_dispatch",
        "failure",
        "success",
        ("Example integration job",),
    )
    exact = Verification(HEAD, RUN_ID, 76, 1, "passed", nightly)
    good = judge_repair(HEAD, exact, None, published_job_green=True)
    assert good.verified
    assert "Example integration job" in good.summary(HEAD)
    wrong_head = judge_repair(BASE, exact, None, published_job_green=True)
    assert wrong_head.reason == "nightly_run_unconfirmed"
    base_red = judge_repair(HEAD, exact, None, published_job_green=False)
    assert base_red.reason == "published_required_job_unverified"


@pytest.mark.parametrize("pr_result", ["success", "failure", "skipped"])
def test_only_the_current_pull_request_job_proves_the_required_green_check(pr_result: str) -> None:
    pull_run_id = RUN_ID + 1
    pull_job_id = 79
    # Mirrors the Actions workflow-run listing and attempt-jobs response.
    run = _completed_run(
        id=pull_run_id,
        event="pull_request",
        created_at="2026-12-07T12:00:00Z",
        pull_requests=[{"number": PULL}],
    )
    job = _nightly_job(pull_job_id, SOURCE.job, pr_result)
    job.update(
        run_id=pull_run_id,
        steps=[{"name": SOURCE.test_step, "number": 4, "conclusion": pr_result}],
    )

    def github(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith(f"/actions/workflows/{SOURCE.child_workflow_id}/runs"):
            assert request.url.params["event"] == "pull_request"
            assert request.url.params["head_sha"] == HEAD
            assert request.url.params["branch"] == BRANCH
            runs = [
                _completed_run(),
                {**run, "id": 4410, "head_sha": "a" * 40},
                {**run, "id": 4411, "pull_requests": [{"number": PULL + 1}]},
                run,
            ]
            return httpx.Response(200, json={"total_count": len(runs), "workflow_runs": runs})
        assert path.endswith(f"/actions/runs/{pull_run_id}/attempts/1/jobs")
        return httpx.Response(200, json={"total_count": 1, "jobs": [job]})

    observed = _actions(github, lambda runs: runs.read_repair_job(SOURCE, PULL, BRANCH, HEAD))
    assert observed is (pr_result == "success")


def test_pinned_vitest_counts_read_a_real_nightly_summary() -> None:
    assert file_counts(REAL_GREEN_LINE, TEST_FILE) == Counts(3, 0, 0, 0)
    assert file_counts(RED_LINE, TEST_FILE) == Counts(3, 1, 0, 0)
    assert file_counts(
        f" ❯ {TEST_FILE} (6 tests | 1 failed | 2 skipped | 1 todo) 4ms 17 MB heap used",
        TEST_FILE,
    ) == Counts(6, 1, 2, 1)
    assert file_counts(REAL_GREEN_LINE + "\n" + REAL_GREEN_LINE, TEST_FILE) is None
    assert file_counts(f" ✓ |example-project| {TEST_FILE} (3 tests)", TEST_FILE) is None


def _compare(*files: dict[str, str]) -> dict[str, Any]:
    return {"status": "ahead", "merge_base_commit": {"sha": BASE}, "files": list(files)}


def test_compare_refuses_unreadable_or_truncated_test_inputs() -> None:
    allowed = {"filename": "src/repair.ts", "status": "modified"}
    new_test = {"filename": "src/__tests__/regression.test.ts", "status": "added"}
    assert unchanged_test_inputs(_compare(allowed, new_test), BASE, TEST_FILE) is True
    assert unchanged_test_inputs(_compare(*[allowed] * 300), BASE, TEST_FILE) is None
    assert unchanged_test_inputs(_compare(allowed), HEAD, TEST_FILE) is None
    assert unchanged_test_inputs(_compare({"status": "modified"}), BASE, TEST_FILE) is None


@pytest.mark.parametrize(
    ("file", "status"),
    [
        (TEST_FILE, "added"),
        (f"app/{TEST_FILE}", "removed"),
        ("app/__snapshots__/example.snap", "added"),
        ("app/__mocks__/clock.js", "added"),
        ("app/vitest.config.ts", "added"),
        ("app/vitest.workspace.ts", "removed"),
        ("app/vite.config.ts", "renamed"),
        ("app/package.json", "modified"),
        ("app/pnpm-lock.yaml", "modified"),
        ("app/package-lock.json", "modified"),
        ("app/yarn.lock", "modified"),
        ("app/pnpm-workspace.yaml", "modified"),
        (".github/workflows/job.yaml", "added"),
        ("app/test/helper.ts", "removed"),
        ("app/tests/helper.ts", "modified"),
        ("app/__tests__/helper.ts", "modified"),
        ("app/__fixtures__/sample.ts", "modified"),
        ("app/setupClock.ts", "modified"),
    ],
)
def test_compare_checks_both_path_names(file: str, status: str) -> None:
    change = {"filename": file, "status": status}
    assert unchanged_test_inputs(_compare(change), BASE, TEST_FILE) is False
    renamed = {"filename": "app/implementation.ts", "status": status, "previous_filename": file}
    assert unchanged_test_inputs(_compare(renamed), BASE, TEST_FILE) is False


@pytest.mark.parametrize(
    ("head_line", "base_line", "changed_path", "run_head", "expected", "reason"),
    [
        (REAL_GREEN_LINE, RED_LINE, "src/repair.ts", HEAD, "passed", None),
        (
            REAL_GREEN_LINE,
            RED_LINE,
            "app/vitest.config.ts",
            HEAD,
            "unverified",
            "test_inputs_changed",
        ),
        ("", RED_LINE, "src/repair.ts", HEAD, "unverified", "repair_test_file_counts_unconfirmed"),
        (
            REAL_GREEN_LINE,
            "",
            "src/repair.ts",
            HEAD,
            "unverified",
            "admitted_test_file_counts_unconfirmed",
        ),
        (
            f" ✓ {TEST_FILE} (3 tests | 1 skipped)",
            RED_LINE,
            "src/repair.ts",
            HEAD,
            "unverified",
            "test_file_counts_changed",
        ),
        (
            " ✓ other.test.ts (3 tests)",
            RED_LINE,
            "src/repair.ts",
            HEAD,
            "unverified",
            "repair_test_file_counts_unconfirmed",
        ),
        (REAL_GREEN_LINE, RED_LINE, "src/repair.ts", BASE, None, "nightly_run_unconfirmed"),
        ("transient", RED_LINE, "src/repair.ts", HEAD, None, "repair_test_log_log_http_503"),
    ],
)
def test_assertion_verdict_requires_both_logs_and_the_admitted_inputs(
    head_line: str,
    base_line: str,
    changed_path: str,
    run_head: str,
    expected: str | None,
    reason: str | None,
) -> None:
    base_run_id = RUN_ID - 1
    head_job = _nightly_job(76, SOURCE.job, "success")
    head_job["steps"] = [{"number": 4, "name": SOURCE.test_step, "conclusion": "success"}]
    base_job = _nightly_job(75, SOURCE.job, "failure")
    base_job.update(run_id=base_run_id, head_sha=BASE)
    admission = ScheduledAdmission(
        SOURCE.workflow.repository,
        WrapperRun(SOURCE.workflow.workflow_id, 1000, 1, SOURCE.cron),
        SOURCE.target_ref,
        ChildRun(SOURCE.child_workflow_id, base_run_id, 1),
        BASE,
        FailingTest(SOURCE.job, TITLE),
        "scheduled-test",
    )
    responses = {
        f"/actions/runs/{RUN_ID}": _completed_run(head_sha=run_head),
        f"/actions/runs/{RUN_ID}/attempts/1/jobs": {"total_count": 1, "jobs": [head_job]},
        f"/actions/runs/{base_run_id}/attempts/1/jobs": {"total_count": 1, "jobs": [base_job]},
        f"/compare/{BASE}...{HEAD}": _compare({"filename": changed_path, "status": "modified"}),
    }
    logs = {75: base_line, 76: head_line}

    def github(request: httpx.Request) -> httpx.Response:
        hostname = request.url.host
        path = request.url.path
        if hostname == "example.blob.core.windows.net":
            assert "authorization" not in request.headers
            log = logs[int(path.removeprefix("/"))]
            if log == "transient":
                return httpx.Response(503)
            return httpx.Response(200, text=log)
        if path.endswith("/logs"):
            job_id = path.split("/")[-2]
            return httpx.Response(
                302, headers={"Location": f"https://example.blob.core.windows.net/{job_id}"}
            )
        prefix = "/repos/" + SOURCE.workflow.repository.path
        return httpx.Response(200, json=responses[path.removeprefix(prefix)])

    if head_line == "transient":
        with pytest.raises(ScheduledRunUnavailable, match=reason):
            _actions(
                github, lambda api: api.observe_repair(SOURCE, admission, RUN_ID, BRANCH, HEAD)
            )
        return
    result, actual_reason = _actions(
        github, lambda api: api.observe_repair(SOURCE, admission, RUN_ID, BRANCH, HEAD)
    )
    assert actual_reason == reason
    assert (result.original_assertion if result is not None else None) == expected
    if result is not None:
        assert (result.head_sha, result.run_id, result.job_id, result.attempt) == (
            HEAD,
            RUN_ID,
            76,
            1,
        )
