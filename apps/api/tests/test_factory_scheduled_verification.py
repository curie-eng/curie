"""Nightly repair verification through the GitHub Actions boundary."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest
from curie_api.factory_autonomy import FullNightly
from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
from test_scheduled_nightly_resolver import API, PILOT, TOKEN, _load, _source

HEAD = "d" * 40
BRANCH = "curie/example"
RUN_ID = 4301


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

    result = _actions(github, lambda runs: runs.dispatch_nightly(SOURCE, BRANCH, HEAD))
    assert result == (RUN_ID if branch_head == HEAD else None)
    assert len(paths) == (2 if branch_head == HEAD else 1)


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
    return result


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
