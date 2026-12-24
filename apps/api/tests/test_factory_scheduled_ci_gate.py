"""Scheduled publication CI through the reconciler with real stores and fake GitHub."""

# ruff: noqa: F811

from __future__ import annotations

import asyncio
from typing import Any

import httpx
import pytest
import redis
from curie_api import factory_scheduled_verification
from curie_api.config import get_settings
from curie_api.forges.errors import ForgeError
from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from forge_fakes.github import REPO, REPO_ID
from forge_fakes.github_comments import (
    HEAD_A,
    HEAD_B,
    _rows,
    admitted,  # noqa: F401
    check_run,
    ci_empty,
    ci_entry,
    ci_failing,
    ci_green,
    ci_pending,
    comments,  # noqa: F401
)
from test_factory_ci_wait import (
    _body,
    _ci_turns,
    _clock_offset,
    _execute,
    _published,
    _reconcile,
    _terminal,
)
from test_scheduled_nightly_resolver import API, PILOT, TEST_FILE, TOKEN

pytestmark = pytest.mark.usefixtures("clean_db")

RUN = 301
BASE_RUN = 302
PULL_RUN = 303


def _scheduled_origin(published: dict[str, Any], *, number: int) -> None:
    _execute(
        """
        INSERT INTO curie.factory_scheduled_items (
            id, code_host_kind, code_host_host, repository_project_id, repository_path,
            work_item_key, generation, agent_id, binding_id, request_id, policy_level,
            policy_version, policy_source, wrapper_workflow_id, wrapper_run_id,
            wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, child_attempt,
            job, assertion, head_sha, failed_head_sha, failed_at, issue_number, work_item_id
        )
        SELECT gen_random_uuid(), w.code_host_kind, w.code_host_host, w.repository_project_id,
            w.repository_path, 'fixture-scheduled', 1, w.agent_id, gen_random_uuid(), :request,
            3, 1, 'default', 11, 21, 1, '15 6 * * *', 'main', 12, :base_run, 1, :job, :test,
            :base, :base, clock_timestamp(), :number, w.id
        FROM curie.work_items AS w WHERE w.id = :item
        """,
        {
            "request": published["id"],
            "item": published["work_item_id"],
            "number": number,
            "base_run": BASE_RUN,
            "base": HEAD_B,
            "job": PILOT.job,
            "test": f"{TEST_FILE} > original assertion",
        },
    )


def _serve_published_head(sink: Any, published: dict[str, Any]) -> str:
    [lineage] = _rows(
        "SELECT branch FROM curie.thread_publication_lineages WHERE pr_number = :pr",
        {"pr": published["pr"]},
    )
    branch = lineage["branch"]
    sink.issue_overrides[published["pr"]] = {
        "head": {"ref": branch, "sha": HEAD_A, "repo": {"id": REPO_ID, "full_name": REPO}},
    }
    return branch


def _repair_comment(sink: Any) -> str:
    [receipt] = [
        comment["body"]
        for comment in sink.comments
        if f"curie-scheduled-verification:{HEAD_A}" in comment["body"]
    ]
    return receipt


@pytest.mark.parametrize(
    ("entry", "when"),
    [(ci_empty, 180), (ci_pending, 3700)],
)
def test_scheduled_repair_cannot_complete_without_green_pr_ci(admitted, entry, when) -> None:
    client, github, sink = admitted
    sink.ci_script = [entry()]
    published = _published(client, github, sink, 9850)
    _scheduled_origin(published, number=9850)
    _serve_published_head(sink, published)
    with _clock_offset(when):
        _reconcile()
    assert _terminal(9850) == ("failed", "ci_unverified")
    assert "published_ci_unverified" in _body(sink, published["id"])
    assert "published_ci_unverified" in _repair_comment(sink)


def test_failed_scheduled_pr_keeps_the_normal_ci_fix_round(admitted) -> None:
    client, github, sink = admitted
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, 9851)
    _scheduled_origin(published, number=9851)
    _reconcile()
    assert _terminal(9851) == ("running", None)
    assert [turn["event_id"] for turn in _ci_turns(published["id"])] == [
        f"work-item-{published['id']}-ci-2"
    ]


def test_recovery_green_cannot_upgrade_an_unverified_scheduled_repair(admitted) -> None:
    client, github, sink = admitted
    sink.ci_script = [ci_empty()]
    published = _published(client, github, sink, 9852)
    _scheduled_origin(published, number=9852)
    with _clock_offset(180):
        _reconcile()
    assert _terminal(9852) == ("failed", "ci_unverified")
    # One timestamp for the whole statement keeps the observation window exact.
    _execute(
        """
        INSERT INTO curie.factory_ci_observations (
            request_id, work_item_id, lineage_id, head_sha, status,
            created_at, expires_at, next_due_at, reason
        )
        SELECT :request, w.id, w.publication_lineage_id, :head, 'observing',
            statement_timestamp(),
            statement_timestamp() + interval '86400 seconds',
            statement_timestamp(), 'ci_unverified'
        FROM curie.work_items AS w WHERE w.id = :item
        """,
        {"request": published["id"], "item": published["work_item_id"], "head": HEAD_A},
    )
    [window] = _rows(
        "SELECT EXTRACT(EPOCH FROM expires_at - created_at) AS seconds "
        "FROM curie.factory_ci_observations WHERE request_id = :request",
        {"request": published["id"]},
    )
    assert window["seconds"] == 86400
    sink.ci_script = [ci_green()]
    with _clock_offset(210):
        _reconcile()
    [observation] = _rows(
        "SELECT status, reason FROM curie.factory_ci_observations WHERE request_id = :request",
        {"request": published["id"]},
    )
    assert observation == {
        "status": "invalidated",
        "reason": "scheduled_repair_requires_original_assertion",
    }


@pytest.mark.parametrize("pr_result", ["success", "failure"])
def test_recorded_nightly_failure_is_reported_but_kept_out_of_the_pr_gate(
    admitted,
    monkeypatch,
    pr_result,
) -> None:
    client, github, sink = admitted
    monkeypatch.setenv("FACTORY_SCHEDULED_PILOT", PILOT.model_dump_json())
    get_settings.cache_clear()
    published = _published(client, github, sink, 9853)
    _scheduled_origin(published, number=9853)
    branch = _serve_published_head(sink, published)
    repo = {"id": REPO_ID, "full_name": REPO}
    nightly_failure = check_run("Nightly integration", conclusion="failure")
    nightly_failure.update(
        app={"slug": "github-actions"},
        details_url=f"https://github.com/{REPO}/actions/runs/{RUN}/job/{nightly_failure['id']}",
    )
    sink.ci_script = [
        ci_entry(check_run(PILOT.job, conclusion=pr_result), check_run("PR lint"), nightly_failure)
    ]
    if pr_result == "failure":
        sink.branches["main"] = HEAD_B
        sink.ci_scripts[HEAD_B] = [ci_entry(check_run(PILOT.job, conclusion="failure"))]
    run = {
        "head_sha": HEAD_A,
        "head_branch": branch,
        "repository": repo,
        "workflow_id": 12,
        "run_attempt": 1,
        "status": "completed",
        "conclusion": "failure",
        "created_at": "2026-12-07T12:00:00Z",
    }

    def job(run_id: int, job_id: int, sha: str, name: str, result: str) -> dict[str, Any]:
        return {
            "id": job_id,
            "name": name,
            "run_id": run_id,
            "run_attempt": 1,
            "head_sha": sha,
            "status": "completed",
            "conclusion": result,
            "steps": [{"number": 1, "name": PILOT.test_step, "conclusion": result}],
        }

    replies = {
        "/actions/workflows/12/runs": {
            "total_count": 1,
            "workflow_runs": [
                {
                    **run,
                    "id": PULL_RUN,
                    "event": "pull_request",
                    "pull_requests": [{"number": published["pr"]}],
                }
            ],
        },
        f"/actions/runs/{PULL_RUN}/attempts/1/jobs": {
            "total_count": 1,
            "jobs": [job(PULL_RUN, 401, HEAD_A, PILOT.job, pr_result)],
        },
        f"/actions/runs/{RUN}": {**run, "id": RUN, "event": "workflow_dispatch"},
        f"/actions/runs/{RUN}/attempts/1/jobs": {
            "total_count": 2,
            "jobs": [
                job(RUN, 402, HEAD_A, PILOT.job, "success"),
                job(RUN, 403, HEAD_A, "Nightly integration", "failure"),
            ],
        },
        f"/actions/runs/{BASE_RUN}/attempts/1/jobs": {
            "total_count": 1,
            "jobs": [job(BASE_RUN, 404, HEAD_B, PILOT.job, "failure")],
        },
        f"/compare/{HEAD_B}...{HEAD_A}": {
            "status": "ahead",
            "merge_base_commit": {"sha": HEAD_B},
            "files": [{"filename": "example.ts", "status": "modified"}],
        },
    }

    def actions(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix(f"/repos/{REPO}")
        assert request.method == "GET", "an existing receipt must never be dispatched again"
        if request.url.host == "example.blob.core.windows.net":
            line = (
                f" ✓ {TEST_FILE} (2 tests)"
                if path == "/402"
                else (f" ❯ {TEST_FILE} (2 tests | 1 failed)")
            )
            return httpx.Response(200, text=line)
        if path.endswith("/logs"):
            job_id = path.split("/")[-2]
            return httpx.Response(
                302,
                headers={
                    "Location": f"https://example.blob.core.windows.net/{job_id}",
                },
            )
        return httpx.Response(200, json=replies[path])

    external = httpx.AsyncClient(transport=httpx.MockTransport(actions))

    async def runs(_registry, _client, *, repository, installation_id, pilot):
        return GitHubScheduledRuns(
            external, api=API, token=TOKEN, repository=repository, pilot=pilot
        )

    monkeypatch.setattr(factory_scheduled_verification, "factory_repair_runs", runs)
    key = f"curie:work-item:nightly-dispatch:{published['id']}:12:{HEAD_A}"
    with redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None) as cache:
        cache.set(key, str(RUN))
        try:
            with _clock_offset(3700 if pr_result == "failure" else 0):
                _reconcile()
        finally:
            cache.delete(key)
            asyncio.run(external.aclose())
    if pr_result == "failure":
        assert _terminal(9853) == ("failed", "ci_unverified")
        assert "published_required_job_unverified" in _body(sink, published["id"])
        return
    assert _terminal(9853) == ("completed", "completed")
    receipt = _repair_comment(sink)
    assert "Verified scheduled repair" in receipt and HEAD_A in receipt
    assert "Other failed jobs: Nightly integration." in receipt


@pytest.mark.parametrize("pr_result", ["success", "failure"])
def test_unconfirmed_nightly_checks_stay_out_of_the_pr_gate(
    admitted, monkeypatch, pr_result: str
) -> None:
    client, github, sink = admitted
    monkeypatch.setenv("FACTORY_SCHEDULED_PILOT", PILOT.model_dump_json())
    get_settings.cache_clear()
    number = 9856
    published = _published(client, github, sink, number)
    _scheduled_origin(published, number=number)
    branch = _serve_published_head(sink, published)

    def native(name: str, run_id: int, conclusion: str) -> dict[str, Any]:
        row = check_run(name, conclusion=conclusion)
        return {
            **row,
            "app": {"slug": "github-actions"},
            "details_url": f"https://github.com/{REPO}/actions/runs/{run_id}/job/{row['id']}",
        }

    sink.ci_script = [
        ci_entry(
            native(PILOT.job, PULL_RUN, pr_result), native("Nightly integration", RUN, "failure")
        )
    ]
    repo = {"id": REPO_ID, "full_name": REPO}
    run = {
        "head_sha": HEAD_A,
        "head_branch": branch,
        "repository": repo,
        "workflow_id": 12,
        "run_attempt": 1,
        "status": "completed",
        "created_at": "2026-12-07T12:00:00Z",
    }

    # GitHub reports the run's event and workflow independently of check-run names.
    # https://docs.github.com/en/rest/actions/workflow-runs#get-a-workflow-run
    def actions(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix(f"/repos/{REPO}")
        assert request.method == "GET", "an ambiguous POST must never be retried"
        if path == f"/actions/runs/{RUN}":
            return httpx.Response(
                200, json={**run, "id": RUN, "event": "workflow_dispatch", "conclusion": "failure"}
            )
        pr_run = {
            **run,
            "id": PULL_RUN,
            "event": "pull_request",
            "conclusion": pr_result,
            "pull_requests": [{"number": published["pr"]}],
        }
        if path == f"/actions/runs/{PULL_RUN}":
            return httpx.Response(200, json=pr_run)
        if path == "/actions/workflows/12/runs":
            assert request.url.params["event"] == "pull_request"
            assert request.url.params["branch"] == branch
            assert request.url.params["head_sha"] == HEAD_A
            row = pr_run
            return httpx.Response(200, json={"total_count": 1, "workflow_runs": [row]})
        assert path == f"/actions/runs/{PULL_RUN}/attempts/1/jobs"
        return httpx.Response(
            200,
            json={
                "total_count": 1,
                "jobs": [
                    {
                        "id": 401,
                        "name": PILOT.job,
                        "run_id": PULL_RUN,
                        "run_attempt": 1,
                        "head_sha": HEAD_A,
                        "status": "completed",
                        "conclusion": pr_result,
                        "steps": [{"number": 1, "name": PILOT.test_step, "conclusion": pr_result}],
                    }
                ],
            },
        )

    external = httpx.AsyncClient(transport=httpx.MockTransport(actions))

    async def runs(_registry, _client, *, repository, installation_id, pilot):
        return GitHubScheduledRuns(
            external, api=API, token=TOKEN, repository=repository, pilot=pilot
        )

    monkeypatch.setattr(factory_scheduled_verification, "factory_repair_runs", runs)
    key = f"curie:work-item:nightly-dispatch:{published['id']}:12:{HEAD_A}"
    with redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None) as cache:
        cache.set(key, "dispatching")
        try:
            _reconcile()
            assert _terminal(number) == ("running", None)
            continuations = _ci_turns(published["id"])
            assert len(continuations) == (0 if pr_result == "success" else 1)
            if continuations:
                assert "Nightly integration" not in str(continuations[0])
            if pr_result == "success":
                with _clock_offset(3700):
                    _reconcile()
                assert _terminal(number) == ("failed", "ci_unverified")
                assert "nightly_dispatch_unconfirmed" in _repair_comment(sink)
                assert cache.get(key) == b"dispatching"
        finally:
            cache.delete(key)
            asyncio.run(external.aclose())


@pytest.mark.parametrize("comment_fails", [False, True], ids=["comment_posts", "comment_fails"])
def test_refused_nightly_dispatch_ends_the_scheduled_repair_after_one_retry(
    admitted,
    monkeypatch,
    comment_fails,
) -> None:
    client, github, sink = admitted
    monkeypatch.setenv("FACTORY_SCHEDULED_PILOT", PILOT.model_dump_json())
    get_settings.cache_clear()
    number = 9855 if comment_fails else 9854
    published = _published(client, github, sink, number)
    _scheduled_origin(published, number=number)
    if comment_fails:

        async def unavailable(*_args, **_kwargs):
            raise ForgeError("verdict comment unavailable")

        # A recorded refusal is final: an unpostable verdict comment must not
        # keep the request running until the CI deadline.
        monkeypatch.setattr(factory_scheduled_verification, "post_verdict", unavailable)
    branch = _serve_published_head(sink, published)
    sink.ci_script = [ci_entry(check_run(PILOT.job), check_run("PR lint"))]
    repo = {"id": REPO_ID, "full_name": REPO}
    replies = {
        "/actions/workflows/12/runs": {
            "total_count": 1,
            "workflow_runs": [
                {
                    "id": PULL_RUN,
                    "event": "pull_request",
                    "workflow_id": 12,
                    "repository": repo,
                    "head_sha": HEAD_A,
                    "head_branch": branch,
                    "pull_requests": [{"number": published["pr"]}],
                    "run_attempt": 1,
                    "created_at": "2026-12-07T12:00:00Z",
                }
            ],
        },
        f"/actions/runs/{PULL_RUN}/attempts/1/jobs": {
            "total_count": 1,
            "jobs": [
                {
                    "id": 401,
                    "name": PILOT.job,
                    "run_id": PULL_RUN,
                    "run_attempt": 1,
                    "head_sha": HEAD_A,
                    "status": "completed",
                    "conclusion": "success",
                    "steps": [{"number": 1, "name": PILOT.test_step, "conclusion": "success"}],
                }
            ],
        },
        f"/branches/{branch}": {"commit": {"sha": HEAD_A}},
    }
    posts: list[str] = []

    def actions(request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix(f"/repos/{REPO}")
        if request.method == "POST":
            posts.append(path)
            # The App lacks Actions write, so GitHub refuses the dispatch.
            return httpx.Response(403, json={"message": "Resource not accessible by integration"})
        return httpx.Response(200, json=replies[path])

    external = httpx.AsyncClient(transport=httpx.MockTransport(actions))

    async def runs(_registry, _client, *, repository, installation_id, pilot):
        return GitHubScheduledRuns(
            external, api=API, token=TOKEN, repository=repository, pilot=pilot
        )

    monkeypatch.setattr(factory_scheduled_verification, "factory_repair_runs", runs)
    key = f"curie:work-item:nightly-dispatch:{published['id']}:12:{HEAD_A}"
    with redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None) as cache:
        try:
            _reconcile()
            assert _terminal(number) == ("running", None)
            with _clock_offset(90):
                _reconcile()
            assert cache.get(key) == b"refused"
        finally:
            cache.delete(key)
            asyncio.run(external.aclose())
    assert posts == ["/actions/workflows/12/dispatches"] * 2
    assert _terminal(number) == ("failed", "nightly_dispatch_refused")
    body = _body(sink, published["id"])
    assert "refused the nightly dispatch" in body
    assert "Actions: Read and write" in body
    if not comment_fails:
        assert "Reason: `nightly_dispatch_refused`." in _repair_comment(sink)
