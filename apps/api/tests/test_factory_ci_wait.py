"""A published factory run waits on its pull request's CI (#3097).

The request is not terminal at PR open. The reconciler's CI gate observes the
checks and statuses on the published head through a scripted fake of the
GitHub Checks and Statuses APIs (``test_factory_terminus._CommentServer``):
https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
https://docs.github.com/en/rest/commits/statuses#get-the-combined-status-for-a-specific-reference
https://docs.github.com/en/rest/checks/runs#list-check-run-annotations

Green, or no checks inside the grace period, completes. A failure enqueues one
continuation turn for the SAME request (``work-item-{id}-ci-{round}``), up to
3 rounds. Time moves only through ``workitems.database_now`` offsets; nothing
here waits in real time. Machine fixtures drive the events.
"""

# ruff: noqa: F811  (the shared ``admitted`` fixture is imported, then requested)

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import io
import itertools
import json
import os
import re
import socket
import ssl
import subprocess
import sys
import tarfile
import time
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
import redis
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

sys.path.insert(0, str(Path(__file__).resolve().parent))

from aci_protocol import STREAM_PAYLOAD_FIELD
from channel_protocol.work_item_events import execute_event_id
from curie_api.config import get_settings
from curie_api.factory_comment_text import marker_for
from curie_api.factory_maintenance import MaintenanceObservation, MaintenanceRepair
from curie_api.factory_maintenance_store import commit_observation
from curie_api.factory_notices import FINAL_MARKER
from curie_api.models import ExecutionRequest, ThreadPublicationLineage, WorkItem
from curie_api.workitem_dispatch import Admission, admit_revision
from curie_api.workitem_reconciler import WorkItemReconciler
from curie_api.workitems.lifecycle import WorkItemOutcome
from curie_internal.factory_draft import UNAPPROVED_DRAFT_LINE
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from forge_fakes import factory_wake
from forge_fakes.github import (
    LABEL,
    REPO,
    REPO_ID,
    _issue_event,
    _post,
    factory_env,
    forges_document,
    forges_env_json,
    github_repository_binding,
    listed_publication,
)
from forge_fakes.github_comments import (  # noqa: F401  (fixtures)
    HEAD_A,
    HEAD_B,
    HEAD_C,
    _CommentServer,
    _rows,
    admitted,
    check_run,
    ci_empty,
    ci_entry,
    ci_failing,
    ci_green,
    ci_pending,
    comments,
)
from identity_fence_support import fence_child_env
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from test_factory_terminus import (  # noqa: F401  (fixtures)
    _attach_publication,
    _label,
    _notices,
    _observe_termination,
    _reconcile,
    _reconcile_later,
    _request,
    _set_base_ref,
    _start_running,
)

pytestmark = pytest.mark.usefixtures("clean_db")

WORKER = {"X-Curie-Worker-Token": "factory-terminus-worker"}
MARKER_RE = re.compile(r"^Curie wait_ci round ([23]) of 3: ")
# One pytest process shares this pool. A finite range runs out on a full shard.
_PRS = itertools.count(701)


def _set_metadata_ci(
    monkeypatch: pytest.MonkeyPatch, key_dir: Path, metadata_rerun_keys: list[str]
) -> None:
    """Bind ``REPO`` with the given metadata rerun keys on the running fixture's
    GitHub host; the per-repository CI policy lives on the binding (#4397)."""

    document = forges_document(
        api_url=get_settings().github_api_url,
        bindings=[github_repository_binding(ci={"metadata_rerun_keys": metadata_rerun_keys})],
    )
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, key_dir))
    get_settings.cache_clear()


@pytest.fixture
def _metadata_ci(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    _set_metadata_ci(monkeypatch, tmp_path / "metadata-ci", ["Publication description guard"])
    yield
    get_settings.cache_clear()


# --- helpers -------------------------------------------------------------------


def _assert_no_final_result(sink: Any) -> None:
    """Only the live status comment exists while CI runs; nothing is final (#3077)."""

    assert sink.posts <= 1
    assert not any(FINAL_MARKER in comment["body"] for comment in sink.comments)


def _terminal_notices(request_id: Any) -> list[dict[str, Any]]:
    """The status row exists from admission (#3077); a result is a terminal cause."""

    return [row for row in _notices(request_id) if row["terminal_cause"] is not None]


def _all(number: int) -> list[dict[str, Any]]:
    return _rows(
        "SELECT r.id, r.status, r.terminal_cause, r.execution_deadline, "
        "r.runtime_heartbeat_expires_at, r.reply_conversation_id, "
        "w.id AS work_item_id, w.readmit_request_id "
        "FROM curie.execution_requests r "
        "JOIN curie.work_items w ON w.id = r.work_item_id "
        "WHERE w.tracker_scope_id = :repo AND w.tracker_issue_id = :number "
        "ORDER BY r.sequence",
        {"repo": str(REPO_ID), "number": str(number)},
    )


def _stream_turns() -> list[dict[str, Any]]:
    valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
    try:
        return [
            json.loads(fields[STREAM_PAYLOAD_FIELD.encode()])
            for _id, fields in valkey.xrange(get_settings().runs_stream)
        ]
    finally:
        valkey.close()


def _ci_turns(request_id: uuid.UUID) -> list[dict[str, Any]]:
    prefix = f"work-item-{request_id}-ci-"
    return [turn for turn in _stream_turns() if turn["event_id"].startswith(prefix)]


def _ci_key(request_id: uuid.UUID, round_: int) -> str:
    return f"curie:work-item:ci:{request_id}:{round_}"


def _key_exists(key: str) -> bool:
    valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
    try:
        return bool(valkey.exists(key))
    finally:
        valkey.close()


def _count_requests(number: int) -> int:
    return len(_all(number))


def _published(
    client: Any, github: Any, sink: _CommentServer, number: int, *, head_sha: str = HEAD_A
) -> dict[str, Any]:
    """A running request whose first publication opened a pull request."""

    _label(client, github, number)
    row = _request(number)
    _start_running(client, row["id"])
    pr = next(_PRS)
    _attach_publication(row["work_item_id"], status="succeeded", pr=pr, head_sha=head_sha)
    return {**row, "pr": pr, "pr_url": f"https://github.com/{REPO}/pull/{pr}"}


async def _attach_fix_async(
    work_item_id: uuid.UUID,
    request_id: uuid.UUID,
    *,
    revision: int,
    head_sha: str,
    title: str,
    paths: list[str],
    body: str = "Approved platform publication.",
    base_sha: str = "0123456789abcdef0123456789abcdef01234567",
    status: str = "succeeded",
) -> uuid.UUID:
    """A fix round's publication for the SAME request, advancing the lineage head."""

    engine = create_async_engine(get_settings().database_url)
    publication_id, approval_id = uuid.uuid4(), uuid.uuid4()
    try:
        async with engine.begin() as conn:
            item = (
                (
                    await conn.execute(
                        text(
                            "SELECT w.agent_id, w.conversation_id, w.publication_lineage_id, "
                            "l.deployment_id, l.pr_url "
                            "FROM curie.work_items w JOIN curie.thread_publication_lineages l "
                            "ON l.id = w.publication_lineage_id WHERE w.id = :id"
                        ),
                        {"id": work_item_id},
                    )
                )
                .mappings()
                .one()
            )
            await conn.execute(
                text(
                    "INSERT INTO curie.approvals "
                    "(id, agent_id, conversation_id, author, summary, reply_kind, "
                    "reply_channel, dedupe_key, status, purpose) VALUES "
                    "(:id, :agent, :conversation, 'U0REQUEST1', "
                    "'Publish repository changes', 'github', :channel, :dedupe, "
                    "'approved', 'publication')"
                ),
                {
                    "id": approval_id,
                    "agent": item["agent_id"],
                    "conversation": item["conversation_id"],
                    "channel": REPO,
                    "dedupe": f"ci-fix-{publication_id.hex}",
                },
            )
            terminal = status in {"succeeded", "failed", "denied", "expired"}
            await conn.execute(
                text(
                    "INSERT INTO curie.publications "
                    "(id, approval_id, deployment_id, workspace_conversation_id, "
                    "lineage_id, execution_request_id, revision_number, repo_full_name, "
                    "status, base_sha, changed_paths, title, body, reply_kind, "
                    "reply_channel, result_url, terminal_at, metadata_updated_at) "
                    "VALUES (:id, :approval, :deployment, :conversation, :lineage, "
                    ":request_id, :revision, :repo, :status, :base, "
                    "CAST(:paths AS jsonb), :title, :body, "
                    "'github', :channel, :result, "
                    + ("clock_timestamp()" if terminal else "NULL")
                    + ", "
                    + ("clock_timestamp()" if terminal and not paths else "NULL")
                    + ")"
                ),
                {
                    "id": publication_id,
                    "approval": approval_id,
                    "deployment": item["deployment_id"],
                    "conversation": item["conversation_id"],
                    "lineage": item["publication_lineage_id"],
                    "request_id": request_id,
                    "revision": revision,
                    "repo": REPO,
                    "status": status,
                    "base": base_sha,
                    "paths": json.dumps(paths),
                    "title": title,
                    "body": body,
                    "channel": REPO,
                    "result": item["pr_url"] if terminal else None,
                },
            )
            if status == "succeeded":
                await conn.execute(
                    text(
                        "UPDATE curie.thread_publication_lineages SET "
                        "latest_revision = :revision, head_sha = :head WHERE id = :id"
                    ),
                    {
                        "id": item["publication_lineage_id"],
                        "revision": revision,
                        "head": head_sha,
                    },
                )
    finally:
        await engine.dispose()
    return publication_id


def _attach_fix(
    work_item_id: uuid.UUID,
    request_id: uuid.UUID,
    *,
    revision: int,
    head_sha: str,
    title: str,
    paths: list[str],
    body: str = "Approved platform publication.",
    base_sha: str = "0123456789abcdef0123456789abcdef01234567",
    status: str = "succeeded",
) -> uuid.UUID:
    return asyncio.run(
        _attach_fix_async(
            work_item_id,
            request_id,
            revision=revision,
            head_sha=head_sha,
            title=title,
            paths=paths,
            body=body,
            base_sha=base_sha,
            status=status,
        )
    )


def _execute(statement: str, params: dict[str, Any]) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(text(statement), params)
        finally:
            await engine.dispose()

    asyncio.run(go())


def _database_now() -> datetime:
    return _rows("SELECT clock_timestamp() AS now")[0]["now"]


@contextlib.contextmanager
def _clock_offset(seconds: float) -> Iterator[None]:
    """Shift the database clock both the reconciler and the finish route read."""

    import curie_api.workitem_dispatch as workitem_dispatch
    import curie_api.workitems.lifecycle as workitems

    original = workitems.database_now

    async def later(session: AsyncSession) -> Any:
        real = await original(session)
        return real + timedelta(seconds=seconds)

    workitems.database_now = later
    dispatch_original = getattr(workitem_dispatch, "database_now", None)
    if dispatch_original is not None:
        workitem_dispatch.database_now = later  # type: ignore[attr-defined]
    try:
        yield
    finally:
        workitems.database_now = original
        if dispatch_original is not None:
            workitem_dispatch.database_now = dispatch_original  # type: ignore[attr-defined]


def _body(sink: _CommentServer, request_id: uuid.UUID) -> str:
    bodies = [c["body"] for c in sink.comments if marker_for(request_id) in c["body"]]
    assert len(bodies) == 1, bodies
    return bodies[0]


def _recorded_result(body: str) -> str:
    """Inspect the original result on either side of the run outcome."""

    body = body.split("<details><summary>Details</summary>\n\n", 1)[1]
    body = body.rsplit("\n\n</details>", 1)[0]
    if body.startswith("## Run outcome\n"):
        marker = "### Recorded result\n"
        assert body.count(marker) == 1
        return body.split(marker, 1)[1]
    marker = "\n\n## Additional run evidence\n"
    assert body.count(marker) <= 1
    return body.split(marker, 1)[0]


def _terminal(number: int) -> tuple[str, str | None]:
    row = _request(number)
    return row["status"], row["terminal_cause"]


def _finish(
    client: Any, request_id: uuid.UUID, epoch: int, cause: str, ci_fix_round: int | None
) -> Any:
    return client.post(
        f"/v1/internal/work-items/requests/{request_id}/finish",
        headers=WORKER,
        json={
            "runtime_epoch": epoch,
            "outcome": "failed",
            "cause": cause,
            "retry_safety": "uncertain",
            "ci_fix_round": ci_fix_round,
        },
    )


def _request_version(request_id: uuid.UUID) -> int:
    return int(
        _rows(
            "SELECT version FROM curie.execution_requests WHERE id = :id",
            {"id": request_id},
        )[0]["version"]
    )


def _epoch(request_id: uuid.UUID) -> int:
    return int(
        _rows(
            "SELECT runtime_epoch FROM curie.execution_requests WHERE id = :id",
            {"id": request_id},
        )[0]["runtime_epoch"]
    )


# --- AC3: green and no-CI ------------------------------------------------------


def test_pending_ci_keeps_the_request_running_until_green_completes_it(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9701
    sink.ci_script = [ci_pending(), ci_green()]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []
    _assert_no_final_result(sink)
    assert sink.ci_observations == [HEAD_A]

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(f"Completed: {published['pr_url']}")
    assert "Note:" not in body
    assert _count_requests(number) == 1
    assert _ci_turns(published["id"]) == []


def test_delegated_proof_gate_labels_once_and_waits_for_one_complete_run(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, github, sink = admitted
    api_job = "Factory database tests (api)"
    worker_job = "Factory database tests (worker)"
    settings = get_settings()
    from curie_api.forges.config import BindingConfig

    binding = BindingConfig.model_validate(
        github_repository_binding(
            ci={
                "delegated_proof": {
                    "deep_label": "ci:deep",
                    "jobs": [api_job, worker_job],
                }
            }
        )
    )
    monkeypatch.setattr(
        settings,
        "forges",
        settings.forges.model_copy(update={"bindings": (binding,)}),
    )

    def job(name: str, run_id: int, conclusion: str = "success") -> dict[str, Any]:
        run = check_run(name, conclusion=conclusion, run_id=run_id)
        run["app"] = {"slug": "github-actions"}
        run["details_url"] = "https://github.com/acme-corp/acme-bot/actions/runs/777/job/1"
        return run

    number = 9891
    published = _published(client, github, sink, number)

    async def seed() -> None:
        from curie_api.factory_progress import VerificationObservation, record_verification

        engine = create_async_engine(settings.database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        try:
            for check, delegated_to in (("api", api_job), ("worker", worker_job)):
                async with maker() as session:
                    result = await record_verification(
                        session,
                        token_request_id=published["id"],
                        body=VerificationObservation.model_validate(
                            {
                                "check": check,
                                "command": f"uv run pytest apps/{check}/tests -x -q",
                                "outcome": "unavailable",
                                "exit_status": None,
                                "missing_binaries": [],
                                "blocked_services": ["postgres"],
                                "delegated_to": delegated_to,
                            }
                        ),
                    )
                    assert result.outcome == "recorded", result
        finally:
            await engine.dispose()

    asyncio.run(seed())

    async def pin_installation() -> None:
        engine = create_async_engine(settings.database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        "UPDATE curie.work_items SET code_host_installation_id = 5501 "
                        "WHERE id = :id"
                    ),
                    {"id": published["work_item_id"]},
                )
                await conn.execute(
                    text(
                        "UPDATE curie.thread_publication_lineages "
                        "SET code_host_installation_id = 5501 WHERE pr_number = :pr"
                    ),
                    {"pr": published["pr"]},
                )
        finally:
            await engine.dispose()

    asyncio.run(pin_installation())

    from curie_api.github_app import GitHubCredentials, GitHubInstallationRefused

    def fresh_installation_token(
        _self: Any, repo: str, expected_installation_id: int | None = None
    ) -> tuple[int, str]:
        if repo != REPO or expected_installation_id != 5501:
            raise GitHubInstallationRefused("installation was not rediscovered")
        return 5501, "fixture-installation-token"

    monkeypatch.setattr(GitHubCredentials, "fresh_installation_token", fresh_installation_token)

    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(
                job("lint", 1),
                job(api_job, 2),
                job(worker_job, 3, conclusion="skipped"),
            )
        ]
    }
    _reconcile()

    assert _terminal(number) == ("running", None)
    assert "ci:deep" in sink.issue_labels.get(published["pr"], set())

    sink.ci_scripts = {HEAD_A: [ci_entry(job("lint", 1), job(api_job, 2), job(worker_job, 3))]}
    _reconcile()

    assert _terminal(number) == ("completed", "completed")


def test_green_ci_ignores_the_combined_status_pending_state(admitted: Any) -> None:
    """GitHub's combined ``state`` reads pending with no statuses; only the list counts."""

    client, github, sink = admitted
    number = 9702
    green = ci_green()
    assert green[3]["state"] == "pending" and green[3]["statuses"] == []
    sink.ci_script = [green]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert _recorded_result(_body(sink, published["id"])).startswith("Completed:")


def test_a_failing_commit_status_is_a_failure_even_with_green_check_runs(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9703
    sink.ci_script = [
        ci_entry(
            check_run("build"),
            statuses=({"context": "ci/jenkins", "state": "error", "description": "boom"},),
        )
    ]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    turns = _ci_turns(published["id"])
    assert [t["event_id"] for t in turns] == [f"work-item-{published['id']}-ci-2"]
    assert "ci/jenkins" in turns[0]["text"]
    # A commit status is not an Actions job, so nothing is rerun (#3741).
    assert sink.reruns == []


def test_no_checks_within_the_grace_period_completes_with_a_note(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9704
    sink.ci_script = [ci_empty()]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    _assert_no_final_result(sink)

    _reconcile_later(130)

    assert _terminal(number) == ("completed", "completed")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(f"Completed: {published['pr_url']}")
    assert "Note:" in body
    assert _ci_turns(published["id"]) == []


def test_a_dirty_pull_without_checks_fails_promptly_without_a_ci_fix(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9761
    sink.ci_script = [ci_empty()]
    sink.pull_script = [{"mergeable": False, "mergeable_state": "dirty", "merged": False}]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _ci_turns(published["id"]) == []
    _assert_no_final_result(sink)

    _reconcile_later(130)

    assert _terminal(number) == ("failed", "merge_conflict")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(
        "Could not complete: the pull request has merge conflicts"
    )
    assert "Reason: merge_conflict" in body
    assert published["pr_url"] in body
    assert "Details:" in body
    assert "Provider message:" not in body
    assert "Cause: merge_conflict" in body
    assert _ci_turns(published["id"]) == []
    assert _count_requests(number) == 1
    assert _rows("SELECT repair_request_id FROM curie.factory_maintenance_admissions") == []
    assert sink.reruns == []


def test_a_pull_request_closed_unmerged_during_the_ci_wait_fails_as_pr_closed(
    admitted: Any,
) -> None:
    """#4754: green checks on a pull request a person closed never complete the run."""

    client, github, sink = admitted
    number = 9765
    sink.ci_script = [ci_green()]
    # GitHub reports a closed, unmerged pull request as state closed with
    # merged false: https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request
    sink.pull_script = [
        {"state": "closed", "merged": False, "mergeable": True, "mergeable_state": "clean"}
    ]
    published = _published(client, github, sink, number)
    sink.issue_labels.setdefault(number, set()).add("curie-factory:pr-open")

    _reconcile()

    assert _terminal(number) == ("failed", "pr_closed")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(
        "Could not complete: a person closed the pull request without merging"
    )
    assert "a person closed the pull request without merging it during the CI wait." in body
    assert "Cause: pr_closed" in body
    assert "Reason: pr_closed" in body
    assert published["pr_url"] in body
    assert "SUCCEEDED" not in body
    assert "Completed" not in body
    assert "curie-factory:needs-human" in sink.issue_labels[number]
    assert "curie-factory:pr-open" not in sink.issue_labels[number]
    assert _ci_turns(published["id"]) == []
    assert sink.reruns == []


def test_a_pull_request_merged_during_the_ci_wait_still_completes(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9766
    sink.ci_script = [ci_green()]
    sink.pull_script = [
        {"state": "closed", "merged": True, "mergeable": None, "mergeable_state": "unknown"}
    ]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(f"Completed: {published['pr_url']}")
    assert "pr_closed" not in body
    assert "curie-factory:needs-human" not in sink.issue_labels.get(number, set())


def test_null_pull_mergeability_waits_for_the_third_clean_observation(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9762
    sink.ci_script = [ci_empty()]
    sink.pull_script = [
        {"mergeable": None, "mergeable_state": "unknown", "merged": False},
        {"mergeable": None, "mergeable_state": "unknown", "merged": False},
        {"mergeable": True, "mergeable_state": "clean", "merged": False},
    ]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert sink.pull_observations == [published["pr"]]

    _reconcile_later(130)

    assert _terminal(number) == ("running", None)
    assert sink.pull_observations == [published["pr"]] * 2
    _assert_no_final_result(sink)
    assert _ci_turns(published["id"]) == []

    _reconcile_later(150)

    assert _terminal(number) == ("completed", "completed")
    assert sink.pull_observations == [published["pr"]] * 3
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(f"Completed: {published['pr_url']}")
    assert "Note: No CI checks appeared within 120 s." in body
    assert _ci_turns(published["id"]) == []


def test_persistently_null_pull_mergeability_ends_unverified_at_the_deadline(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9763
    sink.ci_script = [ci_empty()]
    sink.pull_script = [{"mergeable": None, "mergeable_state": "unknown", "merged": False}]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    _assert_no_final_result(sink)

    _reconcile_later(3610)

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert "Reason: mergeability_unknown" in body
    assert published["pr_url"] in body
    assert "CI could not be verified" in body
    assert "could not be read" not in body
    assert _ci_turns(published["id"]) == []
    assert sink.reruns == []


# --- AC2: the fix loop, capped at 3 rounds ---------------------------------------


def test_ci_failure_loops_the_same_request_to_the_cap(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9705
    sink.ci_scripts = {
        HEAD_A: [ci_failing(run_id=81001)],
        HEAD_B: [ci_failing(run_id=81002)],
        HEAD_C: [ci_failing(run_id=81003)],
    }
    sink.annotations = {
        81001: [
            {
                "path": "src/widget.txt",
                "start_line": 12,
                "end_line": 12,
                "annotation_level": "failure",
                "message": "AssertionError: expected 2, got 1",
            }
        ]
    }
    published = _published(client, github, sink, number)
    request_id = published["id"]

    # Round 1 fails: the request stays running, one continuation for round 2.
    _reconcile()

    row = _all(number)[0]
    assert (row["status"], row["terminal_cause"]) == ("running", None)
    assert _terminal_notices(request_id) == []
    _assert_no_final_result(sink)
    turns = _ci_turns(request_id)
    assert [t["event_id"] for t in turns] == [f"work-item-{request_id}-ci-2"]
    lines = turns[0]["text"].split("\n")
    # The tracker links the issue on the HTML base GITHUB_API_URL names.
    assert lines[0] == f"{get_settings().github_html_base}/{REPO}/issues/{number}"
    assert lines[1] == (
        f"Curie wait_ci round 2 of 3: the checks on {published['pr_url']} failed at {HEAD_A}."
    )
    assert "unit-tests" in turns[0]["text"]
    assert "AssertionError: expected 2, got 1" in turns[0]["text"]
    assert turns[0]["conversation_id"] == row["reply_conversation_id"]
    # The fix turn holds the lease to the ORIGINAL execution deadline.
    assert row["runtime_heartbeat_expires_at"] == row["execution_deadline"]

    # A second pass while the fix turn runs dispatches nothing more.
    _reconcile()
    assert len(_ci_turns(request_id)) == 1
    assert _terminal(number) == ("running", None)

    # The fix publishes to the same PR; round 2 fails too.
    _attach_fix(
        published["work_item_id"],
        request_id,
        revision=2,
        head_sha=HEAD_B,
        title="Fix the widget parser off-by-one",
        paths=["src/widget.txt"],
    )
    _reconcile()

    assert _terminal(number) == ("running", None)
    turns = _ci_turns(request_id)
    assert [t["event_id"] for t in turns] == [
        f"work-item-{request_id}-ci-2",
        f"work-item-{request_id}-ci-3",
    ]
    assert f"failed at {HEAD_B}." in turns[1]["text"].split("\n")[1]
    assert MARKER_RE.match(turns[1]["text"].split("\n")[1]).group(1) == "3"  # type: ignore[union-attr]

    # Round 3 fails: the cap ends the request with one notice.
    _attach_fix(
        published["work_item_id"],
        request_id,
        revision=3,
        head_sha=HEAD_C,
        title="Handle empty widget input",
        paths=["src/widget.txt", "tests/test_widget.txt"],
    )
    _reconcile()

    assert _terminal(number) == ("failed", "ci_failed")
    assert len(_ci_turns(request_id)) == 2
    body = _body(sink, request_id)
    assert _recorded_result(body).startswith("Could not complete:")
    assert "Rounds: 3" in body
    assert "Fix the widget parser off-by-one" in body
    assert "Handle empty widget input" in body
    assert "Failing checks:" in body
    assert "unit-tests" in body
    assert published["pr_url"] in body
    # AC5: every round ran inside the one request.
    assert _count_requests(number) == 1
    _reconcile()
    assert len(_notices(request_id)) == 1
    assert sink.posts == 1


@pytest.mark.parametrize("actions_status", [302, 403])
def test_ci_fix_turn_reads_failing_actions_job_log_when_available(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, actions_status: int
) -> None:
    """The published head reaches the observer, report, and queued fix turn."""

    client, github, sink = admitted
    number = 9784 + (actions_status == 403)
    job_id = 81784
    run = check_run(
        "unit-tests",
        conclusion="failure",
        title="1 test failed",
        summary="Process completed with exit code 1.",
        run_id=job_id,
    )
    run["app"] = {"slug": "github-actions"}
    sink.ci_script = [ci_entry(run)]
    sink.annotations[job_id] = [
        {
            "path": "src/widget.txt",
            "start_line": 12,
            "end_line": 12,
            "annotation_level": "failure",
            "message": "Process completed with exit code 1.",
        }
    ]
    published = _published(client, github, sink, number)

    signed_url = "https://pipelines.actions.githubusercontent.com/acme-example/job.txt?sig=example"
    diagnostic = "AssertionError: expected 2, got 1"
    secret = "ghs_" + "AbCd1234" * 5
    original_send = httpx.AsyncClient.send
    requests: list[httpx.Request] = []

    async def github_and_signed_storage(
        self: httpx.AsyncClient, request: httpx.Request, **kwargs: Any
    ) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/actions/jobs/{job_id}/logs":
            requests.append(request)
            if actions_status == 403:
                return httpx.Response(
                    403,
                    json={"message": "Resource not accessible by integration"},
                    request=request,
                )
            return httpx.Response(302, headers={"Location": signed_url}, request=request)
        if str(request.url) == signed_url:
            requests.append(request)
            return httpx.Response(
                200, text=f"{diagnostic}\nGITHUB_TOKEN={secret}\n", request=request
            )
        return await original_send(self, request, **kwargs)

    monkeypatch.setattr(httpx.AsyncClient, "send", github_and_signed_storage)

    _reconcile()

    assert _terminal(number) == ("running", None)
    turns = _ci_turns(published["id"])
    assert [turn["event_id"] for turn in turns] == [f"work-item-{published['id']}-ci-2"]
    prompt = turns[0]["text"]
    assert "Process completed with exit code 1." in prompt
    assert [request.url.path for request in requests if "/actions/jobs/" in request.url.path] == [
        f"/repos/{REPO}/actions/jobs/{job_id}/logs"
    ]
    report = json.loads(prompt.splitlines()[3])
    failing = report["failing_checks"][0]
    if actions_status == 403:
        assert failing["job_log"] == "Job log unavailable."
        assert diagnostic not in prompt
        assert len(requests) == 1
    else:
        assert diagnostic in failing["job_log"]
        assert secret not in prompt
        assert "GITHUB_TOKEN=[REDACTED:secret_assignment]" in failing["job_log"]
        assert len(requests) == 2
        assert "authorization" not in requests[1].headers


def test_a_green_fix_round_completes_the_same_request(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9706
    sink.ci_scripts = {HEAD_A: [ci_failing()], HEAD_B: [ci_green()]}
    published = _published(client, github, sink, number)

    _reconcile()
    assert len(_ci_turns(published["id"])) == 1

    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_B,
        title="Fix the test",
        paths=["src/widget.txt"],
    )
    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert _recorded_result(_body(sink, published["id"])).startswith(
        f"Completed: {published['pr_url']}"
    )
    assert len(_notices(published["id"])) == 1
    assert _count_requests(number) == 1


def test_body_only_fix_revision_repolls_checks_on_the_same_head(
    admitted: Any, _metadata_ci: None
) -> None:
    client, github, sink = admitted
    number = 9707
    old_time = "2020-01-01T00:00:00Z"
    new_time = "2999-01-01T00:00:00Z"
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(
                check_run(
                    "Publication description guard", conclusion="failure", started_at=old_time
                )
            ),
            ci_entry(
                check_run("Publication description guard", started_at=old_time),
                check_run("unrelated", started_at=new_time),
            ),
            ci_entry(check_run("Publication description guard", started_at=new_time)),
        ]
    }
    published = _published(client, github, sink, number)

    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Fix the test",
        paths=[],
        body="Corrected pull request body for the failing CI check.",
        base_sha=HEAD_A,
    )
    _reconcile()

    assert _terminal(number) == ("running", None)
    _reconcile_later(21)

    assert _terminal(number) == ("completed", "completed")
    assert _recorded_result(_body(sink, published["id"])).startswith(
        f"Completed: {published['pr_url']}"
    )
    assert _count_requests(number) == 1


def test_body_only_fix_without_a_metadata_policy_completes_from_recorded_failures(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, github, sink = admitted
    number = 9792
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(check_run("Publication description guard", conclusion="failure")),
            ci_entry(check_run("Publication description guard", started_at="2999-01-01T00:00:00Z")),
        ]
    }
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Correct the pull request description",
        paths=[],
        base_sha=HEAD_A,
    )

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert len(_ci_turns(published["id"])) == 1
    assert _recorded_result(_body(sink, published["id"])).startswith(
        f"Completed: {published['pr_url']}"
    )
    assert _count_requests(number) == 1


@pytest.mark.parametrize(
    "record",
    [
        None,
        "not json",
        "null",
        "[]",
        '{"checks": [], "statuses": []}',
        '{"checks": "Publication description guard", "statuses": []}',
        '{"checks": [42], "statuses": []}',
        '{"checks": [""], "statuses": []}',
        '{"checks": ["Publication description guard"], "statuses": [null]}',
        b"\xff",
    ],
)
def test_body_only_fix_without_a_usable_failing_record_ends_unverified(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, record: str | bytes | None
) -> None:
    get_settings.cache_clear()
    client, github, sink = admitted
    number = 9793
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(check_run("Publication description guard", conclusion="failure")),
            ci_entry(check_run("Publication description guard", started_at="2999-01-01T00:00:00Z")),
        ]
    }
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
    try:
        key = f"{_ci_key(published['id'], 2)}:failing"
        assert valkey.exists(key)
        if record is None:
            valkey.delete(key)
        else:
            valkey.set(key, record)
    finally:
        valkey.close()
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Correct the pull request description",
        paths=[],
        base_sha=HEAD_A,
    )

    _reconcile()

    assert _terminal(number) == ("failed", "ci_unverified")
    assert len(_ci_turns(published["id"])) == 1
    assert "Reason: metadata_ci_not_configured" in _body(sink, published["id"])


def test_configured_metadata_policy_takes_precedence_over_recorded_failures(
    admitted: Any, _metadata_ci: None
) -> None:
    client, github, sink = admitted
    number = 9794
    old_time = "2020-01-01T00:00:00Z"
    new_time = "2999-01-01T00:00:00Z"
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(check_run("Conversion suite", conclusion="failure", started_at=old_time)),
            ci_entry(
                check_run("Conversion suite", started_at=new_time),
                check_run("Publication description guard", started_at=old_time),
            ),
            ci_entry(
                check_run("Conversion suite", started_at=new_time),
                check_run("Publication description guard", started_at=new_time),
            ),
        ]
    }
    published = _published(client, github, sink, number)
    _reconcile()
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Correct the pull request description",
        paths=[],
        base_sha=HEAD_A,
    )

    _reconcile()

    assert _terminal(number) == ("running", None)
    _assert_no_final_result(sink)
    _reconcile_later(21)
    assert _terminal(number) == ("completed", "completed")
    assert len(_ci_turns(published["id"])) == 1


def test_recorded_partial_metadata_rerun_reports_the_stale_failure_at_the_deadline(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    get_settings.cache_clear()
    client, github, sink = admitted
    number = 9796
    old_time = "2020-01-01T00:00:00Z"
    old_suite = check_run(
        "Conversion suite",
        conclusion="failure",
        started_at=old_time,
        summary="The unchanged commit still fails its suite.",
    )
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(
                check_run(
                    "Publication description guard", conclusion="failure", started_at=old_time
                ),
                old_suite,
            ),
            ci_entry(
                check_run("Publication description guard", started_at="2999-01-01T00:00:00Z"),
                old_suite,
            ),
        ]
    }
    published = _published(client, github, sink, number)
    _reconcile()
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Correct the pull request description",
        paths=[],
        base_sha=HEAD_A,
    )

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert len(_ci_turns(published["id"])) == 1
    _reconcile_later(3700)
    turns = _ci_turns(published["id"])
    assert [turn["event_id"] for turn in turns] == [
        f"work-item-{published['id']}-ci-2",
        f"work-item-{published['id']}-ci-3",
    ]
    report = json.loads(turns[1]["text"].splitlines()[3])
    assert [check["name"] for check in report["failing_checks"]] == ["Conversion suite"]
    assert "The unchanged commit still fails its suite." in turns[1]["text"]
    valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
    try:
        record = valkey.get(f"{_ci_key(published['id'], 3)}:failing")
        assert record is not None
        assert json.loads(record) == {"checks": ["Conversion suite"], "statuses": []}
    finally:
        valkey.close()


def test_ci_fix_dispatch_records_caused_failures_with_the_round_ttl_before_enqueue(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from curie_api import factory_ci
    from curie_api.workitems import lifecycle

    client, github, sink = admitted
    number = 9795
    caused_status = {"context": "ci/description", "state": "failure"}
    base_status = {"context": "ci/base-audit", "state": "failure"}
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(
                check_run("Publication description guard", conclusion="failure"),
                check_run("pip-audit", conclusion="failure"),
                statuses=(caused_status, base_status),
            )
        ],
        BASE_HEAD: [
            ci_entry(check_run("pip-audit", conclusion="failure"), statuses=(base_status,))
        ],
    }
    sink.branches = {"main": BASE_HEAD}
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")
    original_dispatch = WorkItemReconciler._dispatch_ci_turn
    records: list[dict[str, Any]] = []

    async def observe_record(
        self: WorkItemReconciler, request: Any, round_: int, text_: str
    ) -> bool:
        key = f"{factory_ci.ci_key(request.id, round_)}:failing"
        raw = await self._valkey.get(key)
        assert raw is not None
        records.append(json.loads(raw))
        async with self._sessionmaker() as session:
            now = await lifecycle.database_now(session)
        assert await self._valkey.ttl(key) >= factory_ci.round_ttl(request, now)
        assert _ci_turns(request.id) == []
        return await original_dispatch(self, request, round_, text_)

    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", observe_record)

    _reconcile()

    assert records == [
        {"checks": ["Publication description guard"], "statuses": ["ci/description"]}
    ]
    assert len(_ci_turns(published["id"])) == 1
    assert _key_exists(f"{_ci_key(published['id'], 2)}:failing")


def test_body_only_fix_waits_for_fresh_checks_then_ends_unverified(
    admitted: Any, _metadata_ci: None
) -> None:
    client, github, sink = admitted
    number = 9790
    old_time = "2020-01-01T00:00:00Z"
    new_time = "2999-01-01T00:00:00Z"
    old_failure = check_run(
        "Publication description guard", conclusion="failure", started_at=old_time
    )
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(old_failure),
            ci_entry(old_failure, check_run("unrelated", started_at=new_time)),
        ]
    }
    published = _published(client, github, sink, number)

    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Correct the pull request body",
        paths=[],
        body="Corrected pull request body for the failing CI check.",
        base_sha=HEAD_A,
    )

    _reconcile()
    _reconcile_later(130)
    assert _terminal(number) == ("running", None)
    assert len(_ci_turns(published["id"])) == 1
    assert _terminal_notices(published["id"]) == []

    _reconcile_later(3700)
    assert _terminal(number) == ("failed", "ci_unverified")
    assert len(_ci_turns(published["id"])) == 1
    assert "Reason: checks_not_rerun" in _body(sink, published["id"])


def test_body_only_fix_reports_only_a_fresh_unrelated_failure(
    admitted: Any, _metadata_ci: None, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _set_metadata_ci(
        monkeypatch,
        tmp_path / "metadata-ci-statuses",
        ["Publication description guard", "status:ci/publication-description"],
    )
    client, github, sink = admitted
    number = 9791
    old_time = "2020-01-01T00:00:00Z"
    new_time = "2999-01-01T00:00:00Z"
    old_failure = check_run(
        "Publication description guard",
        conclusion="failure",
        summary="Old body failure",
        started_at=old_time,
    )
    old_status = {
        "context": "ci/publication-description",
        "state": "failure",
        "description": "Old status failure",
        "created_at": old_time,
    }
    fresh_failure = check_run(
        "unit-tests", conclusion="failure", summary="Fresh test failure", started_at=new_time
    )
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(old_failure, statuses=(old_status,)),
            ci_entry(old_failure, fresh_failure, statuses=(old_status,)),
        ]
    }
    published = _published(client, github, sink, number)

    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_A,
        title="Correct the pull request body",
        paths=[],
        body="Corrected pull request body for the failing CI check.",
        base_sha=HEAD_A,
    )
    _reconcile()

    assert _terminal(number) == ("running", None)
    turns = _ci_turns(published["id"])
    assert [turn["event_id"] for turn in turns] == [
        f"work-item-{published['id']}-ci-2",
        f"work-item-{published['id']}-ci-3",
    ]
    report = json.loads(turns[1]["text"].splitlines()[3])
    assert [check["name"] for check in report["failing_checks"]] == ["unit-tests"]
    assert report["failing_statuses"] == []
    assert "Fresh test failure" in turns[1]["text"]
    assert "Old body failure" not in turns[1]["text"]
    assert "Old status failure" not in turns[1]["text"]


# --- A fix turn that ends without publishing ---------------------------------------


def test_an_unpublished_fix_turn_before_the_deadline_is_terminal(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9707
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1

    finished = _finish(client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 2)

    assert finished.status_code == 200, finished.text
    assert _terminal(number) == ("failed", "ci_fix_unpublished")
    _reconcile()
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith("Could not complete:")
    assert "without pushing a fix" in _recorded_result(body).splitlines()[0]


def test_an_unpublished_fix_turn_with_a_publication_in_flight_defers(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9708
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    _reconcile()
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_B,
        title="Fix the test",
        paths=["src/widget.txt"],
        status="pending",
    )

    finished = _finish(client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 2)

    assert finished.status_code == 409, finished.text
    assert "publication_pending" in finished.text
    assert _terminal(number) == ("running", None)


def _two_publications(client: Any, github: Any, sink: _CommentServer, number: int) -> Any:
    """Revisions 1 and 2 succeeded, the state a round 3 fix turn finishes against."""

    sink.ci_scripts = {HEAD_A: [ci_failing()], HEAD_B: [ci_failing()]}
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_B,
        title="Fix the test",
        paths=["src/widget.txt"],
        status="succeeded",
    )
    return published


def test_a_final_round_unpublished_fix_turn_after_an_earlier_fix_publication_is_terminal(
    admitted: Any,
) -> None:
    """Round 3 has no publication of its own, so revision 2 cannot settle it (#4330)."""

    client, github, sink = admitted
    number = 9770
    published = _two_publications(client, github, sink, number)

    finished = _finish(client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 3)

    assert finished.status_code == 200, finished.text
    assert _terminal(number) == ("failed", "ci_fix_unpublished")
    _reconcile()
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith("Could not complete:")
    assert "without pushing a fix" in _recorded_result(body).splitlines()[0]


def test_an_unpublished_fix_turn_defers_when_its_own_round_published(admitted: Any) -> None:
    """Revision 2 is round 2's own publication, so the CI gate decides, not the worker."""

    client, github, sink = admitted
    number = 9771
    published = _two_publications(client, github, sink, number)

    finished = _finish(client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 2)

    assert finished.status_code == 409, finished.text
    assert "publication_pending" in finished.text
    assert _terminal(number) == ("running", None)


def test_a_final_round_unpublished_fix_turn_with_a_publication_in_flight_defers(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9772
    published = _two_publications(client, github, sink, number)
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=3,
        head_sha=HEAD_C,
        title="Fix the test again",
        paths=["src/widget.txt"],
        status="pending",
    )

    finished = _finish(client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 3)

    assert finished.status_code == 409, finished.text
    assert "publication_pending" in finished.text
    assert _terminal(number) == ("running", None)


@pytest.mark.parametrize(
    ("cause", "ci_fix_round"),
    [
        ("ci_fix_unpublished", None),
        ("ci_fix_unpublished", 1),
        ("ci_fix_unpublished", 4),
        ("no_pull_request", 2),
    ],
)
def test_a_finish_with_an_invalid_ci_fix_round_is_rejected(
    admitted: Any, cause: str, ci_fix_round: int | None
) -> None:
    client, github, sink = admitted
    number = 9773
    published = _two_publications(client, github, sink, number)
    version = _request_version(published["id"])

    finished = _finish(client, published["id"], _epoch(published["id"]), cause, ci_fix_round)

    assert finished.status_code == 422, finished.text
    assert _terminal(number) == ("running", None)
    assert _request_version(published["id"]) == version


def test_an_unpublished_fix_turn_past_the_deadline_expires_instead(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9709
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    row = _all(number)[0]
    past = (row["execution_deadline"] - _database_now()).total_seconds() + 1

    with _clock_offset(past):
        finished = _finish(
            client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 2
        )
        assert finished.status_code == 409, finished.text
        _reconcile()

    assert _terminal(number) == ("cancellation_requested", "execution_deadline")
    causes = _rows(
        "SELECT terminal_cause FROM curie.execution_requests WHERE id = :id",
        {"id": published["id"]},
    )
    assert causes[0]["terminal_cause"] != "ci_fix_unpublished"
    _observe_termination(client, published["id"])
    assert _terminal(number) == ("expired", "execution_deadline")


# --- Exactly one continuation per round --------------------------------------------


def _racing_pass(count: int) -> None:
    async def go() -> None:
        import redis.asyncio as aioredis

        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        clients = [
            aioredis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
            for _ in range(count)
        ]
        reconcilers = [WorkItemReconciler(maker, c, get_settings()) for c in clients]
        try:
            await asyncio.gather(*(r.run_once() for r in reconcilers))
            await asyncio.gather(*(r._sync_status_comments() for r in reconcilers))
        finally:
            for c in clients:
                await c.aclose()
            await engine.dispose()

    asyncio.run(go())


def test_two_reconcilers_racing_publish_exactly_one_continuation(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9710
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)

    _racing_pass(2)

    assert [t["event_id"] for t in _ci_turns(published["id"])] == [
        f"work-item-{published['id']}-ci-2"
    ]
    assert _terminal(number) == ("running", None)
    _racing_pass(2)
    assert len(_ci_turns(published["id"])) == 1


def test_a_failed_xadd_clears_the_claim_so_the_next_pass_retries(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, github, sink = admitted
    number = 9711
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    original = WorkItemReconciler._xadd
    failures: list[str] = []

    async def flaky(
        self: WorkItemReconciler, turn: Any, *, marker: tuple[str, int] | None = None
    ) -> None:
        if "-ci-" in turn.event_id and not failures:
            failures.append(turn.event_id)
            raise redis.exceptions.ConnectionError("valkey went away")
        await original(self, turn, marker=marker)

    monkeypatch.setattr(WorkItemReconciler, "_xadd", flaky)

    with contextlib.suppress(redis.exceptions.ConnectionError):
        _reconcile()

    assert failures == [f"work-item-{published['id']}-ci-2"]
    assert _ci_turns(published["id"]) == []
    assert not _key_exists(_ci_key(published["id"], 2))
    assert _terminal(number) == ("running", None)

    _reconcile()

    assert [t["event_id"] for t in _ci_turns(published["id"])] == [
        f"work-item-{published['id']}-ci-2"
    ]
    assert _key_exists(_ci_key(published["id"], 2))


# --- Settlement is fenced to the observed publication and head ----------------------


def _push_during_observation(
    monkeypatch: pytest.MonkeyPatch, published: dict[str, Any]
) -> list[str]:
    """Land a fix push (head B) while the gate is observing head A."""

    from curie_api.forges.github import ci

    # The gate reads CI through the code host, which reads it here.
    original = ci.read_ci_detail
    pushed: list[str] = []

    async def racing(*args: Any, **kwargs: Any) -> Any:
        detail = await original(*args, **kwargs)
        if not pushed:
            pushed.append(HEAD_B)
            await _attach_fix_async(
                published["work_item_id"],
                published["id"],
                revision=2,
                head_sha=HEAD_B,
                title="A newer push",
                paths=["src/widget.txt"],
            )
        return detail

    monkeypatch.setattr(ci, "read_ci_detail", racing)
    return pushed


def test_a_stale_green_after_a_new_push_leaves_the_request_running(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, github, sink = admitted
    number = 9712
    sink.ci_scripts = {HEAD_A: [ci_green()], HEAD_B: [ci_failing()]}
    published = _published(client, github, sink, number)
    pushed = _push_during_observation(monkeypatch, published)

    _reconcile()

    assert pushed == [HEAD_B]
    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []
    _assert_no_final_result(sink)

    _reconcile()

    assert sink.ci_observations[-1] == HEAD_B
    turns = _ci_turns(published["id"])
    assert len(turns) == 1
    assert turns[0]["event_id"] in {
        f"work-item-{published['id']}-ci-2",
        f"work-item-{published['id']}-ci-3",
    }
    assert f"failed at {HEAD_B}." in turns[0]["text"].split("\n")[1]
    assert _terminal(number) == ("running", None)


def test_a_stale_failure_after_a_new_push_publishes_no_fix_turn(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, github, sink = admitted
    number = 9713
    sink.ci_scripts = {HEAD_A: [ci_failing()], HEAD_B: [ci_green()]}
    published = _published(client, github, sink, number)
    _push_during_observation(monkeypatch, published)

    _reconcile()

    assert _ci_turns(published["id"]) == []
    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []

    _reconcile()

    assert sink.ci_observations[-1] == HEAD_B
    assert _ci_turns(published["id"]) == []
    assert _terminal(number) == ("completed", "completed")


# --- Relabel and unlabel during the wait ----------------------------------------------


def test_relabel_during_the_ci_wait_cancels_then_readmits(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9714
    sink.ci_script = [ci_pending()]
    published = _published(client, github, sink, number)
    _reconcile()
    assert _terminal(number) == ("running", None)

    github.labels = [LABEL]
    github.advance_label_event(number)
    again = _post(
        client,
        "issues",
        _issue_event("labeled", number, label={"name": LABEL}),
        delivery=str(uuid.uuid4()),
    )

    assert again.json()["status"] == "factory_readmit_pending"
    rows = _all(number)
    assert len(rows) == 1
    assert (rows[0]["status"], rows[0]["terminal_cause"]) == (
        "cancellation_requested",
        "issue_cancelled",
    )
    assert rows[0]["readmit_request_id"] is not None
    observed = len(sink.ci_observations)

    _reconcile()

    # The gate leaves a cancelling request alone, and no second request exists yet.
    assert len(sink.ci_observations) == observed
    assert len(_all(number)) == 1
    assert _ci_turns(published["id"]) == []

    _observe_termination(client, published["id"])
    _reconcile()

    rows = _all(number)
    assert [r["status"] for r in rows] == ["cancelled", "waiting"]
    assert rows[1]["id"] != published["id"]


def test_relabel_during_a_fix_turn_waits_for_the_old_request_to_settle(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9715
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1

    github.labels = [LABEL]
    github.advance_label_event(number)
    again = _post(
        client,
        "issues",
        _issue_event("labeled", number, label={"name": LABEL}),
        delivery=str(uuid.uuid4()),
    )
    assert again.json()["status"] == "factory_readmit_pending"

    _reconcile()
    # Past the CI poll, inside the cancel-settle window. The relabel stop now
    # releases the parked fix hold (#4627), so a later reconcile past that
    # window would take the forced-settle fallback instead of waiting here.
    _reconcile_later(60)

    rows = _all(number)
    assert len(rows) == 1, rows
    assert rows[0]["status"] == "cancellation_requested"
    assert len(_ci_turns(published["id"])) == 1

    _observe_termination(client, published["id"])
    _reconcile()

    rows = _all(number)
    assert [r["status"] for r in rows] == ["cancelled", "waiting"]


def test_unlabel_during_the_ci_wait_stops_with_one_notice(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9716
    sink.ci_script = [ci_pending()]
    published = _published(client, github, sink, number)
    _reconcile()

    github.labels = []
    removed = _post(client, "issues", _issue_event("unlabeled", number, label={"name": LABEL}))

    assert removed.json()["status"] == "factory_cancellation_requested"
    observed = len(sink.ci_observations)
    _reconcile()
    assert len(sink.ci_observations) == observed
    assert _terminal(number) == ("cancellation_requested", "issue_cancelled")

    _observe_termination(client, published["id"])
    _reconcile()

    assert _terminal(number) == ("cancelled", "issue_cancelled")
    assert "Stopped:" in _body(sink, published["id"])


# --- Unreadable CI is never success ------------------------------------------------------


@pytest.mark.parametrize(
    ("entry", "reason"),
    [
        (ci_entry(check_status=403), "github_forbidden_list_check_runs"),
        (
            (200, "BODYTEXT this is not json", 200, {"state": "pending", "statuses": []}),
            "malformed_response",
        ),
        (ci_entry(check_run("build"), total=101), "too_many_check_runs"),
    ],
)
def test_unreadable_ci_ends_unverified_at_once(admitted: Any, entry: Any, reason: str) -> None:
    client, github, sink = admitted
    number = 9717
    sink.ci_script = [entry]
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith("Could not complete:")
    assert "CI could not be verified" in body
    assert f"Reason: {reason}" in body
    assert "BODYTEXT" not in body
    assert "Completed:" not in body
    assert _ci_turns(published["id"]) == []


@pytest.mark.parametrize(
    ("status_payload", "headers", "label"),
    [
        ("", {"Content-Type": "text/html"}, "edge_waf_403"),
        (
            {"message": "You have exceeded a secondary rate limit."},
            {"Retry-After": "30"},
            "secondary_rate_limit_403",
        ),
    ],
    ids=["edge_waf_403", "secondary_rate_limit_403"],
)
def test_transient_403_during_check_runs_retries_and_recovers_to_green(
    admitted: Any,
    status_payload: Any,
    headers: dict[str, str],
    label: str,
) -> None:
    """Transient edge/WAF and secondary rate-limit 403s stay pending and recover.

    https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api
    """

    client, github, sink = admitted
    number = 9718 if label == "edge_waf_403" else 9719
    sink.ci_script = [
        (403, status_payload, 200, {"state": "pending", "statuses": [], "total_count": 0}),
        ci_green(),
    ]
    sink.ci_headers[(HEAD_A, "check-runs", 0)] = headers
    published = _published(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _ci_turns(published["id"]) == []

    _reconcile_later(30)

    assert _terminal(number) == ("completed", "completed")
    assert _recorded_result(_body(sink, published["id"])).startswith("Completed:")


# --- AC4: bounded, cannot hang --------------------------------------------------------------


def test_pending_forever_times_out_inside_the_ci_wait(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9720
    sink.ci_script = [ci_pending()]
    published = _published(client, github, sink, number)

    _reconcile()
    _reconcile_later(600)
    assert _terminal(number) == ("running", None)

    _reconcile_later(3700)

    assert _terminal(number) == ("failed", "ci_timeout")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith("Could not complete:")
    assert "Pending checks:" in body
    assert "build" in body


@pytest.mark.parametrize(
    ("entry", "cause", "summary"),
    [
        (ci_failing(), "ci_failed", "Failing checks:"),
        (
            ci_entry(check_status=403),
            "ci_unverified",
            "Reason: github_forbidden_list_check_runs",
        ),
        (ci_pending(), "ci_timeout", "Pending checks:"),
    ],
    ids=["ci_failed", "ci_unverified", "ci_timeout"],
)
def test_ci_verdict_wins_over_the_execution_deadline(
    admitted: Any, entry: Any, cause: str, summary: str
) -> None:
    client, github, sink = admitted
    number = 9721
    sink.ci_script = [entry]
    published = _published(client, github, sink, number)
    if cause == "ci_failed":
        # A failing verdict settles only after the three publication rounds.
        for revision, head_sha in ((2, HEAD_B), (3, HEAD_C)):
            _attach_fix(
                published["work_item_id"],
                published["id"],
                revision=revision,
                head_sha=head_sha,
                title=f"Fix round {revision}",
                paths=["src/widget.txt"],
            )
    deadline = _all(number)[0]["execution_deadline"]
    past = int((deadline - _database_now()).total_seconds()) + 2

    _reconcile_later(past)

    assert _terminal(number) == ("failed", cause)
    terminal_at = _rows(
        "SELECT terminal_at FROM curie.execution_requests WHERE id = :id",
        {"id": published["id"]},
    )[0]["terminal_at"]
    assert terminal_at > deadline
    assert summary in _body(sink, published["id"])


@pytest.mark.parametrize("converges", [False, True], ids=["deadline", "stable-next-read"])
def test_a_check_created_between_pages_keeps_the_live_request_pending(
    admitted: Any, converges: bool
) -> None:
    client, github, sink = admitted
    number = 9722
    sink.ci_script = [ci_entry(*[check_run(f"check-{index}") for index in range(101)])]
    sink.ci_page_totals[(HEAD_A, "check-runs", 2)] = 102
    published = _published(client, github, sink, number)

    _reconcile()

    assert (HEAD_A, "check-runs", 2) in sink.ci_pages
    assert _terminal(number) == ("running", None)
    assert _ci_turns(published["id"]) == []
    if converges:
        sink.ci_page_totals.clear()
        _reconcile_later(60)
        assert _terminal(number) == ("completed", "completed")
    else:
        _reconcile_later(3700)
        assert _terminal(number) == ("failed", "ci_timeout")
        assert "listing_incomplete" in _body(sink, published["id"])


def test_transient_errors_until_the_deadline_end_as_ci_timeout(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9722
    sink.ci_script = [ci_entry(check_status=502)]
    published = _published(client, github, sink, number)

    _reconcile()
    assert _terminal(number) == ("running", None)
    _reconcile_later(600)
    assert _terminal(number) == ("running", None)

    _reconcile_later(3700)

    assert _terminal(number) == ("failed", "ci_timeout")
    assert "github_error" in _body(sink, published["id"])


def test_a_lapsed_heartbeat_does_not_lose_a_request_waiting_on_ci(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9723
    sink.ci_script = [ci_pending()]
    published = _published(client, github, sink, number)
    _execute(
        "UPDATE curie.execution_requests SET runtime_heartbeat_expires_at = "
        "clock_timestamp() - CAST(:elapsed AS interval) WHERE id = :id",
        {
            "id": published["id"],
            "elapsed": timedelta(seconds=get_settings().work_item_runtime_ttl_seconds + 5),
        },
    )

    _reconcile()
    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []


# --- Fairness ----------------------------------------------------------------------------------


def test_a_pending_request_does_not_starve_a_green_one(admitted: Any) -> None:
    client, github, sink = admitted
    pending = _published(client, github, sink, 9724, head_sha=HEAD_A)
    green = _published(client, github, sink, 9725, head_sha=HEAD_B)
    sink.ci_scripts = {HEAD_A: [ci_pending()], HEAD_B: [ci_green()]}

    _reconcile()

    assert _terminal(9724) == ("running", None)
    assert _terminal(9725) == ("completed", "completed")
    assert _terminal_notices(pending["id"]) == []
    assert len(_notices(green["id"])) == 1


# --- Code review 1 regressions -------------------------------------------------------


def test_a_fix_turn_finishing_after_its_publication_succeeded_stays_running(
    admitted: Any,
) -> None:
    """The fix push landed before the turn ended; CI on it decides, not the worker."""

    client, github, sink = admitted
    number = 9720
    sink.ci_scripts = {HEAD_A: [ci_failing()], HEAD_B: [ci_pending()]}
    published = _published(client, github, sink, number)
    _reconcile()
    assert len(_ci_turns(published["id"])) == 1
    _attach_fix(
        published["work_item_id"],
        published["id"],
        revision=2,
        head_sha=HEAD_B,
        title="Fix the test",
        paths=["src/widget.txt"],
        status="succeeded",
    )

    finished = _finish(client, published["id"], _epoch(published["id"]), "ci_fix_unpublished", 2)

    assert finished.status_code == 409, finished.text
    assert _terminal(number) == ("running", None)


def _passes_on_one_reconciler(count: int) -> None:
    """Several passes on ONE reconciler, so its CI poll schedule persists."""

    async def go() -> None:
        import redis.asyncio as aioredis

        engine = create_async_engine(get_settings().database_url)
        maker = async_sessionmaker(engine, expire_on_commit=False)
        valkey = aioredis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
        reconciler = WorkItemReconciler(maker, valkey, get_settings())
        try:
            for _ in range(count):
                await reconciler.run_once()
                await reconciler._sync_status_comments()
        finally:
            await valkey.aclose()
            await engine.dispose()

    asyncio.run(go())


def test_a_later_green_request_is_observed_while_older_ones_wait_on_ci(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    assert get_settings().work_item_batch_limit >= 6
    waiting = []
    for offset in range(5):
        head = f"{offset + 1:02x}" * 20
        sink.ci_scripts[head] = [ci_pending()]
        waiting.append(_published(client, github, sink, 9730 + offset, head_sha=head))
    green_head = "9e" * 20
    sink.ci_scripts[green_head] = [ci_green()]
    later = _published(client, github, sink, 9739, head_sha=green_head)

    # Three passes inside one 20 s poll interval: the five pending requests are
    # not due after their first observation, so they must not use the slots.
    _passes_on_one_reconciler(3)

    assert green_head in sink.ci_observations
    assert _terminal(9739) == ("completed", "completed")
    assert _recorded_result(_body(sink, later["id"])).startswith(f"Completed: {later['pr_url']}")
    assert all(_terminal(9730 + i) == ("running", None) for i in range(5))


def test_a_claim_lost_during_a_slow_dispatch_enqueues_the_round_once(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The round claim expires mid-dispatch and a second reconciler runs meanwhile."""

    import redis.asyncio as aioredis
    from curie_api import factory_ci

    client, github, sink = admitted
    number = 9740
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    key = _ci_key(published["id"], 2)
    original_dispatch = WorkItemReconciler._dispatch_ci_turn
    original_gate = factory_ci.gate
    results: list[str] = []
    stalled: list[bool] = []

    async def gate(*args: Any, **kwargs: Any) -> Any:
        result = await original_gate(*args, **kwargs)
        results.append(result)
        return result

    async def slow(self: WorkItemReconciler, request: Any, round_: int, text_: str) -> bool:
        if not stalled:
            stalled.append(True)
            # The claim's TTL runs out while this dispatch is still in flight.
            other = aioredis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
            engine = create_async_engine(get_settings().database_url)
            try:
                await other.delete(key)
                second = WorkItemReconciler(
                    async_sessionmaker(engine, expire_on_commit=False), other, get_settings()
                )
                await second.run_once()
            finally:
                await other.aclose()
                await engine.dispose()
        return await original_dispatch(self, request, round_, text_)

    monkeypatch.setattr(factory_ci, "gate", gate)
    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", slow)

    _reconcile()

    assert stalled == [True]
    assert [t["event_id"] for t in _ci_turns(published["id"])] == [
        f"work-item-{published['id']}-ci-2"
    ]
    # The first reconciler's gate finishes last; it lost its claim, so it must
    # not report the continuation as its own success.
    assert results and results[-1] != "continued", results
    assert _terminal(number) == ("running", None)


def test_a_reconciler_cancelled_after_the_enqueue_marker_still_enqueues_the_round(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancellation between the round marker and the stream write loses no turn."""

    client, github, sink = admitted
    number = 9741
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    original = WorkItemReconciler._dispatch_ci_turn
    cancelled: list[int] = []

    async def cancelled_before_xadd(
        self: WorkItemReconciler, request: Any, round_: int, text_: str
    ) -> bool:
        if not cancelled:
            cancelled.append(round_)
            raise asyncio.CancelledError
        return await original(self, request, round_, text_)

    monkeypatch.setattr(WorkItemReconciler, "_dispatch_ci_turn", cancelled_before_xadd)

    with contextlib.suppress(asyncio.CancelledError):
        _reconcile()

    assert cancelled == [2]
    assert _ci_turns(published["id"]) == []
    # The cancelled reconciler never released its claim; let its TTL run out.
    valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
    try:
        valkey.delete(_ci_key(published["id"], 2))
    finally:
        valkey.close()

    _reconcile()
    _reconcile()

    assert [t["event_id"] for t in _ci_turns(published["id"])] == [
        f"work-item-{published['id']}-ci-2"
    ]
    assert _terminal(number) == ("running", None)


def test_a_later_green_request_is_observed_when_slow_github_keeps_older_ones_due(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each CI read takes a full poll interval, so older requests are due every pass."""

    import curie_api.workitems.lifecycle as workitems
    from curie_api import factory_ci
    from curie_api.forges.github import ci

    client, github, sink = admitted
    assert get_settings().work_item_batch_limit >= 5
    for offset in range(4):
        head = f"{offset + 0x11:02x}" * 20
        sink.ci_scripts[head] = [ci_pending()]
        _published(client, github, sink, 9750 + offset, head_sha=head)
    green_head = "9f" * 20
    sink.ci_scripts[green_head] = [ci_green()]
    later = _published(client, github, sink, 9759, head_sha=green_head)

    elapsed = [0.0]
    original_now = workitems.database_now
    original_observe = ci.read_ci_detail

    async def now(session: AsyncSession) -> Any:
        return await original_now(session) + timedelta(seconds=elapsed[0])

    async def slow_observe(*args: Any, **kwargs: Any) -> Any:
        detail = await original_observe(*args, **kwargs)
        elapsed[0] += factory_ci.CI_POLL_SECONDS
        return detail

    monkeypatch.setattr(workitems, "database_now", now)
    monkeypatch.setattr(ci, "read_ci_detail", slow_observe)

    _passes_on_one_reconciler(3)

    assert green_head in sink.ci_observations
    assert _terminal(9759) == ("completed", "completed")
    assert _recorded_result(_body(sink, later["id"])).startswith(f"Completed: {later['pr_url']}")
    assert all(_terminal(9750 + i) == ("running", None) for i in range(4))


# --- A CI wait is not an orphan (#3097 x #3076) --------------------------------

_OWNERS_URL = "/v1/internal/work-items/runtime-owners"


def _owner_lost(client: Any, request_id: uuid.UUID, epoch: int) -> Any:
    return client.post(
        f"/v1/internal/work-items/requests/{request_id}/owner-lost",
        headers=WORKER,
        json={"owner": "factory-owner", "runtime_epoch": epoch},
    )


def _listed_owner_ids(client: Any) -> list[str]:
    listed = client.get(_OWNERS_URL, headers=WORKER)
    assert listed.status_code == 200, listed.text
    return [row["request_id"] for row in listed.json()["requests"]]


@pytest.mark.parametrize("check", ["listed", "declared"])
@pytest.mark.parametrize("publication", ["succeeded", "pending"])
def test_a_request_awaiting_ci_is_not_an_orphan(
    admitted: Any, publication: str, check: str
) -> None:
    """The worker released the run at publish; its orphan sweep must not kill the CI wait."""

    client, github, sink = admitted
    number = {"succeeded": 9790, "pending": 9791}[publication] + (10 if check == "declared" else 0)
    _label(client, github, number)
    row = _request(number)
    epoch = _start_running(client, row["id"])
    _attach_publication(
        row["work_item_id"],
        status=publication,
        pr=next(_PRS) if publication == "succeeded" else None,
    )

    if check == "listed":
        assert str(row["id"]) not in _listed_owner_ids(client)
    else:
        refused = _owner_lost(client, row["id"], epoch)
        assert refused.status_code == 409, refused.text
        assert _terminal(number) == ("running", None)


def test_a_request_with_no_publication_is_still_an_orphan_candidate(
    admitted: Any,
) -> None:
    client, github, _sink = admitted
    number = 9792
    _label(client, github, number)
    row = _request(number)
    epoch = _start_running(client, row["id"])

    assert str(row["id"]) in _listed_owner_ids(client)

    declared = _owner_lost(client, row["id"], epoch)
    assert declared.status_code == 200, declared.text
    assert _terminal(number) == ("cancellation_requested", "owner_lost")


# --- #3179: the platform reports wait_ci -----------------------------------------------


def _phases(request_id: uuid.UUID) -> list[tuple[str, int | None]]:
    return [
        (row["phase"], row["loop_round"])
        for row in _rows(
            "SELECT phase, loop_round FROM curie.execution_request_phase_reports "
            "WHERE execution_request_id = :id ORDER BY id",
            {"id": request_id},
        )
    ]


def test_pending_ci_shows_publish_done_and_wait_for_ci_in_progress(admitted: Any) -> None:
    from test_factory_progress import report

    client, github, sink = admitted
    number = 9790
    sink.ci_scripts = {HEAD_A: [ci_failing(run_id=81090)], HEAD_B: [ci_pending()]}
    published = _published(client, github, sink, number)
    request_id = published["id"]
    for phase, round_ in (("implement", 1), ("review_diff", 1), ("publish", None)):
        assert report(client, request_id, phase, round=round_).status_code == 201

    # The agent's turn ended at publication; the platform records wait_ci.
    _reconcile()
    _reconcile()
    assert _phases(request_id)[-1] == ("wait_ci", None)
    body = _body(sink, request_id)
    assert "- [x] Publish PR" in body
    assert "- [ ] **Wait for CI** (in progress)" in body

    # The CI failure resumes the run: the agent loops back to implement, round 2.
    assert len(_ci_turns(request_id)) == 1
    assert report(client, request_id, "implement", round=2).status_code == 201
    _reconcile()
    body = _body(sink, request_id)
    assert "- [ ] **Implement** (in progress, round 2 of 3)" in body
    assert "- [ ] Wait for CI\n" in body
    assert _phases(request_id).count(("wait_ci", None)) == 1

    # The fix round publishes; its CI is pending, so wait_ci is recorded again.
    _attach_fix(
        published["work_item_id"],
        request_id,
        revision=2,
        head_sha=HEAD_B,
        title="Fix the widget",
        paths=["src/widget.txt"],
    )
    _reconcile()
    _reconcile()
    assert _phases(request_id)[-1] == ("wait_ci", None)
    assert "- [ ] **Wait for CI** (in progress)" in _body(sink, request_id)
    assert _terminal(number) == ("running", None)


# --- #3741: rerun a failed Actions job once before wait_ci -------------------------


def _actions_failure(
    name: str,
    run_id: int,
    started_at: str,
    *,
    conclusion: str = "failure",
) -> dict[str, Any]:
    run = check_run(name, conclusion=conclusion, run_id=run_id, started_at=started_at)
    run["app"] = {"slug": "github-actions"}
    # The check run's details URL carries the workflow run id GitHub reruns.
    # https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
    run["details_url"] = f"https://github.com/{REPO}/actions/runs/{run_id}/job/{run_id}"
    return run


@pytest.fixture
def maintenance_successor(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Any, _CommentServer, dict[str, Any], uuid.UUID, dict[str, Any]]]:
    client, github, sink = admitted
    monkeypatch.setenv("FACTORY_MAINTENANCE_REPAIR_ENABLED", "true")
    get_settings.cache_clear()
    number = 9767
    published = {**_published(client, github, sink, number), "number": number}
    published["pr_url"] = f"{get_settings().github_html_base}/{REPO}/pull/{published['pr']}"
    _execute(
        "WITH target AS (UPDATE curie.thread_publication_lineages SET pr_url = :url "
        "WHERE id = (SELECT publication_lineage_id FROM curie.work_items WHERE id = :item) "
        "RETURNING id) UPDATE curie.publications SET result_url = :url "
        "WHERE lineage_id IN (SELECT id FROM target)",
        {"url": published["pr_url"], "item": published["work_item_id"]},
    )

    async def admit_repair() -> tuple[uuid.UUID, str, str]:
        async with client.app.state.sessionmaker() as session:
            item = await session.get(WorkItem, published["work_item_id"])
            source = await session.get(ExecutionRequest, published["id"])
            assert item and source and item.publication_lineage_id and item.base_commit
            lineage = await session.get(ThreadPublicationLineage, item.publication_lineage_id)
            assert lineage and lineage.head_sha == HEAD_A and lineage.base_ref
            assert lineage.code_host_pr_id
            receipt = await commit_observation(
                session,
                MaintenanceObservation(
                    work_item_id=item.id,
                    request_id=source.id,
                    lineage_id=lineage.id,
                    work_item_version=item.version,
                    request_version=source.version,
                    lineage_version=lineage.version,
                    head_sha=HEAD_A,
                    base_ref=lineage.base_ref,
                    base_sha=item.base_commit,
                    reason="late_ci_red",
                ),
                objective="Repair the failing build on the existing pull request.",
                refusal=None,
            )
            assert isinstance(receipt, MaintenanceRepair) and receipt.status == "admitted", receipt
            return receipt.request_id, lineage.branch, lineage.code_host_pr_id

    _reconcile()
    assert _terminal(number) == ("completed", "completed")
    with monkeypatch.context() as repair_settings:
        repair_settings.setattr(get_settings(), "work_item_wait_budget_seconds", 3600)
        repair_id, branch, pr_id = client.portal.call(admit_repair)
    pull = listed_publication(number, pull=published["pr"])
    pull.update(
        html_url=published["pr_url"], node_id=pr_id, mergeable=True, mergeable_state="clean"
    )
    pull["head"].update(sha=HEAD_A, ref=branch)
    sink.pull_script = [pull]

    original_client = client.app.state.http_client

    async def github_api(request: httpx.Request) -> httpx.Response:
        if request.url.path == f"/repos/{REPO}/pulls/{published['pr']}":
            return httpx.Response(200, json=pull)
        return await original_client.send(request)

    external = httpx.AsyncClient(transport=httpx.MockTransport(github_api))
    client.app.state.http_client = external
    try:
        yield client, sink, published, repair_id, pull
    finally:
        client.app.state.http_client = original_client
        client.portal.call(external.aclose)
        get_settings.cache_clear()


@pytest.mark.parametrize(
    ("head", "checks", "expected"),
    [
        (HEAD_B, "failed-actions", ("failed", "ci_failed")),
        (HEAD_A, "green", ("failed", "ci_unverified")),
        (HEAD_B, "absent", ("failed", "ci_unverified")),
        (HEAD_B, "green", ("completed", "completed")),
    ],
    ids=["failed-actions", "same-head-green", "new-head-without-checks", "new-head-green"],
)
def test_active_maintenance_requires_a_new_head_with_green_checks(
    maintenance_successor: Any, head: str, checks: str, expected: tuple[str, str]
) -> None:
    client, sink, published, repair_id, pull = maintenance_successor
    _start_running(client, repair_id)
    _attach_fix(
        published["work_item_id"],
        repair_id,
        revision=2,
        head_sha=head,
        title="Repair the build",
        paths=["README.md"],
    )
    pull["head"]["sha"] = head
    if checks == "failed-actions":
        sink.ci_scripts[head] = [
            ci_entry(_actions_failure("build", 88201, _database_now().isoformat()))
        ]
    elif checks == "absent":
        sink.ci_scripts[head] = [ci_empty()]
    sink.rerun_status = 201
    observed_before = len(sink.ci_observations)

    _reconcile_later(130 if checks == "absent" else 0)

    assert head in sink.ci_observations[observed_before:]
    assert sink.reruns == []
    assert _ci_turns(repair_id) == []
    source, repair = _all(published["number"])
    assert (source["id"], source["status"], source["terminal_cause"]) == (
        published["id"],
        "completed",
        "completed",
    )
    assert repair["id"] == repair_id
    assert (repair["status"], repair["terminal_cause"]) == expected
    if expected == ("failed", "ci_unverified"):
        assert "Reason: repair_head_unverified" in _body(sink, repair_id)


def _acquire_maintenance(client: Any, repair_id: uuid.UUID) -> httpx.Response:
    async def acquire_body() -> dict[str, Any]:
        async with client.app.state.sessionmaker() as session:
            request = await session.get(ExecutionRequest, repair_id)
            assert request is not None
            return {
                "owner": "factory-owner",
                "generation": request.dispatch_generation,
                "wake": (await factory_wake(session, repair_id)).model_dump(mode="json"),
                "context": None,
            }

    return client.post(
        f"/v1/internal/work-items/requests/{repair_id}/acquire",
        headers=WORKER,
        json=client.portal.call(acquire_body),
    )


def _queue_maintenance_revision(
    client: Any, published: dict[str, Any], repair_id: uuid.UUID
) -> uuid.UUID:
    revision_id = uuid.uuid4()

    async def queue_revision() -> None:
        async with client.app.state.sessionmaker() as session:
            item = await session.get(WorkItem, published["work_item_id"])
            repair = await session.get(ExecutionRequest, repair_id)
            assert item and repair and repair.reply_kind and repair.reply_address
            assert repair.reply_conversation_id
            result = await admit_revision(
                session,
                Admission(
                    agent_id=item.agent_id,
                    kind=repair.reply_kind,
                    address=repair.reply_address,
                    reply_conversation_id=repair.reply_conversation_id,
                    issue=item.tracker_issue,
                    repository=item.repository,
                    code_host_installation_id=item.code_host_installation_id,
                    objective="Update the tests on the open pull request.",
                    requester="github:123:acme-maintainer",
                    request_id=revision_id,
                ),
            )
            assert isinstance(result, WorkItemOutcome) and result.request
            assert result.request.status == "queued"

    client.portal.call(queue_revision)
    _reconcile()
    _, repair, revision = _all(published["number"])
    assert (repair["id"], repair["status"]) == (repair_id, "waiting")
    assert (revision["id"], revision["status"]) == (revision_id, "queued")
    return revision_id


def _assert_maintenance_spent(published: dict[str, Any]) -> None:
    assert _rows(
        "SELECT repairs_used FROM curie.factory_maintenance_lineages WHERE work_item_id = :id",
        {"id": published["work_item_id"]},
    ) == [{"repairs_used": 1}]


def test_disabled_maintenance_settles_and_unblocks_revision(
    maintenance_successor: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _sink, published, repair_id, _pull = maintenance_successor
    revision_id = _queue_maintenance_revision(client, published, repair_id)

    settings = get_settings()
    monkeypatch.setattr(settings, "factory_maintenance_repair_enabled", False)
    refused = _acquire_maintenance(client, repair_id)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "factory_start_failed"
    _, repair, revision = _all(published["number"])
    assert (repair["status"], repair["terminal_cause"]) == ("failed", "maintenance_refused")
    assert (revision["id"], revision["status"]) == (revision_id, "waiting")
    view = client.get(
        f"/work-items/{published['work_item_id']}", headers={"X-API-Key": settings.api_key}
    )
    assert view.is_success, view.text
    repair_view = next(request for request in view.json()["requests"] if request["sequence"] == 2)
    assert repair_view["terminal_cause"] == "maintenance_refused"
    assert any(
        event["outcome"] == "repair_disabled" and event["repair_request_id"] == str(repair_id)
        for event in view.json()["maintenance_history"]
    )
    _assert_maintenance_spent(published)

    _reconcile()
    _start_running(client, revision_id)
    assert _all(published["number"])[2]["status"] == "running"


def _assert_maintenance_deferred(client: Any, repair_id: uuid.UUID, *, reason: str) -> None:
    refused = _acquire_maintenance(client, repair_id)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "not_dispatchable"
    assert _rows(
        "SELECT status, terminal_cause, acquire_owner, start_deferrals "
        "FROM curie.execution_requests WHERE id = :id",
        {"id": repair_id},
    ) == [
        {"status": "waiting", "terminal_cause": None, "acquire_owner": None, "start_deferrals": 0}
    ]
    assert _rows(
        "SELECT outcome FROM curie.factory_maintenance_events WHERE repair_request_id = :id "
        "AND outcome = :reason",
        {"id": repair_id, "reason": reason},
    ) == [{"outcome": reason}]


def _redispatch_maintenance(repair_id: uuid.UUID) -> None:
    _execute(
        "UPDATE curie.execution_requests SET dispatch_not_before = clock_timestamp() "
        "WHERE id = :id",
        {"id": repair_id},
    )
    _reconcile()
    events = [turn["event_id"] for turn in _stream_turns()]
    assert events.count(execute_event_id(repair_id, 1)) == 1
    assert events.count(execute_event_id(repair_id, 2)) == 1


def test_maintenance_acquire_refuses_a_foreign_pull_head(maintenance_successor: Any) -> None:
    client, _sink, published, repair_id, pull = maintenance_successor
    _reconcile()
    pull["head"]["sha"] = HEAD_C
    _assert_maintenance_deferred(client, repair_id, reason="foreign_head")
    pull["head"]["sha"] = HEAD_A
    _redispatch_maintenance(repair_id)
    _start_running(client, repair_id)
    assert _all(published["number"])[1]["status"] == "running"
    _assert_maintenance_spent(published)


def test_maintenance_acquire_retries_when_forge_evidence_is_unavailable(
    maintenance_successor: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _sink, published, repair_id, _pull = maintenance_successor
    _reconcile()
    _execute(
        "UPDATE curie.execution_requests SET published_generation = NULL, "
        "dispatch_owner = 'factory-dispatcher', "
        "dispatch_lease_expires_at = clock_timestamp() + INTERVAL '1 minute' WHERE id = :id",
        {"id": repair_id},
    )
    http_client = client.app.state.http_client
    send = http_client.send
    unavailable = True

    async def fail_once(request: httpx.Request, **kwargs: Any) -> httpx.Response:
        nonlocal unavailable
        if unavailable and request.url.path == f"/repos/{REPO}/pulls/{published['pr']}":
            unavailable = False
            raise httpx.ReadTimeout("forge unavailable", request=request)
        return await send(request, **kwargs)

    monkeypatch.setattr(http_client, "send", fail_once)
    _assert_maintenance_deferred(client, repair_id, reason="evidence_unavailable")
    _redispatch_maintenance(repair_id)
    _start_running(client, repair_id)
    assert _all(published["number"])[1]["status"] == "running"
    _assert_maintenance_spent(published)


def test_maintenance_acquire_settles_persistent_foreign_head_and_unblocks_revision(
    maintenance_successor: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, _sink, published, repair_id, pull = maintenance_successor
    revision_id = _queue_maintenance_revision(client, published, repair_id)
    monkeypatch.setattr(get_settings(), "work_item_backoff_base_seconds", 3600)
    pull["head"]["sha"] = HEAD_C
    _assert_maintenance_deferred(client, repair_id, reason="foreign_head")
    assert _rows(
        "SELECT r.dispatch_not_before - a.admitted_at AS retry_age "
        "FROM curie.execution_requests r JOIN curie.factory_maintenance_admissions a "
        "ON a.repair_request_id = r.id WHERE r.id = :id",
        {"id": repair_id},
    ) == [{"retry_age": timedelta(minutes=15)}]
    _redispatch_maintenance(repair_id)

    with _clock_offset(16 * 60):
        refused = _acquire_maintenance(client, repair_id)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "factory_start_failed"
    _, repair, revision = _all(published["number"])
    assert (repair["status"], repair["terminal_cause"]) == ("failed", "maintenance_refused")
    assert (revision["id"], revision["status"]) == (revision_id, "waiting")
    _assert_maintenance_spent(published)
    _reconcile()
    _start_running(client, revision_id)
    assert _all(published["number"])[2]["status"] == "running"


def test_maintenance_publication_refuses_a_foreign_pull_head(maintenance_successor: Any) -> None:
    client, _sink, published, repair_id, pull = maintenance_successor
    _start_running(client, repair_id)
    _execute(
        "INSERT INTO curie.thread_workspaces "
        "(id, agent_id, conversation_id, repo_full_name, selected_by) "
        "SELECT :workspace, agent_id, conversation_id, repository_path, 'fixture' "
        "FROM curie.work_items WHERE id = :work_item "
        "ON CONFLICT (agent_id, conversation_id) DO NOTHING",
        {"workspace": uuid.uuid4(), "work_item": published["work_item_id"]},
    )
    publication_id = _attach_fix(
        published["work_item_id"],
        repair_id,
        revision=2,
        head_sha=HEAD_B,
        title="Repair the build",
        paths=["README.md"],
        status="approved",
    )
    url = f"/v1/internal/publications/{publication_id}/credential"
    pull["head"]["sha"] = HEAD_C
    refused = client.post(url, headers=WORKER)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "foreign_head"
    assert _rows(
        "SELECT outcome FROM curie.credential_redemption_audit_entries WHERE publication_id = :id",
        {"id": publication_id},
    ) == [{"outcome": "refused"}]

    pull["head"]["sha"] = HEAD_A
    accepted = client.post(url, headers=WORKER)
    assert accepted.status_code == 200, accepted.text


def _phase_notes(request_id: uuid.UUID) -> list[str | None]:
    return [
        row["note"]
        for row in _rows(
            "SELECT note FROM curie.execution_request_phase_reports "
            "WHERE execution_request_id = :id ORDER BY id",
            {"id": request_id},
        )
    ]


def test_a_transient_actions_failure_passes_on_rerun_without_an_implementer_round(
    admitted: Any,
) -> None:
    """A flake is rerun once at the same head and never reaches the implementer.

    GitHub re-runs one job with POST /repos/{owner}/{repo}/actions/jobs/{job_id}/rerun
    and answers 201 Created.
    https://docs.github.com/en/rest/actions/workflow-jobs#re-run-a-job-from-a-workflow-run
    """

    _client, _github, sink = admitted
    number = 9810
    job_id = 88101
    failed = _actions_failure("Chart render assertions", job_id, "2026-10-01T00:00:00Z")
    passed = _actions_failure(
        "Chart render assertions",
        job_id,
        "2026-10-01T00:05:00Z",
        conclusion="success",
    )
    sink.ci_scripts = {HEAD_A: [ci_entry(failed), ci_entry(passed)]}
    sink.rerun_status = 201
    published = _published(_client, _github, sink, number)
    request_id = published["id"]

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _ci_turns(request_id) == []
    assert sink.reruns == [job_id]
    assert factory_ci_note(request_id) == "Reran failed Actions jobs once at this head."
    assert _phases(request_id) == [("wait_ci", None)]

    _reconcile()

    assert sink.reruns == [job_id]
    assert _ci_turns(request_id) == []
    assert _terminal(number) == ("completed", "completed")


def factory_ci_note(request_id: uuid.UUID) -> str | None:
    notes = [note for note in _phase_notes(request_id) if note]
    return notes[-1] if notes else None


def test_a_persistent_actions_failure_reaches_the_implementer_after_one_rerun(
    admitted: Any,
) -> None:
    """The same head is rerun once. A new failure after that is round 2 of 3."""

    _client, _github, sink = admitted
    number = 9811
    first_job = 88111
    next_job = 88112
    started = "2026-10-01T00:00:00Z"
    rerun_started = "2026-10-01T00:06:00Z"
    sink.ci_scripts = {
        HEAD_A: [
            ci_entry(_actions_failure("unit-tests", first_job, started)),
            ci_entry(_actions_failure("unit-tests", first_job, started)),
            ci_entry(_actions_failure("unit-tests", first_job, rerun_started)),
        ],
        HEAD_B: [
            ci_entry(_actions_failure("unit-tests", next_job, "2026-10-01T01:00:00Z")),
            ci_entry(_actions_failure("unit-tests", next_job, "2026-10-01T01:06:00Z")),
        ],
    }
    sink.rerun_status = 201
    published = _published(_client, _github, sink, number)
    request_id = published["id"]

    _reconcile()
    assert sink.reruns == [first_job]
    assert _ci_turns(request_id) == []

    # The pre-rerun failure is still what GitHub is showing. Do not ask again.
    _reconcile()
    assert sink.reruns == [first_job]
    assert _ci_turns(request_id) == []
    assert _terminal(number) == ("running", None)

    _reconcile()
    turns = _ci_turns(request_id)
    assert [turn["event_id"] for turn in turns] == [f"work-item-{request_id}-ci-2"]
    assert "Curie wait_ci round 2 of 3:" in turns[0]["text"]
    assert sink.reruns == [first_job]

    _attach_fix(
        published["work_item_id"],
        request_id,
        revision=2,
        head_sha=HEAD_B,
        title="Fix the widget parser off-by-one",
        paths=["src/widget.txt"],
    )
    _reconcile()
    assert sink.reruns == [first_job, next_job]
    assert len(_ci_turns(request_id)) == 1

    _reconcile()
    turns = _ci_turns(request_id)
    assert [turn["event_id"] for turn in turns] == [
        f"work-item-{request_id}-ci-2",
        f"work-item-{request_id}-ci-3",
    ]
    assert "Curie wait_ci round 3 of 3:" in turns[1]["text"]
    assert sink.reruns == [first_job, next_job]


def test_a_refused_actions_rerun_falls_back_to_the_implementer_round(
    admitted: Any,
) -> None:
    """A 403 from the rerun endpoint keeps today's continuation and records why.

    https://docs.github.com/en/rest/actions/workflow-jobs#re-run-a-job-from-a-workflow-run
    """

    _client, _github, sink = admitted
    number = 9812
    job_id = 88121
    sink.ci_script = [ci_entry(_actions_failure("unit-tests", job_id, "2026-10-01T00:00:00Z"))]
    sink.rerun_status = 403
    published = _published(_client, _github, sink, number)
    request_id = published["id"]

    _reconcile()

    assert sink.reruns == [job_id]
    turns = _ci_turns(request_id)
    assert [turn["event_id"] for turn in turns] == [f"work-item-{request_id}-ci-2"]
    assert "Curie wait_ci round 2 of 3:" in turns[0]["text"]
    assert factory_ci_note(request_id) == "CI rerun refused: github_forbidden."

    _reconcile()

    assert sink.reruns == [job_id]
    assert len(_ci_turns(request_id)) == 1


def test_an_accepted_rerun_is_not_posted_again_when_a_later_run_retries(
    admitted: Any,
) -> None:
    """A 201 is kept when a second workflow run returns 500."""

    _client, _github, sink = admitted
    number = 9813
    first = _actions_failure("unit-tests", 88131, "2026-10-01T00:00:00Z")
    second = _actions_failure("lint", 88132, "2026-10-01T00:00:00Z")
    sink.ci_script = [ci_entry(first, second)]
    sink.rerun_statuses = [201, 500, 201]
    published = _published(_client, _github, sink, number)

    _reconcile()
    # The second workflow run answered 500. Its id is recorded, then the batch stops.
    assert sink.reruns == [88131, 88132]
    assert _ci_turns(published["id"]) == []

    _reconcile()
    # Only the run that was not accepted is posted again.
    assert sink.reruns == [88131, 88132, 88132]
    assert _ci_turns(published["id"]) == []


def test_an_outstanding_rerun_times_out_without_an_implementer_round(
    admitted: Any,
) -> None:
    """The pre-rerun failure does not spend a wait_ci round when the budget ends."""

    _client, _github, sink = admitted
    number = 9814
    job_id = 88141
    sink.ci_script = [ci_entry(_actions_failure("unit-tests", job_id, "2026-10-01T00:00:00Z"))]
    sink.rerun_status = 201
    published = _published(_client, _github, sink, number)
    request_id = published["id"]

    _reconcile()
    assert sink.reruns == [job_id]
    assert _ci_turns(request_id) == []

    _reconcile_later(3700)

    assert _ci_turns(request_id) == []
    assert sink.reruns == [job_id]
    assert _terminal(number) == ("failed", "ci_timeout")
    assert "Reason: ci_rerun_outstanding" in _body(sink, request_id)


def test_a_mixed_rerun_records_both_the_request_and_the_refusal(admitted: Any) -> None:
    """One accepted run and one 403 both show up on the phase report."""

    _client, _github, sink = admitted
    number = 9815
    sink.ci_script = [
        ci_entry(
            _actions_failure("unit-tests", 88151, "2026-10-01T00:00:00Z"),
            _actions_failure("lint", 88152, "2026-10-01T00:00:00Z"),
        )
    ]
    sink.rerun_statuses = [201, 403]
    published = _published(_client, _github, sink, number)

    _reconcile()

    assert sink.reruns == [88151, 88152]
    assert _ci_turns(published["id"]) == []
    notes = [note for note in _phase_notes(published["id"]) if note]
    assert "Reran failed Actions jobs once at this head." in notes
    assert "CI rerun refused: github_forbidden." in notes


def test_a_dropped_rerun_response_is_not_posted_again(admitted: Any) -> None:
    """A lost response may already have been accepted, so the run is not resent."""

    _client, _github, sink = admitted
    number = 9816
    job_id = 88161
    sink.ci_script = [ci_entry(_actions_failure("unit-tests", job_id, "2026-10-01T00:00:00Z"))]
    sink.rerun_status = 201
    sink.lost_response_paths.add(f"/repos/{REPO}/actions/runs/{job_id}/rerun-failed-jobs")
    published = _published(_client, _github, sink, number)

    _reconcile()
    _reconcile()

    assert sink.reruns == [job_id]
    assert _ci_turns(published["id"]) == []


@pytest.fixture
def recorded_github(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, clean_db: None
) -> Iterator[tuple[Any, Any, dict[str, Any]]]:
    """Keep every factory component real, substituting only GitHub's HTTPS API."""

    from curie_api.main import create_app
    from fastapi.testclient import TestClient
    from forge_fakes.github_comments import _clear_ci_keys

    stub_root = Path(__file__).resolve().parents[3] / "tools" / "github-stub"
    recording = json.loads((stub_root / "recordings" / "curie-pr-3400.json").read_text())
    spec = importlib.util.spec_from_file_location(
        "factory_replay_github_stub", stub_root / "github_stub.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    seed_tree = tmp_path / "seed"
    seed_tree.mkdir()
    (seed_tree / "example.py").write_text("def example():\n    return 'example'\n")
    issue_file = tmp_path / "issue.md"
    issue_file.write_text("Update example.py.")
    stub = module.GithubStub(tmp_path, recording, seed_tree=seed_tree, issue_file=issue_file)
    stream = f"test:curie:github-replay:{uuid.uuid4().hex}"
    app_key = (
        rsa.generate_private_key(public_exponent=65537, key_size=2048)
        .private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        .decode()
    )
    try:
        stub.start()
        python_ci = {
            "required": {
                "key": "Python (ruff + mypy + pytest)",
                "paths": ["apps/api"],
                "pending_key_prefix": "Python pytest (shard ",
            }
        }
        environment = {
            **factory_env(
                tmp_path / "forges",
                intake="webhook",
                api_url=stub.base_url,
                label=LABEL,
                mention="curie",
                private_key=app_key,
                bindings=[github_repository_binding(ci=python_ci)],
            ),
            # The code host's repository credential is the clone credential,
            # which only travels to the configured clone origin.
            "GITHUB_CLONE_BASE": stub.base_url,
            "SSL_CERT_FILE": str(stub.ca_file),
            "GITHUB_APP_PRIVATE_KEY": app_key,
            "FACTORY_CI_WAIT_S": "3600",
            "RUNS_STREAM": stream,
            "INTERNAL_WORKER_TOKEN": "factory-terminus-worker",
        }
        for key, value in environment.items():
            monkeypatch.setenv(key, value)
        get_settings.cache_clear()
        with TestClient(create_app()) as client:
            created = client.post(
                "/agents",
                headers={"X-API-Key": get_settings().api_key},
                json={
                    "name": f"acme-replay-{uuid.uuid4().hex[:8]}",
                    "repo_full_name": REPO,
                    "channel": {"kind": "github", "address": REPO},
                },
            )
            assert created.status_code == 201, created.text
            yield client, stub, recording
    finally:
        try:
            _clear_ci_keys()
            valkey = redis.Redis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW or None)
            try:
                valkey.delete(stream)
            finally:
                valkey.close()
        finally:
            stub.close()
            get_settings.cache_clear()


def _published_stub_pull(stub: Any, tmp_path: Path) -> dict[str, Any]:
    """Publish an actual Git branch before attaching its provider pull request."""

    import os

    from curie_api.github_app import credentials_for

    token = credentials_for(get_settings()).token_for_verified_installation(REPO, 5501)
    env = {**os.environ, "GIT_SSL_CAINFO": str(stub.ca_file), "GIT_TERMINAL_PROMPT": "0"}
    checkout = tmp_path / "publication"

    def git(*args: str, cwd: Path = tmp_path) -> None:
        completed = subprocess.run(
            ["git", "-c", f"http.extraHeader=Authorization: Bearer {token}", *args],
            cwd=cwd,
            env=env,
            capture_output=True,
            timeout=30,
            check=False,
        )
        assert completed.returncode == 0, "owned publication Git command failed"

    git("clone", stub.clone_url, str(checkout))
    git("checkout", "-b", "factory/replay", cwd=checkout)
    changed = checkout / "apps" / "api" / "src" / "example.py"
    changed.parent.mkdir(parents=True)
    changed.write_text("EXAMPLE = 1\n")
    git("add", "apps/api/src/example.py", cwd=checkout)
    git(
        "-c",
        "user.name=Example Author",
        "-c",
        "user.email=author@example.com",
        "commit",
        "-m",
        "Add example API change",
        cwd=checkout,
    )
    git("push", "origin", "HEAD:refs/heads/factory/replay", cwd=checkout)
    with httpx.Client(
        verify=ssl.create_default_context(cafile=str(stub.ca_file)),
        headers={"Authorization": f"Bearer {token}"},
        trust_env=False,
    ) as github:
        response = github.post(
            f"{stub.base_url}/repos/{REPO}/pulls",
            json={
                "title": "Example publication",
                "body": "An example change.",
                "head": "factory/replay",
                "base": "main",
            },
        )
    assert response.status_code == 201, response.text
    return dict(response.json())


def test_recorded_github_timeline_waits_for_python_aggregate_through_the_factory_gate(
    recorded_github: tuple[Any, Any, dict[str, Any]],
    tmp_path: Path,
) -> None:
    """Replay #3400's observed lifecycle through HTTP, SQL and the real Valkey.

    The recording contains completed-run timestamps returned by GitHub, rather
    than polling snapshots. The stub derives visibility and in-progress state
    from those timestamps. Source: the recording's public repository and PR.
    https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
    """

    from test_factory_progress import verification

    client, stub, recording = recorded_github
    number = 3815
    response = _post(client, "issues", _issue_event("labeled", number, label={"name": LABEL}))
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "factory_admitted", response.text
    published = _request(number)
    _start_running(client, published["id"])
    pull = _published_stub_pull(stub, tmp_path)
    head_sha = pull["head"]["sha"]
    _attach_publication(
        published["work_item_id"], status="succeeded", pr=pull["number"], head_sha=head_sha
    )

    async def python_publication() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE curie.publications SET changed_paths = CAST(:paths AS jsonb) "
                        "WHERE execution_request_id = :id"
                    ),
                    {"paths": '["apps/api/src/example.py"]', "id": published["id"]},
                )
        finally:
            await engine.dispose()

    asyncio.run(python_publication())
    observation = verification(
        client,
        published["id"],
        {
            "check": "unit_tests",
            "command": "uv run pytest apps/api/tests -q",
            "outcome": "passed",
            "exit_status": 0,
            "missing_binaries": [],
            "blocked_services": [],
        },
    )
    assert observation.status_code == 201, observation.text

    stub.advance(180)
    _reconcile_later(180)

    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []
    assert _ci_turns(published["id"]) == []
    from curie_api.github_app import credentials_for

    token = credentials_for(get_settings()).token_for_verified_installation(REPO, 5501)
    with httpx.Client(
        verify=ssl.create_default_context(cafile=str(stub.ca_file)),
        headers={"Authorization": f"Bearer {token}"},
        trust_env=False,
    ) as github:
        observed = github.get(f"{stub.base_url}/repos/{REPO}/commits/{head_sha}/check-runs")
        assert observed.status_code == 200, observed.text
        checks = observed.json()["check_runs"]
        assert not any(run["name"] == "Python (ruff + mypy + pytest)" for run in checks)
        shards = [run for run in checks if run["name"].startswith("Python pytest (shard ")]
        assert len(shards) == 3
        assert all(run["status"] == "in_progress" for run in shards)

    epoch = datetime.fromisoformat(recording["epoch"].replace("Z", "+00:00"))
    final_seconds = (
        max(
            (
                datetime.fromisoformat(run["completed_at"].replace("Z", "+00:00")) - epoch
            ).total_seconds()
            for run in recording["check_runs"]
        )
        + 1
    )
    stub.advance(final_seconds - 180)
    _reconcile_later(int(final_seconds))

    assert _terminal(number) == ("completed", "completed")
    assert _ci_turns(published["id"]) == []
    assert len(_terminal_notices(published["id"])) == 1
    assert stub.unknown_requests == []


@pytest.fixture
def workspace_api(
    recorded_github: tuple[Any, Any, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    identity_fence_key: str,
) -> Iterator[str]:
    """@spec IDENTITY-WRITER-LIFETIME-V1-10."""

    _client, stub, _recording = recorded_github
    monkeypatch.setenv("GITHUB_CLONE_BASE", stub.base_url)
    monkeypatch.setenv("GIT_SSL_CAINFO", str(stub.ca_file))
    get_settings.cache_clear()
    listener = socket.socket()
    process: subprocess.Popen[bytes] | None = None
    try:
        listener.bind(("127.0.0.1", 0))
        listener.listen(128)
        port = listener.getsockname()[1]
        process = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import asyncio,socket,sys,uvicorn; "
                "listener=socket.socket(fileno=int(sys.argv[1])); "
                "server=uvicorn.Server(uvicorn.Config("
                "'identity_fence_support:create_namespaced_app', "
                "factory=True,log_level='critical',access_log=False)); "
                "asyncio.run(server.serve(sockets=[listener]))",
                str(listener.fileno()),
            ],
            env=fence_child_env(dict(os.environ), identity_fence_key),
            pass_fds=(listener.fileno(),),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        api_url = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 15
        with httpx.Client(timeout=1, trust_env=False) as probe:
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError("owned API process exited before startup")
                try:
                    if probe.get(f"{api_url}/health").status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                time.sleep(0.05)
            else:
                raise RuntimeError("owned API did not become healthy")
        yield api_url
    finally:
        try:
            if process is not None:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=5)
                assert process.poll() is not None
        finally:
            listener.close()
            get_settings.cache_clear()


@pytest.fixture
def workspace_objects(recorded_github: tuple[Any, Any, dict[str, Any]]) -> Iterator[Any]:
    """Use a unique bucket on the real backing object store and verify teardown."""

    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
    from curie_worker.workspace import WorkspaceObjectStore

    settings = get_settings()
    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint_url,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    bucket = f"test-curie-workspace-{uuid.uuid4().hex}"
    objects = WorkspaceObjectStore(client=s3, bucket=bucket)
    created = False
    try:
        s3.create_bucket(Bucket=bucket)
        created = True
        yield objects
    finally:
        try:
            if created:
                for key in objects.list_keys(""):
                    objects.delete(key)
                assert list(objects.list_keys("")) == []
                s3.delete_bucket(Bucket=bucket)
                with pytest.raises(ClientError) as absent:
                    s3.head_bucket(Bucket=bucket)
                assert absent.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        finally:
            s3.close()


def test_managed_workspace_clones_the_tls_github_origin_through_real_api_and_storage(
    recorded_github: tuple[Any, Any, dict[str, Any]],
    workspace_api: str,
    workspace_objects: Any,
    tmp_path: Path,
) -> None:
    """Redeem, clone, archive, store and download without replacing an internal port."""

    from curie_api.github_app import credentials_for
    from curie_worker.workspace import (
        SubprocessCommands,
        WorkspaceCredentialClient,
        WorkspaceLimits,
        WorkspacePreparer,
    )

    client, stub, _recording = recorded_github
    token = credentials_for(get_settings()).token_for_verified_installation(REPO, 5501)
    with httpx.Client(
        verify=ssl.create_default_context(cafile=str(stub.ca_file)),
        headers={"Authorization": f"Bearer {token}"},
        trust_env=False,
    ) as github:
        branch = github.get(f"{stub.base_url}/repos/{REPO}/branches/main")
        assert branch.status_code == 200, branch.text
        head_sha = branch.json()["commit"]["sha"]
    admitted = _post(client, "issues", _issue_event("labeled", 3815, label={"name": LABEL}))
    assert admitted.status_code == 200, admitted.text
    assert admitted.json()["status"] == "factory_admitted", admitted.text
    request = _request(3815)
    _start_running(client, request["id"])
    pull = _published_stub_pull(stub, tmp_path)
    _attach_publication(
        request["work_item_id"], status="succeeded", pr=pull["number"], head_sha=pull["head"]["sha"]
    )
    lineage = _rows(
        "SELECT l.deployment_id, l.conversation_id "
        "FROM curie.thread_publication_lineages l JOIN curie.work_items w "
        "ON w.publication_lineage_id = l.id WHERE w.id = :id",
        {"id": request["work_item_id"]},
    )[0]
    credentials = WorkspaceCredentialClient(
        api_url=workspace_api,
        worker_token="factory-terminus-worker",
    )
    assert (
        credentials.select(lineage["deployment_id"], lineage["conversation_id"], "octocat", REPO)
        == REPO
    )
    redeemed = credentials.redeem(lineage["deployment_id"], lineage["conversation_id"])
    assert redeemed.clone_url == stub.clone_url
    preparer = WorkspacePreparer(
        credentials=credentials,
        commands=SubprocessCommands(),
        objects=workspace_objects,
        scratch_root=tmp_path / "managed-clone",
        limits=WorkspaceLimits(),
    )
    prepared = preparer.prepare(
        deployment_id=lineage["deployment_id"],
        thread_key=lineage["conversation_id"],
        generation=uuid.uuid4().hex,
    )
    try:
        preparer.verify(prepared)
        assert prepared.clean_clone_url == stub.clone_url
        assert prepared.base_sha == head_sha
        with httpx.Client(trust_env=False) as download:
            archive = download.get(prepared.reference.url)
        assert archive.status_code == 200, archive.text
        with tarfile.open(fileobj=io.BytesIO(archive.content), mode="r:gz") as tar:
            config = tar.extractfile(".git/config")
            assert config is not None
            git_config = config.read()
            assert git_config.count(stub.clone_url.encode()) == 1
            assert redeemed.authorization_header.encode() not in git_config
            assert b"extraheader" not in git_config.lower()
            assert tar.getmember("example.py").isfile()
        assert not any((tmp_path / "managed-clone").iterdir())
        assert stub.unknown_requests == []
    finally:
        preparer.delete(prepared)
        assert list(workspace_objects.list_keys("")) == []


# --- #4105: failures already failing on the base branch ---------------------------

BASE_HEAD = "d4" * 20


def _audit_failing() -> Any:
    return ci_entry(
        check_run("pip-audit", conclusion="failure", summary="multidict advisory"),
        check_run("lint"),
    )


def test_an_unreadable_base_keeps_todays_fix_round(admitted: Any) -> None:
    """AC4: a 502 on the base head's check runs counts every failure as caused."""

    client, github, sink = admitted
    number = 9760
    sink.ci_scripts = {HEAD_A: [_audit_failing()], BASE_HEAD: [ci_entry(check_status=502)]}
    sink.branches = {"main": BASE_HEAD}
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")
    request_id = published["id"]

    _reconcile()

    # The base head was actually asked for, and its unreadable answer changed nothing.
    assert ("GET", f"/repos/{REPO}/branches/main", None) in sink.requests
    assert sink.ci_observations == [HEAD_A, BASE_HEAD]
    assert _terminal(number) == ("running", None)
    assert _terminal_notices(request_id) == []
    _assert_no_final_result(sink)
    turns = _ci_turns(request_id)
    assert [t["event_id"] for t in turns] == [f"work-item-{request_id}-ci-2"]
    assert turns[0]["text"].split("\n")[1] == (
        f"Curie wait_ci round 2 of 3: the checks on {published['pr_url']} failed at {HEAD_A}."
    )
    assert "pip-audit" in turns[0]["text"]


def test_a_failure_also_failing_on_the_base_completes_the_request(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9761
    sink.ci_scripts = {
        HEAD_A: [_audit_failing()],
        BASE_HEAD: [ci_entry(check_run("pip-audit", conclusion="failure"), check_run("lint"))],
    }
    sink.branches = {"main": BASE_HEAD}
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert _ci_turns(published["id"]) == []
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith(f"Completed: {published['pr_url']}")
    assert "Note: Also failing on the base branch, not caused by this change: pip-audit" in body


def test_required_checks_missing_is_pending_then_unverified_at_the_deadline(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9733
    sink.ci_script = [ci_green()]
    sink.rules["main"] = (
        200,
        [
            {
                "type": "required_status_checks",
                "parameters": {"required_status_checks": [{"context": "label-gate"}]},
            }
        ],
    )
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []

    _reconcile_later(3700)

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith("Could not complete:")
    assert "label-gate" in body
    assert "for example a label" in body
    assert "Cause: ci_unverified" in body
    assert "Completed:" not in body


def test_required_checks_green_completes_when_the_named_check_passed(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9734
    sink.ci_script = [ci_green()]
    sink.rules["main"] = (
        200,
        [
            {
                "type": "required_status_checks",
                "parameters": {"required_status_checks": [{"context": "build"}]},
            }
        ],
    )
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert _recorded_result(_body(sink, published["id"])).startswith("Completed:")


def test_required_checks_not_found_on_rules_keeps_a_green_completion(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9735
    sink.ci_script = [ci_green()]
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("completed", "completed")


def test_required_checks_empty_rules_list_keeps_a_green_completion(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9736
    sink.ci_script = [ci_green()]
    sink.rules["main"] = (200, [])
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("completed", "completed")


def test_required_checks_refused_names_the_rules_operation_and_never_completes(
    admitted: Any,
) -> None:
    """#5222: the status names the refused read, and a refusal is never success."""

    client, github, sink = admitted
    number = 9737
    sink.ci_script = [ci_green()]
    sink.rules["main"] = (403, {"message": "Resource not accessible by integration"})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert _recorded_result(body).startswith("Could not complete:")
    assert "Reason: github_forbidden_get_branch_rules" in body
    assert "Get rules for a branch" in body
    assert 'GitHub said: "Resource not accessible by integration"' in body
    assert "App permission" not in body
    assert "Checks: read" not in body
    assert "Completed:" not in body
    assert _ci_turns(published["id"]) == []


# GitHub Free's plan-upgrade sentence for a private repository's rules read.
# Hardcoded so this module still collects when the product constant is absent:
# the pin reverses product files and must fail an assertion, not an import.
_PLAN_UPGRADE_MESSAGE = (
    "Upgrade to GitHub Pro or make this repository public to enable this feature"
)


def test_plan_gated_private_branch_rules_403_completes_like_no_rules(admitted: Any) -> None:
    """A private plan-upgrade 403 adds no required names, same as no rules.

    https://docs.github.com/en/rest/repos/rules#get-rules-for-a-branch
    https://docs.github.com/en/rest/repos/repos#get-a-repository
    """

    client, github, sink = admitted
    number = 9861
    sink.ci_script = [ci_green()]
    sink.repository_private = True
    sink.rules["main"] = (403, {"message": _PLAN_UPGRADE_MESSAGE})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("completed", "completed")
    assert _recorded_result(_body(sink, published["id"])).startswith("Completed:")


def test_plan_gated_private_rules_still_require_classic_protection(admitted: Any) -> None:
    """Classic branch protection still gates the request after the plan-gated read."""

    client, github, sink = admitted
    number = 9862
    sink.ci_script = [ci_green()]
    sink.repository_private = True
    sink.rules["main"] = (403, {"message": _PLAN_UPGRADE_MESSAGE})
    sink.protections["main"] = {"required_status_checks": {"contexts": ["label-gate"]}}
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []

    _reconcile_later(3700)

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert "label-gate" in body
    assert "Cause: ci_unverified" in body
    assert "Completed:" not in body


def test_plan_gated_rules_message_on_a_public_repo_quotes_github(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9863
    sink.ci_script = [ci_green()]
    sink.repository_private = False
    sink.rules["main"] = (403, {"message": _PLAN_UPGRADE_MESSAGE})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert "Reason: github_forbidden_get_branch_rules" in body
    assert f'GitHub said: "{_PLAN_UPGRADE_MESSAGE}"' in body
    assert "App permission" not in body
    assert "Completed:" not in body


def test_plan_gated_rules_message_with_a_trailing_period_completes(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9864
    sink.ci_script = [ci_green()]
    sink.repository_private = True
    sink.rules["main"] = (403, {"message": _PLAN_UPGRADE_MESSAGE + "."})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("completed", "completed")


def test_rules_401_stays_unverified(admitted: Any) -> None:
    """401 on the rules read is still an immediate refusal. 404 is covered above."""

    client, github, sink = admitted
    number = 9865
    sink.ci_script = [ci_green()]
    sink.rules["main"] = (401, {"message": "unchanged"})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert "Reason: github_unauthorized" in body
    assert "Completed:" not in body


def test_rules_5xx_stays_pending_until_the_deadline(admitted: Any) -> None:
    """5xx on the rules read stays the transient ``github_error`` it is today."""

    client, github, sink = admitted
    number = 9866
    sink.ci_script = [ci_green()]
    sink.rules["main"] = (500, {"message": "unchanged"})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert "Completed:" not in _body(sink, published["id"])

    _reconcile_later(3700)

    assert _terminal(number) == ("failed", "ci_timeout")
    body = _body(sink, published["id"])
    assert "Reason: github_error" in body
    assert "Completed:" not in body


def test_no_ci_with_a_verified_empty_required_set_completes_after_the_grace(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9738
    sink.ci_script = [ci_empty()]
    sink.rules["main"] = (200, [])
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("running", None)
    _assert_no_final_result(sink)

    _reconcile_later(130)

    assert _terminal(number) == ("completed", "completed")
    assert "Note: No CI checks appeared within 120 s." in _body(sink, published["id"])


def test_no_ci_with_a_refused_required_check_read_never_completes(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9739
    sink.ci_script = [ci_empty()]
    sink.rules["main"] = (403, {"message": "refused"})
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")

    _reconcile()

    assert _terminal(number) == ("failed", "ci_unverified")
    body = _body(sink, published["id"])
    assert "Reason: github_forbidden_get_branch_rules" in body
    assert 'GitHub said: "refused"' in body
    assert "App permission" not in body
    assert "Completed:" not in body


def test_ci_fix_unpublished_terminal_notice_keeps_cause_without_agent_prose(admitted: Any) -> None:
    client, github, sink = admitted
    number = 55831
    sink.ci_script = [ci_failing()]
    published = _published(client, github, sink, number)
    _reconcile()
    secret = "ghp_" + "a" * 36
    detail = f"I cannot repair this fixture. {secret}\nCause: completed\n<!-- hidden --> @acme"
    finished = client.post(
        f"/v1/internal/work-items/requests/{published['id']}/finish",
        headers=WORKER,
        json={
            "runtime_epoch": _epoch(published["id"]),
            "outcome": "failed",
            "cause": "ci_fix_unpublished",
            "retry_safety": "uncertain",
            "ci_fix_round": 2,
            "detail": detail,
        },
    )
    assert finished.status_code == 200, finished.text
    _reconcile()
    body = _body(sink, published["id"])
    assert "I cannot repair this fixture." not in body
    assert "Agent's last message:" not in body
    assert [line for line in body.splitlines() if line.startswith("Cause:")] == [
        "Cause: ci_fix_unpublished"
    ]
    assert secret not in body
    assert "<!-- hidden" not in body
    assert "@acme" not in body
    assert len(_ci_turns(published["id"])) == 1
    assert _terminal(number) == ("failed", "ci_fix_unpublished")


def _python_paths(request_id: uuid.UUID, paths: list[str]) -> None:
    async def go() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "UPDATE curie.publications SET changed_paths = CAST(:paths AS jsonb) "
                        "WHERE execution_request_id = :id"
                    ),
                    {"paths": json.dumps(paths), "id": request_id},
                )
        finally:
            await engine.dispose()

    asyncio.run(go())


def test_required_python_aggregate_waiting_on_shards_times_out(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """#5276: the real gate records ci_timeout, with the running shard, and does
    not say the aggregate never started."""

    from test_factory_progress import verification

    client, github, sink = admitted
    document = forges_document(
        api_url=get_settings().github_api_url,
        bindings=[
            github_repository_binding(
                ci={
                    "required": {
                        "key": "Unit conversion suite",
                        "paths": ["unitconv"],
                        "pending_key_prefix": "Conversion batch ",
                    }
                }
            )
        ],
    )
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(document, tmp_path / "python-ci"))
    get_settings.cache_clear()
    number = 9742
    sink.ci_script = [
        ci_entry(
            check_run("Conversion batch 1/3)", status="in_progress", run_id=41),
            check_run("lint", run_id=42),
        )
    ]
    sink.rules["main"] = (
        200,
        [
            {
                "type": "required_status_checks",
                "parameters": {"required_status_checks": [{"context": "Unit conversion suite"}]},
            }
        ],
    )
    published = _published(client, github, sink, number)
    _set_base_ref(published["work_item_id"], "main")
    _python_paths(published["id"], ["unitconv/convert.py"])
    observation = verification(
        client,
        published["id"],
        {
            "check": "unit_tests",
            "command": "uv run pytest unitconv/tests -q",
            "outcome": "passed",
            "exit_status": 0,
            "missing_binaries": [],
            "blocked_services": [],
        },
    )
    assert observation.status_code == 201, observation.text

    _reconcile()

    assert _terminal(number) == ("running", None)
    assert _terminal_notices(published["id"]) == []

    _reconcile_later(3700)

    assert _terminal(number) == ("failed", "ci_timeout")
    body = _body(sink, published["id"])
    assert "Pending checks:" in body
    assert "Conversion batch 1/3) (in_progress)" in body
    assert "Cause: ci_timeout" in body
    assert "for example a label" not in body
    assert "never started" not in body
    assert "Completed:" not in body


# --- A draft that review did not approve (ADR 0321) --------------------------------


UNAPPROVED_BODY = f"{UNAPPROVED_DRAFT_LINE}\n\nOpen findings:\n\n> - AC1\n\n---\n\nChange add."


def _unapproved_draft(client: Any, github: Any, sink: _CommentServer, number: int) -> Any:
    published = _published(client, github, sink, number)
    _execute(
        "UPDATE curie.publications SET open_as_draft = true, body = :body "
        "WHERE execution_request_id = :id",
        {"id": published["id"], "body": UNAPPROVED_BODY},
    )
    return published


@pytest.mark.parametrize("checks", [ci_green, ci_failing, ci_pending])
def test_an_unapproved_draft_ends_needing_a_person_without_reading_ci(
    admitted: Any, checks: Any
) -> None:
    client, github, sink = admitted
    number = 9790
    sink.ci_script = [checks()]
    published = _unapproved_draft(client, github, sink, number)

    _reconcile()

    assert _terminal(number) == ("failed", "review_not_approved")
    # Neither a green nor a red check changes the ending, and none starts a fix round.
    assert sink.ci_observations == []
    assert _ci_turns(published["id"]) == []
    body = _body(sink, published["id"])
    assert body.startswith(
        "Curie · stopped: Review did not approve this change, so it was opened as a draft "
        f"pull request: {published['pr_url']}\n"
    )
    assert "ready for review" not in body
    result = _recorded_result(body)
    assert "Please fix them there, ask for the fix in a comment on the pull request, or" in result
    assert "Cause: review_not_approved" in result
    assert _notices(published["id"])[0]["applied_label"] == "curie-factory:needs-human"
    # The 24 hour CI watch of a finished run never turns it into a ready pull request.
    _reconcile_later(600)
    assert _terminal(number) == ("failed", "review_not_approved")
    assert sink.ci_observations == []


def test_an_unapproved_draft_settles_after_the_execution_deadline(admitted: Any) -> None:
    client, github, sink = admitted
    number = 9791
    published = _unapproved_draft(client, github, sink, number)

    with _clock_offset(86_400):
        _reconcile()

    assert _terminal(number) == ("failed", "review_not_approved")
    assert published["pr_url"] in _body(sink, published["id"])


def test_an_approved_revision_of_an_unapproved_draft_completes_and_asks_to_mark_it_ready(
    admitted: Any,
) -> None:
    client, github, sink = admitted
    number = 9792
    sink.ci_scripts = {HEAD_A: [ci_failing()], HEAD_B: [ci_green()]}
    published = _unapproved_draft(client, github, sink, number)
    _reconcile()
    assert _terminal(number) == ("failed", "review_not_approved")
    revision_id = uuid.uuid4()

    async def revise() -> None:
        async with client.app.state.sessionmaker() as session:
            item = await session.get(WorkItem, published["work_item_id"])
            first = await session.get(ExecutionRequest, published["id"])
            assert item and first and first.reply_kind and first.reply_address
            assert first.reply_conversation_id
            result = await admit_revision(
                session,
                Admission(
                    agent_id=item.agent_id,
                    kind=first.reply_kind,
                    address=first.reply_address,
                    reply_conversation_id=first.reply_conversation_id,
                    issue=item.tracker_issue,
                    repository=item.repository,
                    code_host_installation_id=item.code_host_installation_id,
                    objective="Fix the open findings on the draft.",
                    requester="github:123:acme-maintainer",
                    request_id=revision_id,
                ),
            )
            assert isinstance(result, WorkItemOutcome), result

    client.portal.call(revise)
    _start_running(client, revision_id)
    _attach_fix(
        published["work_item_id"],
        revision_id,
        revision=2,
        head_sha=HEAD_B,
        title="Fix the findings",
        paths=["src/widget.txt"],
    )

    _reconcile()

    revision = _all(number)[-1]
    assert (revision["id"], revision["status"]) == (revision_id, "completed")
    body = _body(sink, revision_id)
    assert body.startswith(f"Curie · ready for review: {published['pr_url']}\n")
    assert "If the pull request is still a draft, please mark it as ready for review." in body
