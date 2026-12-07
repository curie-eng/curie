"""The scheduled nightly resolver over recordings of real public curie-eng/curie runs.

Every test replays recorded GitHub answers through `httpx.MockTransport` against
the real `GitHubScheduledRuns`; a request with no recorded answer fails the test.
Recordings live in `fixtures/scheduled_nightly/` (see its README). Controls are
minimal edits of a recorded shape, and each edit is named where it is made.

Recorded sources:
1. case1-main-nightly: wrapper run 47051389100 (cron `15 6 * * *`, main nightly),
   child CI run 47051415522, green.
2. case2-next-nightly: wrapper run 47078892120 (cron `30 9 * * *`, next nightly),
   child CI run 47078915942.
3. case3-midday-child-rerun: wrapper run 47106320871 (cron `15 12 * * *`, main,
   nightly false), child CI run 47106345111 whose current attempt is 3.
4. main-newer-runs: completed CI runs on main after 47051415522, the attempt 1
   jobs of the later green push run 47067433518, the compare of the two heads,
   and the wrapper's completed schedule runs.
The untitled runner annotation shape is check run 144254581608's single
annotation ("Process completed with exit code 1."). The Vitest annotation title
shape is `<file> > <suite> > <test>` (vitest 5.1.1 GithubActionsReporter).
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from curie_api.config import ScheduledPilot
from curie_api.factory_autonomy import (
    BoundWorkflow,
    ScheduledAdmission,
    ScheduledExclusion,
    ScheduledRunPending,
    ScheduledRunUnavailable,
    ScheduledSource,
)
from curie_api.forges.github.scheduled_runs import (
    FailureAnnotation,
    GitHubScheduledRuns,
    ScheduledObservation,
    env_echo,
    work_item_key,
)
from curie_api.forges.github.scheduled_runs import (
    judge as judge_pilot,
)
from curie_api.forges.types import RepositoryRef

FIXTURES = Path(__file__).parent / "fixtures" / "scheduled_nightly"
API = "https://api.github.com"
TOKEN = "test-token"
UI_JOB_ID = 144064015376
CHILD_HEAD = "21e5d0fc22e994b6e777d81a0c99a3641aee1a82"
NEWER_HEAD = "33bb2f3d9c018451d4c6f24fc3883734846a76b6"
DISPATCH_LOG = "/actions/jobs/144063916450/logs"
VERIFY_LOG = "/actions/jobs/144064017526/logs"
ANNOTATIONS = f"/check-runs/{UI_JOB_ID}/annotations?per_page=100&page=1"
FIXED_RUNS = "/actions/workflows/307513450/runs?branch=main&status=completed&per_page=20"
COMPARE = f"/compare/{CHILD_HEAD}...{NEWER_HEAD}"
TEST_FILE = "src/lib/claude_plan_token.test.ts"
ASSERTION = (
    f"{TEST_FILE} > claude_plan token check > claude_plan token check agrees with the shared vector"
)

PILOT = ScheduledPilot(
    target_ref="main",
    job="UI (lint + vitest + build + Playwright)",
    test_step="Unit tests (vitest)",
    dispatch_job="Dispatch scheduled kind CI",
    verify_job="Verify scheduled kind CI",
)


def judge(
    source: ScheduledSource, repository: RepositoryRef, observation: ScheduledObservation
) -> Any:
    return judge_pilot(source, repository, observation, PILOT)


def _load(name: str) -> dict[str, Any]:
    return json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))


def _repository(record: dict[str, Any]) -> RepositoryRef:
    return RepositoryRef(**record["repository"])


def _source(record: dict[str, Any], **changes: Any) -> ScheduledSource:
    raw = record["source"]
    fields = {
        "workflow": BoundWorkflow(
            repository=RepositoryRef(**raw["workflow"]["repository"]),
            workflow_id=raw["workflow"]["workflow_id"],
        ),
        **{
            key: raw[key] for key in ("cron", "target_ref", "child_workflow_id", "job", "test_step")
        },
    }
    fields.update(changes)
    return ScheduledSource(**fields)


class Replay:
    """Answers only recorded requests and remembers every requested URL."""

    def __init__(self, exchanges: list[dict[str, Any]]) -> None:
        self.exchanges = exchanges
        self.requested: list[str] = []

    def _full(self, url: str, repository: str) -> str:
        return url if url.startswith("https://") else f"{API}/repos/{repository}{url}"

    def handler(self, repository: str) -> Callable[[httpx.Request], httpx.Response]:
        def answer(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            self.requested.append(url)
            for exchange in self.exchanges:
                if exchange["method"] != request.method:
                    continue
                if self._full(exchange["url"], repository) != url:
                    continue
                if url.startswith(API):
                    assert request.headers.get("authorization") == f"Bearer {TOKEN}"
                else:
                    # The signed log URL is fetched without the GitHub credential.
                    assert "authorization" not in request.headers
                    assert "cookie" not in request.headers
                kwargs: dict[str, Any] = {"headers": exchange.get("headers", {})}
                if "json" in exchange:
                    kwargs["json"] = exchange["json"]
                elif "text" in exchange:
                    kwargs["content"] = exchange["text"].encode("utf-8")
                return httpx.Response(exchange["status"], **kwargs)
            raise AssertionError(f"unrecorded request: {request.method} {url}")

        return answer

    def paths(self) -> list[str]:
        return [url.split("/repos/curie-eng/curie", 1)[-1] for url in self.requested]


def _run(
    record: dict[str, Any],
    call: Callable[[GitHubScheduledRuns], Any],
    client_headers: dict[str, str] | None = None,
) -> tuple[Any, Replay]:
    replay = Replay(record["exchanges"])
    repository = _repository(record)

    async def go() -> Any:
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(replay.handler(repository.path)),
            headers=client_headers,
        ) as client:
            runs = GitHubScheduledRuns(
                client, api=API, token=TOKEN, repository=repository, pilot=PILOT
            )
            return await call(runs)

    return asyncio.run(go()), replay


def _resolve(
    record: dict[str, Any], source: ScheduledSource | None = None, wrapper: int = 47051389100
) -> tuple[tuple[ScheduledAdmission, ...] | ScheduledExclusion, Replay]:
    src = source or _source(record)
    return _run(record, lambda runs: runs(src, wrapper))


def _observe(
    record: dict[str, Any], wrapper: int = 47051389100
) -> tuple[ScheduledObservation, Replay]:
    return _run(record, lambda runs: runs.observe(_source(record), wrapper))


def _reason(result: Any) -> str:
    assert isinstance(result, ScheduledExclusion), result
    return result.reason


def _exchange(record: dict[str, Any], url: str) -> dict[str, Any]:
    (found,) = [e for e in record["exchanges"] if e["url"] == url]
    return found


def _blob(record: dict[str, Any], log_url: str) -> dict[str, Any]:
    return _exchange(record, _exchange(record, log_url)["headers"]["location"])


def _edit_log(record: dict[str, Any], log_url: str, edit: Callable[[str], str]) -> None:
    blob = _blob(record, log_url)
    blob["text"] = edit(blob["text"])


def _drop_line(key: str) -> Callable[[str], str]:
    def edit(text: str) -> str:
        lines = text.split("\n")
        kept = [line for line in lines if f"Z   {key}: " not in line]
        assert len(kept) == len(lines) - 1
        return "\n".join(kept)

    return edit


def _replace_line(old: str, new: str) -> Callable[[str], str]:
    def edit(text: str) -> str:
        assert text.count(old) == 1
        return text.replace(old, new)

    return edit


def _child_job(record: dict[str, Any], child: int = 47051415522) -> dict[str, Any]:
    for exchange in record["exchanges"]:
        if exchange["url"].startswith(f"/actions/runs/{child}/attempts/1/jobs"):
            for job in exchange["json"]["jobs"]:
                if job["name"] == record["source"]["job"]:
                    return job
    raise AssertionError("UI job not recorded")


def _child_run(record: dict[str, Any]) -> dict[str, Any]:
    return _exchange(record, "/actions/runs/47051415522")["json"]


def _wrapper_job(record: dict[str, Any], name: str) -> dict[str, Any]:
    jobs = _exchange(record, "/actions/runs/47051389100/attempts/1/jobs?per_page=30&page=1")
    (job,) = [j for j in jobs["json"]["jobs"] if j["name"] == name]
    return job


def _step(job: dict[str, Any], name: str) -> dict[str, Any]:
    (step,) = [s for s in job["steps"] if s["name"] == name]
    return step


RUNNER_ANNOTATION = {
    # Check run 144254581608's recorded annotation, path and line edited to the UI job.
    "path": ".github",
    "start_line": 1,
    "end_line": 1,
    "annotation_level": "failure",
    "title": "",
    "message": "Process completed with exit code 1.",
    "raw_details": "",
}


def _assertion(title: str = ASSERTION, message: str = "AssertionError: expected 1 to be 2") -> dict:
    """A Vitest failure annotation: the recorded runner annotation's shape, edited."""

    return {
        **RUNNER_ANNOTATION,
        "path": f"apps/ui/{TEST_FILE}",
        "start_line": 14,
        "end_line": 14,
        "title": title,
        "message": message,
    }


def _newer_runs(until: str | None) -> list[dict[str, Any]]:
    """Exchanges answering the already-fixed check from the main-newer-runs recording.

    Edit: the recorded listing is cut to runs created at or before ``until``
    (None keeps none after the child), so the newest later run is one whose jobs
    were recorded.
    """

    record = _load("main-newer-runs")
    listing = copy.deepcopy(_exchange(record, FIXED_RUNS))
    cutoff = until or "2026-12-03T06:37:08Z"
    listing["json"]["workflow_runs"] = [
        run for run in listing["json"]["workflow_runs"] if run["created_at"] <= cutoff
    ]
    others = [e for e in record["exchanges"] if e["url"] != FIXED_RUNS]
    return [listing, *others]


GREEN_PUSH_CREATED = "2026-12-03T08:32:29Z"  # run 47067433518, head 33bb2f3


def _red(annotations: list[dict[str, Any]] | None = None, *, fixed_until: str | None = None):
    """Case 1 edited to a red UI job that failed at the Vitest step.

    Edits: the UI job and step 15 "Unit tests (vitest)" conclude failure, Build
    and Playwright are skipped, the check run answers ``annotations`` (default:
    one assertion and the untitled runner annotation), and the already-fixed
    check reads the main-newer-runs recording cut at ``fixed_until``.
    """

    record = _load("case1-main-nightly")
    job = _child_job(record)
    job["conclusion"] = "failure"
    _step(job, "Unit tests (vitest)")["conclusion"] = "failure"
    _step(job, "Build")["conclusion"] = "skipped"
    _step(job, "E2E (Playwright, stackless)")["conclusion"] = "skipped"
    body = [_assertion(), RUNNER_ANNOTATION] if annotations is None else annotations
    record["exchanges"].append({"method": "GET", "url": ANNOTATIONS, "status": 200, "json": body})
    record["exchanges"].extend(_newer_runs(fixed_until))
    return record


# 1 to 3: the recorded runs as they happened.


def test_case1_main_nightly_observation_and_green_child() -> None:
    record = _load("case1-main-nightly")
    observation, _ = _observe(record)
    assert observation.cron == "15 6 * * *"
    assert observation.wrapper_attempt == 1
    assert observation.target_ref == "main"
    assert observation.nightly == "true"
    assert observation.child_run_id == 47051415522
    assert observation.child_attempt_read == 1
    assert observation.child_run_attempt == 1
    assert observation.child_confirmed is True
    assert observation.child_head_sha == CHILD_HEAD
    assert observation.job_id == UI_JOB_ID
    assert observation.job_conclusion == "success"
    assert observation.stop_step is None
    result, _ = _resolve(record)
    assert _reason(result) == "job_not_failed"


def test_case2_next_nightly_is_not_selected_and_heads_come_from_the_child() -> None:
    record = _load("case2-next-nightly")
    observation, _ = _observe(record, 47078892120)
    assert observation.cron == "30 9 * * *"
    assert observation.target_ref == "next"
    assert observation.wrapper_head_sha == "33bb2f3d9c018451d4c6f24fc3883734846a76b6"
    assert observation.child_head_sha == "cfcdc72270d5898e681c39ce467403a2412614be"
    assert observation.child_head_sha != observation.wrapper_head_sha
    result, _ = _resolve(record, wrapper=47078892120)
    assert _reason(result) == "cron_not_selected"


def test_case3_reads_attempt_1_of_a_child_with_three_attempts() -> None:
    record = _load("case3-midday-child-rerun")
    observation, replay = _observe(record, 47106320871)
    assert observation.child_run_attempt == 3
    assert observation.child_attempt_read == 1
    jobs = [p for p in replay.paths() if p.startswith("/actions/runs/47106345111/attempts/")]
    assert jobs == [
        f"/actions/runs/47106345111/attempts/1/jobs?per_page=30&page={n}" for n in (1, 2, 3)
    ]
    assert not any("filter=latest" in url for url in replay.requested)
    result, _ = _resolve(record, wrapper=47106320871)
    assert _reason(result) == "cron_not_selected"


# 4: missing log facts.


@pytest.mark.parametrize(
    ("log_url", "key"), [(DISPATCH_LOG, "SCHEDULE"), (VERIFY_LOG, "CI_RUN_ID")]
)
def test_case1_without_a_log_fact_is_unresolved(log_url: str, key: str) -> None:
    record = _load("case1-main-nightly")
    _edit_log(record, log_url, _drop_line(key))  # edit: delete the one env echo line
    result, _ = _resolve(record)
    assert _reason(result) == "unresolved"


def test_script_text_never_counts_as_an_env_echo() -> None:
    record = _load("case1-main-nightly")
    # Edit: the SCHEDULE env line becomes an ESC-prefixed script line with the same text.
    _edit_log(
        record,
        DISPATCH_LOG,
        _replace_line(
            "2026-12-03T06:37:04.3151932Z   SCHEDULE: 15 6 * * *",
            "2026-12-03T06:37:04.3151932Z \x1b[36;1m  SCHEDULE: 15 6 * * *\x1b[0m",
        ),
    )
    observation, _ = _observe(record)
    assert observation.cron is None
    assert _reason(_resolve(record)[0]) == "unresolved"


def test_env_echo_rules() -> None:
    ts = "2026-12-03T06:37:04.0000000Z "
    group = [f"{ts}##[group]Run x", f"{ts}\x1b[36;1m  A: script\x1b[0m", f"{ts}env:"]
    log = "\n".join(
        [*group, f"{ts}  A: 1", f"{ts}  B: 2", f"{ts}##[endgroup]"]
        + [*group, f"{ts}  A: 1", f"{ts}  B: 3", f"{ts}##[endgroup]"]
        + [*group, f"{ts}  C: one", f"{ts}  more", f"{ts}##[endgroup]"]
        + [*group, f"{ts}  D: unterminated"]
    )
    assert env_echo(log) == {"A": "1", "B": None, "C": None}
    # Outside a Run group an env-shaped block never counts.
    assert env_echo(f"{ts}env:\n{ts}  A: 1\n{ts}##[endgroup]\n") == {}


# 5: exclusion controls, each a minimal edit of case 1.


def test_not_scheduled() -> None:
    record = _load("case1-main-nightly")
    _exchange(record, "/actions/runs/47051389100")["json"]["event"] = "workflow_dispatch"
    assert _reason(_resolve(record)[0]) == "not_scheduled"


def test_wrapper_rerun() -> None:
    record = _load("case1-main-nightly")
    _exchange(record, "/actions/runs/47051389100")["json"]["run_attempt"] = 2
    assert _reason(_resolve(record)[0]) == "wrapper_rerun"


@pytest.mark.parametrize(("field", "value"), [("workflow_id", 1), ("repository", {"id": 1})])
def test_a_run_of_another_workflow_or_repository_is_unresolved(field: str, value: Any) -> None:
    record = _red()
    _exchange(record, "/actions/runs/47051389100")["json"][field] = value
    assert _reason(_resolve(record)[0]) == "unresolved"


def test_wrong_branch() -> None:
    record = _load("case1-main-nightly")
    # Edit: the dispatch step's TARGET_REF says next under the selected cron.
    _edit_log(
        record,
        DISPATCH_LOG,
        _replace_line("Z   TARGET_REF: main", "Z   TARGET_REF: next"),
    )
    assert _reason(_resolve(record)[0]) == "wrong_branch"


@pytest.mark.parametrize(
    ("value", "reason"), [(None, "unresolved"), ("false", "cron_not_selected")]
)
def test_nightly_flag_must_be_true(value: str | None, reason: str) -> None:
    record = _red()
    if value is None:
        _edit_log(record, DISPATCH_LOG, _drop_line("NIGHTLY"))  # edit: delete NIGHTLY
    else:
        _edit_log(record, DISPATCH_LOG, _replace_line("Z   NIGHTLY: true", f"Z   NIGHTLY: {value}"))
    assert _reason(_resolve(record)[0]) == reason


@pytest.mark.parametrize(
    "edit",
    [
        # Edit: a human actor (placeholder login) started the child.
        lambda run: run.update(actor={"login": "a-person", "type": "User"}),
        # Edit: the run belongs to another workflow.
        lambda run: run.update(workflow_id=1),
        # Edit: created one second after the dispatch job completed (06:37:11Z).
        lambda run: run.update(created_at="2026-12-03T06:37:12Z"),
        # Edit: the child ran on another branch.
        lambda run: run.update(head_branch="next"),
    ],
    ids=["human_actor", "wrong_workflow", "outside_window", "other_branch"],
)
def test_no_child(edit: Callable[[dict[str, Any]], None]) -> None:
    record = _red()
    edit(_child_run(record))
    result, replay = _resolve(record)
    assert _reason(result) == "no_child"
    assert not any("/attempts/1/jobs" in p and "47051415522" in p for p in replay.paths())


def test_a_failed_dispatch_is_no_child_without_reading_the_verify_log() -> None:
    record = _red()
    # Edit: the dispatch call failed, so the verify job was skipped.
    _wrapper_job(record, "Dispatch scheduled kind CI")["conclusion"] = "failure"
    _wrapper_job(record, "Verify scheduled kind CI")["conclusion"] = "skipped"
    result, replay = _resolve(record)
    assert _reason(result) == "no_child"
    assert VERIFY_LOG not in replay.paths()


def test_a_skipped_verify_job_after_a_good_dispatch_is_unresolved() -> None:
    record = _red()
    _wrapper_job(record, "Verify scheduled kind CI")["conclusion"] = "skipped"  # edit
    assert _reason(_resolve(record)[0]) == "unresolved"


def test_failed_before_tests_setup_failure() -> None:
    record = _red([RUNNER_ANNOTATION])
    job = _child_job(record)
    # Edit: Install dependencies failed and the test step never ran.
    _step(job, "Install dependencies")["conclusion"] = "failure"
    for name in ("Command manifest is current", "API types are current", "Lint"):
        _step(job, name)["conclusion"] = "skipped"
    _step(job, "Unit tests (vitest)")["conclusion"] = "skipped"
    result, replay = _resolve(record)
    assert _reason(result) == "failed_before_tests"
    assert ANNOTATIONS not in replay.paths()


def test_failed_before_tests_when_an_earlier_step_failed() -> None:
    record = _red()
    _step(_child_job(record), "Lint")["conclusion"] = "failure"  # edit
    assert _reason(_resolve(record)[0]) == "failed_before_tests"


def test_red_job_failing_after_the_test_step_is_failed_before_tests() -> None:
    record = _red()
    job = _child_job(record)
    # Edit: Vitest passed and Build failed.
    _step(job, "Unit tests (vitest)")["conclusion"] = "success"
    _step(job, "Build")["conclusion"] = "failure"
    assert _reason(_resolve(record)[0]) == "failed_before_tests"


@pytest.mark.parametrize(
    "annotations",
    [
        [RUNNER_ANNOTATION],
        # A file that failed to collect is titled with the bare path.
        [_assertion(title=TEST_FILE, message="Error: Failed to load url"), RUNNER_ANNOTATION],
        [_assertion(title="Unhandled error", message="AssertionError: thrown late")],
        [_assertion(message="TypeError: Cannot read properties of undefined")],
        # One assertion beside a non-assertion is not purely an assertion failure.
        [_assertion(), _assertion(title=f"{TEST_FILE} > suite", message="Error: hook")],
    ],
    ids=["runner_only", "collection_error", "unhandled_error", "type_error", "mixed"],
)
def test_no_assertion(annotations: list[dict[str, Any]]) -> None:
    result, _ = _resolve(_red(annotations))
    assert _reason(result) == "no_assertion"


@pytest.mark.parametrize(
    "annotations",
    [
        [_assertion(title=f"{ASSERTION} {n}") for n in range(10)],
        [_assertion() for _ in range(10)],
        [*[_assertion(title=f"{ASSERTION} {n}") for n in range(9)], RUNNER_ANNOTATION],
    ],
    ids=["ten_titled", "ten_duplicates", "nine_and_runner"],
)
def test_too_many_failures(annotations: list[dict[str, Any]]) -> None:
    result, _ = _resolve(_red(annotations))
    assert _reason(result) == "too_many_failures"


def test_one_assertion_admits_with_the_child_head() -> None:
    result, _ = _resolve(_red())
    assert isinstance(result, tuple)
    (admission,) = result
    assert admission.failing_test.assertion == ASSERTION
    assert admission.failing_test.job == "UI (lint + vitest + build + Playwright)"
    assert admission.head_sha == CHILD_HEAD
    assert admission.target_ref == "main"
    assert admission.wrapper.run_id == 47051389100
    assert admission.wrapper.attempt == 1
    assert admission.wrapper.cron == "15 6 * * *"
    assert admission.child.run_id == 47051415522
    assert admission.child.attempt == 1
    assert admission.work_item_key.startswith("scheduled-ci:v1:")


def test_nine_distinct_and_duplicate_titles_admit_once_each_in_order() -> None:
    titles = [f"{ASSERTION} {n}" for n in (3, 1, 3)]
    result, _ = _resolve(_red([_assertion(title=t) for t in titles]))
    assert isinstance(result, tuple)
    assert [a.failing_test.assertion for a in result] == [titles[0], titles[1]]


def test_the_key_ignores_cron_wrapper_run_and_head() -> None:
    (first,) = _resolve(_red())[0]
    record = _red()
    # Edits: another wrapper run id, another selected cron, another child head.
    wrapper = _exchange(record, "/actions/runs/47051389100")
    wrapper["url"] = "/actions/runs/47006673748"
    wrapper["json"]["id"] = 47006673748
    jobs = _exchange(record, "/actions/runs/47051389100/attempts/1/jobs?per_page=30&page=1")
    jobs["url"] = "/actions/runs/47006673748/attempts/1/jobs?per_page=30&page=1"
    _edit_log(record, DISPATCH_LOG, _replace_line("SCHEDULE: 15 6 * * *", "SCHEDULE: 15 0 * * *"))
    head = "a2d951373b" + "0" * 30
    _child_run(record)["head_sha"] = head
    _child_job(record)["head_sha"] = head
    record["exchanges"] = [e for e in record["exchanges"] if not e["url"].startswith(FIXED_RUNS)]
    record["exchanges"].append(
        {"method": "GET", "url": FIXED_RUNS, "status": 200, "json": {"workflow_runs": []}}
    )
    (second,) = _resolve(record, _source(record, cron="15 0 * * *"), wrapper=47006673748)[0]
    assert (second.wrapper.run_id, second.wrapper.cron, second.head_sha) != (
        first.wrapper.run_id,
        first.wrapper.cron,
        first.head_sha,
    )
    assert second.work_item_key == first.work_item_key
    other = work_item_key(_repository(record), _source(record), ASSERTION + " (other)")
    assert other != first.work_item_key


def test_already_fixed_by_a_newer_green_head_that_is_ahead() -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    result, replay = _resolve(record)
    assert _reason(result) == "already_fixed"
    assert COMPARE in replay.paths()


def test_a_newer_head_that_is_not_ahead_still_admits() -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    _exchange(record, COMPARE)["json"]["status"] = "diverged"  # edit
    result, _ = _resolve(record)
    assert isinstance(result, tuple) and len(result) == 1


def test_a_newer_head_with_a_red_test_step_still_admits() -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    for exchange in record["exchanges"]:
        if exchange["url"].startswith("/actions/runs/47067433518/attempts/1/jobs"):
            for job in exchange["json"]["jobs"]:
                if job["name"] == record["source"]["job"]:
                    _step(job, "Unit tests (vitest)")["conclusion"] = "failure"  # edit
                    job["conclusion"] = "failure"
    result, _ = _resolve(record)
    assert isinstance(result, tuple) and len(result) == 1


def test_already_fixed_is_public_for_recheck_after_admission() -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    after = datetime(2026, 12, 3, 6, 37, 8, tzinfo=UTC)
    fixed, _ = _run(
        record,
        lambda runs: runs.already_fixed(
            _source(record), target_ref="main", head_sha=CHILD_HEAD, after=after
        ),
    )
    assert fixed is True
    later = datetime(2026, 12, 3, 9, 0, tzinfo=UTC)
    fixed, _ = _run(
        record,
        lambda runs: runs.already_fixed(
            _source(record), target_ref="main", head_sha=CHILD_HEAD, after=later
        ),
    )
    assert fixed is False


# Pending and retryable reads.


def test_pending_while_the_wrapper_run_is_in_progress() -> None:
    record = _load("case1-main-nightly")
    _exchange(record, "/actions/runs/47051389100")["json"]["status"] = "in_progress"  # edit
    _wrapper_job(record, "Verify scheduled kind CI")["status"] = "in_progress"
    with pytest.raises(ScheduledRunPending):
        _resolve(record)


def test_a_completed_wrapper_with_an_unfinished_verify_job_is_unresolved() -> None:
    record = _red()
    _wrapper_job(record, "Verify scheduled kind CI")["status"] = "in_progress"  # edit
    assert _reason(_resolve(record)[0]) == "unresolved"


def test_a_known_unselected_cron_survives_a_failed_child_read() -> None:
    record = _load("case2-next-nightly")
    child = _exchange(record, "/actions/runs/47078915942")
    child.pop("json")
    child["status"] = 502  # edit: the child read fails
    result, _ = _resolve(record, wrapper=47078892120)
    assert _reason(result) == "cron_not_selected"


@pytest.mark.parametrize("status", [404, 429, 503])
def test_a_retryable_annotations_read_raises_unavailable(status: int) -> None:
    record = _red()
    annotations = _exchange(record, ANNOTATIONS)
    annotations.pop("json")
    annotations["status"] = status  # edit
    with pytest.raises(ScheduledRunUnavailable):
        _resolve(record)


def test_a_retryable_already_fixed_read_raises_unavailable() -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    compare = _exchange(record, COMPARE)
    compare.pop("json")
    compare["status"] = 502  # edit
    with pytest.raises(ScheduledRunUnavailable):
        _resolve(record)


def _fixed_listing_edit(record: dict[str, Any], edit: Any) -> None:
    exchange = next(e for e in record["exchanges"] if e["url"].startswith(FIXED_RUNS))
    edit(exchange)


def _malformed_json(exchange: dict[str, Any]) -> None:
    exchange.pop("json", None)
    exchange["text"] = "{not json"


def _missing_workflow_runs(exchange: dict[str, Any]) -> None:
    exchange["json"] = {"total_count": 0}


def _empty_entry(exchange: dict[str, Any]) -> None:
    exchange["json"]["workflow_runs"] = [{}]


def _non_dict_entry(exchange: dict[str, Any]) -> None:
    exchange["json"]["workflow_runs"].append("run")


def _wrongly_typed_field(exchange: dict[str, Any]) -> None:
    exchange["json"]["workflow_runs"][0]["run_attempt"] = "1"


@pytest.mark.parametrize(
    "edit",
    [
        _malformed_json,
        _missing_workflow_runs,
        _empty_entry,
        _non_dict_entry,
        _wrongly_typed_field,
    ],
)
def test_unreadable_freshness_listing_never_admits(edit: Any) -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    _fixed_listing_edit(record, edit)  # edit
    with pytest.raises(ScheduledRunUnavailable):
        _resolve(record)
    after = datetime(2026, 12, 3, 6, 37, 8, tzinfo=UTC)
    with pytest.raises(ScheduledRunUnavailable):
        _run(
            record,
            lambda runs: runs.already_fixed(
                _source(record), target_ref="main", head_sha=CHILD_HEAD, after=after
            ),
        )


@pytest.mark.parametrize("body", [{}, {"status": 7}, []])
def test_a_compare_without_a_status_never_admits(body: Any) -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    _exchange(record, COMPARE)["json"] = body  # edit
    with pytest.raises(ScheduledRunUnavailable):
        _resolve(record)


@pytest.mark.parametrize("status", ["unknown", ""])
def test_unrecognized_compare_status_defers_admission(status: str) -> None:
    record = _red(fixed_until=GREEN_PUSH_CREATED)
    _exchange(record, COMPARE)["json"]["status"] = status
    with pytest.raises(ScheduledRunUnavailable):
        _resolve(record)


def test_a_readable_empty_freshness_listing_is_false_not_unavailable() -> None:
    record = _red()
    _fixed_listing_edit(record, lambda e: e.update(json={"workflow_runs": []}))
    after = datetime(2026, 12, 3, 6, 37, 8, tzinfo=UTC)
    fixed, _ = _run(
        record,
        lambda runs: runs.already_fixed(
            _source(record), target_ref="main", head_sha=CHILD_HEAD, after=after
        ),
    )
    assert fixed is False


def test_a_log_redirect_off_the_allowed_hosts_is_unresolved() -> None:
    record = _red()
    # Edit: the redirect points at another host; it is never fetched.
    _exchange(record, DISPATCH_LOG)["headers"]["location"] = "https://example.com/job-logs.txt"
    result, replay = _resolve(record)
    assert _reason(result) == "unresolved"
    assert not any(urlsplit(url).hostname == "example.com" for url in replay.requested)


def test_the_signed_log_url_never_gets_a_client_default_credential() -> None:
    record = _load("case1-main-nightly")
    source = _source(record)
    result, replay = _run(
        record,
        lambda runs: runs(source, 47051389100),
        client_headers={"Authorization": "Bearer client-default", "Cookie": "a=b"},
    )
    assert _reason(result) == "job_not_failed"
    log_host = "productionresultssa16.blob.core.windows.net"
    assert sum(urlsplit(url).hostname == log_host for url in replay.requested) == 2


def test_judge_is_pure_over_a_hand_built_observation() -> None:
    record = _load("case1-main-nightly")
    observation = ScheduledObservation(wrapper_run_id=1)
    assert _reason(judge(_source(record), _repository(record), observation)) == "unresolved"


# Pilot scope, the empty-result rule, attempt 1 and key derivation.


@pytest.mark.parametrize(
    "changes",
    [
        {"target_ref": "next"},
        {"job": "API (lint + pytest)"},
        {"test_step": "Run tests"},
    ],
)
def test_a_source_outside_the_pilot_never_admits(changes: dict[str, str]) -> None:
    record = _red()
    # Edit: the dispatch step says the selected cron built a next child.
    _edit_log(
        record,
        DISPATCH_LOG,
        _replace_line("Z   TARGET_REF: main", "Z   TARGET_REF: next"),
    )
    result, _ = _resolve(record, _source(record, **changes))
    assert isinstance(result, ScheduledExclusion)
    assert result.reason == "unresolved"
    # The same red evidence admits for the pilot source on main.
    assert isinstance(_resolve(_red())[0], tuple)


def test_the_resolver_never_returns_an_empty_tuple(monkeypatch: pytest.MonkeyPatch) -> None:
    # No recording yields an empty admission set (judge returns a tuple only
    # from a non-empty title list), so the guard is asserted through the
    # production adapter with judge forced to the empty case.
    monkeypatch.setattr(
        "curie_api.forges.github.scheduled_runs.judge", lambda *_args, **_kwargs: ()
    )
    result, _ = _resolve(_red())
    assert isinstance(result, ScheduledExclusion)
    assert result.reason == "unresolved"
    assert result.wrapper_run_id == 47051389100


def test_an_admission_is_only_built_from_wrapper_attempt_1() -> None:
    record = _red()
    observation, _ = _observe(record)
    source, repository = _source(record), _repository(record)
    admitted = judge(source, repository, observation)
    assert isinstance(admitted, tuple)
    assert admitted[0].wrapper.attempt == 1
    for attempt in (2, 3):
        rerun = dataclasses.replace(observation, wrapper_attempt=attempt)
        assert _reason(judge(source, repository, rerun)) == "wrapper_rerun"


def test_the_key_depends_only_on_the_logical_failure() -> None:
    record = _red()
    observation, _ = _observe(record)
    source, repository = _source(record), _repository(record)
    (first,) = judge(source, repository, observation)  # type: ignore[misc]
    # Vary the wrapper run id and the child head; the cron must stay selected, so
    # the cron's own independence is covered by the recorded rerun above.
    varied = dataclasses.replace(
        observation, wrapper_run_id=47006673748, child_head_sha="b" * 40, child_run_id=1
    )
    (second,) = judge(source, repository, varied)  # type: ignore[misc]
    assert (second.wrapper.run_id, second.child.run_id, second.head_sha) != (
        first.wrapper.run_id,
        first.child.run_id,
        first.head_sha,
    )
    assert second.work_item_key == first.work_item_key
    other = dataclasses.replace(
        observation,
        failure_annotations=(FailureAnnotation(ASSERTION + " (other)", "AssertionError: x", None),),
    )
    (third,) = judge(source, repository, other)  # type: ignore[misc]
    assert third.work_item_key != first.work_item_key


# Listing completed schedule runs.


def test_completed_schedule_runs_since_oldest_first() -> None:
    record = _load("main-newer-runs")
    since = datetime(2026, 12, 3, 6, 36, 56, tzinfo=UTC)  # wrapper 47051389100 created_at
    ids, replay = _run(
        record,
        lambda runs: runs.completed_schedule_runs(
            _source(_load("case1-main-nightly")), since=since
        ),
    )
    assert ids == [47051389100, 47078892120, 47106320871, 47173587405, 47240152804]
    assert len(replay.requested) == 1


def test_completed_schedule_runs_reads_page_2() -> None:
    record = _load("main-newer-runs")
    page1 = _exchange(
        record,
        "/actions/workflows/364994617/runs?event=schedule&status=completed&per_page=50&page=1",
    )
    oldest = page1["json"]["workflow_runs"][-1]
    # Edit: page 2 holds one more eligible run (the oldest on page 1, one minute
    # earlier and renumbered) and one run older than `since`.
    earlier = {**oldest, "id": 45300000001, "created_at": "2026-11-24T06:00:00Z"}
    older = {**oldest, "id": 45300000000, "created_at": "2026-11-23T06:00:00Z"}
    record["exchanges"].append(
        {
            "method": "GET",
            "url": page1["url"].replace("page=1", "page=2"),
            "status": 200,
            "json": {"total_count": 52, "workflow_runs": [earlier, older]},
        }
    )
    since = datetime(2026, 11, 24, 0, 0, tzinfo=UTC)
    ids, replay = _run(
        record,
        lambda runs: runs.completed_schedule_runs(
            _source(_load("case1-main-nightly")), since=since
        ),
    )
    assert ids[0] == 45300000001
    assert 45300000000 not in ids
    assert ids[-1] == 47240152804
    assert len(replay.requested) == 2
