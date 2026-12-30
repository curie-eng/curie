"""Resolve one scheduled nightly wrapper run into a factory signal or an exclusion.

The nightly is a scheduled wrapper workflow that dispatches the CI workflow (the
child) and polls it. Nothing on the child links back to the wrapper, and dispatch
inputs cannot be read from the Runs API, so the facts come from what the real
wrapper emits today: the step env echo in its job logs, the Runs and Jobs APIs and
the child's check-run annotations. Observation reads everything it can and keeps
every fact; a pure `judge` then maps the facts to admissions or one exclusion.

Admission predicates, checked in this order (the first that holds decides):

1. The wrapper run must be readable and belong to the bound repository and the
   configured wrapper workflow (repository id and workflow id); otherwise
   ``unresolved``, never an admission.
2. ``not_scheduled`` unless the wrapper's event is ``schedule``.
3. ``wrapper_rerun`` unless the wrapper's run attempt is 1.
4. ``unresolved`` unless SCHEDULE and TARGET_REF are known from the dispatch job
   log. A key is known only when every env echo of it in that job's log carries
   the same non-empty value; script lines never count.
5. ``cron_not_selected`` unless SCHEDULE equals the configured cron verbatim.
6. NIGHTLY from the dispatch job log: unknown is ``unresolved``; anything but
   ``true`` is ``cron_not_selected``.
7. ``wrong_branch`` unless TARGET_REF equals the configured target ref.
8. ``no_child`` when the dispatch job concluded ``failure`` (the dispatch call
   failed), whatever the verify job shows.
9. ``unresolved`` unless CI_RUN_ID, a positive integer from the verify job log,
   is known. A skipped or cancelled verify job without one is unresolved.
10. ``no_child`` unless the child run is confirmed through the Runs API: the
    configured child workflow, event ``workflow_dispatch``, actor the Actions bot
    (``github-actions[bot]``, type ``Bot``), head branch equal to TARGET_REF, the
    bound repository, and created inside the dispatch job's time window
    (inclusive). Branch and head SHA come from the child, never the wrapper.
11. ``unresolved`` when later evidence is missing or inconsistent: the child's
    attempt 1 jobs (paged at 30; never ``filter=latest``), exactly one job named
    as configured, completed, on the child's head.
12. ``job_not_failed`` unless that job concluded ``failure``.
13. ``failed_before_tests`` unless the configured test step concluded ``failure``
    and every earlier step concluded ``success`` or ``skipped``.
14. ``too_many_failures`` when the job's check run (check run id equals job id)
    carries 10 or more failure-level annotations, counting the untitled runner
    annotation and duplicates. GitHub keeps at most 10 error annotations per step.
15. ``no_assertion`` when, after dropping empty titles, no failure annotation is
    left, or any one left is not an assertion. An assertion's title contains
    `` > `` and is not ``Unhandled error``, and its API ``message`` starts with
    ``AssertionError``. Vitest's GitHub Actions reporter titles a failed test
    ``<file> > <suite> > <test>``, a failed file with the bare path, a failed
    suite ``<file> > <suite>`` and an unhandled error ``Unhandled error``. The
    title is the assertion identity. Log text is never parsed for assertions.
16. ``already_fixed`` when the newest completed child-workflow run on TARGET_REF
    created after the child, at a different head, has a head ahead of the child
    head (compare status ``ahead``) and its configured job and test step both
    concluded ``success``.
17. Otherwise one admission per distinct assertion title, in annotation order.

A read GitHub could not answer (transport error, 401, 403, 404, 429 or 5xx: a
403 or 404 can hide a missing permission) is retryable. Calling the resolver
raises `ScheduledRunUnavailable` for it, unless a rule above decided from facts
read before the failure (for example a known unselected cron). ``unresolved`` is
only for definitive missing or inconsistent evidence. `ScheduledRunPending` is
raised while the wrapper run itself is not completed.

The wrapper's attempt 1 jobs and the child's attempt 1 jobs are always read,
whatever attempt is current. The wrapper's tracking issue is never read.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Literal
from urllib.parse import quote, urlsplit

import httpx

from curie_api.config import ScheduledPilot
from curie_api.factory_autonomy import (
    ChildRun,
    ExclusionReason,
    FailingTest,
    FullNightly,
    ScheduledAdmission,
    ScheduledDispatchRefused,
    ScheduledDispatchUnsent,
    ScheduledExclusion,
    ScheduledRunPending,
    ScheduledRunUnavailable,
    ScheduledSource,
    Verification,
    WrapperRun,
)
from curie_api.forges.types import RepositoryRef
from curie_api.github_review_events import FeedbackIgnored

from .scheduled_test_evidence import assertion_file, file_counts, unchanged_test_inputs
from .transport import classify_github_403, get_github_json, github_headers, parse_time

ACTIONS_BOT_LOGIN = "github-actions[bot]"
# A dispatch answer in this range is GitHub's definite refusal, except a
# request timeout and a rate limit, which can succeed when sent again.
_TRANSIENT_CLIENT_ERRORS = frozenset({408, 429})


def _dispatch_refused(response: httpx.Response) -> bool:
    """Whether GitHub definitely refused the dispatch, not merely throttled it.

    GitHub signals an exhausted primary budget as a 403 with
    ``x-ratelimit-remaining: 0`` and a secondary limit as a 403 or 429 with
    ``retry-after``. An edge/WAF 403 with neither a request id nor a JSON
    ``message`` is also transient. All of those stay ambiguous.
    """

    if not 400 <= response.status_code < 500 or response.status_code in _TRANSIENT_CLIENT_ERRORS:
        return False
    if response.status_code == 403:
        return classify_github_403(response).reason == "github_forbidden"
    return (
        response.headers.get("x-ratelimit-remaining") != "0"
        and "retry-after" not in response.headers
    )


WORK_ITEM_KEY_PREFIX = "scheduled-ci:v1:"
UNHANDLED_ERROR_TITLE = "Unhandled error"

# The jobs listing of a large run answers 502 at per_page=100; 30 works.
JOBS_PAGE = 30
MAX_JOB_PAGES = 20
ANNOTATIONS_PAGE = 100
MAX_ANNOTATION_PAGES = 10
FIXED_RUNS_PAGE = 20
SCHEDULE_RUNS_PAGE = 50
MAX_SCHEDULE_RUN_PAGES = 10
JOB_LOG_MAX_BYTES = 4 * 1024 * 1024
# GitHub keeps at most 10 error annotations per step; reaching the cap means
# the failure set may be truncated.
MAX_FAILURE_ANNOTATIONS = 10
_LOG_REDIRECTS = frozenset({302, 303})
_LOG_HOST_SUFFIXES = (".blob.core.windows.net", ".actions.githubusercontent.com")
_RETRYABLE_STATUSES = frozenset({401, 403, 404, 429})
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ")
_ENV_ENTRY = re.compile(r"  ([A-Z_][A-Z0-9_]*): (.*)")
_RUN_ID = re.compile(r"[1-9][0-9]{0,19}")
_SHA = re.compile(r"[0-9a-f]{40}")
_FAILED_JOB_CONCLUSIONS = frozenset(
    {"failure", "cancelled", "timed_out", "startup_failure", "action_required", "stale"}
)
_JOB_CONCLUSIONS = _FAILED_JOB_CONCLUSIONS | {"success", "skipped", "neutral"}

type ObservationStep = Literal[
    "wrapper_run",
    "wrapper_jobs",
    "dispatch_log",
    "dispatch",
    "verify_log",
    "child_run",
    "child_jobs",
    "annotations",
    "already_fixed",
    "repair_nightly",
    "repair_job",
    "repair_test_log",
    "base_test_log",
    "repair_compare",
]


@dataclass(frozen=True)
class StepFact:
    number: int
    name: str
    conclusion: str | None


@dataclass(frozen=True)
class FailureAnnotation:
    """One failure-level annotation; ``title`` is stripped and may be empty."""

    title: str
    message: str
    path: str | None

    @property
    def is_assertion(self) -> bool:
        return (
            " > " in self.title
            and self.title != UNHANDLED_ERROR_TITLE
            and self.message.startswith("AssertionError")
        )


@dataclass(frozen=True)
class NightlyRun:
    evidence: FullNightly
    required_job: dict[str, Any] | None


@dataclass(frozen=True)
class ScheduledObservation:
    """Every fact read about one wrapper run. None means not reached or unknown.

    ``stop_step`` and ``stop_reason`` name the read that stopped observation;
    ``stop_retryable`` is True when GitHub did not answer it (no evidence either
    way) and False when the evidence was missing, inconsistent or refused.
    """

    wrapper_run_id: int
    stop_step: ObservationStep | None = None
    stop_reason: str | None = None
    stop_retryable: bool = False
    wrapper_matches: bool | None = None
    event: str | None = None
    wrapper_attempt: int | None = None
    wrapper_status: str | None = None
    wrapper_head_sha: str | None = None
    dispatch_job_id: int | None = None
    dispatch_conclusion: str | None = None
    dispatch_started_at: datetime | None = None
    dispatch_completed_at: datetime | None = None
    verify_job_id: int | None = None
    verify_status: str | None = None
    verify_conclusion: str | None = None
    cron: str | None = None
    target_ref: str | None = None
    nightly: str | None = None
    child_run_id: int | None = None
    child_confirmed: bool | None = None
    child_attempt_read: int = 1
    child_run_attempt: int | None = None
    child_head_sha: str | None = None
    child_head_branch: str | None = None
    child_created_at: datetime | None = None
    job_id: int | None = None
    job_status: str | None = None
    job_conclusion: str | None = None
    job_head_sha: str | None = None
    steps: tuple[StepFact, ...] | None = None
    failure_annotations: tuple[FailureAnnotation, ...] | None = None
    already_fixed: bool | None = None

    @property
    def titles(self) -> tuple[str, ...] | None:
        """Titled failure annotations in order, duplicates kept."""

        if self.failure_annotations is None:
            return None
        return tuple(a.title for a in self.failure_annotations if a.title)


class _Stop(Exception):
    def __init__(self, step: ObservationStep, reason: str, *, retryable: bool = False) -> None:
        super().__init__(f"{step}: {reason}")
        self.step = step
        self.reason = reason
        self.retryable = retryable


class _ReadFailed(Exception):
    def __init__(self, reason: str, *, retryable: bool) -> None:
        super().__init__(reason)
        self.reason = reason
        self.retryable = retryable


def _status_failure(status: int) -> _ReadFailed:
    return _ReadFailed(f"http_{status}", retryable=status in _RETRYABLE_STATUSES or status >= 500)


def env_echo(log: str) -> dict[str, str | None]:
    """The step env echo entries of one job log; None marks an ambiguous key.

    Only ``KEY: value`` lines inside an ``env:`` block of a ``##[group]Run``
    group count. Script lines carry an ESC prefix and never match. A key whose
    occurrences disagree, or whose value continues on another line, is None.
    """

    seen: dict[str, str | None] = {}
    in_group = False
    block: list[tuple[str, str | None]] | None = None
    for raw in log.removeprefix("﻿").split("\n"):
        line = raw.removesuffix("\r")
        stamp = _TIMESTAMP.match(line)
        text = line[stamp.end() :] if stamp else None
        if text is not None and text.startswith("##[group]"):
            # A new group abandons an unterminated one.
            in_group = text.startswith("##[group]Run ")
            block = None
            continue
        if text == "##[endgroup]":
            for key, value in block or ():
                if key in seen and seen[key] != value:
                    seen[key] = None
                else:
                    seen.setdefault(key, value)
            in_group = False
            block = None
            continue
        if not in_group:
            continue
        if block is None:
            if text == "env:":
                block = []
            continue
        entry = _ENV_ENTRY.fullmatch(text) if text is not None else None
        if entry is not None:
            block.append((entry.group(1), entry.group(2)))
        elif block:
            # A continuation line: the previous value spans lines.
            block[-1] = (block[-1][0], None)
    return seen


def _known(values: Mapping[str, str | None], key: str) -> str | None:
    value = values.get(key)
    return value if value else None


def work_item_key(repository: RepositoryRef, source: ScheduledSource, assertion: str) -> str:
    """The logical item key: never the cron, the wrapper run or a head SHA."""

    identity = json.dumps(
        [
            repository.kind,
            repository.host,
            repository.project_id,
            source.child_workflow_id,
            source.target_ref,
            source.job,
            assertion,
        ],
        separators=(",", ":"),
    )
    return WORK_ITEM_KEY_PREFIX + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def failed_at_test_step(steps: tuple[StepFact, ...], test_step: str) -> bool:
    """The test step is the one that failed, and every earlier step passed or skipped."""

    matches = [step for step in steps if step.name == test_step]
    if len(matches) != 1 or matches[0].conclusion != "failure":
        return False
    number = matches[0].number
    return all(step.conclusion in {"success", "skipped"} for step in steps if step.number < number)


def _assertions(annotations: tuple[FailureAnnotation, ...]) -> tuple[str, ...] | None:
    """Assertion titles when every titled failure is an assertion, else None."""

    titled = [a for a in annotations if a.title]
    if not titled or not all(a.is_assertion for a in titled):
        return None
    return tuple(a.title for a in titled)


def judge(
    source: ScheduledSource,
    repository: RepositoryRef,
    observation: ScheduledObservation,
    pilot: ScheduledPilot,
) -> tuple[ScheduledAdmission, ...] | ScheduledExclusion:
    """Map observed facts to admissions or exactly one exclusion (module docstring)."""

    obs = observation

    def exclude(reason: ExclusionReason) -> ScheduledExclusion:
        return ScheduledExclusion(
            repository=repository, wrapper_run_id=obs.wrapper_run_id, reason=reason
        )

    if (source.target_ref, source.job, source.test_step) != (
        pilot.target_ref,
        pilot.job,
        pilot.test_step,
    ):
        return exclude("unresolved")
    if (
        source.workflow.repository != repository
        or obs.wrapper_matches is not True
        or obs.event is None
        or obs.wrapper_attempt is None
    ):
        return exclude("unresolved")
    if obs.event != "schedule":
        return exclude("not_scheduled")
    if obs.wrapper_attempt != 1:
        return exclude("wrapper_rerun")
    if obs.cron is None or obs.target_ref is None:
        return exclude("unresolved")
    if obs.cron != source.cron:
        return exclude("cron_not_selected")
    if obs.nightly is None:
        return exclude("unresolved")
    if obs.nightly != "true":
        return exclude("cron_not_selected")
    if obs.target_ref != source.target_ref:
        return exclude("wrong_branch")
    if obs.dispatch_conclusion == "failure":
        return exclude("no_child")
    if obs.child_run_id is None:
        return exclude("unresolved")
    if obs.child_confirmed is False:
        return exclude("no_child")
    if (
        obs.stop_step is not None
        or obs.child_confirmed is not True
        or obs.child_head_sha is None
        or obs.job_id is None
        or obs.job_status != "completed"
        or obs.steps is None
    ):
        return exclude("unresolved")
    if obs.job_conclusion != "failure":
        return exclude("job_not_failed")
    if not failed_at_test_step(obs.steps, source.test_step):
        return exclude("failed_before_tests")
    if obs.failure_annotations is None:
        return exclude("unresolved")
    if len(obs.failure_annotations) >= MAX_FAILURE_ANNOTATIONS:
        return exclude("too_many_failures")
    titles = _assertions(obs.failure_annotations)
    if titles is None:
        return exclude("no_assertion")
    if obs.already_fixed is None:
        return exclude("unresolved")
    if obs.already_fixed:
        return exclude("already_fixed")
    wrapper = WrapperRun(
        workflow_id=source.workflow.workflow_id,
        run_id=obs.wrapper_run_id,
        attempt=1,
        cron=obs.cron,
    )
    child = ChildRun(workflow_id=source.child_workflow_id, run_id=obs.child_run_id, attempt=1)
    return tuple(
        ScheduledAdmission(
            repository=repository,
            wrapper=wrapper,
            target_ref=obs.target_ref,
            child=child,
            head_sha=obs.child_head_sha,
            failing_test=FailingTest(job=source.job, assertion=title),
            work_item_key=work_item_key(repository, source, title),
        )
        for title in dict.fromkeys(titles)
    )


def _int(value: Any) -> int | None:
    return value if type(value) is int else None


def _str(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _repository_id(run: Mapping[str, Any]) -> int | None:
    repo = run.get("repository")
    return _int(repo.get("id")) if isinstance(repo, dict) else None


def _log_location_allowed(location: str) -> bool:
    try:
        parts = urlsplit(location)
        port = parts.port
    except ValueError:
        return False
    host = parts.hostname or ""
    return (
        parts.scheme == "https"
        and parts.username is None
        and parts.password is None
        and port in {None, 443}
        and any(host.endswith(s) and len(host) > len(s) for s in _LOG_HOST_SUFFIXES)
    )


def _steps(job: Mapping[str, Any]) -> tuple[StepFact, ...] | None:
    raw = job.get("steps")
    if not isinstance(raw, list):
        return None
    steps: list[StepFact] = []
    for item in raw:
        if not isinstance(item, dict):
            return None
        number, name = _int(item.get("number")), _str(item.get("name"))
        if number is None or name is None:
            return None
        steps.append(StepFact(number=number, name=name, conclusion=_str(item.get("conclusion"))))
    return tuple(steps)


def _one_job(jobs: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    found = [job for job in jobs if job.get("name") == name]
    return found[0] if len(found) == 1 else None


def _job_is_current(job: dict[str, Any], run_id: int, attempt: int, head_sha: str) -> bool:
    return (
        _int(job.get("run_id")) == run_id
        and _int(job.get("run_attempt")) == attempt
        and job.get("head_sha") == head_sha
        and job.get("status") == "completed"
    )


class GitHubScheduledRuns:
    """The production `ResolveScheduledRun` over GitHub's REST API."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        api: str,
        token: str,
        repository: RepositoryRef,
        pilot: ScheduledPilot,
    ) -> None:
        owner, slash, name = repository.path.partition("/")
        if not slash or not owner or not name or "/" in name:
            raise ValueError("repository.path must be owner/name")
        self._client = client
        self._pilot = pilot
        self._token = token
        self._repository = repository
        self._repository_id = int(repository.project_id)
        self._api = api.rstrip("/")
        self._repo = f"{quote(owner, safe='')}/{quote(name, safe='')}"
        self._base = f"{self._api}/repos/{self._repo}"

    async def read_repair_job(
        self, source: ScheduledSource, pull_number: int, branch: str, head_sha: str
    ) -> bool:
        if source.workflow.repository != self._repository or not _SHA.fullmatch(head_sha):
            return False
        try:
            body = await self._json(
                "repair_job",
                f"/actions/workflows/{source.child_workflow_id}/runs",
                {"event": "pull_request", "branch": branch, "head_sha": head_sha, "per_page": 30},
            )
            runs = body.get("workflow_runs")
            if (
                not isinstance(runs, list)
                or len(runs) != _int(body.get("total_count"))
                or not all(isinstance(run, dict) for run in runs)
            ):
                return False
            candidates: list[tuple[datetime, int, int]] = []
            for run in runs:
                pulls = run.get("pull_requests")
                if (
                    run.get("event") != "pull_request"
                    or _int(run.get("workflow_id")) != source.child_workflow_id
                    or _repository_id(run) != self._repository_id
                    or run.get("head_sha") != head_sha
                    or run.get("head_branch") != branch
                    or not isinstance(pulls, list)
                    or not any(
                        isinstance(pull, dict) and pull.get("number") == pull_number
                        for pull in pulls
                    )
                ):
                    continue
                created = parse_time(run.get("created_at"))
                run_id, attempt = _int(run.get("id")), _int(run.get("run_attempt"))
                if (
                    created is None
                    or run_id is None
                    or run_id <= 0
                    or attempt is None
                    or attempt < 1
                ):
                    return False
                candidates.append((created, run_id, attempt))
            if not candidates:
                return False
            _, run_id, attempt = max(candidates)
            jobs = await self._attempt_jobs("repair_job", run_id, attempt)
        except _Stop as stop:
            raise ScheduledRunUnavailable(stop.reason) from None
        job = _one_job(jobs, source.job)
        if (
            job is None
            or not _job_is_current(job, run_id, attempt, head_sha)
            or job.get("conclusion") != "success"
        ):
            return False
        job_id, steps = _int(job.get("id")), _steps(job)
        tests = [step.conclusion for step in steps or () if step.name == source.test_step]
        return job_id is not None and job_id > 0 and tests == ["success"]

    async def dispatch_nightly(
        self,
        source: ScheduledSource,
        branch: str,
        head_sha: str,
        *,
        claim: Callable[[], Awaitable[bool]],
    ) -> int | None:
        if source.workflow.repository != self._repository or not _SHA.fullmatch(head_sha):
            return None
        try:
            ref = await self._json("repair_nightly", f"/branches/{quote(branch, safe='')}")
            commit = ref.get("commit")
            if not isinstance(commit, dict) or commit.get("sha") != head_sha:
                return None
            if not await claim():
                return None
            # Admission requires the wrapper's NIGHTLY=true. GitHub can move
            # the branch between this read and dispatch, so verify the run SHA.
            response = await self._client.post(
                f"{self._base}/actions/workflows/{source.child_workflow_id}/dispatches",
                headers=github_headers(self._token),
                json={"ref": branch, "inputs": {"nightly": "true"}, "return_run_details": True},
                follow_redirects=False,
            )
            body = response.json() if response.status_code == 200 else None
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            raise ScheduledDispatchUnsent from None
        except (_Stop, httpx.HTTPError, ValueError):
            raise ScheduledRunUnavailable("nightly_dispatch_unconfirmed") from None
        if _dispatch_refused(response):
            raise ScheduledDispatchRefused

        run_id = _int(body.get("workflow_run_id")) if isinstance(body, dict) else None
        if run_id is None or run_id <= 0:
            raise ScheduledRunUnavailable("nightly_dispatch_unconfirmed")
        return run_id

    async def unconfirmed_dispatch_run_ids(
        self, workflow_id: int, branch: str, head_sha: str, candidates: frozenset[int]
    ) -> frozenset[int]:
        if len(candidates) > 30:
            raise ScheduledRunUnavailable("nightly_dispatch_listing_incomplete")
        ids: set[int] = set()
        for run_id in sorted(candidates):
            try:
                run = await self._json("repair_nightly", f"/actions/runs/{run_id}")
            except _Stop as stop:
                raise ScheduledRunUnavailable(stop.reason) from None
            workflow = _int(run.get("workflow_id"))
            event = _str(run.get("event"))
            if (
                _int(run.get("id")) != run_id
                or _repository_id(run) != self._repository_id
                or run.get("head_sha") != head_sha
                or workflow is None
                or event is None
            ):
                raise ScheduledRunUnavailable("nightly_dispatch_run_unbound")
            if workflow == workflow_id and event == "workflow_dispatch":
                if run.get("head_branch") != branch:
                    raise ScheduledRunUnavailable("nightly_dispatch_run_unbound")
                ids.add(run_id)
        return frozenset(ids)

    async def read_full_nightly(
        self, source: ScheduledSource, run_id: int, branch: str, head_sha: str
    ) -> NightlyRun | None:
        if source.workflow.repository != self._repository or not _SHA.fullmatch(head_sha):
            return None
        try:
            run = await self._json("repair_nightly", f"/actions/runs/{run_id}")
            attempt = _int(run.get("run_attempt"))
            conclusion = _str(run.get("conclusion"))
            if (
                _int(run.get("id")) != run_id
                or _int(run.get("workflow_id")) != source.child_workflow_id
                or _repository_id(run) != self._repository_id
                or run.get("event") != "workflow_dispatch"
                or run.get("head_sha") != head_sha
                or run.get("head_branch") != branch
                or attempt is None
                or attempt < 1
                or run.get("status") != "completed"
                or conclusion not in _JOB_CONCLUSIONS
            ):
                return None
            jobs = await self._attempt_jobs("repair_nightly", run_id, attempt)
        except _Stop as stop:
            raise ScheduledRunUnavailable(stop.reason) from None
        if any(
            not _job_is_current(job, run_id, attempt, head_sha)
            or _str(job.get("conclusion")) not in _JOB_CONCLUSIONS
            or not _str(job.get("name"))
            for job in jobs
        ):
            return None
        required = _one_job(jobs, source.job)
        required_result: Literal["success", "failure", "skipped", "missing"] = "missing"
        if required is not None:
            required_conclusion = required.get("conclusion")
            if required_conclusion == "success" or required_conclusion == "skipped":
                required_result = required_conclusion
            else:
                required_result = "failure"
        result: Literal["success", "failure", "incomplete"] = "incomplete"
        if conclusion == "success":
            result = "success"
        elif conclusion == "failure":
            result = "failure"
        evidence = FullNightly(
            workflow_id=source.child_workflow_id,
            run_id=run_id,
            attempt=attempt,
            head_sha=head_sha,
            origin="factory_dispatch",
            conclusion=result,
            required_job=required_result,
            failed_jobs=tuple(
                sorted(
                    {
                        job["name"]
                        for job in jobs
                        if job["name"] != source.job
                        and job["conclusion"] in _FAILED_JOB_CONCLUSIONS
                    }
                )
            ),
        )
        return NightlyRun(evidence, required)

    async def observe_repair(
        self,
        source: ScheduledSource,
        admission: ScheduledAdmission,
        run_id: int,
        branch: str,
        head_sha: str,
    ) -> tuple[Verification | None, str | None]:
        nightly = await self.read_full_nightly(source, run_id, branch, head_sha)
        if nightly is None:
            return None, "nightly_run_unconfirmed"
        job = nightly.required_job
        job_id = _int(job.get("id")) if job is not None else None
        if job is None or job_id is None or job_id <= 0:
            return None, "nightly_required_job_missing"
        evidence = nightly.evidence
        try:
            state, reason = await self._observe_assertion(
                source, admission, job_id=job_id, job=job, head_sha=head_sha
            )
        except _Stop as stop:
            if stop.retryable:
                raise ScheduledRunUnavailable(f"{stop.step}_{stop.reason}") from None
            state, reason = "unverified", f"{stop.step}_{stop.reason}"
        return Verification(head_sha, run_id, job_id, evidence.attempt, state, evidence), reason

    async def _observe_assertion(
        self,
        source: ScheduledSource,
        admission: ScheduledAdmission,
        *,
        job_id: int,
        job: dict[str, Any],
        head_sha: str,
    ) -> tuple[Literal["passed", "failed", "unverified"], str | None]:
        if (
            admission.repository != self._repository
            or admission.child.workflow_id != source.child_workflow_id
            or admission.failing_test.job != source.job
            or not _SHA.fullmatch(admission.head_sha)
        ):
            return "unverified", "admitted_test_mismatch"
        title = admission.failing_test.assertion
        steps = _steps(job)
        if job.get("conclusion") == "failure" and steps is not None:
            if failed_at_test_step(steps, source.test_step):
                annotations = await self._failure_annotations(job_id)
                if any(annotation.title == title for annotation in annotations):
                    return "failed", "original_assertion_failed"
            return "unverified", "nightly_failed_without_admitted_assertion"
        if job.get("conclusion") != "success" or [
            step.conclusion for step in steps or () if step.name == source.test_step
        ] != ["success"]:
            return "unverified", "nightly_test_step_unconfirmed"

        file = assertion_file(title)
        if file is None:
            return "unverified", "admitted_assertion_file_unreadable"
        current = file_counts(await self._job_log("repair_test_log", job_id), file)
        if current is None or current.failed:
            return "unverified", "repair_test_file_counts_unconfirmed"

        base_jobs = await self._attempt_jobs("base_test_log", admission.child.run_id, 1)
        base_job = _one_job(base_jobs, source.job)
        base_id = _int(base_job.get("id")) if base_job is not None else None
        if (
            base_job is None
            or base_id is None
            or base_id <= 0
            or not _job_is_current(base_job, admission.child.run_id, 1, admission.head_sha)
            or base_job.get("conclusion") != "failure"
        ):
            return "unverified", "admitted_job_unconfirmed"
        base = file_counts(await self._job_log("base_test_log", base_id), file)
        if base is None or not base.failed:
            return "unverified", "admitted_test_file_counts_unconfirmed"
        if (current.tests, current.skipped, current.todo) != (base.tests, base.skipped, base.todo):
            return "unverified", "test_file_counts_changed"

        compare = await self._json("repair_compare", f"/compare/{admission.head_sha}...{head_sha}")
        unchanged = unchanged_test_inputs(compare, admission.head_sha, file)
        if unchanged is None:
            return "unverified", "test_input_comparison_unconfirmed"
        if not unchanged:
            return "unverified", "test_inputs_changed"
        return "passed", None

    async def __call__(
        self, source: ScheduledSource, wrapper_run_id: int
    ) -> tuple[ScheduledAdmission, ...] | ScheduledExclusion:
        observation = await self.observe(source, wrapper_run_id)
        result = judge(source, self._repository, observation, self._pilot)
        if isinstance(result, tuple) and not result:
            # The contract never returns an empty tuple: no admission needs an exclusion.
            return ScheduledExclusion(
                repository=self._repository, wrapper_run_id=wrapper_run_id, reason="unresolved"
            )
        if (
            observation.stop_retryable
            and isinstance(result, ScheduledExclusion)
            and result.reason == "unresolved"
        ):
            # Facts read before the failed read did not decide: no evidence yet.
            raise ScheduledRunUnavailable(f"{observation.stop_step}: {observation.stop_reason}")
        return result

    async def wrapper_created_at(self, source: ScheduledSource, wrapper_run_id: int) -> datetime:
        """GitHub's ``created_at`` of the wrapper run; retryable when unreadable."""

        try:
            run = await get_github_json(
                self._client,
                api=self._api,
                token=self._token,
                path=f"/repos/{self._repo}/actions/runs/{wrapper_run_id}",
                refusal="scheduled_wrapper_run",
            )
        except FeedbackIgnored:
            raise ScheduledRunUnavailable("wrapper_run_unreadable") from None
        created = parse_time(run.get("created_at"))
        if (
            run.get("id") != wrapper_run_id
            or run.get("workflow_id") != source.workflow.workflow_id
            or created is None
        ):
            raise ScheduledRunUnavailable("wrapper_run_unreadable")
        return created

    async def completed_schedule_runs(
        self, source: ScheduledSource, *, since: datetime
    ) -> list[int]:
        """Completed schedule runs of the wrapper created at or after ``since``, oldest first.

        Pages newest first until a run older than ``since`` or a short page.
        """

        path = f"/actions/workflows/{source.workflow.workflow_id}/runs"
        found: list[tuple[datetime, int]] = []
        for page in range(1, MAX_SCHEDULE_RUN_PAGES + 1):
            try:
                body = await self._read_json(
                    path,
                    {
                        "event": "schedule",
                        "status": "completed",
                        "per_page": SCHEDULE_RUNS_PAGE,
                        "page": page,
                    },
                )
            except _ReadFailed as failed:
                raise ScheduledRunUnavailable(f"{path}: {failed.reason}") from None
            runs = body.get("workflow_runs") if isinstance(body, dict) else None
            if not isinstance(runs, list) or not all(isinstance(run, dict) for run in runs):
                raise ScheduledRunUnavailable(f"{path}: malformed_response")
            reached_since = False
            for run in runs:
                run_id, created = _int(run.get("id")), parse_time(run.get("created_at"))
                if run_id is None or created is None:
                    raise ScheduledRunUnavailable(f"{path}: malformed_run")
                if created < since:
                    reached_since = True
                    continue
                if (
                    run.get("workflow_id") == source.workflow.workflow_id
                    and run.get("event") == "schedule"
                    and run.get("status") == "completed"
                ):
                    found.append((created, run_id))
            if reached_since or len(runs) < SCHEDULE_RUNS_PAGE:
                return [run_id for _, run_id in sorted(found)]
        # More runs than the bound since `since`: a partial list could skip one.
        raise ScheduledRunUnavailable(f"{path}: too_many_pages")

    async def already_fixed(
        self, source: ScheduledSource, *, target_ref: str, head_sha: str, after: datetime
    ) -> bool:
        """Whether a newer head on ``target_ref`` is green at the required job and test step.

        The newest completed child-workflow run created after ``after`` at a head
        other than ``head_sha`` decides: its head must be ahead of ``head_sha``
        and its configured job and test step must have concluded ``success``.
        Raises `ScheduledRunUnavailable` when any read fails or returns an
        unreadable shape (the same treatment `completed_schedule_runs` gives
        them); False means a readable listing held no qualifying green run.
        """

        try:
            return await self._already_fixed(source, target_ref, head_sha, after)
        except _ReadFailed as failed:
            raise ScheduledRunUnavailable(failed.reason) from None
        except _Stop as stop:
            raise ScheduledRunUnavailable(stop.reason) from None

    async def _already_fixed(
        self, source: ScheduledSource, target_ref: str, head_sha: str, after: datetime
    ) -> bool:
        listing = await self._read_json(
            f"/actions/workflows/{source.child_workflow_id}/runs",
            {"branch": target_ref, "status": "completed", "per_page": FIXED_RUNS_PAGE},
        )
        runs = listing.get("workflow_runs") if isinstance(listing, dict) else None
        if not isinstance(runs, list):
            raise _Stop("already_fixed", "malformed_response")
        newest: tuple[datetime, int, int, str] | None = None
        for run in runs:
            if not isinstance(run, dict):
                raise _Stop("already_fixed", "malformed_run")
            created = parse_time(run.get("created_at"))
            head = _str(run.get("head_sha"))
            run_id, attempt = _int(run.get("id")), _int(run.get("run_attempt"))
            workflow_id = _int(run.get("workflow_id"))
            branch, status = _str(run.get("head_branch")), _str(run.get("status"))
            repository_id = _repository_id(run)
            # An entry the selection cannot read is not a run that does not
            # qualify: it may be the very fix, so it blocks the decision.
            if (
                created is None
                or head is None
                or not _SHA.fullmatch(head)
                or run_id is None
                or attempt is None
                or workflow_id is None
                or branch is None
                or status is None
                or repository_id is None
            ):
                raise _Stop("already_fixed", "malformed_run")
            if (
                created <= after
                or head == head_sha
                or workflow_id != source.child_workflow_id
                or branch != target_ref
                or status != "completed"
                or repository_id != self._repository_id
            ):
                continue
            if newest is None or created > newest[0]:
                newest = (created, run_id, attempt, head)
        if newest is None:
            return False
        _, run_id, attempt, new_head = newest
        jobs = await self._attempt_jobs("already_fixed", run_id, attempt)
        job = _one_job(jobs, source.job)
        steps = _steps(job) if job is not None else None
        test_steps = [s for s in steps or () if s.name == source.test_step]
        if (
            job is None
            or job.get("conclusion") != "success"
            or len(test_steps) != 1
            or test_steps[0].conclusion != "success"
        ):
            return False
        compare = await self._read_json(
            f"/compare/{quote(head_sha, safe='')}...{quote(new_head, safe='')}", None
        )
        compare_status = compare.get("status") if isinstance(compare, dict) else None
        if not isinstance(compare_status, str) or compare_status not in (
            "ahead", "behind", "diverged", "identical"
        ):
            raise _Stop("already_fixed", "malformed_response")
        return compare_status == "ahead"

    async def observe(self, source: ScheduledSource, wrapper_run_id: int) -> ScheduledObservation:
        """Read every fact in order; stop at the first unreadable or inconsistent step.

        A failed read is recorded, never raised. Raises `ScheduledRunPending`
        only while the wrapper run is not completed.
        """

        holder = [ScheduledObservation(wrapper_run_id=wrapper_run_id)]

        def note(**facts: Any) -> None:
            holder[0] = replace(holder[0], **facts)

        try:
            await self._observe(source, wrapper_run_id, note)
        except _Stop as stop:
            note(stop_step=stop.step, stop_reason=stop.reason, stop_retryable=stop.retryable)
        return holder[0]

    async def _observe(
        self, source: ScheduledSource, wrapper_run_id: int, note: Callable[..., None]
    ) -> None:
        # 1. The wrapper run.
        if source.workflow.repository != self._repository:
            raise _Stop("wrapper_run", "source_repository_mismatch")
        wrapper = await self._json("wrapper_run", f"/actions/runs/{wrapper_run_id}")
        matches = (
            _int(wrapper.get("id")) == wrapper_run_id
            and _int(wrapper.get("workflow_id")) == source.workflow.workflow_id
            and _repository_id(wrapper) == self._repository_id
        )
        note(wrapper_matches=matches)
        if not matches:
            raise _Stop("wrapper_run", "not_the_bound_wrapper")
        status = _str(wrapper.get("status"))
        note(
            event=_str(wrapper.get("event")),
            wrapper_attempt=_int(wrapper.get("run_attempt")),
            wrapper_status=status,
            wrapper_head_sha=_str(wrapper.get("head_sha")),
        )
        if status != "completed":
            raise ScheduledRunPending(wrapper_run_id)

        # 2. The wrapper's attempt 1 jobs.
        jobs = await self._attempt_jobs("wrapper_jobs", wrapper_run_id, 1)
        dispatch = _one_job(jobs, self._pilot.dispatch_job)
        verify = _one_job(jobs, self._pilot.verify_job)
        if dispatch is None or verify is None:
            raise _Stop("wrapper_jobs", "wrapper_jobs_not_found")
        dispatch_id, verify_id = _int(dispatch.get("id")), _int(verify.get("id"))
        if dispatch_id is None or verify_id is None:
            raise _Stop("wrapper_jobs", "malformed_job")
        started = parse_time(dispatch.get("started_at"))
        completed = parse_time(dispatch.get("completed_at"))
        note(
            dispatch_job_id=dispatch_id,
            dispatch_conclusion=_str(dispatch.get("conclusion")),
            dispatch_started_at=started,
            dispatch_completed_at=completed,
            verify_job_id=verify_id,
            verify_status=_str(verify.get("status")),
            verify_conclusion=_str(verify.get("conclusion")),
        )

        # 3. The env echo: SCHEDULE, TARGET_REF and NIGHTLY from the dispatch job,
        # CI_RUN_ID from the verify job.
        dispatch_env = env_echo(await self._job_log("dispatch_log", dispatch_id))
        target_ref = _known(dispatch_env, "TARGET_REF")
        note(
            cron=_known(dispatch_env, "SCHEDULE"),
            target_ref=target_ref,
            nightly=_known(dispatch_env, "NIGHTLY"),
        )
        if dispatch.get("conclusion") == "failure":
            raise _Stop("dispatch", "dispatch_failed")
        if verify.get("status") != "completed":
            raise _Stop("wrapper_jobs", "verify_not_completed")
        if verify.get("conclusion") == "skipped":
            raise _Stop("verify_log", "verify_skipped")
        ci_run_id = _known(env_echo(await self._job_log("verify_log", verify_id)), "CI_RUN_ID")
        if ci_run_id is None or not _RUN_ID.fullmatch(ci_run_id):
            raise _Stop("verify_log", "ci_run_id_unknown")
        child_run_id = int(ci_run_id)
        note(child_run_id=child_run_id)

        # 4. Confirm the child through the Runs API.
        child = await self._json("child_run", f"/actions/runs/{child_run_id}")
        actor = child.get("actor")
        created = parse_time(child.get("created_at"))
        head_sha = _str(child.get("head_sha"))
        attempt = _int(child.get("run_attempt"))
        if (
            not isinstance(actor, dict)
            or created is None
            or head_sha is None
            or not _SHA.fullmatch(head_sha)
            or attempt is None
            or _int(child.get("id")) != child_run_id
        ):
            raise _Stop("child_run", "malformed_child_run")
        note(
            child_run_attempt=attempt,
            child_head_sha=head_sha,
            child_head_branch=_str(child.get("head_branch")),
            child_created_at=created,
        )
        if started is None or completed is None:
            raise _Stop("child_run", "dispatch_window_unknown")
        refusals = [
            name
            for name, holds in (
                ("workflow", child.get("workflow_id") == source.child_workflow_id),
                ("event", child.get("event") == "workflow_dispatch"),
                ("actor", actor.get("login") == ACTIONS_BOT_LOGIN and actor.get("type") == "Bot"),
                ("branch", target_ref is not None and child.get("head_branch") == target_ref),
                ("repository", _repository_id(child) == self._repository_id),
                ("window", started <= created <= completed),
            )
            if not holds
        ]
        if refusals or target_ref is None:
            note(child_confirmed=False)
            raise _Stop("child_run", "child_not_confirmed:" + ",".join(refusals))
        note(child_confirmed=True)

        # 5. The child's attempt 1 jobs.
        child_jobs = await self._attempt_jobs("child_jobs", child_run_id, 1)
        job = _one_job(child_jobs, source.job)
        if job is None:
            raise _Stop("child_jobs", "job_not_found")
        job_id = _int(job.get("id"))
        steps = _steps(job)
        if job_id is None or steps is None:
            raise _Stop("child_jobs", "malformed_job")
        note(
            job_id=job_id,
            job_status=_str(job.get("status")),
            job_conclusion=_str(job.get("conclusion")),
            job_head_sha=_str(job.get("head_sha")),
            steps=steps,
        )
        if (
            job.get("head_sha") != head_sha
            or _int(job.get("run_id")) != child_run_id
            or _int(job.get("run_attempt")) != 1
        ):
            raise _Stop("child_jobs", "job_not_of_child_attempt_1")
        if job.get("status") != "completed":
            raise _Stop("child_jobs", "job_not_completed")
        if job.get("conclusion") != "failure" or not failed_at_test_step(steps, source.test_step):
            return

        # 6. The failure annotations of the job's check run.
        annotations = await self._failure_annotations(job_id)
        note(failure_annotations=annotations)
        if len(annotations) >= MAX_FAILURE_ANNOTATIONS or _assertions(annotations) is None:
            return

        # 7. Whether a newer head already passes.
        try:
            fixed = await self.already_fixed(
                source, target_ref=target_ref, head_sha=head_sha, after=created
            )
        except ScheduledRunUnavailable as unavailable:
            raise _Stop("already_fixed", str(unavailable), retryable=True) from None
        note(already_fixed=fixed)

    async def _failure_annotations(self, job_id: int) -> tuple[FailureAnnotation, ...]:
        found: list[FailureAnnotation] = []
        for page in range(1, MAX_ANNOTATION_PAGES + 1):
            body = await self._json(
                "annotations",
                f"/check-runs/{job_id}/annotations",
                {"per_page": ANNOTATIONS_PAGE, "page": page},
                shape=list,
            )
            for item in body:
                if not isinstance(item, dict):
                    raise _Stop("annotations", "malformed_annotations")
                if item.get("annotation_level") != "failure":
                    continue
                title, message = item.get("title"), item.get("message")
                if (title is not None and not isinstance(title, str)) or (
                    message is not None and not isinstance(message, str)
                ):
                    raise _Stop("annotations", "malformed_annotations")
                found.append(
                    FailureAnnotation(
                        title=(title or "").strip(),
                        message=message or "",
                        path=_str(item.get("path")),
                    )
                )
            if len(body) < ANNOTATIONS_PAGE:
                return tuple(found)
        raise _Stop("annotations", "too_many_annotation_pages")

    async def _attempt_jobs(
        self, step: ObservationStep, run_id: int, attempt: int
    ) -> list[dict[str, Any]]:
        """Every job of one run attempt, paged at 30 until ``total_count`` is reached."""

        jobs: list[dict[str, Any]] = []
        total: int | None = None
        path = f"/actions/runs/{run_id}/attempts/{attempt}/jobs"
        for page in range(1, MAX_JOB_PAGES + 1):
            body = await self._json(step, path, {"per_page": JOBS_PAGE, "page": page})
            count = _int(body.get("total_count"))
            listed = body.get("jobs")
            if count is None or count < 0 or not isinstance(listed, list):
                raise _Stop(step, "malformed_jobs")
            if total is None:
                total = count
            elif count != total:
                raise _Stop(step, "jobs_total_changed")
            if not all(isinstance(job, dict) for job in listed):
                raise _Stop(step, "malformed_jobs")
            jobs.extend(listed)
            if len(jobs) == total:
                return jobs
            if len(jobs) > total or len(listed) < JOBS_PAGE:
                raise _Stop(step, "jobs_incomplete")
        raise _Stop(step, "too_many_job_pages")

    async def _job_log(self, step: ObservationStep, job_id: int) -> str:
        """One job log: the API redirects to a signed URL fetched without credentials."""

        try:
            response = await self._client.get(
                f"{self._base}/actions/jobs/{job_id}/logs",
                headers=github_headers(self._token),
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise _Stop(step, "transport_error", retryable=True) from None
        if response.status_code not in _LOG_REDIRECTS:
            failed = _status_failure(response.status_code)
            raise _Stop(step, failed.reason, retryable=failed.retryable)
        location = response.headers.get("location", "")
        if not _log_location_allowed(location):
            raise _Stop(step, "log_location_refused")
        request = self._client.build_request("GET", location)
        for header in ("Authorization", "Cookie"):
            request.headers.pop(header, None)
        chunks: list[bytes] = []
        size = 0
        try:
            blob = await self._client.send(request, stream=True, follow_redirects=False)
            try:
                if blob.status_code != 200:
                    failed = _status_failure(blob.status_code)
                    raise _Stop(step, "log_" + failed.reason, retryable=failed.retryable)
                async for chunk in blob.aiter_bytes():
                    size += len(chunk)
                    if size > JOB_LOG_MAX_BYTES:
                        raise _Stop(step, "log_too_large")
                    chunks.append(chunk)
            finally:
                await blob.aclose()
        except httpx.HTTPError:
            raise _Stop(step, "log_transport_error", retryable=True) from None
        try:
            return b"".join(chunks).decode("utf-8")
        except UnicodeDecodeError:
            raise _Stop(step, "log_not_utf8") from None

    async def _json(
        self,
        step: ObservationStep,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        shape: type = dict,
    ) -> Any:
        try:
            body = await self._read_json(path, params)
        except _ReadFailed as failed:
            raise _Stop(step, failed.reason, retryable=failed.retryable) from None
        if not isinstance(body, shape):
            raise _Stop(step, "malformed_response")
        return body

    async def _read_json(self, path: str, params: dict[str, Any] | None) -> Any:
        try:
            response = await self._client.get(
                f"{self._base}{path}",
                params=params,
                headers=github_headers(self._token),
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise _ReadFailed("transport_error", retryable=True) from None
        if response.status_code != 200:
            raise _status_failure(response.status_code)
        try:
            return response.json()
        except ValueError:
            raise _ReadFailed("bad_json", retryable=False) from None
