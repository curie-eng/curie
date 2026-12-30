"""Drive one fixture wrapper run through the candidate's scheduled intake (leg 2).

GitHub rarely runs the dedicated fixture's schedule and cannot be relied on to,
and the production poller lists only schedule-event runs, so a manual
(``workflow_dispatch``) fixture run can reach admission only with its trigger
substituted. `substitute_trigger` is the one place that happens: it changes
exactly the observed event and fired cron, and records both values it replaced.
Everything else is the production path: the production resolver observes the
run, the production `judge` and the resolver's two post rules decide it, and the
production `poll_scheduled` writes the observation row, items, tracking issue
and WorkItem.

The live leg runs this file inside the installed candidate API pod, so it
imports only the standard library at module level and reaches the candidate's
own `curie_api` code inside the functions that need it. It must stay
self-contained: the pod has no other harness file.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
import re
import sys
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

SUBSTITUTED_TRIGGER = "substituted trigger: event and cron"
GENUINE_TRIGGER = "genuine schedule"
SELECTION = "named by harness"
MAX_PASSES = 20
# The nightly wrapper's two jobs; a pilot names them (FACTORY_SCHEDULED_PILOT).
WRAPPER_DISPATCH_JOB = "Dispatch scheduled kind CI"
WRAPPER_VERIFY_JOB = "Verify scheduled kind CI"
_SHA = re.compile(r"[0-9a-f]{40}")
_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")


class Refused(Exception):
    """A stable refusal code without provider-controlled text."""


@dataclass(frozen=True)
class AdmissionTarget:
    """The fixture run to admit: the harness's FixtureTarget fields."""

    repository: str
    repository_id: int
    ref: str
    head_sha: str
    wrapper_workflow_id: int
    child_workflow_id: int
    cron: str
    job: str
    test_step: str
    assertion: str
    wrapper_run_id: int

    def __post_init__(self) -> None:
        texts = (self.ref, self.cron, self.job, self.test_step, self.assertion)
        ids = (
            self.repository_id,
            self.wrapper_workflow_id,
            self.child_workflow_id,
            self.wrapper_run_id,
        )
        if (
            not isinstance(self.repository, str)
            or not _REPOSITORY.fullmatch(self.repository)
            or not isinstance(self.head_sha, str)
            or not _SHA.fullmatch(self.head_sha)
            or not all(isinstance(value, str) and value for value in texts)
            or not all(type(value) is int and value > 0 for value in ids)
        ):
            raise Refused("admission_target_malformed")


# --- the one substitution ---------------------------------------------------------------


def substitute_trigger(observation: Any, cron: str) -> tuple[Any, dict[str, Any]]:
    """Return the observation judged as if its wrapper were scheduled, and the record.

    A ``schedule`` run is returned unchanged. A ``workflow_dispatch`` run gets
    exactly two fields replaced: ``event`` becomes ``schedule`` and ``cron``
    becomes the configured cron. Any other event is refused. Nothing else in
    the harness changes an observation field.
    """

    original = {"event": observation.event, "cron": observation.cron}
    if observation.event == "schedule":
        return observation, {"basis": GENUINE_TRIGGER, "original": original}
    if observation.event == "workflow_dispatch":
        substituted = dataclasses.replace(observation, event="schedule", cron=cron)
        return substituted, {
            "basis": SUBSTITUTED_TRIGGER,
            "original": original,
            "substituted": {"event": "schedule", "cron": cron},
        }
    raise Refused("trigger_not_substitutable")


# --- JSON-safe facts --------------------------------------------------------------------


def _jsonable(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {f.name: _jsonable(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def observation_facts(observation: Any) -> dict[str, Any]:
    """Every `ScheduledObservation` field, JSON-safe, so two observations diff field by field."""

    fields = dataclasses.fields(observation)
    return {f.name: _jsonable(getattr(observation, f.name)) for f in fields}


def admission_facts(admission: Any) -> dict[str, Any]:
    return {
        "repository_project_id": admission.repository.project_id,
        "wrapper": {
            "workflow_id": admission.wrapper.workflow_id,
            "run_id": admission.wrapper.run_id,
            "attempt": admission.wrapper.attempt,
            "cron": admission.wrapper.cron,
        },
        "target_ref": admission.target_ref,
        "child": {
            "workflow_id": admission.child.workflow_id,
            "run_id": admission.child.run_id,
            "attempt": admission.child.attempt,
        },
        "head_sha": admission.head_sha,
        "job": admission.failing_test.job,
        "assertion": admission.failing_test.assertion,
        "work_item_key": admission.work_item_key,
    }


def resolution_facts(result: Any) -> dict[str, Any]:
    """Admissions as dicts, or the exclusion reason."""

    from curie_api.factory_autonomy import ScheduledAdmission, ScheduledExclusion

    if isinstance(result, ScheduledExclusion):
        return {"exclusion": result.reason}
    if isinstance(result, tuple) and all(isinstance(item, ScheduledAdmission) for item in result):
        return {"admissions": [admission_facts(item) for item in result]}
    return {"malformed": True}


# --- production judgment ----------------------------------------------------------------


def scheduled_pilot(source: Any) -> Any:
    """The pilot scope a deployment configures for ``source``: its target ref,
    job and test step, and the nightly wrapper's two jobs."""

    from curie_api.config import ScheduledPilot

    return ScheduledPilot(
        target_ref=source.target_ref,
        job=source.job,
        test_step=source.test_step,
        dispatch_job=WRAPPER_DISPATCH_JOB,
        verify_job=WRAPPER_VERIFY_JOB,
    )


def judge_with_post_rules(
    source: Any, repository: Any, wrapper_run_id: int, observation: Any, pilot: Any
) -> Any:
    """The production `judge`, then exactly the two post rules of
    `GitHubScheduledRuns.__call__`: an empty tuple is the ``unresolved``
    exclusion, and ``unresolved`` after a read GitHub did not answer raises
    `ScheduledRunUnavailable`."""

    from curie_api.factory_autonomy import ScheduledExclusion, ScheduledRunUnavailable
    from curie_api.forges.github.scheduled_runs import judge

    result = judge(source, repository, observation, pilot)
    if isinstance(result, tuple) and not result:
        return ScheduledExclusion(
            repository=repository, wrapper_run_id=wrapper_run_id, reason="unresolved"
        )
    if (
        observation.stop_retryable
        and isinstance(result, ScheduledExclusion)
        and result.reason == "unresolved"
    ):
        raise ScheduledRunUnavailable(f"{observation.stop_step}: {observation.stop_reason}")
    return result


async def resolve_substituted(
    resolver: Any,
    source: Any,
    repository: Any,
    wrapper_run_id: int,
    record: dict[str, Any],
    pilot: Any,
) -> Any:
    """Observe once, substitute the trigger, judge under ``pilot``, apply the
    post rules.

    ``record`` receives the original and substituted facts, the substitution
    and the resolution before anything is raised.
    """

    from curie_api.factory_autonomy import ScheduledRunPending, ScheduledRunUnavailable

    try:
        observation = await resolver.observe(source, wrapper_run_id)
    except ScheduledRunPending:
        record["resolution"] = {"pending": True}
        raise
    record["original"] = observation_facts(observation)
    substituted, substitution = substitute_trigger(observation, source.cron)
    record["substitution"] = substitution
    record["substituted"] = observation_facts(substituted)
    try:
        result = judge_with_post_rules(source, repository, wrapper_run_id, substituted, pilot)
    except ScheduledRunUnavailable:
        record["resolution"] = {"retryable": True}
        raise
    record["resolution"] = resolution_facts(result)
    return result


class SubstitutedRuns:
    """The intake `ScheduledRuns` protocol for one wrapper run the harness names.

    The listing asks the production listing too and records whether it lists
    the run (a manual run never is), then returns only the named run. Resolving
    observes through the production resolver and substitutes the trigger
    (`resolve_substituted`) under the deployment's configured ``pilot``.
    ``already_fixed`` and ``wrapper_created_at`` delegate to the production
    object unchanged.
    """

    def __init__(
        self,
        production: Any,
        resolver: Any,
        *,
        repository: Any,
        pilot: Any,
        wrapper_run_id: int,
        record: dict[str, Any],
    ) -> None:
        self._production = production
        self._resolver = resolver
        self._repository = repository
        self._pilot = pilot
        self._wrapper_run_id = wrapper_run_id
        self._record = record

    async def completed_schedule_runs(self, source: Any, *, since: datetime) -> list[int]:
        from curie_api.factory_autonomy import ScheduledRunUnavailable

        try:
            listed = await self._production.completed_schedule_runs(source, since=since)
        except ScheduledRunUnavailable:
            self._record["production_listing_lists_run"] = None
            self._record["production_listing"] = "unavailable"
        else:
            self._record["production_listing_lists_run"] = self._wrapper_run_id in listed
            self._record["production_listing"] = "read"
        self._record["selection"] = SELECTION
        return [self._wrapper_run_id]

    async def __call__(self, source: Any, wrapper_run_id: int) -> Any:
        from curie_api.factory_autonomy import ScheduledRunUnavailable

        if wrapper_run_id != self._wrapper_run_id:
            # Left unsettled for the production poller; never judged here.
            refused = self._record.setdefault("refused_runs", [])
            if wrapper_run_id not in refused:
                refused.append(wrapper_run_id)
            raise ScheduledRunUnavailable("run_not_named_by_harness")
        self._record["calls"] = self._record.get("calls", 0) + 1
        try:
            return await resolve_substituted(
                self._resolver,
                source,
                self._repository,
                wrapper_run_id,
                self._record,
                self._pilot,
            )
        except Refused as refusal:
            self._record["refusal"] = str(refusal)
            raise ScheduledRunUnavailable(str(refusal)) from None

    async def already_fixed(
        self, source: Any, *, target_ref: str, head_sha: str, after: datetime
    ) -> bool:
        return await self._production.already_fixed(
            source, target_ref=target_ref, head_sha=head_sha, after=after
        )

    async def wrapper_created_at(self, source: Any, wrapper_run_id: int) -> datetime:
        return await self._production.wrapper_created_at(source, wrapper_run_id)


# --- inside the candidate ---------------------------------------------------------------


def _source_matches(setting: Any, target: AdmissionTarget) -> bool:
    return (
        setting.repository_id,
        setting.wrapper_workflow_id,
        setting.child_workflow_id,
        setting.cron,
        setting.target_ref,
        setting.job,
        setting.test_step,
    ) == (
        target.repository_id,
        target.wrapper_workflow_id,
        target.child_workflow_id,
        target.cron,
        target.ref,
        target.job,
        target.test_step,
    )


@asynccontextmanager
async def _poll_lock(engine: Any, deadline: float) -> AsyncIterator[None]:
    """Hold the poll pass lock the installed poller takes, so its own pass
    never resolves the named run with the unsubstituted resolver meanwhile."""

    from curie_api import factory_poll_intake as poll

    async with engine.connect() as connection:
        while True:
            locked = (await connection.execute(poll._LOCK, poll._LOCK_ARGS)).scalar()
            await connection.commit()
            if locked:
                break
            if time.monotonic() >= deadline:
                raise Refused("poll_lock_unavailable")
            await asyncio.sleep(1)
        try:
            yield
        finally:
            await connection.execute(poll._UNLOCK, poll._LOCK_ARGS)
            await connection.commit()


async def _database_facts(sessionmaker: Any, target: AdmissionTarget) -> dict[str, Any]:
    from curie_api.forges.types import GITHUB
    from curie_api.models import (
        FactoryScheduledItem,
        FactoryScheduledObservation,
        FactoryScheduledSignal,
    )
    from sqlalchemy import select

    project_id = str(target.repository_id)
    async with sessionmaker() as session:
        row = (
            await session.execute(
                select(
                    FactoryScheduledObservation.outcome, FactoryScheduledObservation.reason
                ).where(
                    FactoryScheduledObservation.code_host_kind == GITHUB,
                    FactoryScheduledObservation.repository_project_id == project_id,
                    FactoryScheduledObservation.wrapper_workflow_id == target.wrapper_workflow_id,
                    FactoryScheduledObservation.wrapper_run_id == target.wrapper_run_id,
                )
            )
        ).one_or_none()
        items = list(
            await session.scalars(
                select(FactoryScheduledItem)
                .join(
                    FactoryScheduledSignal,
                    FactoryScheduledSignal.item_id == FactoryScheduledItem.id,
                )
                .where(
                    FactoryScheduledItem.code_host_kind == GITHUB,
                    FactoryScheduledItem.repository_project_id == project_id,
                    FactoryScheduledSignal.wrapper_run_id == target.wrapper_run_id,
                )
                .order_by(FactoryScheduledItem.created_at)
            )
        )
    return {
        "observation": None if row is None else {"outcome": row.outcome, "reason": row.reason},
        "items": [
            {
                "item_id": str(item.id),
                "work_item_key": item.work_item_key,
                "assertion": item.assertion,
                "generation": item.generation,
                "issue_number": item.issue_number,
                "work_item_id": None if item.work_item_id is None else str(item.work_item_id),
                "terminal_reason": item.terminal_reason,
                "settled": item.settled_at is not None,
            }
            for item in items
        ],
    }


def _finished(facts: dict[str, Any], target: AdmissionTarget, record: dict[str, Any]) -> bool:
    """Whether another pass can change nothing the leg judges."""

    if record.get("refusal"):
        return True
    observation = facts["observation"]
    outcome = observation["outcome"] if observation else None
    if outcome is not None and outcome != "admitted":
        return True
    mine = [item for item in facts["items"] if item["assertion"] == target.assertion]
    if any(item["terminal_reason"] for item in mine):
        return True
    if any(item["issue_number"] and item["work_item_id"] for item in mine):
        return True
    return outcome == "admitted" and not mine


_ISSUE_PAGES = 10
# GitHub's issue listing trails a just-created issue by seconds (observed live:
# the linked issues were readable by number yet absent from the listing).
_LISTING_ATTEMPTS = 12
_LISTING_RETRY_S = 5.0


async def _wrapper_event(client: Any, *, api: str, token: str, repo: str, run_id: int) -> Any:
    from curie_api.forges.github.transport import get_github_json
    from curie_api.github_review_events import FeedbackIgnored, FeedbackUnavailable
    from curie_api.repo_full_name import repo_url_path

    try:
        run = await get_github_json(
            client,
            api=api,
            token=token,
            path=f"/repos/{repo_url_path(repo)}/actions/runs/{int(run_id)}",
            refusal="scheduled_wrapper",
        )
    except (FeedbackIgnored, FeedbackUnavailable):
        raise Refused("genuine_run_unreadable") from None
    return run.get("event")


async def _issue_listing(client: Any, *, api: str, token: str, repo: str) -> list[dict[str, Any]]:
    """Every issue on the fixture, in any state, pull requests left out."""

    import httpx
    from curie_api.forges.github.transport import github_headers
    from curie_api.repo_full_name import repo_url_path

    issues: list[dict[str, Any]] = []
    for page in range(1, _ISSUE_PAGES + 1):
        try:
            response = await client.get(
                f"{api}/repos/{repo_url_path(repo)}/issues",
                params={"state": "all", "per_page": "100", "page": str(page)},
                headers=github_headers(token),
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise Refused("fixture_issue_listing_unavailable") from None
        listing = response.json() if response.status_code == 200 else None
        if not isinstance(listing, list):
            raise Refused("fixture_issue_listing_unavailable")
        issues.extend(
            issue
            for issue in listing
            if isinstance(issue, dict)
            and "pull_request" not in issue
            and type(issue.get("number")) is int
        )
        if len(listing) < 100:
            return issues
    raise Refused("fixture_issue_listing_too_long")


async def _issues(
    client: Any, *, api: str, token: str, repo: str, items: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Each item's linked issue, plus every fixture issue that carries the
    item's marker and every open one with its title, so a second tracking
    issue under another number is seen too."""

    from curie_api.factory_scheduled_intake import issue_title, marker
    from curie_api.forges.github.transport import get_github_json
    from curie_api.github_review_events import FeedbackIgnored, FeedbackUnavailable
    from curie_api.repo_full_name import repo_url_path

    linked = {item["issue_number"] for item in items if item["issue_number"] is not None}
    listing: list[dict[str, Any]] = []
    for attempt in range(_LISTING_ATTEMPTS if items else 0):
        listing = await _issue_listing(client, api=api, token=token, repo=repo)
        if linked <= {issue["number"] for issue in listing}:
            break
        if attempt + 1 < _LISTING_ATTEMPTS:
            await asyncio.sleep(_LISTING_RETRY_S)
    listed = {issue["number"] for issue in listing}
    found: list[dict[str, Any]] = []
    for item in items:
        number = item["issue_number"]
        tag = marker(uuid.UUID(item["item_id"]))
        title = issue_title(item["assertion"])
        marked = sorted(i["number"] for i in listing if tag in (i.get("body") or ""))
        titled = sorted(
            i["number"] for i in listing if i.get("state") == "open" and i.get("title") == title
        )
        if number is None:
            continue
        try:
            issue = await get_github_json(
                client,
                api=api,
                token=token,
                path=f"/repos/{repo_url_path(repo)}/issues/{int(number)}",
                refusal="scheduled_issue",
            )
        except (FeedbackIgnored, FeedbackUnavailable):
            found.append(
                {
                    "number": number,
                    "readable": False,
                    "listed": number in listed,
                    "marker_numbers": marked,
                    "open_title_numbers": titled,
                }
            )
            continue
        body = issue.get("body")
        found.append(
            {
                "number": issue.get("number"),
                "readable": True,
                "state": issue.get("state"),
                "title": issue.get("title"),
                "carries_marker": isinstance(body, str) and tag in body,
                "item_id": item["item_id"],
                "listed": number in listed,
                "marker_numbers": marked,
                "open_title_numbers": titled,
            }
        )
    return found


def trigger_label(record: dict[str, Any], *, production: bool) -> str:
    """The trigger a drive output carries: genuine for the production pass
    (which checks the run's event first), else the observed basis, so a
    schedule run named in the substituted mode is labelled genuine. A run
    never observed keeps the label of the attempt."""

    if production:
        return GENUINE_TRIGGER
    substitution = record.get("substitution")
    basis = substitution.get("basis") if isinstance(substitution, dict) else None
    return basis if basis in (GENUINE_TRIGGER, SUBSTITUTED_TRIGGER) else SUBSTITUTED_TRIGGER


_REASON_LIMIT = 20


class _IntakeReasons(logging.Handler):
    """Collects why the scheduled step idled or failed, from the structured
    ``reason`` its log records carry and the type of any logged exception.
    Free log text is never kept: it may name provider-controlled content."""

    def __init__(self) -> None:
        super().__init__(logging.INFO)
        self.reasons: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        reason = getattr(record, "reason", None)
        if isinstance(reason, str) and re.fullmatch(r"[a-z_]{1,64}", reason):
            entry = reason
        elif record.exc_info and record.exc_info[0] is not None:
            entry = f"exception:{record.exc_info[0].__name__}"
        else:
            return
        if entry not in self.reasons and len(self.reasons) < _REASON_LIMIT:
            self.reasons.append(entry)


@asynccontextmanager
async def _intake_reasons(name: str) -> AsyncIterator[_IntakeReasons]:
    logger = logging.getLogger(name)
    handler = _IntakeReasons()
    level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        yield handler
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)


async def drive(
    target: AdmissionTarget,
    passes: int,
    *,
    interval_s: float = 5.0,
    deadline_s: float = 600.0,
    production: bool = False,
) -> dict[str, Any]:
    """Run the production scheduled poll step up to ``passes`` times with the
    named run's trigger substituted, then report what the database and GitHub
    hold for it.

    With ``production`` nothing is substituted or named: the unpatched
    production step lists the wrapper's schedule runs itself, which is how a
    genuine schedule run on the fixture is admitted and reported as genuine.
    """

    import httpx
    from curie_api import factory_scheduled_intake as intake
    from curie_api.code_host_trust import code_host_verify
    from curie_api.config import get_settings
    from curie_api.db import create_engine, create_sessionmaker
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
    from curie_api.forges.github.tracker import read_repository
    from curie_api.forges.hosts import factory_credentials, factory_tracker
    from curie_api.forges.registry import forges_registry
    from curie_api.github_review_events import FeedbackIgnored, FeedbackUnavailable
    from curie_api.repo_full_name import normalize_repo_full_name

    if type(passes) is not int or not 1 <= passes <= MAX_PASSES:
        raise Refused("admission_passes_invalid")
    deadline = time.monotonic() + deadline_s
    settings = get_settings()
    sources = intake.sources_for(settings, target.repository_id)
    if len(sources) != 1 or not _source_matches(sources[0], target):
        raise Refused("scheduled_source_mismatch")
    repo = normalize_repo_full_name(target.repository)
    # The credentials, origin and repository read `_poll_repository` uses.
    registry = forges_registry(settings)
    try:
        installation_id, token = await asyncio.to_thread(
            factory_credentials(registry).fresh_installation_token, repo, None
        )
    except Exception:  # noqa: BLE001 - the App's refusal text is provider controlled
        raise Refused("candidate_installation_unavailable") from None
    api = factory_tracker(registry).config.api_url.rstrip("/")

    record: dict[str, Any] = {}
    original = intake.scheduled_runs

    def substituted(
        client: Any, *, api: str, token: str, repository: Any, pilot: Any
    ) -> SubstitutedRuns:
        # ``pilot`` is the installed settings' FACTORY_SCHEDULED_PILOT, as
        # production intake passes it.
        return SubstitutedRuns(
            original(client, api=api, token=token, repository=repository, pilot=pilot),
            GitHubScheduledRuns(client, api=api, token=token, repository=repository, pilot=pilot),
            repository=repository,
            pilot=pilot,
            wrapper_run_id=target.wrapper_run_id,
            record=record,
        )

    engine = create_engine()
    sessionmaker = create_sessionmaker(engine)
    passes_run = 0
    try:
        if intake.policy_settings(sessionmaker) is None:
            # Never supply a policy: an unwired store is the product's answer.
            raise Refused("scheduled_policy_unwired")
        async with httpx.AsyncClient(
            timeout=settings.github_app_timeout_seconds, verify=code_host_verify(settings)
        ) as client:
            try:
                repository = await read_repository(
                    client, api=api, repo_full_name=repo, token=token
                )
            except (FeedbackIgnored, FeedbackUnavailable):
                raise Refused("candidate_repository_unavailable") from None
            full_name = repository.get("full_name")
            if (
                repository.get("id") != target.repository_id
                or not isinstance(full_name, str)
                or full_name.casefold() != repo.casefold()
            ):
                raise Refused("candidate_repository_mismatch")
            wrapper_event = None
            if production:
                # Genuine only when GitHub says the run was a schedule event
                # and no earlier pass (a substituted one included) observed it.
                wrapper_event = await _wrapper_event(
                    client, api=api, token=token, repo=repo, run_id=target.wrapper_run_id
                )
                if wrapper_event != "schedule":
                    raise Refused("genuine_run_not_scheduled")
                if (await _database_facts(sessionmaker, target))["observation"] is not None:
                    raise Refused("genuine_run_already_observed")
            bindings = len(await intake._bindings(sessionmaker, repo))
            async with _poll_lock(engine, deadline), _intake_reasons(intake.__name__) as seen:
                # This process only: the installed API keeps the production wiring.
                if not production:
                    intake.scheduled_runs = substituted
                try:
                    while True:
                        await intake.poll_scheduled(
                            sessionmaker,
                            settings,
                            client,
                            repo=repo,
                            api=api,
                            token=token,
                            installation_id=installation_id,
                            repository=repository,
                        )
                        passes_run += 1
                        facts = await _database_facts(sessionmaker, target)
                        remaining = deadline - time.monotonic()
                        if (
                            _finished(facts, target, record)
                            or passes_run >= passes
                            or remaining <= 0
                        ):
                            break
                        await asyncio.sleep(min(interval_s, remaining))
                finally:
                    intake.scheduled_runs = original
            facts = await _database_facts(sessionmaker, target)
            issues = await _issues(client, api=api, token=token, repo=repo, items=facts["items"])
    finally:
        await engine.dispose()

    mine = [item for item in facts["items"] if item["assertion"] == target.assertion]
    admitted = any(item["issue_number"] and item["work_item_id"] for item in mine)
    if production and (facts["observation"] or {}).get("outcome") != "admitted":
        # Only the production listing inserts the row, so an admitted row is
        # the production poller's own genuine admission of this run.
        admitted = False
    reason = record.get("refusal") or (None if admitted else "admission_incomplete")
    return {
        "status": "pass" if reason is None else "fail",
        **({"reason": reason} if reason else {}),
        "trigger": trigger_label(record, production=production),
        "wrapper_event": wrapper_event,
        "wrapper_run_id": target.wrapper_run_id,
        "selection": record.get("selection"),
        "production_listing": record.get("production_listing"),
        "production_listing_lists_run": record.get("production_listing_lists_run"),
        "substitution": record.get("substitution"),
        "original": record.get("original"),
        "substituted": record.get("substituted"),
        "resolution": record.get("resolution"),
        "resolver_calls": record.get("calls", 0),
        "refused_runs": record.get("refused_runs", []),
        "bindings": bindings,
        "passes_run": passes_run,
        "intake_reasons": seen.reasons,
        "observation": facts["observation"],
        "items": facts["items"],
        "issues": issues,
    }


def main() -> int:
    try:
        payload = json.load(sys.stdin)
        if not isinstance(payload, dict):
            raise Refused("admission_target_malformed")
        passes = payload.pop("passes", 3)
        production = payload.pop("mode", "substituted") == "production"
        try:
            target = AdmissionTarget(**payload)
        except TypeError:
            raise Refused("admission_target_malformed") from None
        outcome = asyncio.run(drive(target, passes, production=production))
    except Refused as error:
        print(json.dumps({"status": "fail", "reason": str(error)}))
        return 1
    except Exception:  # noqa: BLE001
        print(json.dumps({"status": "fail", "reason": "candidate_admission_unavailable"}))
        return 1
    print(json.dumps(outcome))
    return 0 if outcome["status"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
