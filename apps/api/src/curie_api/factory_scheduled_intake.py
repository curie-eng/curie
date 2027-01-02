"""Scheduled CI intake: a configured nightly failure admits a repair (ADR 0299 decision 2, #6065).

A configured source (``FACTORY_SCHEDULED_SOURCES``) names a repository by its
immutable id, a scheduled wrapper workflow and the one cron that may admit.
The poll pass calls `poll_scheduled` for a repository a source names after
every repository's ordinary pass (labels, cancellation, answers, review
feedback), with that repository's installation token, client and repository
read, inside what is left of the pass budget. A repository no source names
makes no Actions request. A repository with an item not yet ended or a run
not yet settled stays in the poll set with no binding or WorkItem left.

Each pass, for each source:

1. Zero or several agent bindings on the repository's GitHub surface observe
   nothing (``scheduled_binding_unavailable``), so the runs are retried while
   they are inside the lookback; a pending run still expires. The sole
   binding's agent is the factory.
2. Completed schedule runs of the wrapper created inside the lookback are
   listed. Each run gets an observation row on first sight, unsettled. An
   unsettled run is resolved; a pending or unreadable resolution leaves it for
   the next pass, and a row first seen longer ago than the lookback settles
   ``unresolved``, so every run reaches a settled row and restarts lose
   nothing. An exclusion settles with its reason. A verified failed
   observation commits its durable normalized occurrence(s) before the
   agent's autonomy policy or admission policy is read: a workflow not
   enrolled in that factory (``scheduled_workflow_not_enrolled``), set to Off
   (``scheduled_policy_off``), or admission-refused leaves the observation
   unsettled and admits no repair, but keeps the occurrence. Personal model
   auth settles an otherwise eligible admitting run ``refused``
   (``personal_owner_required``) before any item or issue exists. Otherwise
   the agent's policy for the wrapper workflow is resolved again in the
   admission transaction, every admission is written to one item of its
   logical key (by repository and work item key) plus a receipt for the
   wrapper run, and only then does the run settle ``admitted``.

Recurrence: a key has generations, at most one of them unsettled. An item
settles when it can no longer repair: it ended (``terminal_at``), its WorkItem
was cancelled (closing the tracking issue does that), or its pull request
merged. Each pass records ``settled_at`` from that time before it
reads runs, and admission records it again under the key's lock. A later
nightly with the same key adds a receipt to the unsettled item. When the
latest generation is settled, a wrapper run created after that settlement
starts the next generation (a new item, request id, issue and WorkItem) and
an older run only adds a receipt to the settled item. A wrapper run that
already has a receipt for the key resolves to that item, so a repeated poll
or a restart never starts a second generation.

Then every unfinished item of the repository is driven, whatever the lookback:
personal model auth ends it ``personal_owner_required`` before any issue is
posted, its binding must still be the sole binding it was admitted under (else it
ends ``binding_changed``, also when a second binding joined it), the target
ref must be an allowed base under the repository's binding policy (else it
ends ``base_not_allowed``), the target ref must not be green again since the
item's newest failure (``failed_at`` with that failure's head,
``failed_head_sha``), one tracking issue is allocated (below), and the
WorkItem is admitted with the item's pre-minted request id, no trigger label
and a base on the target ref pinned to the first failing commit. Inside the
admission transaction, under the issue lock and the binding pair lock that
binding writers take (binding rows first, then the pair lock, the writers'
order), the binding is read again and held and the issue state is read: a
closed or deleted issue ends the item ``tracker_cancelled``, an unknown state
retries. Last, every admitted item whose WorkItem is open with nothing
published yet and no execution or publication in flight is checked against
the target ref. A newer green head there cancels the WorkItem
and records ``fixed_at`` in one transaction (the cancel runs in a savepoint of
it, under the WorkItem row lock, after rechecking that nothing was
published), then closes the issue, and only then ends the item
``already_fixed``; a later pass finishes a stop that failed after its commit.
A deleted issue (404 or 410) counts as closed for every comment and close.

Issue allocation: GitHub's create-issue call has no idempotency key, so exact
once creation is not achievable. The item row is committed before any POST and
``issue_post_started_at`` before each one. A POST whose result is unknown
(transport, timeout, 408 or 5xx, or a crash before its number was recorded)
records ``issue_post_ambiguous_at``. A later attempt within ten minutes of it
defers; after that it lists the App's issues created since the item and links
the lowest carrying the item's marker, POSTing again only when none does; a
closed one ends the item ``tracker_cancelled``. A definitive refusal (a 4xx
other than 401, 403, 404, 408 or 429) ends it ``issue_refused``. At most one
issue is ever linked. An item that ends with no linked issue after a POST
whose result is unknown first closes every marker issue the listing shows.
For a day after the last ambiguous POST every pass, for ended items too,
lists the marker issues again and closes any open unlinked one.

A scheduled WorkItem has no trigger label (`scheduled_work_items`): no label
removal cancels it and closing its issue does; CI recovery reads its issue
state, and base labels never move its base.
"""

from __future__ import annotations

import json
import logging
import uuid
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal, Protocol

import httpx
from curie_telemetry import record_metric
from sqlalchemy import and_, exists, func, or_, select, text, tuple_, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ColumnElement

from . import coworker_intake, coworker_policy
from .config import ScheduledPilot, ScheduledSourceSetting, Settings
from .coworker_policy import AdmissionRefusalReason, AdmissionRefused, AdmissionSignal
from .factory_autonomy import (
    AutonomyLevel,
    BoundWorkflow,
    EffectivePolicy,
    PolicySettings,
    ScheduledAdmission,
    ScheduledExclusion,
    ScheduledRunPending,
    ScheduledRunUnavailable,
    ScheduledSource,
)
from .forges.errors import ForgeError, IssuePostRefused, IssuePostUnknown, NotFound, Unavailable
from .forges.surfaces import SURFACE_KIND
from .forges.types import GITHUB, ReplyTarget, RepositoryRef, TrackerIssueRef
from .github_review_events import FeedbackUnavailable
from .models import (
    Agent,
    AgentChannel,
    ExecutionRequest,
    FactoryScheduledItem,
    FactoryScheduledObservation,
    FactoryScheduledSignal,
    Publication,
    ThreadPublicationLineage,
    WorkItem,
)
from .signal_occurrences import record_scheduled_test_failure, scheduled_failure_envelope

logger = logging.getLogger(__name__)

OBSERVATIONS_METRIC = "curie.factory.scheduled.observations"
# A retry inside this window of an ambiguous issue POST defers (R3).
ISSUE_RETRY_SECONDS = 600
# How long after the last ambiguous POST late duplicates are swept (R10).
DUPLICATE_SWEEP_SECONDS = 86400
# GitHub's clock and the database's may differ; the marker listing starts
# this much before the item row.
_LISTING_SKEW = timedelta(minutes=5)
_TITLE_LIMIT = 200
_FACT_LIMIT = 500
MARKER_PREFIX = "curie-scheduled-item"
BINDING_CHANGED_MARKER = "curie-scheduled-binding-changed"
ALREADY_FIXED_MARKER = "curie-scheduled-already-fixed"
BASE_NOT_ALLOWED_MARKER = "curie-scheduled-base-not-allowed"
PERSONAL_OWNER_MARKER = "curie-scheduled-personal-owner-required"
POLICY_OFF_MARKER = "curie-scheduled-policy-off"
ADMISSION_DENIED_MARKER = "curie-scheduled-admission-denied"
# The AgentChannel kind of the GitHub surface: the agent surface kind that
# serves a GitHub repository's issues.
_GITHUB_SURFACE = SURFACE_KIND[GITHUB]


class ScheduledRuns(Protocol):
    """What intake asks the resolver (`forges.github.scheduled_runs`)."""

    async def __call__(
        self, source: ScheduledSource, wrapper_run_id: int
    ) -> tuple[ScheduledAdmission, ...] | ScheduledExclusion: ...

    async def completed_schedule_runs(
        self, source: ScheduledSource, *, since: datetime
    ) -> list[int]: ...

    async def already_fixed(
        self, source: ScheduledSource, *, target_ref: str, head_sha: str, after: datetime
    ) -> bool: ...

    async def wrapper_created_at(
        self, source: ScheduledSource, wrapper_run_id: int
    ) -> datetime: ...


class ScheduledIssueState(Protocol):
    """One issue's state as the tracker answers it now."""

    @property
    def state(self) -> str | None: ...

    @property
    def pull_request(self) -> bool: ...


class ScheduledMarkedComments(Protocol):
    """The tracker's marked comments, as intake reads and writes them."""

    async def find_marked(self, target: ReplyTarget, marker: str) -> object | None: ...

    async def upsert_marked(self, target: ReplyTarget, marker: str, body: str) -> object: ...


class ScheduledTracker(Protocol):
    """What intake asks the factory's tracker on the repository."""

    @property
    def host(self) -> str: ...

    @property
    def app_id(self) -> str: ...

    @property
    def marked_comments(self) -> ScheduledMarkedComments: ...

    async def app_slug(self) -> str | None: ...

    async def issues_created_since(
        self, since: datetime, *, creator: str
    ) -> list[dict[str, Any]]: ...

    async def open_issue(self, title: str, body: str) -> int: ...

    async def close_issue(self, number: int, comment: str, *, marker: str = ...) -> None: ...

    async def issue_state(self, number: int) -> ScheduledIssueState: ...


# --- production wiring -----------------------------------------------------------------


class AdmissionPolicySettings(PolicySettings, Protocol):
    async def resolve_in(
        self, session: AsyncSession, factory: uuid.UUID, workflow: BoundWorkflow
    ) -> EffectivePolicy: ...


def policy_settings(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> AdmissionPolicySettings | None:
    """The factory policy store (R9). Scheduled intake does not run at all
    without one; a test may answer None to prove that."""

    from .factory_autonomy_store import PostgresPolicySettings

    return PostgresPolicySettings(sessionmaker)


def scheduled_runs(
    client: httpx.AsyncClient,
    *,
    api: str,
    token: str,
    repository: RepositoryRef,
    pilot: ScheduledPilot,
) -> ScheduledRuns:
    from .forges.hosts import factory_scheduled_runs

    return factory_scheduled_runs(client, api=api, token=token, repository=repository, pilot=pilot)


def _retryable() -> tuple[type[BaseException], ...]:
    from .forges.hosts import FACTORY_TRANSPORT_RETRYABLE

    return (
        ScheduledRunPending,
        ScheduledRunUnavailable,
        ForgeError,
        *FACTORY_TRANSPORT_RETRYABLE,
        FeedbackUnavailable,
        httpx.HTTPError,
    )


# --- predicates ------------------------------------------------------------------------


def sources_for(settings: Settings, repository_id: int) -> list[ScheduledSourceSetting]:
    """The configured sources of one repository, by its immutable id."""

    return [s for s in settings.factory_scheduled_sources if s.repository_id == repository_id]


async def scheduled_work_items(
    session: AsyncSession, ids: Collection[uuid.UUID]
) -> frozenset[uuid.UUID]:
    """The WorkItems among ``ids`` a scheduled item admitted (R4)."""

    if not ids:
        return frozenset()
    found = await session.scalars(
        select(FactoryScheduledItem.work_item_id).where(
            FactoryScheduledItem.work_item_id.in_(list(ids))
        )
    )
    return frozenset(item for item in found if item is not None)


async def scheduled_repositories(session: AsyncSession, settings: Settings) -> list[str]:
    """Repositories a configured source names that still owe scheduled work:
    an item not yet ended, an item inside its duplicate sweep window, or a
    wrapper run observation not yet settled. The poll pass keeps them in its
    set whatever bindings or WorkItems remain, so every such row reaches a
    settled state (#6065)."""

    paths = {str(s.repository_id): s.repository for s in settings.factory_scheduled_sources}
    if not paths:
        return []
    items = await session.scalars(
        select(FactoryScheduledItem.repository_path)
        .where(
            FactoryScheduledItem.code_host_kind == GITHUB,
            FactoryScheduledItem.repository_project_id.in_(list(paths)),
            or_(
                and_(
                    FactoryScheduledItem.terminal_reason.is_(None),
                    or_(
                        FactoryScheduledItem.settled_at.is_(None),
                        FactoryScheduledItem.fixed_at.is_not(None),
                    ),
                ),
                _in_sweep_window(),
            ),
        )
        .distinct()
    )
    pending = await session.scalars(
        select(FactoryScheduledObservation.repository_project_id)
        .where(
            FactoryScheduledObservation.code_host_kind == GITHUB,
            FactoryScheduledObservation.repository_project_id.in_(list(paths)),
            FactoryScheduledObservation.outcome.is_(None),
        )
        .distinct()
    )
    return sorted({*items, *(paths[project] for project in pending)})


def _in_sweep_window() -> ColumnElement[bool]:
    """The item's last ambiguous POST is less than a day old (R10)."""

    return FactoryScheduledItem.issue_post_ambiguous_at > func.now() - timedelta(
        seconds=DUPLICATE_SWEEP_SECONDS
    )


def marker(item_id: uuid.UUID) -> str:
    return f"<!-- {MARKER_PREFIX}:{item_id} -->"


def _fact(value: str) -> str:
    """One line of untrusted text, safe inside a code span."""

    flat = " ".join(value.replace("`", "'").replace("<", "&lt;").split())
    return flat[:_FACT_LIMIT]


def issue_title(assertion: str) -> str:
    title = f"Scheduled CI regression: {_fact(assertion)}"
    return title if len(title) <= _TITLE_LIMIT else title[: _TITLE_LIMIT - 3] + "..."


def issue_body(item: FactoryScheduledItem, *, test_step: str) -> str:
    """The origin facts and the repair procedure (R7, R14). The procedure
    names the failing step, never a package manager or directory: those are
    the repository's, as its workflow states them."""

    target = _fact(item.target_ref)
    head = _fact(item.head_sha)
    return "\n".join(
        [
            f"Curie opened this issue for a scheduled CI failure in {_fact(item.repository_path)}.",
            "",
            "Origin:",
            "",
            f"1. Wrapper workflow {item.wrapper_workflow_id}, run {item.wrapper_run_id}"
            f" (attempt {item.wrapper_attempt}), schedule `{_fact(item.cron)}`.",
            f"2. Child workflow {item.child_workflow_id}, run {item.child_run_id}"
            f" (attempt {item.child_attempt}), on target ref `{target}`.",
            f"3. Job `{_fact(item.job)}`, step `{_fact(test_step)}`, failing test"
            f" `{_fact(item.assertion)}`.",
            f"4. Head SHA `{head}`.",
            "",
            "Repair procedure:",
            "",
            f"1. Check out the unchanged child head SHA `{head}`.",
            f"2. Reproduce the failing test at that SHA: run the commands of step"
            f" `{_fact(test_step)}` in job `{_fact(item.job)}` of the workflow file that"
            f" defines child workflow {item.child_workflow_id}, from that step's working"
            " directory, using the tool versions that workflow pins.",
            "3. If the test cannot be set up or run (an install or launcher failure), stop:"
            " comment with what failed and make no change.",
            "4. If the failure does not reproduce on an unchanged rerun, apply the flake rule"
            " as AGENTS.md states it at that SHA.",
            f"5. If it reproduces, fix it on a branch from `{target}` and open a pull request.",
            "6. Leave the failing test file, its snapshots and test configuration unchanged. "
            "Put any new test in a new file.",
            "",
            "Curie checks the target ref on every poll and closes this issue when a newer"
            " head passes the test.",
            "",
            marker(item.id),
        ]
    )


# --- one repository pass ---------------------------------------------------------------


@dataclass(frozen=True)
class _Pass:
    sessionmaker: async_sessionmaker[AsyncSession]
    settings: Settings
    client: httpx.AsyncClient
    repo: str
    repository: RepositoryRef
    installation_id: int
    resolver: ScheduledRuns
    policy: AdmissionPolicySettings
    tracker: ScheduledTracker
    # The repository's default branch as this pass read it (base policy).
    default_branch: str | None

    def scope(self) -> tuple[ColumnElement[bool], ...]:
        return (
            FactoryScheduledItem.code_host_kind == self.repository.kind,
            FactoryScheduledItem.code_host_host == self.repository.host,
            FactoryScheduledItem.repository_project_id == self.repository.project_id,
        )


@dataclass(frozen=True)
class _Binding:
    id: uuid.UUID
    agent_id: uuid.UUID


async def poll_scheduled(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    *,
    repo: str,
    api: str,
    token: str,
    installation_id: int,
    repository: dict[str, object],
) -> None:
    """The scheduled step of one repository's poll pass. Never raises: a
    failure here is logged and leaves the rest of the pass unchanged."""

    repository_id = repository.get("id")
    if type(repository_id) is not int:
        return
    sources = sources_for(settings, repository_id)
    if not sources:
        return
    policy = policy_settings(sessionmaker)
    if policy is None:
        logger.info(
            "factory scheduled intake for %s idle: scheduled_policy_unwired",
            repo,
            extra={"repository": repo, "reason": "scheduled_policy_unwired"},
        )
        return
    try:
        await _poll(
            sessionmaker,
            settings,
            client,
            sources,
            policy,
            repo=repo,
            api=api,
            token=token,
            installation_id=installation_id,
            repository_id=repository_id,
            default_branch=(
                default if isinstance(default := repository.get("default_branch"), str) else None
            ),
        )
    except Exception:
        logger.exception("factory scheduled intake for %s failed", repo)


async def _poll(
    sessionmaker: async_sessionmaker[AsyncSession],
    settings: Settings,
    client: httpx.AsyncClient,
    sources: Sequence[ScheduledSourceSetting],
    policy: AdmissionPolicySettings,
    *,
    repo: str,
    api: str,
    token: str,
    installation_id: int,
    repository_id: int,
    default_branch: str | None,
) -> None:
    from .forges.hosts import factory_repository, factory_scheduled_tracker
    from .forges.registry import forges_registry

    registry = forges_registry(settings)
    repository = factory_repository(registry, path=repo, project_id=repository_id)
    assert settings.factory_scheduled_pilot is not None
    tracker = factory_scheduled_tracker(
        registry, client, repo=repo, repository_id=repository_id, token=token
    )
    run = _Pass(
        sessionmaker,
        settings,
        client,
        repo,
        repository,
        installation_id,
        scheduled_runs(
            client,
            api=api,
            token=token,
            repository=repository,
            pilot=settings.factory_scheduled_pilot,
        ),
        policy,
        tracker,
        default_branch,
    )
    async with sessionmaker() as session:
        await _record_settlements(session, *run.scope())
        await session.commit()
    bindings = await _bindings(sessionmaker, repo)
    binding = bindings[0] if len(bindings) == 1 else None
    if binding is None:
        logger.info(
            "factory scheduled intake for %s: scheduled_binding_unavailable",
            repo,
            extra={"repository": repo, "reason": "scheduled_binding_unavailable"},
        )
    for setting in sources:
        source = _source(repository, setting)
        # Expiry needs no binding: a pending run still settles (R11).
        await _expire_observations(run, source)
        if binding is not None:
            await _observe_runs(run, source, binding)
    await _drive_items(run, bindings, sources)
    await _check_fixed(run, sources)
    await _sweep_ended(run)


def _idle(run: _Pass, reason: str) -> None:
    logger.info(
        "factory scheduled intake for %s idle: %s",
        run.repo,
        reason,
        extra={"repository": run.repo, "reason": reason},
    )


def _source(repository: RepositoryRef, setting: ScheduledSourceSetting) -> ScheduledSource:
    return ScheduledSource(
        workflow=BoundWorkflow(repository, setting.wrapper_workflow_id),
        cron=setting.cron,
        target_ref=setting.target_ref,
        child_workflow_id=setting.child_workflow_id,
        job=setting.job,
        test_step=setting.test_step,
    )


async def _bindings(sessionmaker: async_sessionmaker[AsyncSession], repo: str) -> list[_Binding]:
    """The agent bindings on the repository's GitHub surface. Only a sole one
    serves scheduled intake (R6)."""

    async with sessionmaker() as session:
        return await _current_bindings(session, repo)


async def _current_bindings(
    session: AsyncSession, repo: str, *, hold: bool = False
) -> list[_Binding]:
    query = select(AgentChannel.id, AgentChannel.agent_id).where(
        AgentChannel.kind == _GITHUB_SURFACE, AgentChannel.address == repo
    )
    if hold:
        # Held to the end of the caller's transaction: no delete can replace
        # the binding between this read and the admission's commit.
        query = query.with_for_update(read=True, key_share=True)
    return [_Binding(row.id, row.agent_id) for row in (await session.execute(query)).all()]


# --- observations ----------------------------------------------------------------------


def _observation_scope(run: _Pass, source: ScheduledSource) -> tuple[ColumnElement[bool], ...]:
    return (
        FactoryScheduledObservation.code_host_kind == run.repository.kind,
        FactoryScheduledObservation.code_host_host == run.repository.host,
        FactoryScheduledObservation.repository_project_id == run.repository.project_id,
        FactoryScheduledObservation.wrapper_workflow_id == source.workflow.workflow_id,
    )


def _record(run: _Pass, wrapper_run_id: int, outcome: str, reason: str | None) -> None:
    logger.info(
        "factory scheduled run %s in %s settled %s",
        wrapper_run_id,
        run.repo,
        outcome if reason is None else f"{outcome} ({reason})",
        extra={
            "repository": run.repo,
            "wrapper_run_id": wrapper_run_id,
            "outcome": outcome,
            "reason": reason or outcome,
        },
    )
    kind = outcome if outcome in ("admitted", "refused") else "excluded"
    record_metric(OBSERVATIONS_METRIC, 1, attributes={"outcome": kind, "reason": reason or outcome})


async def _settle(
    run: _Pass,
    source: ScheduledSource,
    wrapper_run_id: int,
    outcome: str,
    *,
    reason: str | None = None,
) -> None:
    async with run.sessionmaker() as session:
        settled = await _settle_in(session, run, source, wrapper_run_id, outcome, reason)
        await session.commit()
    if settled:
        _record(run, wrapper_run_id, outcome, reason)


async def _settle_in(
    session: AsyncSession,
    run: _Pass,
    source: ScheduledSource,
    wrapper_run_id: int,
    outcome: str,
    reason: str | None,
) -> bool:
    """Settle the run's row in the caller's transaction; False when another
    pass settled it first."""

    settled = await session.scalar(
        update(FactoryScheduledObservation)
        .where(
            *_observation_scope(run, source),
            FactoryScheduledObservation.wrapper_run_id == wrapper_run_id,
            FactoryScheduledObservation.outcome.is_(None),
        )
        .values(outcome=outcome, reason=reason, settled_at=func.now())
        .returning(FactoryScheduledObservation.id)
    )
    return settled is not None


async def _expire_observations(run: _Pass, source: ScheduledSource) -> None:
    """Settle ``unresolved`` every pending run first seen before the lookback."""

    lookback = timedelta(seconds=run.settings.factory_scheduled_lookback_s)
    async with run.sessionmaker() as session:
        now = await session.scalar(select(func.now()))
        assert now is not None
        expired = list(
            await session.scalars(
                update(FactoryScheduledObservation)
                .where(
                    *_observation_scope(run, source),
                    FactoryScheduledObservation.outcome.is_(None),
                    FactoryScheduledObservation.first_seen_at < now - lookback,
                )
                .values(outcome="unresolved", settled_at=func.now())
                .returning(FactoryScheduledObservation.wrapper_run_id)
            )
        )
        await session.commit()
    for wrapper_run_id in expired:
        _record(run, wrapper_run_id, "unresolved", "lookback_expired")


async def _record_scheduled_occurrences(
    run: _Pass, binding: _Binding, admissions: Sequence[ScheduledAdmission]
) -> None:
    """Commit each verified failure occurrence before team policy is read."""

    async with run.sessionmaker() as session:
        for admission in admissions:
            await record_scheduled_test_failure(
                session,
                admission=admission,
                installation_id=run.installation_id,
                agent_id=binding.agent_id,
                binding_id=binding.id,
                commit=True,
            )


def _admission_occurrence(run: _Pass, admission: ScheduledAdmission) -> dict[str, Any]:
    envelope = scheduled_failure_envelope(
        source_system_kind=run.repository.kind,
        source_host=run.repository.host,
        resource_native_id=run.repository.project_id,
        subject_native_id=admission.work_item_key,
        provider_event_id=str(admission.wrapper.run_id),
        sub_result_key=f"run:{admission.wrapper.run_id}",
        occurred_at=None,
        logical_key=admission.work_item_key,
        wrapper_workflow_id=admission.wrapper.workflow_id,
        wrapper_run_id=admission.wrapper.run_id,
        wrapper_attempt=admission.wrapper.attempt,
        cron=admission.wrapper.cron,
        target_ref=admission.target_ref,
        child_workflow_id=admission.child.workflow_id,
        child_run_id=admission.child.run_id,
        child_attempt=admission.child.attempt,
        job=admission.failing_test.job,
        assertion=admission.failing_test.assertion,
        head_sha=admission.head_sha,
        evidence_links=(),
    )
    envelope["connection_provenance"] = {
        "code_host_kind": run.repository.kind,
        "code_host_host": run.repository.host,
        "repository_project_id": run.repository.project_id,
    }
    return envelope


async def _typed_admission_evaluation(
    run: _Pass, admission: ScheduledAdmission
) -> coworker_intake.IntakeEvaluation:
    async with run.sessionmaker() as session:
        return await coworker_intake.evaluate_rules_in(
            session, _admission_occurrence(run, admission)
        )


async def _preflight_admission(
    run: _Pass,
    source: ScheduledSource,
    binding: _Binding,
    typed: coworker_intake.IntakeEvaluation | None = None,
) -> str | None:
    """Return an idle reason when the workflow is refused repair work."""

    from .factory_autonomy_store import WorkflowNotEnrolled

    if typed is not None and typed.outcome in {"match", "denied", "conflict"}:
        if typed.outcome == "conflict":
            return "scheduled_intake_conflict"
        if typed.outcome == "denied":
            return (
                "scheduled_admission_denied"
                if any(match.status == "denied" for match in typed.matches)
                else "scheduled_policy_off"
            )
        selected = typed.selected
        if selected is None or selected.agent_id != binding.agent_id:
            return "scheduled_intake_conflict"
        return None
    try:
        policy = await run.policy.resolve(binding.agent_id, source.workflow)
    except WorkflowNotEnrolled:
        return "scheduled_workflow_not_enrolled"
    except Exception:
        logger.exception("factory scheduled policy for %s unavailable", run.repo)
        return "scheduled_policy_unavailable"
    if policy.level == AutonomyLevel.OFF:
        return "scheduled_policy_off"
    signal = AdmissionSignal("ci_workflow", source.workflow)
    try:
        decision = await coworker_policy.resolve_admission(
            run.sessionmaker, binding.agent_id, signal
        )
    except Exception:
        logger.exception("factory scheduled admission policy for %s unavailable", run.repo)
        return "scheduled_admission_unavailable"
    if isinstance(decision, AdmissionRefused):
        return _admission_idle_reason(decision.reason)
    return None


async def _observe_runs(run: _Pass, source: ScheduledSource, binding: _Binding) -> None:
    from .factory_autonomy_store import WorkflowNotEnrolled

    lookback = timedelta(seconds=run.settings.factory_scheduled_lookback_s)
    async with run.sessionmaker() as session:
        now = await session.scalar(select(func.now()))
        await session.commit()
    assert now is not None
    try:
        listed = await run.resolver.completed_schedule_runs(source, since=now - lookback)
    except _retryable():
        logger.info("factory scheduled run listing for %s deferred", run.repo)
        listed = []
    async with run.sessionmaker() as session:
        if listed:
            await session.execute(
                insert(FactoryScheduledObservation)
                .values(
                    [
                        {
                            "id": uuid.uuid4(),
                            "code_host_kind": run.repository.kind,
                            "code_host_host": run.repository.host,
                            "repository_project_id": run.repository.project_id,
                            "wrapper_workflow_id": source.workflow.workflow_id,
                            "wrapper_run_id": wrapper_run_id,
                            "cron": source.cron,
                        }
                        for wrapper_run_id in listed
                    ]
                )
                .on_conflict_do_nothing()
            )
        # Every unsettled run of this wrapper, listed now or seen before.
        unsettled = sorted(
            await session.scalars(
                select(FactoryScheduledObservation.wrapper_run_id).where(
                    *_observation_scope(run, source),
                    FactoryScheduledObservation.outcome.is_(None),
                )
            )
        )
        await session.commit()
    for wrapper_run_id in unsettled:
        try:
            result = await run.resolver(source, wrapper_run_id)
        except _retryable():
            logger.info("factory scheduled run %s in %s deferred", wrapper_run_id, run.repo)
            continue
        if isinstance(result, ScheduledExclusion):
            await _settle(run, source, wrapper_run_id, result.reason)
            continue
        if not result or any(
            admission.repository != run.repository or admission.wrapper.run_id != wrapper_run_id
            for admission in result
        ):
            await _settle(run, source, wrapper_run_id, "unresolved")
            continue
        # The failure is verified from the source: commit its occurrence
        # before team autonomy or admission policy is evaluated, so a refusal,
        # rollback or restart cannot discard it.
        await _record_scheduled_occurrences(run, binding, result)
        typed_by_admission = [
            await _typed_admission_evaluation(run, admission) for admission in result
        ]
        if any(item.outcome == "conflict" for item in typed_by_admission) or len(
            {
                (item.selected.rule.work_type_id, item.selected.agent_id)
                for item in typed_by_admission
                if item.outcome == "match" and item.selected is not None
            }
        ) > 1:
            _idle(run, "scheduled_intake_conflict")
            continue
        typed = typed_by_admission[0]
        if (
            any(item.outcome == "denied" for item in typed_by_admission)
            and typed.outcome == "no_match"
        ):
            typed = next(item for item in typed_by_admission if item.outcome == "denied")
        typed_selected = (
            typed.selected
            if typed.outcome == "match"
            and typed.selected is not None
            and typed.selected.agent_id == binding.agent_id
            else None
        )
        reason = await _preflight_admission(run, source, binding, typed)
        if reason is not None:
            _idle(run, reason)
            continue
        if run.settings.factory_model_auth_mode == "personal":
            # A scheduled signal has no person to own a personal run (R16).
            await _settle(run, source, wrapper_run_id, "refused", reason="personal_owner_required")
            continue
        try:
            created = await run.resolver.wrapper_created_at(source, wrapper_run_id)
        except _retryable():
            logger.info("factory scheduled run %s in %s deferred", wrapper_run_id, run.repo)
            continue
        signal = (
            AdmissionSignal(
                "ci_workflow",
                source.workflow,
                work_type_id=typed_selected.work_type_id,
                intake_rule_id=typed_selected.rule.id,
            )
            if typed_selected is not None
            else AdmissionSignal("ci_workflow", source.workflow)
        )
        # The whole admission set and the run's outcome commit together
        # (AC5): a stop part way leaves nothing, so the run is resolved
        # again, never settled with part of its admissions. Lock order matches
        # ADR 0307 section 5.3.2: agents FOR KEY SHARE -> scheduled items
        # FOR UPDATE -> coworker_teams FOR SHARE.
        async with run.sessionmaker() as session:
            await session.scalar(
                select(Agent.id)
                .where(Agent.id == binding.agent_id)
                .with_for_update(read=True, key_share=True)
            )
            await ScheduledItems.lock(session, result)
            if typed_selected is not None:
                wt_policy = await coworker_policy.resolve_work_type_policy_in(
                    session,
                    agent_id=binding.agent_id,
                    work_type_id=typed_selected.work_type_id,
                    workflow=None,
                    lock="none",
                )
                if wt_policy is None:
                    await session.rollback()
                    continue
                current = wt_policy.effective
            else:
                try:
                    current = await run.policy.resolve_in(
                        session, binding.agent_id, source.workflow
                    )
                except WorkflowNotEnrolled:
                    await session.rollback()
                    continue
            if current.level == AutonomyLevel.OFF:
                await session.rollback()
                continue
            in_decision = await coworker_policy.resolve_admission_in(
                session, binding.agent_id, signal
            )
            if isinstance(in_decision, AdmissionRefused):
                await session.rollback()
                continue
            admit = ScheduledItems(
                run.sessionmaker,
                agent_id=binding.agent_id,
                binding_id=binding.id,
                policy=current,
                wrapper_created_at=created,
                installation_id=run.installation_id,
            )
            for admission in result:
                await admit.write(session, admission)
            settled = await _settle_in(session, run, source, wrapper_run_id, "admitted", None)
            if settled:
                await session.commit()
            else:
                await session.rollback()
        if settled:
            _record(run, wrapper_run_id, "admitted", None)


async def _record_settlements(session: AsyncSession, *where: ColumnElement[bool]) -> None:
    """Record ``settled_at`` on every unsettled item among ``where`` whose
    WorkItem has ended: cancelled (closing the issue cancels it) or its pull
    request merged. The settlement time is when that happened, not when a pass
    noticed it. A pull request closed unmerged does not settle the item: the
    issue stays open and the WorkItem may publish again, so a person closes
    the issue to end it."""

    lineage_ended = (
        select(ThreadPublicationLineage.updated_at)
        .where(
            ThreadPublicationLineage.id == WorkItem.publication_lineage_id,
            ThreadPublicationLineage.status == "merged",
        )
        .scalar_subquery()
    )
    ended = (
        select(func.coalesce(WorkItem.cancelled_at, lineage_ended))
        .where(WorkItem.id == FactoryScheduledItem.work_item_id)
        .scalar_subquery()
    )
    await session.execute(
        update(FactoryScheduledItem)
        .where(*where, FactoryScheduledItem.settled_at.is_(None), ended.is_not(None))
        .values(settled_at=ended)
    )


class ScheduledItems:
    """`factory_autonomy.AdmitScheduledWork`: one durable item and receipt per
    admission. An item keeps its FIRST origin, agent, binding and policy; a
    later generation takes the ones current when it starts."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        agent_id: uuid.UUID,
        binding_id: uuid.UUID,
        policy: EffectivePolicy,
        wrapper_created_at: datetime,
        installation_id: int | None = None,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._agent_id = agent_id
        self._binding_id = binding_id
        self._policy = policy
        self._wrapper_created_at = wrapper_created_at
        self._installation_id = installation_id

    async def __call__(self, admission: ScheduledAdmission) -> uuid.UUID:
        async with self._sessionmaker() as session:
            await self.lock(session, (admission,))
            item_id = await self.write(session, admission)
            await session.commit()
        return item_id

    @staticmethod
    async def lock(session: AsyncSession, admissions: Sequence[ScheduledAdmission]) -> None:
        """Take every key's lock and its existing item rows, in deterministic
        order, for the caller's transaction.

        Every writer of a key's items holds its lock, so at most one
        generation is unsettled (the partial unique index backs it). Locking
        existing ``FactoryScheduledItem`` rows here before any team policy read
        keeps `_observe_runs` aligned with `_admit_work_item`'s ADR 0307 lock
        order (`agents` -> `factory_scheduled_items` -> `coworker_teams`)."""

        identities = sorted(
            {
                (
                    admission.repository.kind,
                    admission.repository.host,
                    admission.repository.project_id,
                    admission.work_item_key,
                )
                for admission in admissions
            }
        )
        for kind, host, project_id, work_item_key in identities:
            key = json.dumps(["scheduled-item", kind, host, project_id, work_item_key])
            await session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:key, 0))"), {"key": key}
            )
        if identities:
            await session.execute(
                select(FactoryScheduledItem.id)
                .where(
                    tuple_(
                        FactoryScheduledItem.code_host_kind,
                        FactoryScheduledItem.code_host_host,
                        FactoryScheduledItem.repository_project_id,
                        FactoryScheduledItem.work_item_key,
                    ).in_(identities)
                )
                .order_by(FactoryScheduledItem.id)
                .with_for_update()
            )

    async def write(self, session: AsyncSession, admission: ScheduledAdmission) -> uuid.UUID:
        """Write one admission's item and receipt in the caller's transaction,
        which holds the key's lock (`lock`) and commits."""

        repository = admission.repository
        identity = (
            FactoryScheduledItem.code_host_kind == repository.kind,
            FactoryScheduledItem.code_host_host == repository.host,
            FactoryScheduledItem.repository_project_id == repository.project_id,
            FactoryScheduledItem.work_item_key == admission.work_item_key,
        )
        await _record_settlements(session, *identity)
        item_id = await session.scalar(
            select(FactoryScheduledSignal.item_id)
            .join(FactoryScheduledItem, FactoryScheduledItem.id == FactoryScheduledSignal.item_id)
            .where(*identity, FactoryScheduledSignal.wrapper_run_id == admission.wrapper.run_id)
        )
        if item_id is None:
            latest = (
                await session.execute(
                    select(
                        FactoryScheduledItem.id,
                        FactoryScheduledItem.generation,
                        FactoryScheduledItem.settled_at,
                    )
                    .where(*identity)
                    .order_by(FactoryScheduledItem.generation.desc())
                    .limit(1)
                )
            ).one_or_none()
            if latest is None:
                item_id = await self._start(session, admission, generation=1)
            elif latest.settled_at is None or self._wrapper_created_at <= latest.settled_at:
                item_id = latest.id
            else:
                item_id = await self._start(session, admission, generation=latest.generation + 1)
        # The freshness evidence is the newest failure the item holds,
        # its time and its head together (F3); the origin keeps the first.
        await session.execute(
            update(FactoryScheduledItem)
            .where(
                FactoryScheduledItem.id == item_id,
                FactoryScheduledItem.failed_at < self._wrapper_created_at,
            )
            .values(failed_at=self._wrapper_created_at, failed_head_sha=admission.head_sha)
        )
        await session.execute(
            insert(FactoryScheduledSignal)
            .values(
                item_id=item_id,
                wrapper_run_id=admission.wrapper.run_id,
                wrapper_workflow_id=admission.wrapper.workflow_id,
                wrapper_attempt=admission.wrapper.attempt,
                cron=admission.wrapper.cron,
                child_workflow_id=admission.child.workflow_id,
                child_run_id=admission.child.run_id,
                child_attempt=admission.child.attempt,
                job=admission.failing_test.job,
                assertion=admission.failing_test.assertion,
                head_sha=admission.head_sha,
            )
            .on_conflict_do_nothing()
        )
        return item_id

    async def _start(
        self, session: AsyncSession, admission: ScheduledAdmission, *, generation: int
    ) -> uuid.UUID:
        repository = admission.repository
        item_id = uuid.uuid4()
        await session.execute(
            insert(FactoryScheduledItem).values(
                id=item_id,
                code_host_kind=repository.kind,
                code_host_host=repository.host,
                repository_project_id=repository.project_id,
                repository_path=repository.path,
                work_item_key=admission.work_item_key,
                generation=generation,
                agent_id=self._agent_id,
                binding_id=self._binding_id,
                request_id=uuid.uuid4(),
                policy_level=int(self._policy.level),
                policy_version=self._policy.version,
                policy_source=self._policy.source,
                wrapper_workflow_id=admission.wrapper.workflow_id,
                wrapper_run_id=admission.wrapper.run_id,
                wrapper_attempt=admission.wrapper.attempt,
                cron=admission.wrapper.cron,
                target_ref=admission.target_ref,
                child_workflow_id=admission.child.workflow_id,
                child_run_id=admission.child.run_id,
                child_attempt=admission.child.attempt,
                job=admission.failing_test.job,
                assertion=admission.failing_test.assertion,
                head_sha=admission.head_sha,
                failed_at=self._wrapper_created_at,
                failed_head_sha=admission.head_sha,
                # Rows one transaction writes keep their write order.
                created_at=func.clock_timestamp(),
            )
        )
        if generation > 1:
            logger.info(
                "factory scheduled key %s starts generation %s",
                admission.work_item_key,
                generation,
                extra={"item_id": str(item_id), "generation": generation},
            )
        return item_id


# --- items -----------------------------------------------------------------------------


async def _drive_items(
    run: _Pass, bindings: Sequence[_Binding], sources: Sequence[ScheduledSourceSetting]
) -> None:
    async with run.sessionmaker() as session:
        now = await session.scalar(select(func.now()))
        assert now is not None
        ids = list(
            await session.scalars(
                select(FactoryScheduledItem.id)
                .where(
                    *run.scope(),
                    FactoryScheduledItem.terminal_reason.is_(None),
                    FactoryScheduledItem.fixed_at.is_(None),
                    or_(
                        FactoryScheduledItem.work_item_id.is_(None),
                        FactoryScheduledItem.issue_post_ambiguous_at
                        > now - timedelta(seconds=DUPLICATE_SWEEP_SECONDS),
                    ),
                )
                .order_by(FactoryScheduledItem.created_at)
            )
        )
    for item_id in ids:
        try:
            await _drive(run, item_id, bindings, sources)
        except _retryable():
            logger.info("factory scheduled item %s in %s deferred", item_id, run.repo)


async def _load(run: _Pass, item_id: uuid.UUID) -> FactoryScheduledItem | None:
    async with run.sessionmaker() as session:
        item = await session.get(FactoryScheduledItem, item_id)
        if item is not None:
            session.expunge(item)
        return item


def _issue(run: _Pass, number: int) -> TrackerIssueRef:
    tracker = run.tracker
    return TrackerIssueRef(GITHUB, tracker.host, run.repository.project_id, str(number))


def _binding_changed(bindings: Sequence[_Binding], item: FactoryScheduledItem) -> bool:
    """Whether the item's binding no longer serves it (R16): it is no longer
    the sole binding. No binding, another sole one, or several (one may be
    the item's) all end the item, so none waits forever."""

    return len(bindings) != 1 or (bindings[0].id, bindings[0].agent_id) != (
        item.binding_id,
        item.agent_id,
    )


async def _drive(
    run: _Pass,
    item_id: uuid.UUID,
    bindings: Sequence[_Binding],
    sources: Sequence[ScheduledSourceSetting],
) -> None:
    item = await _load(run, item_id)
    if item is None or item.terminal_reason is not None or item.fixed_at is not None:
        return
    if item.work_item_id is None:
        if run.settings.factory_model_auth_mode == "personal":
            # Before any issue POST: an item admitted under service auth
            # that resumes under personal auth never starts (R16).
            await _end_personal_owner_required(run, item)
            return
        if _binding_changed(bindings, item):
            await _end_binding_changed(run, item)
            return
        setting = _setting_for(item, sources)
        if setting is None:
            _log_unconfigured(item)
            return
        allowed = _base_allowed(run, item)
        if allowed is None:
            logger.info("factory scheduled item %s base deferred: default_unknown", item.id)
            return
        if not allowed:
            await _end_base_not_allowed(run, item)
            return
        # Freshness before any issue or WorkItem, on every pass (F3): an
        # interrupted item resumes here too.
        if await _fixed(run, item, sources):
            await _settle_fixed(run, item)
            return
        if item.issue_number is None:
            signal, rule_refusal = await _item_admission_signal(run, item)
            if rule_refusal is not None:
                reason = (
                    "admission_denied"
                    if rule_refusal in {"admission_denied", "policy_off"}
                    else None
                )
                if reason is None:
                    logger.info(
                        "factory scheduled item %s intake conflict", item.id
                    )
                    return
                await _end(run, item.id, reason)
                return
            decision = await coworker_policy.resolve_admission(
                run.sessionmaker, item.agent_id, signal
            )
            if isinstance(decision, AdmissionRefused):
                await _end(run, item.id, _admission_terminal_reason(decision.reason))
                return
            if await _allocate_issue(run, item, test_step=setting.test_step) is None:
                return
            item = await _load(run, item_id)
            assert item is not None
    await _sweep_duplicates(run, item)
    if item.work_item_id is None:
        await _admit_work_item(run, item)


def _base_allowed(run: _Pass, item: FactoryScheduledItem) -> bool | None:
    """Whether the item's target ref is an allowed base under the binding
    policy the repository's label admissions use (`factory_base`); None when
    the answer needs the default branch and the pass did not read one."""

    from .branches import base_allowed
    from .factory_base import bases_for
    from .forges.registry import forges_registry

    entry = bases_for(
        forges_registry(run.settings).github_repository_policy(
            run.repository.path, run.repository.project_id
        )
    )
    allowed = entry.bases if entry is not None else ()
    if not allowed and run.default_branch is None:
        return None
    return base_allowed(item.target_ref, allowed, default_branch=run.default_branch)


async def _end(
    run: _Pass,
    item_id: uuid.UUID,
    reason: str,
    *,
    issue_number: int | None = None,
    post_created_nothing: bool = False,
) -> bool:
    """End an item that has no WorkItem with ``reason``; ``issue_number``
    links that issue in the same write. An item ending with no linked issue
    first closes every marker issue an unknown POST may have created (R10);
    ``post_created_nothing`` says its last POST was definitively refused."""

    if issue_number is None:
        await _close_unlinked_markers(run, item_id, reason, promote=not post_created_nothing)
    values: dict[str, object] = {
        "terminal_reason": reason,
        "terminal_at": func.now(),
        "settled_at": func.now(),
        "issue_post_started_at": None,
    }
    where = [
        FactoryScheduledItem.id == item_id,
        FactoryScheduledItem.terminal_reason.is_(None),
        FactoryScheduledItem.work_item_id.is_(None),
    ]
    if issue_number is not None:
        values["issue_number"] = issue_number
        where.append(FactoryScheduledItem.issue_number.is_(None))
    async with run.sessionmaker() as session:
        ended = await session.scalar(
            update(FactoryScheduledItem)
            .where(*where)
            .values(**values)
            .returning(FactoryScheduledItem.id)
        )
        await session.commit()
    if ended is not None:
        logger.info(
            "factory scheduled item %s ended: %s",
            item_id,
            reason,
            extra={"item_id": str(item_id), "reason": reason},
        )
    return ended is not None


async def _close_unlinked_markers(
    run: _Pass, item_id: uuid.UUID, reason: str, *, promote: bool
) -> None:
    """Before an item with no linked issue ends: a POST that started and
    never recorded its answer counts as ambiguous (``promote``), and after
    any ambiguous POST every open marker issue the listing shows is closed.
    One landing later is closed by the day-long sweep (`_sweep_ended`)."""

    async with run.sessionmaker() as session:
        row = await session.scalar(
            select(FactoryScheduledItem).where(FactoryScheduledItem.id == item_id).with_for_update()
        )
        if row is None or row.issue_number is not None:
            await session.commit()
            return
        started = row.issue_post_started_at
        if (
            promote
            and started is not None
            and (row.issue_post_ambiguous_at is None or row.issue_post_ambiguous_at < started)
        ):
            row.issue_post_ambiguous_at = started
        await session.commit()
        session.expunge(row)
    if row.issue_post_ambiguous_at is None:
        return
    await _close_markers(run, row, keep=None, reason=reason)


async def _close_markers(
    run: _Pass, item: FactoryScheduledItem, *, keep: int | None, reason: str | None
) -> None:
    """Close every open marker issue of the item but ``keep``."""

    for number, state in await _marker_issues(run, item):
        if number == keep or state != "open":
            continue
        await run.tracker.close_issue(
            number,
            f"Curie opened this issue twice for one scheduled failure. #{keep} tracks it;"
            " this one is closed as a duplicate."
            if keep is not None
            else f"Curie stopped this scheduled repair before it started ({reason}),"
            " so this issue is closed.",
        )
        logger.info("factory scheduled item %s closed unlinked issue %s", item.id, number)


def _admission_signal(run: _Pass, item: FactoryScheduledItem) -> AdmissionSignal:
    return AdmissionSignal("ci_workflow", BoundWorkflow(run.repository, item.wrapper_workflow_id))


def _item_occurrence(run: _Pass, item: FactoryScheduledItem) -> dict[str, Any]:
    return scheduled_failure_envelope(
        source_system_kind=run.repository.kind,
        source_host=run.repository.host,
        resource_native_id=run.repository.project_id,
        subject_native_id=item.work_item_key,
        provider_event_id=str(item.wrapper_run_id),
        sub_result_key=f"item:{item.id}",
        occurred_at=item.failed_at,
        logical_key=item.work_item_key,
        wrapper_workflow_id=item.wrapper_workflow_id,
        wrapper_run_id=item.wrapper_run_id,
        wrapper_attempt=item.wrapper_attempt,
        cron=item.cron,
        target_ref=item.target_ref,
        child_workflow_id=item.child_workflow_id,
        child_run_id=item.child_run_id,
        child_attempt=item.child_attempt,
        job=item.job,
        assertion=item.assertion,
        head_sha=item.head_sha,
        evidence_links=(),
    ) | {
        "connection_provenance": {
            "code_host_kind": run.repository.kind,
            "code_host_host": run.repository.host,
            "repository_project_id": run.repository.project_id,
        }
    }


async def _item_admission_signal(
    run: _Pass, item: FactoryScheduledItem
) -> tuple[AdmissionSignal, str | None]:
    """The admission signal for a scheduled item, with any matching rule route.

    A rule that selects a different co-worker than the binding's sole agent is
    a conflict in this delivery: the scheduled item keeps its binding identity.
    """

    envelope = _item_occurrence(run, item)
    async with run.sessionmaker() as session:
        evaluation = await coworker_intake.evaluate_rules_in(session, envelope)
    base = AdmissionSignal(
        "ci_workflow",
        BoundWorkflow(run.repository, item.wrapper_workflow_id),
        occurrence=envelope,
    )
    if evaluation.outcome == "conflict":
        return base, "scheduled_intake_conflict"
    if evaluation.outcome == "denied":
        denied = any(match.status == "denied" for match in evaluation.matches)
        return base, "admission_denied" if denied else "policy_off"
    if evaluation.outcome == "match" and evaluation.selected is not None:
        selected = evaluation.selected
        if selected.agent_id != item.agent_id:
            return base, "scheduled_intake_conflict"
        return (
            AdmissionSignal(
                "ci_workflow",
                BoundWorkflow(run.repository, item.wrapper_workflow_id),
                work_type_id=selected.work_type_id,
                intake_rule_id=selected.rule.id,
                occurrence=envelope,
            ),
            None,
        )
    return base, None


def _admission_idle_reason(reason: AdmissionRefusalReason) -> str:
    if reason == "policy_off":
        return "scheduled_policy_off"
    if reason == "admission_denied":
        return "scheduled_admission_denied"
    return "scheduled_workflow_not_enrolled"


def _admission_terminal_reason(
    reason: AdmissionRefusalReason,
) -> Literal["policy_off", "admission_denied"]:
    return "policy_off" if reason == "policy_off" else "admission_denied"


async def _closed_issue_terminal_reason(
    run: _Pass, issue: TrackerIssueRef, *, gone: bool, pull_request: bool
) -> Literal["policy_off", "admission_denied", "tracker_cancelled"]:
    """Classify an already-closed tracking issue during admission.

    A crash or database failure after ``_end_admission_refused`` closes the
    issue and before ``_end`` commits leaves the issue closed with our app's
    refusal marker comment. Recognizing that marker preserves the refusal
    reason instead of recording ``tracker_cancelled``.
    """

    if gone or pull_request:
        return "tracker_cancelled"
    target = ReplyTarget.on_issue(issue)
    try:
        if await run.tracker.marked_comments.find_marked(target, POLICY_OFF_MARKER) is not None:
            return "policy_off"
        if (
            await run.tracker.marked_comments.find_marked(target, ADMISSION_DENIED_MARKER)
            is not None
        ):
            return "admission_denied"
    except NotFound:
        return "tracker_cancelled"
    return "tracker_cancelled"


def _dispatch_admission_refusal(
    code: str,
) -> Literal["policy_off", "admission_denied"] | None:
    if code == "policy_off":
        return "policy_off"
    if code in ("admission_denied", "trigger_unmatched"):
        return "admission_denied"
    return None


async def _end_with_comment(
    run: _Pass,
    item: FactoryScheduledItem,
    reason: str,
    marker_name: str,
    comment: str,
    *,
    close: bool = False,
) -> None:
    if item.issue_number is not None:
        try:
            if close:
                await run.tracker.close_issue(item.issue_number, comment, marker=marker_name)
            else:
                await run.tracker.marked_comments.upsert_marked(
                    ReplyTarget.on_issue(_issue(run, item.issue_number)), marker_name, comment
                )
        except NotFound:
            if not await _issue_closed_or_gone(run, item.id, item.issue_number):
                return
    await _end(run, item.id, reason)


async def _end_admission_refused(
    run: _Pass,
    item: FactoryScheduledItem,
    reason: Literal["policy_off", "admission_denied"],
) -> None:
    if reason == "policy_off":
        await _end_with_comment(
            run,
            item,
            reason,
            POLICY_OFF_MARKER,
            "Curie will not start this repair: autonomy for this scheduled workflow is set to Off.",
            close=True,
        )
        return
    await _end_with_comment(
        run,
        item,
        reason,
        ADMISSION_DENIED_MARKER,
        "Curie will not start this repair: admission for this scheduled workflow is"
        " denied by team policy.",
        close=True,
    )


def _log_issue_gone(item_id: uuid.UUID, number: int) -> None:
    logger.info(
        "factory scheduled item %s issue %s gone: cleanup complete",
        item_id,
        number,
        extra={"item_id": str(item_id), "reason": "issue_gone"},
    )


async def _issue_closed_or_gone(run: _Pass, item_id: uuid.UUID, number: int) -> bool:
    try:
        state = await run.tracker.issue_state(number)
    except NotFound:
        _log_issue_gone(item_id, number)
        return True
    return not state.pull_request and state.state == "closed"


async def _end_binding_changed(run: _Pass, item: FactoryScheduledItem) -> None:
    """R16: the binding that resolved the item's policy no longer serves it."""

    await _end_with_comment(
        run,
        item,
        "binding_changed",
        BINDING_CHANGED_MARKER,
        "Curie will not start this repair: the agent binding that admitted this"
        " scheduled failure no longer serves the repository.",
    )


async def _end_base_not_allowed(run: _Pass, item: FactoryScheduledItem) -> None:
    """The target ref is not an allowed base for the repository's binding."""

    await _end_with_comment(
        run,
        item,
        "base_not_allowed",
        BASE_NOT_ALLOWED_MARKER,
        f"Curie will not start this repair: `{_fact(item.target_ref)}` is not an allowed"
        " base for this deployment.",
    )


async def _end_personal_owner_required(run: _Pass, item: FactoryScheduledItem) -> None:
    """R16: a scheduled signal has no person to own a personal run."""

    await _end_with_comment(
        run,
        item,
        "personal_owner_required",
        PERSONAL_OWNER_MARKER,
        "Curie will not start this repair: this deployment runs repairs on a person's"
        " model credential, and a scheduled failure has no person to own one.",
    )


async def _creator(run: _Pass) -> str:
    slug = await run.tracker.app_slug()
    if not slug:
        raise Unavailable("app_slug")
    return f"{slug}[bot]"


async def _marker_issues(run: _Pass, item: FactoryScheduledItem) -> list[tuple[int, object]]:
    """The number and state of each App issue carrying the item's marker,
    lowest number first."""

    listed = await run.tracker.issues_created_since(
        item.created_at - _LISTING_SKEW, creator=await _creator(run)
    )
    tag = marker(item.id)
    found = [
        (int(issue["number"]), issue.get("state"))
        for issue in listed
        if isinstance(issue.get("body"), str) and tag in issue["body"]
    ]
    return sorted(found, key=lambda pair: pair[0])


async def _link(run: _Pass, item_id: uuid.UUID, number: int) -> bool:
    async with run.sessionmaker() as session:
        linked = await session.scalar(
            update(FactoryScheduledItem)
            .where(FactoryScheduledItem.id == item_id, FactoryScheduledItem.issue_number.is_(None))
            .values(issue_number=number)
            .returning(FactoryScheduledItem.id)
        )
        await session.commit()
    return linked is not None


async def _allocate_issue(run: _Pass, item: FactoryScheduledItem, *, test_step: str) -> int | None:
    """Link one tracking issue to the item (R3, R10), or None to retry later."""

    async with run.sessionmaker() as session:
        row = await session.scalar(
            select(FactoryScheduledItem).where(FactoryScheduledItem.id == item.id).with_for_update()
        )
        now = await session.scalar(select(func.now()))
        if row is None or row.issue_number is not None or now is None:
            await session.commit()
            return None
        # A POST that started and never recorded a number may have created the
        # issue: a crash, or an ambiguous answer.
        started = row.issue_post_started_at
        if started is not None and (
            row.issue_post_ambiguous_at is None or row.issue_post_ambiguous_at < started
        ):
            row.issue_post_ambiguous_at = started
        ambiguous = row.issue_post_ambiguous_at
        await session.commit()
    if ambiguous is not None:
        if now - ambiguous < timedelta(seconds=ISSUE_RETRY_SECONDS):
            logger.info("factory scheduled item %s issue deferred: post_recent", item.id)
            return None
        found = await _marker_issues(run, item)
        if found:
            adopted, state = found[0]
            if state not in ("open", "closed"):
                logger.info("factory scheduled item %s issue state deferred: unknown", item.id)
                return None
            if state == "closed":
                # A person closed the issue this item would adopt: that
                # cancels the repair before it starts (F5).
                await _end(run, item.id, "tracker_cancelled", issue_number=adopted)
                return None
            await _link(run, item.id, adopted)
            logger.info("factory scheduled item %s adopted issue %s", item.id, adopted)
            return adopted
    async with run.sessionmaker() as session:
        await session.execute(
            update(FactoryScheduledItem)
            .where(FactoryScheduledItem.id == item.id)
            .values(issue_post_started_at=func.now())
        )
        await session.commit()
    try:
        number = await run.tracker.open_issue(
            issue_title(item.assertion), issue_body(item, test_step=test_step)
        )
    except IssuePostUnknown:
        async with run.sessionmaker() as session:
            await session.execute(
                update(FactoryScheduledItem)
                .where(FactoryScheduledItem.id == item.id)
                .values(issue_post_ambiguous_at=FactoryScheduledItem.issue_post_started_at)
            )
            await session.commit()
        logger.info("factory scheduled item %s issue post ambiguous", item.id)
        return None
    except IssuePostRefused as refused:
        # Definitive: the same POST would be refused again (F7). The ended
        # row is the durable count of these.
        await _end(run, item.id, "issue_refused", post_created_nothing=True)
        logger.warning(
            "factory scheduled item %s issue post refused with %s: issue_refused",
            item.id,
            refused.status,
            extra={"item_id": str(item.id), "reason": "issue_refused", "status": refused.status},
        )
        return None
    except ForgeError:
        # Refused for now (a credential, permission or rate limit): this POST
        # created nothing.
        async with run.sessionmaker() as session:
            await session.execute(
                update(FactoryScheduledItem)
                .where(FactoryScheduledItem.id == item.id)
                .values(issue_post_started_at=None)
            )
            await session.commit()
        logger.info("factory scheduled item %s issue post refused", item.id)
        return None
    await _record_posted(run, item.id, number)
    return number


async def _record_posted(run: _Pass, item_id: uuid.UUID, number: int) -> None:
    """Link the issue a POST answered. A seam for the interrupted-delivery test."""

    await _link(run, item_id, number)


async def _sweep_duplicates(run: _Pass, item: FactoryScheduledItem) -> None:
    """For a day after an ambiguous POST, close every open unlinked marker
    issue; an ended item with no linked issue closes them all (R10)."""

    if item.issue_post_ambiguous_at is None:
        return
    if item.issue_number is None and item.terminal_reason is None:
        return
    async with run.sessionmaker() as session:
        now = await session.scalar(select(func.now()))
    assert now is not None
    if now - item.issue_post_ambiguous_at >= timedelta(seconds=DUPLICATE_SWEEP_SECONDS):
        return
    await _close_markers(run, item, keep=item.issue_number, reason=item.terminal_reason)


async def _sweep_ended(run: _Pass) -> None:
    """Keep sweeping an ended item's marker issues for a day after its last
    ambiguous POST: an issue that lands after the item ended is closed too."""

    async with run.sessionmaker() as session:
        rows = list(
            await session.scalars(
                select(FactoryScheduledItem).where(
                    *run.scope(),
                    FactoryScheduledItem.terminal_reason.is_not(None),
                    _in_sweep_window(),
                )
            )
        )
        for row in rows:
            session.expunge(row)
    for item in rows:
        try:
            await _sweep_duplicates(run, item)
        except _retryable():
            logger.info("factory scheduled item %s sweep deferred", item.id)


async def _admit_work_item(run: _Pass, item: FactoryScheduledItem) -> None:
    """Admit the WorkItem under the issue lock with the pre-minted request id."""

    from . import workitem_dispatch
    from .crud.channels import lock_pair
    from .factory_base import ResolvedBase
    from .forges.registry import forges_registry
    from .forges.trackers import issue_link, reply_route
    from .github_factory import lock_issue
    from .workitems.lifecycle import WorkItemOutcome

    assert item.issue_number is not None
    registry = forges_registry(run.settings)
    issue = _issue(run, item.issue_number)
    kind, address, conversation = reply_route(registry, issue, run.repo)
    creator = await _creator(run)
    admission_signal, rule_refusal = await _item_admission_signal(run, item)
    if rule_refusal is not None:
        if rule_refusal in {"admission_denied", "policy_off"}:
            reason: Literal["admission_denied", "policy_off"] = (
                "admission_denied" if rule_refusal == "admission_denied" else "policy_off"
            )
            logger.info("factory scheduled item %s rule refused: %s", item.id, reason)
            await _end_admission_refused(run, item, reason)
        else:
            logger.info("factory scheduled item %s intake conflict", item.id)
            if item.issue_number is not None:
                try:
                    await run.tracker.marked_comments.upsert_marked(
                        ReplyTarget.on_issue(_issue(run, item.issue_number)),
                        "<!-- curie-scheduled-intake-conflict -->",
                        "Curie did not start this scheduled repair because the selected intake "
                        "rules conflict. A person should choose one work type or co-worker and "
                        "retry.\n\n<!-- curie-scheduled-intake-conflict -->\n",
                    )
                except NotFound:
                    pass
        return
    facts = workitem_dispatch.Admission(
        agent_id=item.agent_id,
        kind=kind,
        address=address,
        reply_conversation_id=conversation,
        issue=issue,
        repository=run.repository,
        code_host_installation_id=run.installation_id,
        objective=issue_link(registry, issue, run.repository),
        requester=f"github:app-{run.tracker.app_id}:{creator}",
        request_id=item.request_id,
        # The repair starts on the failing commit (F1): the worker checks the
        # base commit out detached. Publication replays the change onto the
        # target ref's tip when that has moved on.
        base=ResolvedBase(item.target_ref, "default", item.head_sha),
        trigger_label=None,
        model_auth_mode=run.settings.factory_model_auth_mode,
        admission_signal=admission_signal,
    )
    changed = False
    closed = False
    gone = False
    is_pr = False
    closed_reason: Literal["policy_off", "admission_denied", "tracker_cancelled"] | None = None
    refusal_reason: Literal["policy_off", "admission_denied"] | None = None
    admitted: uuid.UUID | None = None
    async with run.sessionmaker() as session:
        await lock_issue(session, issue)
        await session.scalar(
            select(Agent.id)
            .where(Agent.id == item.agent_id)
            .with_for_update(read=True, key_share=True)
        )
        locked = await session.scalar(
            select(FactoryScheduledItem).where(FactoryScheduledItem.id == item.id).with_for_update()
        )
        if (
            locked is None
            or locked.work_item_id is not None
            or locked.terminal_reason is not None
            or locked.fixed_at is not None
            or locked.issue_number != item.issue_number
        ):
            await session.commit()
            return
        # The issue's state now, under the issue lock the cancellation pass
        # takes (F5): a closure during downtime that pass consumed before any
        # WorkItem existed ends the item instead of starting a repair.
        try:
            state = await run.tracker.issue_state(item.issue_number)
        except NotFound:
            closed = True
            gone = True
        else:
            if not state.pull_request and state.state not in ("open", "closed"):
                # Unknown: only a confirmed closure ends the item; retry.
                await session.commit()
                logger.info("factory scheduled item %s issue state deferred: unknown", item.id)
                return
            is_pr = state.pull_request
            closed = is_pr or state.state == "closed"
        # Binding writers lock their binding rows and then the pair advisory
        # lock (`routers/agents.py`), so this takes them in that order: the
        # rows are held against deletion to the commit, then the pair lock
        # orders a concurrent add before or after this decision, and the
        # bindings are read again under it (F6, R16). Lock order here: issue
        # lock, agent row FOR KEY SHARE, item row, binding rows, pair lock.
        if not closed:
            await _current_bindings(session, run.repo, hold=True)
            await lock_pair(session, _GITHUB_SURFACE, run.repo)
            changed = _binding_changed(await _current_bindings(session, run.repo), locked)
        if closed:
            closed_reason = await _closed_issue_terminal_reason(
                run, issue, gone=gone, pull_request=is_pr
            )
            locked.terminal_reason = closed_reason
            locked.terminal_at = locked.settled_at = await session.scalar(select(func.now()))
            locked.issue_post_started_at = None
            await session.commit()
        elif changed:
            await session.commit()
        else:
            async with AsyncSession(
                bind=await session.connection(),
                join_transaction_mode="create_savepoint",
                expire_on_commit=False,
            ) as admission:
                result = await workitem_dispatch.admit(admission, facts)
                admitted = (
                    result.work_item.id
                    if isinstance(result, WorkItemOutcome)
                    and result.request is not None
                    and result.request.id == item.request_id
                    else None
                )
            if admitted is None:
                await session.rollback()
                logger.info(
                    "factory scheduled item %s admission refused: %s",
                    item.id,
                    getattr(result, "code", "request_mismatch"),
                    extra={"item_id": str(item.id), "reason": str(getattr(result, "code", ""))},
                )
                if isinstance(result, workitem_dispatch.DispatchConflict):
                    refusal_reason = _dispatch_admission_refusal(result.code)
                if refusal_reason is None:
                    return
            else:
                pin = (
                    await session.execute(
                        select(WorkItem.memory_rules_state, WorkItem.memory_rules_sha256).where(
                            WorkItem.id == admitted
                        )
                    )
                ).one()
                locked.work_item_id = admitted
                locked.memory_rules_state, locked.memory_rules_sha256 = pin
                await session.commit()
    if closed_reason is not None:
        logger.info(
            "factory scheduled item %s ended: %s",
            item.id,
            closed_reason,
            extra={"item_id": str(item.id), "reason": closed_reason},
        )
        return
    if changed:
        await _end_binding_changed(run, item)
        return
    if refusal_reason is not None:
        await _end_admission_refused(run, item, refusal_reason)
        return
    logger.info("factory scheduled item %s admitted work item %s", item.id, admitted)


# --- freshness (R14, F3, F4) -----------------------------------------------------------


def _setting_for(
    item: FactoryScheduledItem, sources: Sequence[ScheduledSourceSetting]
) -> ScheduledSourceSetting | None:
    return next(
        (
            s
            for s in sources
            if s.wrapper_workflow_id == item.wrapper_workflow_id
            and s.child_workflow_id == item.child_workflow_id
            and s.target_ref == item.target_ref
            and s.job == item.job
        ),
        None,
    )


def _log_unconfigured(item: FactoryScheduledItem) -> None:
    logger.info(
        "factory scheduled item %s: scheduled_source_unconfigured",
        item.id,
        extra={"item_id": str(item.id), "reason": "scheduled_source_unconfigured"},
    )


async def _fixed(
    run: _Pass, item: FactoryScheduledItem, sources: Sequence[ScheduledSourceSetting]
) -> bool | None:
    """Whether a head ahead of the newest failing head passes on the target
    ref since that failure (F3: the pair ``failed_head_sha``, ``failed_at``);
    None when no configured source describes the item any more."""

    setting = _setting_for(item, sources)
    if setting is None:
        _log_unconfigured(item)
        return None
    return await run.resolver.already_fixed(
        _source(run.repository, setting),
        target_ref=item.target_ref,
        head_sha=item.failed_head_sha,
        after=item.failed_at,
    )


async def _check_fixed(run: _Pass, sources: Sequence[ScheduledSourceSetting]) -> None:
    """Stop every admitted repair whose target ref is green again, and finish
    any stop an earlier pass began."""

    async with run.sessionmaker() as session:
        begun = list(
            await session.scalars(
                select(FactoryScheduledItem.id).where(
                    *run.scope(),
                    FactoryScheduledItem.terminal_reason.is_(None),
                    FactoryScheduledItem.fixed_at.is_not(None),
                )
            )
        )
        rows = list(
            await session.scalars(
                select(FactoryScheduledItem)
                .join(WorkItem, WorkItem.id == FactoryScheduledItem.work_item_id)
                .where(
                    *run.scope(),
                    FactoryScheduledItem.terminal_reason.is_(None),
                    FactoryScheduledItem.settled_at.is_(None),
                    FactoryScheduledItem.fixed_at.is_(None),
                    WorkItem.cancelled_at.is_(None),
                    # A WorkItem with a publication lineage is publishing:
                    # left alone (R14), as `_settle_fixed` rechecks under lock.
                    WorkItem.publication_lineage_id.is_(None),
                    ~_execution_in_flight(WorkItem.id),
                )
            )
        )
        for row in rows:
            session.expunge(row)
    for item_id in begun:
        try:
            await _close_fixed(run, item_id)
        except _retryable():
            logger.info("factory scheduled item %s freshness close deferred", item_id)
    for item in rows:
        if item.issue_number is None or item.work_item_id is None:
            continue
        try:
            if await _fixed(run, item, sources):
                await _settle_fixed(run, item)
        except _retryable():
            logger.info("factory scheduled item %s freshness deferred", item.id)


# A started execution request not yet ended: its worker may still publish. A
# queued or waiting request has not started, and its start
# (`lifecycle.start_execution_where`) takes the WorkItem row lock the cancel
# holds, so it is cancelled before it starts or seen running here.
_IN_FLIGHT_REQUEST = ("running", "cancellation_requested")


def _execution_in_flight(
    work_item_id: InstrumentedAttribute[uuid.UUID] | uuid.UUID,
) -> ColumnElement[bool]:
    """The WorkItem has an execution request not yet ended, or a publication
    still in flight: its worker may hold a pull request the lineage does not
    link yet (`crud.lineages` binds only a WorkItem not cancelled), so a
    cancel now would strand it."""

    from .workitems.lifecycle import IN_FLIGHT_PUBLICATION

    return or_(
        exists().where(
            ExecutionRequest.work_item_id == work_item_id,
            ExecutionRequest.status.in_(_IN_FLIGHT_REQUEST),
        ),
        exists().where(
            ExecutionRequest.work_item_id == work_item_id,
            Publication.execution_request_id == ExecutionRequest.id,
            Publication.status.in_(IN_FLIGHT_PUBLICATION),
        ),
    )


async def _settle_fixed(run: _Pass, item: FactoryScheduledItem) -> None:
    """Stop a repair the target ref no longer needs (F4, R14).

    One transaction, under the issue lock and then the WorkItem row lock
    cancellation takes: recheck that nothing was published (a WorkItem that
    gained a publication lineage since the selection is left alone), cancel
    the WorkItem in a savepoint (the shared helper commits its own work,
    which the savepoint confines) and record ``fixed_at``. A stop at any
    point before the commit leaves neither; a cancel conflict changes
    nothing and the next pass checks again. After the commit the issue is
    closed and ``already_fixed`` recorded, which `_check_fixed` finishes on a
    later pass when that fails."""

    from . import factory_admission
    from .github_factory import lock_issue
    from .workitems.lifecycle import lock_work_item

    async with run.sessionmaker() as session:
        if item.issue_number is not None:
            await lock_issue(session, _issue(run, item.issue_number))
        locked = await session.scalar(
            select(FactoryScheduledItem).where(FactoryScheduledItem.id == item.id).with_for_update()
        )
        if locked is None or locked.terminal_reason is not None:
            await session.commit()
            return
        if locked.fixed_at is None and locked.work_item_id is not None:
            work_item = await lock_work_item(session, locked.work_item_id)
            if work_item is not None and work_item.cancelled_at is None:
                if work_item.publication_lineage_id is not None:
                    await session.commit()
                    logger.info(
                        "factory scheduled item %s freshness stop skipped: published",
                        item.id,
                        extra={"item_id": str(item.id), "reason": "published"},
                    )
                    return
                if await session.scalar(select(_execution_in_flight(work_item.id))):
                    # Request transitions take this WorkItem row lock first
                    # (`workitem_dispatch._lock_pair`), so this holds to the
                    # commit. A later pass stops it once the run has ended.
                    await session.commit()
                    logger.info(
                        "factory scheduled item %s freshness stop deferred: in_flight",
                        item.id,
                        extra={"item_id": str(item.id), "reason": "in_flight"},
                    )
                    return
                async with AsyncSession(
                    bind=await session.connection(),
                    join_transaction_mode="create_savepoint",
                    expire_on_commit=False,
                ) as cancelling:
                    result = await factory_admission.cancel_work_item(cancelling, work_item)
                if result.status == "factory_ignored":
                    await session.rollback()
                    logger.info(
                        "factory scheduled item %s freshness cancel deferred: %s",
                        item.id,
                        result.errors,
                        extra={"item_id": str(item.id), "reason": "cancel_conflict"},
                    )
                    return
        if locked.fixed_at is None:
            locked.fixed_at = await session.scalar(select(func.now()))
        await session.commit()
    await _close_fixed(run, item.id)


async def _close_fixed(run: _Pass, item_id: uuid.UUID) -> None:
    item = await _load(run, item_id)
    if item is None or item.terminal_reason is not None or item.fixed_at is None:
        return
    if item.issue_number is not None:
        try:
            await run.tracker.close_issue(
                item.issue_number,
                f"A newer head of `{_fact(item.target_ref)}` passes this test, so the"
                " scheduled failure is already fixed. Curie stopped the repair.",
                marker=ALREADY_FIXED_MARKER,
            )
        except NotFound:
            if not await _issue_closed_or_gone(run, item_id, item.issue_number):
                return
    else:
        await _close_unlinked_markers(run, item_id, "already_fixed", promote=True)
    async with run.sessionmaker() as session:
        await session.execute(
            update(FactoryScheduledItem)
            .where(
                FactoryScheduledItem.id == item_id,
                FactoryScheduledItem.terminal_reason.is_(None),
            )
            .values(
                terminal_reason="already_fixed",
                terminal_at=func.now(),
                settled_at=func.coalesce(FactoryScheduledItem.settled_at, func.now()),
                issue_post_started_at=None,
            )
        )
        await session.commit()
    logger.info(
        "factory scheduled item %s ended: already_fixed",
        item_id,
        extra={"item_id": str(item_id), "reason": "already_fixed"},
    )
