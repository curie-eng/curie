"""Verify scheduled work on the exact published repair head."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Final, Literal, Protocol
from uuid import UUID

import httpx
import redis.asyncio as redis
from redis.exceptions import RedisError

from .config import Settings
from .factory_autonomy import (
    BoundWorkflow,
    ChildRun,
    FailingTest,
    ScheduledAdmission,
    ScheduledDispatchRefused,
    ScheduledDispatchUnsent,
    ScheduledRunUnavailable,
    ScheduledSource,
    Verification,
    WrapperRun,
)
from .factory_run_handoff import safe_tracker_line
from .forges.errors import ForgeError
from .forges.hosts import factory_repair_runs
from .forges.ports import CodeHost
from .forges.registry import forges_registry
from .forges.types import PullRequestRef, PullRequestState, ReplyTarget, RepositoryRef
from .models import FactoryScheduledItem

_SHA = re.compile(r"[0-9a-f]{40}")
_DISPATCH_TTL_S = 86_400
_RECEIPT = re.compile(r"[1-9][0-9]{0,19}")
DISPATCHING: Final = "dispatching"
_RETRY = "retry"
_RETRY_UNSENT = "retry_unsent"
_UNSENT_EXHAUSTED = "unsent_exhausted"
_REDISPATCHING = "redispatching"
_CLAIM_RETRY = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'KEEPTTL')
  return 1
end
return 0
"""
_REFUSED = "refused"
# The terminal cause and verdict reason for a nightly dispatch GitHub refused.
NIGHTLY_DISPATCH_REFUSED = "nightly_dispatch_refused"


class NightlyDispatcher(Protocol):
    async def dispatch_nightly(
        self,
        source: ScheduledSource,
        branch: str,
        head_sha: str,
        *,
        claim: Callable[[], Awaitable[bool]],
    ) -> int | None: ...


@dataclass(frozen=True)
class RepairVerdict:
    reason: str | None
    verification: Verification | None = None
    pending: bool = False

    @property
    def verified(self) -> bool:
        return self.reason is None and self.verification is not None

    def summary(self, head_sha: str) -> str:
        state = "Verified" if self.verified else "Unverified"
        lines = [f"{state} scheduled repair at `{head_sha}`."]
        if self.reason is not None:
            lines.append(f"Reason: `{self.reason}`.")
        nightly = self.verification.full_nightly if self.verification is not None else None
        if nightly is not None:
            lines.append(f"Full nightly run {nightly.run_id}, attempt {nightly.attempt}.")
            if nightly.failed_jobs:
                names = ", ".join(safe_tracker_line(name) for name in nightly.failed_jobs)
                lines.append(f"Other failed jobs: {names}.")
        return "\n".join(lines)


def judge_repair(
    head_sha: str,
    verification: Verification | None,
    reason: str | None,
    *,
    published_job_green: bool,
) -> RepairVerdict:
    if verification is None or verification.head_sha != head_sha:
        return RepairVerdict(reason or "nightly_run_unconfirmed")
    evidence = verification.full_nightly
    if reason is not None or verification.original_assertion != "passed":
        return RepairVerdict(reason or "original_assertion_unverified", verification)
    if (
        evidence is None
        or evidence.origin != "factory_dispatch"
        or evidence.conclusion == "incomplete"
        or evidence.required_job != "success"
    ):
        return RepairVerdict("full_nightly_unverified", verification)
    if not published_job_green:
        return RepairVerdict("published_required_job_unverified", verification)
    return RepairVerdict(None, verification)


def _dispatch_key(request_id: UUID, workflow_id: int, head_sha: str) -> str:
    return f"curie:work-item:nightly-dispatch:{request_id}:{workflow_id}:{head_sha}"


def _claim_value(raw: object) -> object:
    return raw.decode("ascii", errors="replace") if isinstance(raw, bytes) else raw


def _receipt_id(raw: object) -> int | None:
    raw = _claim_value(raw)
    return int(raw) if isinstance(raw, str) and _RECEIPT.fullmatch(raw) else None


async def read_recorded_dispatch(
    valkey: redis.Redis, request_id: UUID, workflow_id: int, head_sha: str
) -> int | Literal["dispatching"] | None:
    raw = _claim_value(await valkey.get(_dispatch_key(request_id, workflow_id, head_sha)))
    if raw in (DISPATCHING, _REDISPATCHING):
        return DISPATCHING
    return _receipt_id(raw)


async def recorded_dispatch(
    valkey: redis.Redis,
    runs: NightlyDispatcher,
    *,
    request_id: UUID,
    source: ScheduledSource,
    branch: str,
    head_sha: str,
    may_dispatch: bool,
) -> int | None:
    """Dispatch once per head, with one retry after a definite failure."""
    key = _dispatch_key(request_id, source.child_workflow_id, head_sha)
    state = _claim_value(await valkey.get(key))
    retry = state in (_RETRY, _RETRY_UNSENT)
    if (state is None or retry) and may_dispatch:

        async def claim() -> bool:
            if retry:
                return bool(await valkey.eval(_CLAIM_RETRY, 1, key, str(state), _REDISPATCHING))
            return bool(await valkey.set(key, DISPATCHING, nx=True, ex=_DISPATCH_TTL_S))

        try:
            run_id = await runs.dispatch_nightly(source, branch, head_sha, claim=claim)
        except (ScheduledDispatchRefused, ScheduledDispatchUnsent) as error:
            if isinstance(error, ScheduledDispatchRefused):
                next_state = _REFUSED if retry else _RETRY
            else:
                next_state = _UNSENT_EXHAUSTED if retry else _RETRY_UNSENT
            try:
                await valkey.set(key, next_state, xx=True, keepttl=True)
            except RedisError:
                # Keep the dispatching claim when the outcome cannot be saved.
                pass
            if next_state == _REFUSED:
                raise
            return None
        if run_id is not None and await valkey.set(key, str(run_id), xx=True, keepttl=True):
            return run_id
        state = _claim_value(await valkey.get(key))
    if state == _REFUSED or (state == _RETRY and not may_dispatch):
        raise ScheduledDispatchRefused
    return _receipt_id(state)


async def unconfirmed_run_ids(
    settings: Settings,
    client: httpx.AsyncClient,
    repository: RepositoryRef,
    installation_id: int | None,
    workflow_id: int,
    branch: str,
    head_sha: str,
    candidates: frozenset[int],
) -> frozenset[int]:
    pilot = settings.factory_scheduled_pilot
    if pilot is None or not installation_id:
        raise ScheduledRunUnavailable("scheduled_verification_unavailable")
    runs = await factory_repair_runs(
        forges_registry(settings),
        client,
        repository=repository,
        installation_id=installation_id,
        pilot=pilot,
    )
    return await runs.unconfirmed_dispatch_run_ids(workflow_id, branch, head_sha, candidates)


async def observe(
    valkey: redis.Redis,
    settings: Settings,
    client: httpx.AsyncClient,
    item: FactoryScheduledItem,
    *,
    request_id: UUID,
    repository: RepositoryRef,
    installation_id: int | None,
    pull_number: int,
    branch: str,
    head_sha: str,
    before_deadline: bool,
) -> RepairVerdict:
    pilot = settings.factory_scheduled_pilot
    if (
        pilot is None
        or not installation_id
        or _SHA.fullmatch(head_sha) is None
        or item.head_sha == head_sha
        or item.repository_project_id != repository.project_id
        or item.code_host_kind != repository.kind
        or item.code_host_host != repository.host
        or (item.job, item.target_ref) != (pilot.job, pilot.target_ref)
    ):
        return RepairVerdict("scheduled_repair_source_unavailable")
    source = ScheduledSource(
        BoundWorkflow(repository, item.wrapper_workflow_id),
        item.cron,
        item.target_ref,
        item.child_workflow_id,
        item.job,
        pilot.test_step,
    )
    admission = ScheduledAdmission(
        repository,
        WrapperRun(item.wrapper_workflow_id, item.wrapper_run_id, item.wrapper_attempt, item.cron),
        item.target_ref,
        ChildRun(item.child_workflow_id, item.child_run_id, item.child_attempt),
        item.head_sha,
        FailingTest(item.job, item.assertion),
        item.work_item_key,
    )
    try:
        runs = await factory_repair_runs(
            forges_registry(settings),
            client,
            repository=repository,
            installation_id=installation_id,
            pilot=pilot,
        )
        if not await runs.read_repair_job(source, pull_number, branch, head_sha):
            return RepairVerdict("published_required_job_unverified", pending=before_deadline)
        run_id = await recorded_dispatch(
            valkey,
            runs,
            request_id=request_id,
            source=source,
            branch=branch,
            head_sha=head_sha,
            may_dispatch=before_deadline,
        )
        if run_id is None:
            return RepairVerdict("nightly_dispatch_unconfirmed", pending=before_deadline)
        verification, reason = await runs.observe_repair(
            source, admission, run_id, branch, head_sha
        )
        if verification is None:
            return RepairVerdict(
                reason or "nightly_run_unconfirmed",
                pending=before_deadline and reason == "nightly_run_unconfirmed",
            )
    except ScheduledDispatchRefused:
        return RepairVerdict(NIGHTLY_DISPATCH_REFUSED)
    except ScheduledRunUnavailable as unavailable:
        return RepairVerdict(str(unavailable), pending=before_deadline)
    except (ForgeError, RedisError):
        return RepairVerdict("scheduled_verification_unavailable", pending=before_deadline)
    return judge_repair(head_sha, verification, reason, published_job_green=True)


async def post_verdict(
    code_host: CodeHost,
    pull: PullRequestRef,
    *,
    branch: str,
    base_ref: str,
    head_sha: str,
    verdict: RepairVerdict,
) -> bool:
    current = await code_host.read_pull_request(pull)
    if (
        current.state is not PullRequestState.OPEN
        or current.head_sha != head_sha
        or current.head_ref != branch
        or current.base_ref != base_ref
    ):
        return False
    await code_host.marked_comments.upsert_marked(
        ReplyTarget.on_pull_request(pull),
        f"curie-scheduled-verification:{head_sha}",
        verdict.summary(head_sha),
    )
    return True
