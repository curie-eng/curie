"""Eval endpoints (K1): the matrix grid and the PR-check report callback."""

import re
from datetime import UTC, datetime, timedelta

from aci_protocol import EvalJob
from fastapi import APIRouter, Depends, HTTPException, status

from curie_api.crud import agents as crud_agents
from curie_api.crud import deployments as crud_deployments
from curie_api.crud import versions as crud_versions
from curie_api.schemas.evals import (
    EvalMatrix,
    EvalReportResult,
    EvalTriggerRequest,
    EvalTriggerResult,
)

from ..auth import CallerTenantDep, require_api_key, require_non_principal_administrator
from ..config import get_settings
from ..deps import EvalQueueDep, GitHubReporterDep, LangfuseDep, SessionDep
from ..evalqueue import now_iso
from ..evals import build_matrix
from ..github_checks import GitHubReportError
from ..langfuse import LangfuseReadLimitExceeded
from ..models import Environment
from ..repo_full_name import InvalidRepoFullName
from ..wirebody import EvalReportBody

router = APIRouter(
    prefix="/evals", tags=["evals"], dependencies=[Depends(require_api_key)]
)


def _stream_trace_window(stream_id: str) -> datetime | None:
    """Read the enqueue milliseconds from a concrete Redis stream entry ID."""
    match = re.fullmatch(r"([0-9]{1,20})-([0-9]{1,20})", stream_id)
    if match is None:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "stream_id must be a Redis stream entry ID (<milliseconds>-<sequence>)",
        )
    milliseconds, sequence = map(int, match.groups())
    if max(milliseconds, sequence) > 2**64 - 1 or (milliseconds, sequence) == (0, 0):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, "stream_id is outside the Redis entry ID range"
        )
    # Pinned ClickHouse DateTime64 supports dates through 2299. Validate the
    # enqueue timestamp itself, before allowing clock skew in the query bound.
    # https://github.com/ClickHouse/ClickHouse/blob/v24.8.14.39-lts/docs/en/sql-reference/data-types/datetime64.md
    if milliseconds > 10_413_791_999_999:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT,
            "stream_id timestamp is outside the supported range",
        )
    lower_milliseconds = max(0, milliseconds - 5_000)
    # Langfuse serializes this filter as numeric milliseconds. The pinned
    # ClickHouse parser interprets smaller values as seconds (or rejects them).
    # Omit this optimization for early IDs; exact stream metadata still filters.
    # https://github.com/ClickHouse/ClickHouse/blob/v24.8.14.39-lts/src/IO/ReadHelpers.h
    if lower_milliseconds < 10_413_792_000:
        return None
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=lower_milliseconds)


@router.post("/trigger", response_model=EvalTriggerResult)
async def trigger_eval(
    body: EvalTriggerRequest,
    session: SessionDep,
    queue: EvalQueueDep,
    tenant_id: CallerTenantDep,
) -> EvalTriggerResult:
    # On-demand sibling of the git-push eval fan-out (gitflow.process_push):
    # enqueue the SAME EvalJob onto curie:evals, minus the push-only
    # gate. This does NOT parse the eval-case format (worker/CLI concern); it
    # only resolves and emits agent_id/version_id/sha/suite/bundle_ref.
    # Deliberately exempt from the declared/bound approval-route check (#2447),
    # so a gated bundle with an unbound route is still accepted for an eval: an
    # eval is non-interactive, so an escalation there leaves nobody waiting; the
    # worker's request-time escalation remains the backstop.
    agent = await crud_agents.get_agent(session, body.agent_id, tenant_id=tenant_id)
    if agent is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "agent not found")

    if body.version_id is not None:
        version = await crud_versions.get_version(session, body.version_id, tenant_id=tenant_id)
        if version is None or version.agent_id != agent.id:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND, "version not found for this agent"
            )
        sha = version.commit_sha or version.bundle_sha256
    else:
        deployment = await crud_deployments.get_active_deployment(
            session, agent.id, Environment.dev
        )
        if deployment is None:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                "agent has no active dev deployment to evaluate",
            )
        version = await crud_versions.get_version(
            session, deployment.version_id, tenant_id=tenant_id
        )
        if version is None:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND, "deployed version not found"
            )
        sha = version.commit_sha or deployment.commit_sha or version.bundle_sha256

    if sha is None:
        # Git versions use their commit sha. A local deployment has no commit,
        # so its immutable bundle digest keys the same eval trace dimension.
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "resolved version has neither a commit sha nor a bundle digest; cannot run eval",
        )

    if version.bundle_ref is None:
        # The worker reads eval cases from the built bundle, so a version whose
        # bundle was never built has nothing to evaluate. Reject up front rather
        # than enqueuing an unrunnable job (mirrors the missing-sha guard above).
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            f"version {version.id} has no built bundle; nothing to evaluate",
        )

    suite = body.suite or get_settings().eval_default_suite
    stream_id = await queue.enqueue(
        EvalJob(
            agent_id=agent.id,
            version_id=version.id,
            sha=sha,
            suite=suite,
            bundle_ref=version.bundle_ref,
            target_url=body.target_url,
            model=body.model,
            requested_at=now_iso(),
        )
    )
    return EvalTriggerResult(
        stream_id=stream_id,
        agent_id=agent.id,
        version_id=version.id,
        sha=sha,
        suite=suite,
        bundle_ref=version.bundle_ref,
        model=body.model,
    )


@router.get(
    "/matrix",
    response_model=EvalMatrix,
    dependencies=[Depends(require_non_principal_administrator)],
)
async def eval_matrix(
    lf: LangfuseDep,
    suite: str,
    versions: int = 5,
    stream_id: str | None = None,
) -> EvalMatrix:
    # Filtered by SUITE, the real dimension on eval traces. There is
    # deliberately no agent filter: eval traces are tagged by suite + version,
    # not agent, so an agent param would be dead. Do not re-add one.
    from_timestamp = _stream_trace_window(stream_id) if stream_id is not None else None
    # Matrix outcomes and recorded costs live in metadata (io); it needs no
    # observation, score or metric aggregations, including for historical reads.
    try:
        traces = await lf.list_traces_by_tags(
            ["eval", f"suite:{suite}"],
            from_timestamp=from_timestamp,
            fields="core,io",
            # A unique order prevents omissions when timestamp ties cross pages.
            order_by="id.asc",
            require_complete=True,
        )
    except LangfuseReadLimitExceeded as exc:
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "matrix history exceeds the complete read bound; select a narrower stream_id",
        ) from exc
    if stream_id is not None:
        traces = [
            trace
            for trace in traces
            if (trace.get("metadata") or {}).get("stream_id") == stream_id
        ]
    return build_matrix(traces, suite, versions)


@router.post(
    "/report",
    response_model=EvalReportResult,
    dependencies=[Depends(require_non_principal_administrator)],
)
async def report_eval(
    report: EvalReportBody, reporter: GitHubReporterDep
) -> EvalReportResult:
    # The eval Job (or the fan-out consumer) posts its rollup here on completion;
    # the API turns it into a GitHub commit status. Posting twice is harmless
    # (GitHub statuses are last-write-wins per context), so no dedupe.
    try:
        state = await reporter.report_eval(
            report.repo_full_name,
            report.sha,
            report.passed_count,
            report.total,
            report.target_url,
        )
    except InvalidRepoFullName as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, str(exc)) from exc
    except GitHubReportError as exc:
        # A GitHub rejection is a caller/input problem (unknown repo or commit,
        # bad token), not an API server fault: surface it as a 4xx with the
        # upstream detail instead of a bare 500. A GitHub 404 means the repo or
        # commit does not exist; other 4xx rejections map to 422; only a genuine
        # GitHub server fault (5xx) stays a 5xx (502 Bad Gateway).
        if exc.status_code == status.HTTP_404_NOT_FOUND:
            raise HTTPException(
                status.HTTP_404_NOT_FOUND,
                f"repo or commit not found on GitHub: "
                f"{report.repo_full_name}@{report.sha}",
            ) from exc
        if 400 <= exc.status_code < 500:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_ENTITY,
                f"GitHub rejected the commit-status post "
                f"({exc.status_code}): {exc.detail}",
            ) from exc
        raise HTTPException(
            status.HTTP_502_BAD_GATEWAY,
            f"GitHub commit-status API error ({exc.status_code})",
        ) from exc
    return EvalReportResult(state=state, sha=report.sha)
