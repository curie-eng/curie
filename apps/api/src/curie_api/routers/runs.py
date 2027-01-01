"""Langfuse read proxy powering the Runs view."""

import asyncio
import re
from collections.abc import Callable, Coroutine
from typing import Any

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from fastapi.routing import APIRoute

from curie_api.schemas.evals import EvalCaseOut
from curie_api.schemas.observability import TraceTree

from ..auth import CallerTenantDep, require_api_key, require_non_principal_administrator
from ..deps import LangfuseDep
from ..evalcase import trace_to_eval_case
from ..langfuse import (
    LangfuseReadLimitExceeded,
    LangfuseTraceNotFound,
    build_tree,
    hoist_approval_decision,
    hoist_sandbox_id,
)
from ..metrics import agent_trace_filter


class LangfuseRoute(APIRoute):
    """Map upstream Langfuse read failures to a readable 502 across the router."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def read_failure(request: Request) -> Response:
            try:
                return await handler(request)
            except httpx.HTTPStatusError as exc:
                raise HTTPException(
                    status.HTTP_502_BAD_GATEWAY,
                    f"langfuse read failed: upstream {exc.response.status_code}",
                ) from exc
            except httpx.TransportError as exc:
                raise HTTPException(
                    status.HTTP_502_BAD_GATEWAY,
                    "langfuse read failed: upstream unreachable",
                ) from exc

        return read_failure


router = APIRouter(
    prefix="/langfuse",
    tags=["langfuse"],
    dependencies=[Depends(require_api_key)],
    route_class=LangfuseRoute,
)

# Trace ids reach Langfuse's URL path (`/api/public/traces/{id}`), so restrict
# them to the safe id charset (OTel hex, UUIDs, cuids) — no `/`, `.`, or `..`
# that could traverse into other upstream paths.
_TRACE_ID_RE = re.compile(r"\A[A-Za-z0-9_-]{1,128}\Z")

# Observations can land before the trace row is readable. A 404 from the
# trace GET is the same not-ready condition as an empty observation list.
_TRACE_NOT_READY = "trace has no observations yet"


async def _trace_or_not_ready(lf: LangfuseDep, trace_id: str) -> dict[str, Any]:
    try:
        return await lf.get_trace(trace_id)
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code != status.HTTP_404_NOT_FOUND:
            raise
        raise HTTPException(status.HTTP_404_NOT_FOUND, _TRACE_NOT_READY) from exc
    except LangfuseReadLimitExceeded as exc:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, "trace exceeds read limit") from exc
    except LangfuseTraceNotFound as exc:
        raise HTTPException(status.HTTP_404_NOT_FOUND, _TRACE_NOT_READY) from exc


async def _trace_observations(lf: LangfuseDep, trace_id: str) -> list[dict[str, Any]]:
    try:
        return await lf.get_observations(trace_id)
    except LangfuseReadLimitExceeded as exc:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, "trace exceeds read limit") from exc


@router.get("/traces", dependencies=[Depends(require_non_principal_administrator)])
async def list_traces(
    lf: LangfuseDep, limit: int = 20, agent_id: str | None = None
) -> list[dict[str, object]]:
    # With agent_id, filter to that agent's runs by the trace-name token
    # (agent-<id>); without it, list all recent traces.
    name_contains = agent_trace_filter(agent_id) if agent_id else None
    try:
        return await lf.list_traces(limit, name_contains)
    except LangfuseReadLimitExceeded as exc:
        raise HTTPException(status.HTTP_502_BAD_GATEWAY, "trace exceeds read limit") from exc


async def _load_trace_and_observations(
    lf: LangfuseDep, trace_id: str
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    obs_result, trace_result = await asyncio.gather(
        _trace_observations(lf, trace_id),
        _trace_or_not_ready(lf, trace_id),
        return_exceptions=True,
    )
    if isinstance(obs_result, asyncio.CancelledError):
        raise obs_result
    if isinstance(trace_result, asyncio.CancelledError):
        raise trace_result
    if isinstance(obs_result, BaseException):
        raise obs_result
    if isinstance(trace_result, (httpx.HTTPStatusError, httpx.TransportError)):
        raise trace_result
    if not obs_result:
        raise HTTPException(status.HTTP_404_NOT_FOUND, _TRACE_NOT_READY)
    if isinstance(trace_result, BaseException):
        raise trace_result
    return trace_result, obs_result


@router.get("/traces/{trace_id}", response_model=TraceTree)
async def get_trace(
    trace_id: str, lf: LangfuseDep, tenant_id: CallerTenantDep
) -> TraceTree:
    if not _TRACE_ID_RE.match(trace_id):
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST, "invalid trace id"
        )
    if tenant_id is not None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, _TRACE_NOT_READY)
    trace, observations = await _load_trace_and_observations(lf, trace_id)
    return TraceTree(
        trace=trace,
        tree=build_tree(observations),
        sandbox_id=hoist_sandbox_id(trace, observations),
        approval_decision=hoist_approval_decision(trace, observations),
    )


@router.post("/traces/{trace_id}/eval-case", response_model=EvalCaseOut)
async def promote_trace_to_eval_case(
    trace_id: str, lf: LangfuseDep, tenant_id: CallerTenantDep
) -> EvalCaseOut:
    """Promote a real trace into an anonymized, runnable eval case (#259).

    Reads the trace + its observations, extracts the conversation input/output,
    anonymizes them (emails, Slack ids, phone numbers, credential-shaped tokens),
    and emits an EvalCase conforming to the frozen eval-case format. 404s when the
    trace has no observations yet, matching the read path.
    """
    if not _TRACE_ID_RE.match(trace_id):
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "invalid trace id")
    if tenant_id is not None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, _TRACE_NOT_READY)
    trace, observations = await _load_trace_and_observations(lf, trace_id)
    return trace_to_eval_case(trace_id, trace, observations)
