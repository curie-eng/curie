"""Factory run progress ingress and the live status card (#3077).

``POST /v1/work-item-progress/{request_id}`` accepts exactly one credential: a
``work_item.progress`` sandbox token bound to that request id. The platform key
is refused here, so the route has one credential.

``POST /v1/work-item-progress/{request_id}/usage`` takes the same token and
records the turn's per-model token usage (#3223).

``GET /v1/factory/cards/{token}.svg`` carries no auth dependency: GitHub's image
proxy sends no credential, so the 64-hex card token is the capability. The
response is never cached, so the image stays live.
"""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from typing import Annotated, Any

from curie_internal import sandbox_token
from curie_internal.factory_cause import SETTLED_NO_CHANGE, stop_cause
from curie_internal.factory_phase_view import WAIT_CI_PHASE, phase_view
from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from fastapi.responses import JSONResponse
from sqlalchemy import select

from ..config import get_settings
from ..deps import SessionDep
from ..factory_card import CardInput, render_card
from ..factory_no_change import no_change_reason
from ..factory_notices import (
    cause_text,
    is_waiting_on_answers,
    pull_request_outcome,
    question_round_outstanding,
    questions_asked_completion,
    retry_successor,
)
from ..factory_progress import (
    PROGRESS_SCOPE,
    VERIFICATION_PREFLIGHT_PHASE,
    ProgressReport,
    VerificationObservation,
    record_report,
    record_run_handoff,
    record_verification,
)
from ..factory_run_handoff import RunHandoff
from ..factory_usage import PriceBook, UsageReport, get_price_book, record_usage
from ..models import (
    ExecutionRequest,
    ExecutionRequestPhaseReport,
    FactoryStatusComment,
    Publication,
    ThreadPublicationLineage,
    WorkItem,
)

router = APIRouter(tags=["factory-status"])

_CARD_TOKEN = re.compile(r"[0-9a-f]{64}")
_PUBLISHING_STATUSES = ("pending", "approved", "launching", "running")
_CARD_HEADERS = {
    "Cache-Control": "no-cache, max-age=0, must-revalidate",
    "X-Content-Type-Options": "nosniff",
    "Content-Security-Policy": "default-src 'none'; style-src 'unsafe-inline'",
    "Referrer-Policy": "no-referrer",
}
_STATUS_CODES = {
    "request_not_found": status.HTTP_404_NOT_FOUND,
    "no_active_request": status.HTTP_409_CONFLICT,
    "declaration_changed": status.HTTP_409_CONFLICT,
    "report_limit": status.HTTP_429_TOO_MANY_REQUESTS,
    "verification_exists": status.HTTP_409_CONFLICT,
}


async def require_progress_token(
    request_id: uuid.UUID,
    x_api_key: Annotated[str | None, Header()] = None,
) -> None:
    """Accept only a progress token bound to the path's request id."""

    if not x_api_key or not sandbox_token.verify(
        x_api_key, get_settings().api_key, agent=str(request_id), scope=PROGRESS_SCOPE
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing or invalid progress token",
        )


@router.post(
    "/v1/work-item-progress/{request_id}",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_progress_token)],
)
async def report_work_item_progress(
    request_id: uuid.UUID, body: ProgressReport, session: SessionDep
) -> Any:
    result = await record_report(session, token_request_id=request_id, body=body)
    if result.outcome != "recorded":
        return JSONResponse(
            status_code=_STATUS_CODES[result.outcome], content={"code": result.outcome}
        )
    return {"recorded": True, "request_id": str(result.request_id)}


@router.post(
    "/v1/work-item-progress/{request_id}/handoff",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_progress_token)],
)
async def report_work_item_handoff(
    request_id: uuid.UUID, body: RunHandoff, session: SessionDep
) -> Any:
    result = await record_run_handoff(session, token_request_id=request_id, body=body)
    if result.outcome != "recorded":
        return JSONResponse(
            status_code=_STATUS_CODES[result.outcome], content={"code": result.outcome}
        )
    return {"recorded": True, "request_id": str(result.request_id)}


@router.post(
    "/v1/work-item-progress/{request_id}/usage",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_progress_token)],
)
async def report_work_item_usage(
    request_id: uuid.UUID,
    body: UsageReport,
    session: SessionDep,
    price_book: Annotated[PriceBook, Depends(get_price_book)],
) -> Any:
    """Record one turn's per-model token usage on the token's request (#3223).

    A replayed turn is a no-op that still answers 201, so the runner's retry
    is safe.
    """

    if not await record_usage(session, request_id=request_id, body=body, price_book=price_book):
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND, content={"code": "request_not_found"}
        )
    return {"recorded": True, "request_id": str(request_id)}


@router.post(
    "/v1/work-item-progress/{request_id}/verification",
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_progress_token)],
)
async def report_work_item_verification(
    request_id: uuid.UUID, body: VerificationObservation, session: SessionDep
) -> Any:
    result = await record_verification(session, token_request_id=request_id, body=body)
    if result.outcome not in ("recorded", "replayed"):
        return JSONResponse(
            status_code=_STATUS_CODES[result.outcome], content={"code": result.outcome}
        )
    response = {"recorded": True, "request_id": str(result.request_id)}
    if result.outcome == "replayed":
        response["replayed"] = True
    return response


@router.get(
    "/v1/factory/cards/{token}.svg",
    response_class=Response,
    responses={200: {"content": {"image/svg+xml": {}}}},
)
async def factory_status_card(token: str, session: SessionDep) -> Response:
    if not _CARD_TOKEN.fullmatch(token):
        return Response(status_code=status.HTTP_404_NOT_FOUND)
    row = await session.scalar(
        select(FactoryStatusComment).where(FactoryStatusComment.card_token == token)
    )
    if row is None:
        return Response(status_code=status.HTTP_404_NOT_FOUND)
    request = await session.get(ExecutionRequest, row.execution_request_id)
    work_item = await session.get(WorkItem, row.work_item_id)
    if request is None or work_item is None:
        return Response(status_code=status.HTTP_404_NOT_FOUND)
    reports = list(
        await session.scalars(
            select(ExecutionRequestPhaseReport)
            .where(ExecutionRequestPhaseReport.execution_request_id == request.id)
            .order_by(ExecutionRequestPhaseReport.id)
        )
    )
    publishing = (
        await session.scalar(
            select(Publication.id)
            .where(
                Publication.execution_request_id == request.id,
                Publication.status.in_(_PUBLISHING_STATUSES),
            )
            .limit(1)
        )
    ) is not None
    revision_pr: int | None = None
    pr_open = False
    if work_item.publication_lineage_id is not None:
        lineage = (
            await session.execute(
                select(ThreadPublicationLineage.pr_number, ThreadPublicationLineage.status).where(
                    ThreadPublicationLineage.id == work_item.publication_lineage_id
                )
            )
        ).one_or_none()
        if lineage is not None:
            if request.sequence > 1:
                revision_pr = lineage.pr_number
            pr_open = lineage.pr_number is not None and lineage.status == "open"
    terminal = request.terminal_cause if request.terminal_at is not None else None
    settled_no_change = terminal == SETTLED_NO_CHANGE
    settled_text: str | None = None
    if settled_no_change:
        answer = no_change_reason(row.detail)
        settled_text = "Nothing needs to change."
        if answer:
            settled_text += f" {answer}"
        settled_text += " Close the ticket."
    # Any automatic successor, owner loss or ordinary failure (ADR 0269).
    retrying = await retry_successor(session, request) is not None
    latest_note = next(
        (
            report
            for report in reversed(reports)
            if report.phase != VERIFICATION_PREFLIGHT_PHASE and report.note
        ),
        None,
    )
    latest_wait = next(
        (report for report in reversed(reports) if report.phase == WAIT_CI_PHASE), None
    )
    run_handoff = None
    if row.run_handoff is not None:
        try:
            run_handoff = RunHandoff.model_validate(row.run_handoff)
        except ValueError:
            pass
    round_outstanding = await question_round_outstanding(session, work_item.id, request.id)
    body = render_card(
        CardInput(
            repo=work_item.repository_path,
            issue_number=int(work_item.tracker_issue_id),
            title=row.subject_title,
            revision_pr=revision_pr,
            status=request.status,
            publishing=publishing,
            retrying=retrying,
            waiting_on_answers=is_waiting_on_answers(
                request.status,
                terminal,
                work_item.cancelled_at,
                round_outstanding=round_outstanding,
            ),
            questions_asked=questions_asked_completion(request.status, terminal),
            settled_no_change=settled_no_change,
            started_at=request.started_at,
            terminal_at=request.terminal_at,
            now=datetime.now(UTC),
            activity=row.activity,
            note=latest_note.note if latest_note else None,
            note_at=latest_note.reported_at if latest_note else None,
            wait_at=latest_wait.reported_at if latest_wait else None,
            no_pull_request=terminal == "no_pull_request",
            pr_open=pr_open,
            pr_outcome=await pull_request_outcome(session, request.id),
            next_owner=run_handoff.next_owner if run_handoff is not None else None,
            phase_view=phase_view(
                row.declaration or {"phases": [], "loops": []},
                reports,
                request.status,
                request.terminal_cause,
            ),
            cause_text=(
                settled_text
                if settled_no_change
                else cause_text(str(stop_cause(terminal, row.detail)))
                if terminal and terminal != "completed"
                else None
            ),
        )
    )
    return Response(
        content=body,
        media_type="image/svg+xml; charset=utf-8",
        headers=_CARD_HEADERS,
    )
