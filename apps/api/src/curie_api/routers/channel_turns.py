"""Ordinary channel turns operators join to a hosted connector call.

``POST /channel-turns`` (internal worker token) opens a turn, or returns the
one already stored for that agent and originating event. An approval resume
event id resolves through the approval's ``dedupe_key``, so the pause and the
resume share one id.

``POST /v1/channel-turns/{id}/usage`` (a ``channel.turn`` sandbox token bound
to that id) adds one segment's token counts. Posting the same segment id
again replaces that segment and recomputes the sums.

``PATCH /channel-turns/{id}`` records the outcome and, when the worker sends
them, the end time and the final reply time.

``GET /channel-turns/{id}`` (platform key) is the operator read. It publishes
the id, agent, surface, times, outcome, model, and token counts. It has no
price or cost field.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Annotated, Any, cast

from curie_internal import sandbox_token
from curie_internal.turn_correlation import TURN_USAGE_SCOPE
from fastapi import APIRouter, Depends, Header, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from ..auth import require_internal_worker_token, require_platform_key
from ..config import get_settings
from ..deps import SessionDep
from ..models import Approval, ChannelTurn
from ..resumequeue import parse_resume_event_id

router = APIRouter(prefix="/channel-turns", tags=["channel-turns"])
usage_router = APIRouter(prefix="/v1/channel-turns", tags=["channel-turns"])

_SURFACES = frozenset({"slack", "email"})
_COUNT_FIELDS = (
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "cache_write_tokens",
)
_MAX_SEGMENTS = 32


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ChannelTurnOpen(_Strict):
    agent_id: uuid.UUID
    surface: str
    event_id: str = Field(min_length=1, max_length=512)
    model_id: str | None = Field(default=None, max_length=256)


class ChannelTurnPatch(_Strict):
    outcome: str = Field(min_length=1, max_length=64)
    ended_at: datetime | None = None
    replied_at: datetime | None = None


class UsageModel(_Strict):
    model: str = Field(min_length=1, max_length=256)
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    cached_input_tokens: int = Field(ge=0)
    cache_write_tokens: int = Field(ge=0)


class ChannelTurnUsage(_Strict):
    segment_id: str = Field(min_length=1, max_length=256)
    model_id: str | None = Field(default=None, max_length=256)
    input_tokens: int = Field(ge=0)
    output_tokens: int = Field(ge=0)
    cached_input_tokens: int = Field(ge=0)
    cache_write_tokens: int = Field(ge=0)
    models: list[UsageModel] = Field(default_factory=list, max_length=8)


class ChannelTurnOut(_Strict):
    id: uuid.UUID
    agent_id: uuid.UUID
    surface: str
    started_at: datetime
    replied_at: datetime | None
    ended_at: datetime | None
    outcome: str | None
    model_id: str | None
    input_tokens: int
    output_tokens: int
    cached_input_tokens: int
    cache_write_tokens: int
    segments: list[dict[str, Any]]


def _out(row: ChannelTurn) -> ChannelTurnOut:
    return ChannelTurnOut(
        id=row.id,
        agent_id=row.agent_id,
        surface=row.surface,
        started_at=row.started_at,
        replied_at=row.replied_at,
        ended_at=row.ended_at,
        outcome=row.outcome,
        model_id=row.model_id,
        input_tokens=row.input_tokens,
        output_tokens=row.output_tokens,
        cached_input_tokens=row.cached_input_tokens,
        cache_write_tokens=row.cache_write_tokens,
        segments=list(row.segments or []),
    )


async def _by_origin(
    session: SessionDep, agent_id: uuid.UUID, event_id: str
) -> ChannelTurn | None:
    return cast(
        ChannelTurn | None,
        await session.scalar(
            select(ChannelTurn).where(
                ChannelTurn.agent_id == agent_id, ChannelTurn.event_id == event_id
            )
        ),
    )


async def _origin_event_id(session: SessionDep, event_id: str) -> str:
    """The queue event that opened the turn, following an approval resume."""

    approval_id = parse_resume_event_id(event_id)
    if approval_id is None:
        return event_id
    approval = await session.get(Approval, approval_id)
    if approval is None or not approval.dedupe_key:
        return event_id
    return approval.dedupe_key


@router.post("", dependencies=[Depends(require_internal_worker_token)])
async def open_channel_turn(body: ChannelTurnOpen, session: SessionDep) -> Response:
    if body.surface not in _SURFACES:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="surface")
    origin = await _origin_event_id(session, body.event_id)
    existing = await _by_origin(session, body.agent_id, origin)
    if existing is not None:
        return Response(
            content=_out(existing).model_dump_json(),
            media_type="application/json",
            status_code=status.HTTP_200_OK,
        )
    row = ChannelTurn(
        agent_id=body.agent_id,
        surface=body.surface,
        event_id=origin,
        model_id=body.model_id,
        segments=[],
    )
    session.add(row)
    try:
        await session.commit()
    except IntegrityError:
        await session.rollback()
        existing = await _by_origin(session, body.agent_id, origin)
        if existing is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND, detail="agent not found"
            ) from None
        return Response(
            content=_out(existing).model_dump_json(),
            media_type="application/json",
            status_code=status.HTTP_200_OK,
        )
    await session.refresh(row)
    return Response(
        content=_out(row).model_dump_json(),
        media_type="application/json",
        status_code=status.HTTP_201_CREATED,
    )


@router.patch("/{turn_id}", dependencies=[Depends(require_internal_worker_token)])
async def patch_channel_turn(
    turn_id: uuid.UUID, body: ChannelTurnPatch, session: SessionDep
) -> ChannelTurnOut:
    row = await session.get(ChannelTurn, turn_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="turn not found")
    row.outcome = body.outcome
    if "ended_at" in body.model_fields_set and body.ended_at is not None:
        row.ended_at = body.ended_at
    if "replied_at" in body.model_fields_set and body.replied_at is not None:
        row.replied_at = body.replied_at
    await session.commit()
    await session.refresh(row)
    return _out(row)


@router.get(
    "/{turn_id}",
    response_model=ChannelTurnOut,
    dependencies=[Depends(require_platform_key)],
)
async def get_channel_turn(turn_id: uuid.UUID, session: SessionDep) -> ChannelTurnOut:
    row = await session.get(ChannelTurn, turn_id)
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="turn not found")
    return _out(row)


def _segment_counts(body: ChannelTurnUsage) -> dict[str, int]:
    return {name: int(getattr(body, name)) for name in _COUNT_FIELDS}


def _apply_segment(row: ChannelTurn, body: ChannelTurnUsage) -> None:
    incoming = _segment_counts(body)
    stored = [dict(item) for item in (row.segments or []) if isinstance(item, dict)]
    previous = next(
        (item for item in stored if item.get("segment_id") == body.segment_id), None
    )
    if previous is not None:
        for name in _COUNT_FIELDS:
            row_value = int(getattr(row, name)) - int(previous.get(name) or 0)
            setattr(row, name, max(row_value, 0))
        stored = [item for item in stored if item.get("segment_id") != body.segment_id]
    for name in _COUNT_FIELDS:
        setattr(row, name, int(getattr(row, name)) + incoming[name])
    segment = {"segment_id": body.segment_id, **incoming}
    if body.model_id is not None:
        segment["model_id"] = body.model_id
    if body.models:
        segment["models"] = [item.model_dump() for item in body.models]
    stored.append(segment)
    if len(stored) > _MAX_SEGMENTS:
        stored = stored[-_MAX_SEGMENTS:]
    row.segments = stored
    if row.model_id is None and body.model_id:
        row.model_id = body.model_id


@usage_router.post("/{turn_id}/usage", status_code=status.HTTP_204_NO_CONTENT)
async def record_channel_turn_usage(
    turn_id: uuid.UUID,
    body: ChannelTurnUsage,
    session: SessionDep,
    token: Annotated[str | None, Header(alias="X-API-Key")] = None,
) -> Response:
    settings = get_settings()
    if (
        sandbox_token.decode(
            token or "",
            settings.api_key,
            agent=str(turn_id),
            scope=TURN_USAGE_SCOPE,
        )
        is None
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing or invalid turn usage token",
        )
    row = await session.scalar(
        select(ChannelTurn).where(ChannelTurn.id == turn_id).with_for_update()
    )
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="turn not found")
    _apply_segment(row, body)
    await session.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
