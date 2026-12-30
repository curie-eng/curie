"""Open and finish the operator record for one ordinary channel turn.

The record's id is the ``X-Curie-Turn-Id`` the runner puts on each hosted
connector call during the turn. The worker mints that id before it asks the
API to store the row. An approval resume sends its own queue event id. The
API walks the approval chain back to the event that opened the turn and
returns that row, so the header does not change.

The runner returns each segment's token counts with the turn result. This
module records them on the worker token, keyed by the segment's queue event
id. Factory runs are not channel turns. They keep the run identity on the
caller token and this module does not open a record for them.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Awaitable, Callable, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
from aci_protocol import QueuedTurn, TurnSource
from aci_protocol.turn import CLUSTER_MESSAGE_ADAPTER
from curie_internal.turn_correlation import TURN_ID_HEADER, TURN_SEGMENT_HEADER

from .config import WorkerConfig

logger = logging.getLogger(__name__)

_OPEN_TIMEOUT_S = 5.0
_USAGE_ATTEMPTS = 3
_USAGE_BACKOFF_S = (0.05, 0.2)


@dataclass
class ChannelTurnPlan:
    """The turn this delivery will open, once a runner turn actually starts."""

    agent_id: uuid.UUID
    surface: str
    event_id: str
    model_id: str | None
    turn_id: str | None = None


CURRENT: ContextVar[ChannelTurnPlan | None] = ContextVar("curie_channel_turn", default=None)


def channel_surface(qevent: QueuedTurn, *, factory_work_item: bool) -> str | None:
    """``slack`` or ``email`` for a person's channel turn, else None.

    Mail arrives as source ``slack`` (a person, not a job) with reply kind
    ``email``. Jobs, cluster-message relays, and factory runs are not
    ordinary channel turns.
    """

    handle = qevent.reply_handle
    if factory_work_item or handle is None or qevent.source is not TurnSource.SLACK:
        return None
    if handle.adapter == CLUSTER_MESSAGE_ADAPTER:
        return None
    if handle.kind == "slack":
        return "slack"
    if handle.kind == "email":
        return "email"
    return None


def finish_fields(outcome: str, now: datetime) -> dict[str, str]:
    """The patch for a completed segment of the turn.

    A pause for approval keeps the record open: no end time and no final
    reply time. A delivered reply records both clocks. Any other finish
    records the end time only.
    """

    body = {"outcome": outcome}
    if outcome == "awaiting-approval":
        return body
    stamp = now.astimezone(UTC).isoformat()
    body["ended_at"] = stamp
    if outcome == "delivered":
        body["replied_at"] = stamp
    return body


def _worker_headers(config: WorkerConfig) -> dict[str, str] | None:
    if not config.internal_worker_token or not config.api_base_url:
        return None
    return {"X-Curie-Worker-Token": config.internal_worker_token}


async def _post_open(config: WorkerConfig, plan: ChannelTurnPlan) -> str | None:
    headers = _worker_headers(config)
    if headers is None:
        return None
    payload: dict[str, Any] = {
        "id": plan.turn_id,
        "agent_id": str(plan.agent_id),
        "surface": plan.surface,
        "event_id": plan.event_id,
    }
    if plan.model_id:
        payload["model_id"] = plan.model_id
    url = config.api_base_url.rstrip("/") + "/channel-turns"
    try:
        async with httpx.AsyncClient(timeout=_OPEN_TIMEOUT_S) as client:
            response = await client.post(url, json=payload, headers=headers)
    except httpx.HTTPError as exc:
        logger.warning("channel turn open failed: %s", type(exc).__name__)
        return None
    if response.status_code not in (200, 201):
        logger.warning("channel turn open not recorded: status=%s", response.status_code)
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    turn_id = body.get("id") if isinstance(body, dict) else None
    if not isinstance(turn_id, str) or not turn_id:
        return None
    return turn_id


def correlation_headers(plan: ChannelTurnPlan) -> dict[str, str] | None:
    """Runner control headers for a turn that already has an id."""

    if plan.turn_id is None:
        return None
    return {
        TURN_ID_HEADER: plan.turn_id,
        TURN_SEGMENT_HEADER: plan.event_id,
    }


async def attach_channel_turn(config: WorkerConfig) -> dict[str, str] | None:
    """Mint the id, open the record, and return the runner headers.

    The id exists before the open call. A failed open still returns it, so
    the connector calls of this turn stay correlated. A successful open
    replaces it with the id the API already stored for this turn.
    """

    plan = CURRENT.get()
    if plan is None:
        return None
    if plan.turn_id is None:
        plan.turn_id = str(uuid.uuid4())
    recorded = await _post_open(config, plan)
    if recorded is not None:
        plan.turn_id = recorded
    return correlation_headers(plan)


def _identity(plan: ChannelTurnPlan) -> dict[str, str]:
    return {
        "agent_id": str(plan.agent_id),
        "surface": plan.surface,
        "event_id": plan.event_id,
    }


async def record_segment(
    config: WorkerConfig,
    usage: Mapping[str, Any] | None,
    *,
    pause: Callable[[float], Awaitable[None]] | None = None,
) -> None:
    """Store one segment's counts. The segment id is this delivery's event id.

    The same event posted again replaces that segment, so a retry or a worker
    restart does not add the counts a second time. A transport error or a 5xx
    is tried a few times. A missing record is created from the plan. A failure
    never fails the turn.

    ``pause`` waits between attempts. Tests pass their own so they do not
    sleep. Production waits on the clock.
    """

    plan = CURRENT.get()
    headers = _worker_headers(config)
    if plan is None or plan.turn_id is None or headers is None or not isinstance(usage, Mapping):
        return
    counts: dict[str, int] = {}
    for name in (
        "input_tokens",
        "output_tokens",
        "cached_input_tokens",
        "cache_write_tokens",
    ):
        value = usage.get(name, 0)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return
        counts[name] = value
    if not any(counts.values()):
        return
    payload: dict[str, Any] = {
        "segment_id": plan.event_id,
        **_identity(plan),
        **counts,
    }
    model_id = usage.get("model_id")
    if isinstance(model_id, str) and model_id:
        payload["model_id"] = model_id
    url = config.api_base_url.rstrip("/") + f"/channel-turns/{plan.turn_id}/usage"
    wait = asyncio.sleep if pause is None else pause
    last_status: int | None = None
    error_name: str | None = None
    for attempt in range(_USAGE_ATTEMPTS):
        try:
            async with httpx.AsyncClient(timeout=_OPEN_TIMEOUT_S) as client:
                response = await client.post(url, json=payload, headers=headers)
        except httpx.HTTPError as exc:
            last_status = None
            error_name = type(exc).__name__
        else:
            if response.status_code == 204:
                return
            last_status = response.status_code
            error_name = None
            if response.status_code < 500:
                break
        if attempt + 1 < _USAGE_ATTEMPTS:
            await wait(_USAGE_BACKOFF_S[attempt])
    logger.warning(
        "channel turn usage not recorded turn_id=%s segment_id=%s attempts=%s status=%s error=%s",
        plan.turn_id,
        plan.event_id,
        attempt + 1,
        last_status if last_status is not None else "-",
        error_name or "-",
    )


async def finish_channel_turn(config: WorkerConfig, outcome: str, *, now: datetime) -> None:
    """Record the outcome. A missing record never fails the turn."""

    plan = CURRENT.get()
    headers = _worker_headers(config)
    if plan is None or plan.turn_id is None or headers is None:
        return
    url = config.api_base_url.rstrip("/") + f"/channel-turns/{plan.turn_id}"
    try:
        async with httpx.AsyncClient(timeout=_OPEN_TIMEOUT_S) as client:
            response = await client.patch(
                url, json={**finish_fields(outcome, now), **_identity(plan)}, headers=headers
            )
    except httpx.HTTPError as exc:
        logger.warning("channel turn finish failed: %s", type(exc).__name__)
        return
    if response.status_code != 200:
        logger.warning("channel turn finish not recorded: status=%s", response.status_code)
