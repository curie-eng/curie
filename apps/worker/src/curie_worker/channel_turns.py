"""Open and finish the operator record for one ordinary channel turn.

The record's id is the ``X-Curie-Turn-Id`` the runner puts on each hosted
connector call during the turn. An approval resume sends its own queue event
id. The API resolves that id through the approval's ``dedupe_key`` and
returns the record the original turn opened, so the header does not change.

Factory runs are not channel turns. They keep the run identity on the caller
token and this module does not open a record for them.
"""

from __future__ import annotations

import logging
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx
from aci_protocol import QueuedTurn, TurnSource
from aci_protocol.turn import CLUSTER_MESSAGE_ADAPTER
from curie_internal import sandbox_token
from curie_internal.turn_correlation import (
    TURN_ID_HEADER,
    TURN_SEGMENT_HEADER,
    TURN_USAGE_SCOPE,
    TURN_USAGE_TOKEN_HEADER,
    TURN_USAGE_URL_HEADER,
)

from .binding import SANDBOX_TOKEN_TTL_SECONDS
from .config import WorkerConfig

logger = logging.getLogger(__name__)

_OPEN_TIMEOUT_S = 5.0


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


def correlation_headers(config: WorkerConfig, plan: ChannelTurnPlan) -> dict[str, str] | None:
    """Runner control headers for a turn that already has an id."""

    if plan.turn_id is None:
        return None
    headers = {
        TURN_ID_HEADER: plan.turn_id,
        TURN_SEGMENT_HEADER: plan.event_id,
    }
    if not config.api_key:
        return headers
    issued = int(time.time())
    headers[TURN_USAGE_URL_HEADER] = (
        config.runner_facing_api_base_url.rstrip("/")
        + f"/v1/channel-turns/{plan.turn_id}/usage"
    )
    headers[TURN_USAGE_TOKEN_HEADER] = sandbox_token.mint(
        config.api_key,
        agent=plan.turn_id,
        scope=TURN_USAGE_SCOPE,
        exp=issued + SANDBOX_TOKEN_TTL_SECONDS,
    )
    return headers


async def attach_channel_turn(config: WorkerConfig) -> dict[str, str] | None:
    """Open the record if this delivery has not, and return the runner headers."""

    plan = CURRENT.get()
    if plan is None:
        return None
    if plan.turn_id is None:
        plan.turn_id = await _post_open(config, plan)
    return correlation_headers(config, plan)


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
                url, json=finish_fields(outcome, now), headers=headers
            )
    except httpx.HTTPError as exc:
        logger.warning("channel turn finish failed: %s", type(exc).__name__)
        return
    if response.status_code != 200:
        logger.warning("channel turn finish not recorded: status=%s", response.status_code)
