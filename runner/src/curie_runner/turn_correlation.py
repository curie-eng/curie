"""The channel turn id held while one runner turn is open.

Hosted connector HTTP clients outlive a single turn, so the id cannot be
baked into the session headers at boot. The relay reads ``turn_id`` when it
sends each request. The worker sends the id, the segment id, and a usage
capability as control headers on ``POST /v1/event``. They are not ACI fields.

Factory runs leave the holder closed. Their connector calls keep the run
identity the caller proxy sets from the caller token.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from typing import Any

import aiohttp
from claude_agent_sdk import ResultMessage
from curie_internal.turn_correlation import (
    TURN_ID_HEADER,
    TURN_SEGMENT_HEADER,
    TURN_USAGE_TOKEN_HEADER,
    TURN_USAGE_URL_HEADER,
)

from .usage_report import _USAGE_KEYS, _WIRE_KEYS, _count, _parse_model_usage

logger = logging.getLogger(__name__)

_TURN_ID = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
)
_TIMEOUT_S = 5.0


class TurnCorrelation:
    """One process's current channel turn, and the usage it has already seen."""

    def __init__(self) -> None:
        self.turn_id: str | None = None
        self._segment_id: str | None = None
        self._url: str | None = None
        self._token: str | None = None
        # Absolute per-model totals already observed in this process. The SDK's
        # model_usage on a long-lived session is a running total.
        self._cumulative: dict[str, dict[str, int]] = {}

    def open(self, headers: Mapping[str, str] | None) -> None:
        """Adopt the turn the worker named, or clear it when the headers omit one."""

        self.turn_id = None
        self._segment_id = None
        self._url = None
        self._token = None
        if not headers:
            return
        turn_id = str(headers.get(TURN_ID_HEADER) or "").strip()
        if _TURN_ID.fullmatch(turn_id):
            self.turn_id = turn_id
        segment = str(headers.get(TURN_SEGMENT_HEADER) or "").strip()
        if (
            segment
            and len(segment) <= 256
            and not any(character.isspace() for character in segment)
        ):
            self._segment_id = segment
        url = str(headers.get(TURN_USAGE_URL_HEADER) or "").strip()
        token = str(headers.get(TURN_USAGE_TOKEN_HEADER) or "").strip()
        if url.startswith(("https://", "http://")) and token:
            self._url = url
            self._token = token

    def close(self) -> None:
        """Drop the turn id so a later call in this process does not reuse it."""

        self.turn_id = None
        self._segment_id = None
        self._url = None
        self._token = None

    def _delta(
        self, message: ResultMessage, primary_model: str | None
    ) -> tuple[str | None, dict[str, int], list[dict[str, Any]]]:
        model_usage = getattr(message, "model_usage", None)
        parsed = _parse_model_usage(model_usage) if isinstance(model_usage, dict) else {}
        models: list[dict[str, Any]] = []
        if parsed:
            decreased = any(
                counts[key] < self._cumulative.get(model, {}).get(key, 0)
                for model, counts in parsed.items()
                for key in _WIRE_KEYS
            )
            if decreased:
                self._cumulative = {}
            delta: dict[str, dict[str, int]] = {}
            for model, counts in parsed.items():
                prior = self._cumulative.get(model, {})
                turned = {
                    key: max(counts[key] - prior.get(key, 0), 0) for key in _WIRE_KEYS
                }
                if any(turned.values()):
                    delta[model] = turned
            merged = {model: dict(counts) for model, counts in self._cumulative.items()}
            for model, counts in parsed.items():
                merged[model] = dict(counts)
            self._cumulative = merged
            chosen = primary_model if primary_model in delta else next(iter(delta), primary_model)
        else:
            usage = getattr(message, "usage", None)
            if not isinstance(usage, dict) or primary_model is None:
                return primary_model, {}, []
            counts = {wire: _count(usage.get(source)) for source, wire in _USAGE_KEYS.items()}
            if not any(counts.values()):
                return primary_model, {}, []
            delta = {primary_model: counts}
            chosen = primary_model
        totals = dict.fromkeys(_WIRE_KEYS, 0)
        for model, counts in delta.items():
            if not any(counts.get(key, 0) for key in _WIRE_KEYS):
                continue
            entry = {"model": model}
            for key in _WIRE_KEYS:
                value = int(counts.get(key, 0))
                entry[key] = value
                totals[key] += value
            models.append(entry)
        return chosen, totals, models

    async def report(self, message: ResultMessage, primary_model: str | None) -> None:
        """POST this segment's token counts. A failure never fails the turn."""

        if (
            self.turn_id is None
            or self._segment_id is None
            or self._url is None
            or self._token is None
        ):
            return
        try:
            model_id, totals, models = self._delta(message, primary_model)
        except Exception as exc:  # noqa: BLE001 - never fail the turn over a usage line
            logger.warning("channel turn usage build failed: %s", type(exc).__name__)
            return
        if not models:
            return
        body: dict[str, Any] = {
            "segment_id": self._segment_id,
            "model_id": model_id,
            **totals,
            "models": models,
        }
        timeout = aiohttp.ClientTimeout(total=_TIMEOUT_S)
        status: int | None = None
        try:
            async with (
                aiohttp.ClientSession(timeout=timeout) as session,
                session.post(self._url, json=body, headers={"X-API-Key": self._token}) as response,
            ):
                status = response.status
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.warning("channel turn usage transport failure: %s", type(exc).__name__)
            return
        if status is None or status >= 300:
            logger.warning("channel turn usage not recorded: status=%s", status)
