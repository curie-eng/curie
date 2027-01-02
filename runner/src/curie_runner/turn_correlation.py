"""The channel turn id held while one runner turn is open.

Hosted connector HTTP clients outlive a single turn, so the id cannot be
baked into the session headers at boot. The relay reads ``turn_id`` when it
sends each request. The worker sends the id as a control header on
``POST /v1/event``. It is not an ACI field.

The segment's token counts stay in this process until the turn result is
written. The worker records them. A failed record does not move the
baseline, so a later result in this process can still report the counts.

Factory runs leave the holder closed. Their connector calls keep the run
identity the caller proxy sets from the caller token.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from typing import Any

from curie_internal.turn_correlation import TURN_ID_HEADER
from opentelemetry.context import Context

from .usage_report import (
    _USAGE_KEYS,
    _WIRE_KEYS,
    _count,
    _parse_model_usage,
    add_call_usage,
)

logger = logging.getLogger(__name__)

_TURN_ID = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
)


class TurnCorrelation:
    """One process's current channel turn, and the usage it has already seen."""

    def __init__(self) -> None:
        self.turn_id: str | None = None
        self.trace_context: Context | None = None
        # Absolute per-model totals already handed to the worker. The SDK's
        # model_usage on a long-lived session is a running total.
        self._cumulative: dict[str, dict[str, int]] = {}
        self._counted_calls: dict[str, dict[str, int]] = {}
        self._observed: dict[str, int] = dict.fromkeys(_WIRE_KEYS, 0)
        self._observed_model: str | None = None
        self._usage: dict[str, Any] | None = None

    def open(self, headers: Mapping[str, str] | None) -> None:
        """Adopt the turn the worker named, or clear it when the headers omit one."""

        self.turn_id = None
        self.trace_context = None
        self._counted_calls = {}
        self._observed = dict.fromkeys(_WIRE_KEYS, 0)
        self._observed_model = None
        self._usage = None
        if not headers:
            return
        turn_id = str(headers.get(TURN_ID_HEADER) or "").strip()
        if _TURN_ID.fullmatch(turn_id):
            self.turn_id = turn_id

    def observe(self, message: Any) -> None:
        """Keep one response's counts when the turn has no result yet.

        ``message`` is an assistant message, or the ``ModelCallUsage`` that
        brings the final counts of a response under the same id.
        """

        if self.turn_id is None:
            return
        usage = getattr(message, "usage", None)
        model = getattr(message, "model", None)
        if not isinstance(usage, dict):
            return
        if isinstance(model, str) and model:
            self._observed_model = model
        message_id = getattr(message, "message_id", None)
        counted: dict[str, int] = {}
        if isinstance(message_id, str) and message_id:
            counted = self._counted_calls.setdefault(message_id, {})
        add_call_usage(self._observed, counted, usage)

    def _store(self, model_id: str | None, totals: Mapping[str, int]) -> None:
        if not any(int(totals.get(key, 0)) for key in _WIRE_KEYS):
            return
        body: dict[str, Any] = {key: int(totals.get(key, 0)) for key in _WIRE_KEYS}
        if model_id:
            body["model_id"] = model_id
        self._usage = body
        self._observed = dict.fromkeys(_WIRE_KEYS, 0)

    def _capture(self, message: Any, primary_model: str | None) -> None:
        model_usage = getattr(message, "model_usage", None)
        parsed = _parse_model_usage(model_usage) if isinstance(model_usage, dict) else {}
        if parsed:
            decreased = any(
                counts[key] < self._cumulative.get(model, {}).get(key, 0)
                for model, counts in parsed.items()
                for key in _WIRE_KEYS
            )
            baseline = {} if decreased else self._cumulative
            totals: dict[str, int] = dict.fromkeys(_WIRE_KEYS, 0)
            chosen = primary_model
            for model, counts in parsed.items():
                prior = baseline.get(model, {})
                turned = {key: max(counts[key] - prior.get(key, 0), 0) for key in _WIRE_KEYS}
                if not any(turned.values()):
                    continue
                if chosen is None or chosen not in parsed:
                    chosen = model
                for key in _WIRE_KEYS:
                    totals[key] += turned[key]
            if not any(totals.values()):
                return
            merged = {model: dict(counts) for model, counts in baseline.items()}
            for model, counts in parsed.items():
                merged[model] = dict(counts)
            self._store(chosen if chosen in parsed else primary_model, totals)
            self._cumulative = merged
            return
        usage = getattr(message, "usage", None)
        if not isinstance(usage, dict):
            return
        totals = {wire: _count(usage.get(source)) for source, wire in _USAGE_KEYS.items()}
        self._store(primary_model, totals)

    def absorb(self, message: Any) -> None:
        """Advance the baseline from an abandoned turn's leftover result.

        That turn's counts were already kept by ``close``, so its totals only
        move what the next result is subtracted from.
        """

        model_usage = getattr(message, "model_usage", None)
        if isinstance(model_usage, dict):
            self._cumulative.update(_parse_model_usage(model_usage))

    async def report(self, message: Any, primary_model: str | None) -> None:
        """Retain this segment's counts for the turn result. Never fails the turn."""

        if self.turn_id is None:
            return
        try:
            self._capture(message, primary_model)
        except Exception as exc:  # noqa: BLE001 - never fail the turn over a usage line
            logger.warning("channel turn usage build failed: %s", type(exc).__name__)

    def close(self) -> None:
        """Drop the turn id. Keep counts the result did not already store."""

        if self._usage is None and any(self._observed.values()):
            self._store(self._observed_model, self._observed)
        self.turn_id = None
        self.trace_context = None
        self._counted_calls = {}
        self._observed = dict.fromkeys(_WIRE_KEYS, 0)
        self._observed_model = None

    def take_usage(self) -> dict[str, Any] | None:
        """The segment counts for the turn that just finished, once."""

        usage = self._usage
        self._usage = None
        return usage
