"""Capacity exhaustion and identity denial use different placeholder copy.

The receiver classifies the API status. The Slack handler reads that status
and does not choose the sentence by matching the user's text.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from unittest.mock import MagicMock

import httpx
from curie_channel_gateway.slack.handlers import (
    SELECTED_ADMISSION_BUSY_TEXT,
    SELECTED_REFUSED_TEXT,
    SELECTED_UNAVAILABLE_TEXT,
    _SelectedNotices,
)
from curie_channel_gateway.slack.http_receiver import _receipt

BUSY = "The system is busy right now, so nothing was queued. Please try again."


async def _response(status: int, detail: str) -> Any:
    return await _receipt(httpx.Response(status, json={"detail": detail}))


def _settle(notice: str | None) -> str:
    web = MagicMock()
    web.chat_update.return_value = {"ok": True}
    notices = _SelectedNotices(web, logging.getLogger("admission-busy-test"))
    notices.settle_unavailable(
        body={"event_id": "Ev0EXAMPLE1"},
        event={
            "user": "U0EXAMPLE1",
            "channel": "C0EXAMPLE1",
            "ts": "1700.0001",
            "thread_ts": "1700.0001",
        },
        bot_user_id="U0BOT0001",
        channel="C0EXAMPLE1",
        placeholder="555.000",
        notice=notice,
    )
    return str(web.chat_update.call_args.kwargs["text"])


def test_admission_unavailable_is_a_busy_notice_and_not_an_access_claim() -> None:
    result = asyncio.run(_response(503, "identity_admission_unavailable"))
    assert result.status == "unavailable"
    assert result.nothing_queued is True
    assert result.notice == "admission_unavailable"
    text = _settle(result.notice)
    assert text == BUSY == SELECTED_ADMISSION_BUSY_TEXT
    assert "access" not in text.lower()
    assert "verify" not in text.lower()


def test_authority_unavailable_keeps_the_access_message() -> None:
    result = asyncio.run(_response(503, "identity_authority_unavailable"))
    assert result.notice is None and result.nothing_queued is True
    assert _settle(result.notice) == SELECTED_UNAVAILABLE_TEXT


def test_missing_placeholder_still_uses_the_busy_notice() -> None:
    """A failed placeholder post still tells the sender the system is busy."""
    web = MagicMock()
    notices = _SelectedNotices(web, logging.getLogger("admission-busy-test"))
    notices.send(
        status="unavailable",
        body={"event_id": "Ev0EXAMPLE2"},
        event={
            "user": "U0EXAMPLE1",
            "channel": "D0EXAMPLE1",
            "ts": "1700.0001",
        },
        bot_user_id="U0BOT0001",
        notice="admission_unavailable",
    )
    text = str(web.chat_postMessage.call_args.kwargs["text"])
    assert text == BUSY
    assert text != SELECTED_UNAVAILABLE_TEXT


def test_caller_denial_stays_refused() -> None:
    result = asyncio.run(_response(403, "caller_not_allowed"))
    assert result.status == "refused"
    assert result.notice is None
    assert result.nothing_queued is False
    assert SELECTED_REFUSED_TEXT != SELECTED_ADMISSION_BUSY_TEXT
