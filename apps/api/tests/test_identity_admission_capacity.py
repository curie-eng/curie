"""Capacity refusals stay distinct from access and permission failures."""

from __future__ import annotations

import asyncio

import httpx
import pytest
from curie_api.config import Settings
from curie_api.identity.http_approval_answer import _boundary_refusal, _definitive_refusal
from curie_api.identity.http_transport import ADMISSION_UNAVAILABLE_DETAIL
from fastapi import HTTPException
from pydantic import ValidationError


def test_admission_wait_rejects_infinity(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CURIE_HTTP_IDENTITY_ADMISSION_WAIT_SECONDS", "inf")
    with pytest.raises(ValidationError):
        Settings()


def test_boundary_keeps_capacity_detail() -> None:
    surfaced = _boundary_refusal(HTTPException(503, ADMISSION_UNAVAILABLE_DETAIL))
    assert surfaced.status_code == 503
    assert surfaced.detail == ADMISSION_UNAVAILABLE_DETAIL


def test_grouped_capacity_refusal_is_not_rewritten() -> None:
    async def refuse() -> None:
        raise HTTPException(503, ADMISSION_UNAVAILABLE_DETAIL)

    async def grouped() -> HTTPException:
        try:
            async with asyncio.TaskGroup() as group:
                group.create_task(refuse())
                group.create_task(refuse())
        except BaseExceptionGroup as error:
            found = _definitive_refusal(error)
            assert found is not None
            return _boundary_refusal(found)
        raise AssertionError("capacity refusal was dropped")

    surfaced = asyncio.run(grouped())
    assert surfaced.detail == ADMISSION_UNAVAILABLE_DETAIL


def test_approval_answer_wording_is_busy_not_permission() -> None:
    from curie_channel_gateway.slack.http_receiver import _answer_outcome

    async def read() -> str:
        outcome = await _answer_outcome(
            httpx.Response(503, json={"detail": ADMISSION_UNAVAILABLE_DETAIL}),
        )
        return outcome.detail

    text = asyncio.run(read())
    assert "permission" not in text.lower()
    assert "access" not in text.lower()
    assert "busy" in text.lower()
    permission = asyncio.run(read_permission())
    assert "permission" in permission.lower()


async def read_permission() -> str:
    from curie_channel_gateway.slack.http_receiver import _answer_outcome

    outcome = await _answer_outcome(
        httpx.Response(503, json={"detail": "authority_unavailable"}),
    )
    return outcome.detail
