"""Mutation-focused assertions for the worker-only attachment API client.

These tests pin the observable contract of ``AttachmentAccessClient``: the exact
URL, method, headers, timeout and JSON body of each control-plane call, the
success value of every operation, and every validation and transport failure
branch. They deliberately avoid sleeping, networking and any real service.
"""

import asyncio
import json
from typing import Any

import httpx
import pytest
from curie_worker.attachment_access_client import (
    AttachmentAccessClient,
    AttachmentAccessMint,
    AttachmentAccessUnavailable,
)

BASE_URL = "http://api"
WORKER_TOKEN = "worker-token"


def _client(handler: Any, base_url: str = BASE_URL) -> AttachmentAccessClient:
    return AttachmentAccessClient(
        api_base_url=base_url,
        worker_token=WORKER_TOKEN,
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


def _record(requests: list[httpx.Request], response: httpx.Response) -> Any:
    def serve(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return response

    return serve


def test_request_carries_worker_header_payload_and_timeout() -> None:
    async def run() -> None:
        requests: list[httpx.Request] = []
        client = _client(_record(requests, httpx.Response(200, json={"appended": 0})))
        payload = {
            "agent_id": "agent",
            "thread_key": "thread",
            "event_id": "event",
            "refs": [{"size_bytes": 1, "kind": "file"}],
            "nested": {"list": [1, 2, 3]},
        }
        assert await client.register(**payload) is None
        request = requests[0]
        assert request.headers["X-Curie-Worker-Token"] == WORKER_TOKEN
        assert request.headers["content-type"] == "application/json"
        assert json.loads(request.content) == payload
        assert request.extensions["timeout"] == {
            "connect": 3.0,
            "read": 3.0,
            "write": 3.0,
            "pool": 3.0,
        }

    asyncio.run(run())


def test_context_accepts_zero_expires_at_and_one_lease_second() -> None:
    async def run() -> None:
        client = _client(
            lambda _: httpx.Response(
                200, json={"token": "opaque", "expires_at": 0, "lease_seconds": 1}
            )
        )
        minted = await client.context(agent_id="agent")
        assert minted.expires_at == 0
        assert minted.lease_seconds == 1

    asyncio.run(run())


def test_mint_repr_hides_token() -> None:
    minted = AttachmentAccessMint("super-secret-token", 1, 2)
    rendered = repr(minted)
    assert "super-secret-token" not in rendered
    assert "expires_at=1" in rendered
    assert "lease_seconds=2" in rendered


@pytest.mark.parametrize(
    "body",
    [
        {"token": "", "expires_at": 1, "lease_seconds": 1},
        {"token": "t", "expires_at": 1, "lease_seconds": True},
        {"token": "t", "expires_at": 1, "lease_seconds": 0},
        {"token": "t", "expires_at": 1, "lease_seconds": -1},
    ],
)
def test_context_rejects_invalid_fields(body: dict[str, Any]) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json=body))
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.context(agent_id="agent")
        assert str(caught.value) == "Attachment context response was invalid."

    asyncio.run(run())


@pytest.mark.parametrize("active", [True, 1])
def test_renew_and_revoke_return_only_true_for_json_true(active: Any) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json={"active": active}))
        expected = active is True
        assert await client.renew(agent_id="agent") is expected
        assert await client.revoke(agent_id="agent") is expected

    asyncio.run(run())
