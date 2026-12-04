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
from curie_worker.runner_client import RunnerError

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


def test_unavailable_is_a_runner_error() -> None:
    assert issubclass(AttachmentAccessUnavailable, RunnerError)


def test_url_strips_trailing_slash_and_appends_operation() -> None:
    async def run() -> None:
        requests: list[httpx.Request] = []
        client = _client(_record(requests, httpx.Response(200, json={"appended": 1})))
        await client.register(agent_id="agent")
        await client.register(agent_id="agent")
        assert str(requests[0].url) == f"{BASE_URL}/v1/internal/attachment-access/register"

        requests.clear()
        slash_client = _client(
            _record(requests, httpx.Response(200, json={"appended": 1})),
            base_url=f"{BASE_URL}/",
        )
        await slash_client.register(agent_id="agent")
        assert str(requests[0].url) == f"{BASE_URL}/v1/internal/attachment-access/register"

    asyncio.run(run())


def test_url_keeps_a_path_prefix() -> None:
    async def run() -> None:
        requests: list[httpx.Request] = []
        client = _client(
            _record(requests, httpx.Response(200, json={"appended": 1})),
            base_url="http://api/base///",
        )
        await client.register(agent_id="agent")
        assert str(requests[0].url) == "http://api/base/v1/internal/attachment-access/register"
        assert "//v1" not in str(requests[0].url)

    asyncio.run(run())


def test_each_operation_targets_its_own_route() -> None:
    async def run() -> None:
        requests: list[httpx.Request] = []
        responses = iter(
            [
                httpx.Response(200, json={"appended": 1}),
                httpx.Response(200, json={"token": "t", "expires_at": 1, "lease_seconds": 1}),
                httpx.Response(200, json={"active": True}),
                httpx.Response(200, json={"active": False}),
            ]
        )
        client = _client(lambda request: (requests.append(request), next(responses))[1])
        await client.register(a="1")
        await client.context(a="1")
        await client.renew(a="1")
        await client.revoke(a="1")
        assert [request.url.path for request in requests] == [
            "/v1/internal/attachment-access/register",
            "/v1/internal/attachment-access/context",
            "/v1/internal/attachment-access/renew",
            "/v1/internal/attachment-access/revoke",
        ]
        assert [request.method for request in requests] == ["POST", "POST", "POST", "POST"]

    asyncio.run(run())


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


def test_register_accepts_zero_appended() -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json={"appended": 0}))
        assert await client.register(agent_id="agent") is None

    asyncio.run(run())


@pytest.mark.parametrize("appended", [None, "1", 1.0, True, False, [1], {"n": 1}])
def test_register_rejects_non_integer_appended(appended: Any) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json={"appended": appended}))
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.register(agent_id="agent")
        assert str(caught.value) == "Attachment registration response was invalid."

    asyncio.run(run())


def test_register_rejects_missing_appended() -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json={"other": 1}))
        with pytest.raises(
            AttachmentAccessUnavailable, match="^Attachment registration response was invalid\\.$"
        ):
            await client.register(agent_id="agent")

    asyncio.run(run())


def test_context_returns_mint_fields() -> None:
    async def run() -> None:
        requests: list[httpx.Request] = []
        client = _client(
            _record(
                requests,
                httpx.Response(
                    200, json={"token": "opaque", "expires_at": 55, "lease_seconds": 42}
                ),
            )
        )
        minted = await client.context(agent_id="agent", ttl_s=60)
        assert isinstance(minted, AttachmentAccessMint)
        assert minted == AttachmentAccessMint("opaque", 55, 42)
        assert minted.token == "opaque"
        assert minted.expires_at == 55
        assert minted.lease_seconds == 42
        assert json.loads(requests[0].content) == {"agent_id": "agent", "ttl_s": 60}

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
        {"token": 7, "expires_at": 1, "lease_seconds": 1},
        {"token": True, "expires_at": 1, "lease_seconds": 1},
        {"expires_at": 1, "lease_seconds": 1},
        {"token": "t", "expires_at": "1", "lease_seconds": 1},
        {"token": "t", "expires_at": 1.0, "lease_seconds": 1},
        {"token": "t", "expires_at": True, "lease_seconds": 1},
        {"token": "t", "lease_seconds": 1},
        {"token": "t", "expires_at": 1, "lease_seconds": "1"},
        {"token": "t", "expires_at": 1, "lease_seconds": 1.5},
        {"token": "t", "expires_at": 1, "lease_seconds": True},
        {"token": "t", "expires_at": 1},
        {"token": "t", "expires_at": 1, "lease_seconds": 0},
        {"token": "t", "expires_at": 1, "lease_seconds": -1},
        {"token": "t", "expires_at": 1, "lease_seconds": -100},
    ],
)
def test_context_rejects_invalid_fields(body: dict[str, Any]) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json=body))
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.context(agent_id="agent")
        assert str(caught.value) == "Attachment context response was invalid."

    asyncio.run(run())


@pytest.mark.parametrize("active", [True, 1, "true", [1], {"a": 1}])
def test_renew_and_revoke_return_only_true_for_json_true(active: Any) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json={"active": active}))
        expected = active is True
        assert await client.renew(agent_id="agent") is expected
        assert await client.revoke(agent_id="agent") is expected

    asyncio.run(run())


@pytest.mark.parametrize("body", [{}, {"active": False}, {"active": None}])
def test_renew_and_revoke_missing_or_false_are_false(body: dict[str, Any]) -> None:
    async def run() -> None:
        requests: list[httpx.Request] = []
        client = _client(_record(requests, httpx.Response(200, json=body)))
        assert await client.renew(thread_key="thread") is False
        assert await client.revoke(thread_key="thread") is False
        assert json.loads(requests[0].content) == {"thread_key": "thread"}
        assert json.loads(requests[1].content) == {"thread_key": "thread"}

    asyncio.run(run())


def test_http_status_error_becomes_operation_specific_unavailable() -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(500, json={"detail": "provider-body-secret"}))
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.context(agent_id="agent")
        message = str(caught.value)
        assert message == (
            "On-demand attachments require a compatible API and private worker broker; "
            "attachment context failed."
        )
        assert "provider-body-secret" not in message
        assert isinstance(caught.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run())


@pytest.mark.parametrize("operation", ["register", "renew", "revoke"])
def test_each_operation_names_itself_in_the_failure_message(operation: str) -> None:
    async def run() -> None:
        client = _client(
            lambda _: httpx.Response(
                503, json={"token": "provider-body-secret", "appended": 1, "active": True}
            )
        )
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await getattr(client, operation)(agent_id="agent")
        assert str(caught.value) == (
            "On-demand attachments require a compatible API and private worker broker; "
            f"attachment {operation} failed."
        )
        assert "provider-body-secret" not in str(caught.value)
        assert isinstance(caught.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run())


@pytest.mark.parametrize("status", [400, 403, 404, 409, 429, 500])
def test_every_http_error_status_is_wrapped(status: int) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(status))
        with pytest.raises(AttachmentAccessUnavailable, match="attachment register failed"):
            await client.register(agent_id="agent")

    asyncio.run(run())


def test_connect_failure_is_wrapped() -> None:
    async def run() -> None:
        def boom(_: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("cannot connect")

        client = _client(boom)
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.register(agent_id="agent")
        assert str(caught.value).endswith("attachment register failed.")
        assert isinstance(caught.value.__cause__, httpx.ConnectError)

    asyncio.run(run())


def test_timeout_failure_is_wrapped() -> None:
    async def run() -> None:
        def boom(_: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("too slow")

        client = _client(boom)
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.renew(agent_id="agent")
        assert isinstance(caught.value.__cause__, httpx.ReadTimeout)

    asyncio.run(run())


@pytest.mark.parametrize("body", [[1, 2], "text", 42, True, 3.5])
def test_non_object_json_is_rejected_before_field_checks(body: Any) -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, json=body))
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.register(agent_id="agent")
        assert str(caught.value).endswith("attachment register failed.")
        cause = caught.value.__cause__
        assert type(cause) is ValueError
        assert str(cause) == "response is not an object"

    asyncio.run(run())


def test_unparseable_json_is_wrapped() -> None:
    async def run() -> None:
        client = _client(lambda _: httpx.Response(200, content=b"not-json{"))
        with pytest.raises(AttachmentAccessUnavailable) as caught:
            await client.context(agent_id="agent")
        assert str(caught.value).endswith("attachment context failed.")
        assert isinstance(caught.value.__cause__, ValueError)

    asyncio.run(run())


def test_valid_object_before_a_failing_status_is_never_read() -> None:
    async def run() -> None:
        # raise_for_status must run before json(); a 500 with a valid object still fails.
        calls: list[str] = []

        def serve(_: httpx.Request) -> httpx.Response:
            calls.append("served")
            return httpx.Response(500, json={"appended": 1})

        client = _client(serve)
        with pytest.raises(AttachmentAccessUnavailable):
            await client.register(agent_id="agent")
        assert calls == ["served"]

    asyncio.run(run())
