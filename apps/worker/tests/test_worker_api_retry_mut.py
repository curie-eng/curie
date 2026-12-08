"""Mutation-killing pins for the worker API retry window.

These complement test_api_retry.py by asserting the constants, the exact
request arguments, the timeout construction, the exception translation, the
last-response-on-exhaustion rule and the full backoff schedule.
"""

from __future__ import annotations

import asyncio
import inspect
import types

import httpx


def test_module_constants_and_default_budget_are_exact() -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    assert api_retry.DEFAULT_BUDGET_S == 120.0
    assert api_retry._RETRY_STATUSES == frozenset({500, 502, 503, 504})
    assert isinstance(api_retry._RETRY_STATUSES, frozenset)
    assert api_retry._BACKOFF_S == (0.5, 1.0, 2.0, 4.0, 8.0, 10.0)
    assert isinstance(api_retry._BACKOFF_S, tuple)
    default = inspect.signature(post_with_retry).parameters["budget_s"].default
    assert default == 120.0


def test_zero_budget_does_not_arm_the_asyncio_timeout(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        calls: list[str] = []

        class SlowClient:
            timeout = httpx.Timeout(10.0)

            async def post(self, url: str, **_kwargs) -> httpx.Response:
                calls.append(url)
                for _ in range(5):
                    await asyncio.sleep(0)
                return httpx.Response(201, json={"ok": True})

        monkeypatch.setattr(api_retry, "_clock", lambda: 100.0)
        response = await post_with_retry(
            SlowClient(), "http://api.example/write", json={}, budget_s=0
        )
        assert response.status_code == 201
        assert calls == ["http://api.example/write"]

    asyncio.run(go())


def test_positive_budget_arms_asyncio_timeout_with_remaining(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        budgets: list[float] = []

        def fake_timeout(remaining: float):
            budgets.append(remaining)
            return api_retry.nullcontext()

        def handler(_request: httpx.Request) -> httpx.Response:
            return httpx.Response(201)

        monkeypatch.setattr(api_retry, "_clock", lambda: 100.0)
        monkeypatch.setattr(api_retry, "asyncio", types.SimpleNamespace(timeout=fake_timeout))
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            response = await post_with_retry(
                client, "http://api.example/write", json={}, budget_s=5
            )
        assert response.status_code == 201
        assert budgets == [5.0]

    asyncio.run(go())


def test_timeout_error_is_retried_while_budget_remains(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        now = 0.0
        sleeps: list[float] = []
        attempts = 0

        async def sleep(delay: float) -> None:
            nonlocal now
            sleeps.append(delay)
            now += delay

        def handler(_request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TimeoutError("phase timeout")
            return httpx.Response(201)

        monkeypatch.setattr(api_retry, "_clock", lambda: now)
        monkeypatch.setattr(api_retry, "_sleep", sleep)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            response = await post_with_retry(
                client, "http://api.example/write", json={}, budget_s=5
            )
        assert response.status_code == 201
        assert attempts == 2
        assert sleeps == [0.5]

    asyncio.run(go())


def test_backoff_schedule_clamps_at_the_last_step(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        now = 0.0
        sleeps: list[float] = []
        attempts = 0

        async def sleep(delay: float) -> None:
            nonlocal now
            sleeps.append(delay)
            now += delay

        def handler(_request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return httpx.Response(503, text="unavailable")

        monkeypatch.setattr(api_retry, "_clock", lambda: now)
        monkeypatch.setattr(api_retry, "_sleep", sleep)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            response = await post_with_retry(
                client, "http://api.example/write", json={}, budget_s=30
            )
        assert response.status_code == 503
        assert sleeps == [0.5, 1.0, 2.0, 4.0, 8.0, 10.0, 4.5]
        assert attempts == 8
        assert now == 30

    asyncio.run(go())


def test_exhaustion_returns_the_last_response_not_the_first(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        now = 0.0
        sleeps: list[float] = []
        attempts = 0
        responses: list[httpx.Response] = []

        async def sleep(delay: float) -> None:
            nonlocal now
            sleeps.append(delay)
            now += delay

        def handler(_request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            response = httpx.Response(503, text=f"attempt-{attempts}")
            responses.append(response)
            return response

        monkeypatch.setattr(api_retry, "_clock", lambda: now)
        monkeypatch.setattr(api_retry, "_sleep", sleep)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            response = await post_with_retry(
                client, "http://api.example/write", json={}, budget_s=0.5
            )
        assert response is responses[-1]
        assert response.text == "attempt-2"
        assert attempts == 2
        assert sleeps == [0.5]

    asyncio.run(go())


def test_request_arguments_default_to_none_and_false(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        calls: list[tuple] = []

        class RecordingClient:
            timeout = httpx.Timeout(10.0)

            async def post(self, url: str, **kwargs) -> httpx.Response:
                calls.append((url, kwargs))
                return httpx.Response(201)

        monkeypatch.setattr(api_retry, "_clock", lambda: 100.0)
        await post_with_retry(RecordingClient(), "http://api.example/write", budget_s=5)
        _url, kwargs = calls[0]
        assert kwargs["json"] is None
        assert kwargs["content"] is None
        assert kwargs["headers"] is None
        assert kwargs["follow_redirects"] is False

    asyncio.run(go())


def test_timeout_phases_take_the_smaller_of_remaining_and_ceiling(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        calls: list[tuple] = []

        class RecordingClient:
            timeout = httpx.Timeout(10.0, connect=2.0)

            async def post(self, url: str, **kwargs) -> httpx.Response:
                calls.append((url, kwargs))
                return httpx.Response(201)

        monkeypatch.setattr(api_retry, "_clock", lambda: 100.0)
        await post_with_retry(RecordingClient(), "http://api.example/write", budget_s=5)
        _url, kwargs = calls[0]
        assert kwargs["timeout"].as_dict() == {
            "connect": 2.0,
            "read": 5.0,
            "write": 5.0,
            "pool": 5.0,
        }

    asyncio.run(go())


def test_timeout_none_ceiling_falls_back_to_remaining(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        calls: list[tuple] = []

        class RecordingClient:
            timeout = httpx.Timeout(None, read=3.0)

            async def post(self, url: str, **kwargs) -> httpx.Response:
                calls.append((url, kwargs))
                return httpx.Response(201)

        monkeypatch.setattr(api_retry, "_clock", lambda: 100.0)
        await post_with_retry(RecordingClient(), "http://api.example/write", budget_s=5)
        _url, kwargs = calls[0]
        assert kwargs["timeout"].as_dict() == {
            "connect": 5.0,
            "read": 3.0,
            "write": 5.0,
            "pool": 5.0,
        }

    asyncio.run(go())


def test_zero_budget_produces_zero_phase_timeouts(monkeypatch) -> None:
    from curie_worker import api_retry
    from curie_worker.api_retry import post_with_retry

    async def go() -> None:
        calls: list[tuple] = []

        class RecordingClient:
            timeout = httpx.Timeout(10.0)

            async def post(self, url: str, **kwargs) -> httpx.Response:
                calls.append((url, kwargs))
                return httpx.Response(201)

        monkeypatch.setattr(api_retry, "_clock", lambda: 100.0)
        response = await post_with_retry(RecordingClient(), "http://api.example/write", budget_s=0)
        assert response.status_code == 201
        _url, kwargs = calls[0]
        assert kwargs["timeout"].as_dict() == {
            "connect": 0.0,
            "read": 0.0,
            "write": 0.0,
            "pool": 0.0,
        }

    asyncio.run(go())
