"""Tests for graceful 503 degradation when Langfuse observability is disabled."""

import asyncio

import httpx
import pytest
from curie_api.config import Settings, get_settings
from curie_api.deps import get_langfuse
from curie_api.langfuse import LangfuseClient, LangfuseUnavailableError
from curie_api.main import create_app


def _fail_transport(_request: httpx.Request) -> httpx.Response:
    raise AssertionError("HTTP transport must not be called when LANGFUSE_HOST is empty")


def test_langfuse_client_raises_unavailable_without_network_call() -> None:
    async def _run() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(_fail_transport)) as http:
            client = LangfuseClient(Settings(langfuse_host=""), http)
            with pytest.raises(LangfuseUnavailableError, match="--observability"):
                await client.list_traces(20)

    asyncio.run(_run())


@pytest.mark.parametrize(
    "path",
    [
        "/langfuse/traces",
        "/observability/metrics/summary",
        "/evals/matrix?suite=default",
    ],
)
def test_langfuse_routes_return_503_when_disabled(path: str) -> None:
    async def _run() -> httpx.Response:
        app = create_app()
        async with httpx.AsyncClient(transport=httpx.MockTransport(_fail_transport)) as outbound:
            app.dependency_overrides[get_langfuse] = lambda: LangfuseClient(
                Settings(langfuse_host=""), outbound
            )
            try:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as client:
                    return await client.get(
                        path, headers={"X-API-Key": get_settings().api_key}
                    )
            finally:
                app.dependency_overrides.clear()

    resp = asyncio.run(_run())
    assert resp.status_code == 503, resp.text
    assert "--observability" in resp.json()["detail"]
