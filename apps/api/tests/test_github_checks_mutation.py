"""Mutation-killing tests for the PR-check reporter's exact observable behavior.

Companion to ``test_github_checks.py``, which pins the status payload. These
tests pin the details a small source mutation could otherwise change without
that suite noticing: the exception carrying its detail, the one-case success
rollup, the ``api_url`` normalization, the no-token skip log context, and the
exact outgoing header names and values. GitHub is mocked; no network is used.
"""

import asyncio
import logging

import httpx
import pytest
from curie_api.github_checks import (
    GitHubReportError,
    GitHubStatusReporter,
    eval_state,
)


def _post(
    *,
    api_url: str = "https://api.github.com",
    token: str = "tok-123",
    context: str = "curie/evals",
    passed: int = 36,
    total: int = 36,
    repo_full_name: str = "octo/demo",
    sha: str = "abc123def",
) -> tuple[httpx.Request, str]:
    """Post one eval rollup through a mocked transport and capture the request."""

    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(201, json={})

    async def go() -> tuple[httpx.Request, str]:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            reporter = GitHubStatusReporter(client, api_url=api_url, token=token, context=context)
            state = await reporter.report_eval(repo_full_name, sha, passed, total)
        return captured[0], state

    return asyncio.run(go())


def test_eval_state_treats_a_single_passing_case_as_success() -> None:
    # One passing case out of one is still a full pass; only a zero-case run
    # (or a partial pass) is a failure.
    assert eval_state(1, 1) == ("success", "1/1 passed")
    assert eval_state(1, 2) == ("failure", "1/2 passed")


def test_github_report_error_carries_its_detail_as_the_message() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422, text="  Validation Failed: unknown sha  \n")

    async def go() -> GitHubReportError:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            reporter = GitHubStatusReporter(
                client,
                api_url="https://api.github.com",
                token="tok-123",
                context="curie/evals",
            )
            with pytest.raises(GitHubReportError) as excinfo:
                await reporter.report_eval("octo/ghost", "nope", 1, 1)
            return excinfo.value

    err = asyncio.run(go())
    assert err.status_code == 422
    assert err.detail == "Validation Failed: unknown sha"
    assert err.args == ("Validation Failed: unknown sha",)
    assert str(err) == "Validation Failed: unknown sha"


def test_reporter_strips_trailing_slashes_from_api_url() -> None:
    # A configured base URL may carry a trailing slash; the posted status URL
    # must still have exactly one slash before "repos".
    request, _ = _post(api_url="https://api.github.com/")
    assert str(request.url) == ("https://api.github.com/repos/octo/demo/statuses/abc123def")


def test_reporter_preserves_non_slash_characters_at_the_end_of_api_url() -> None:
    # Only "/" is trimmed from the base URL. A wider strip character set would
    # silently rewrite an api_url whose path happens to end in another
    # character (here the trailing "X"; httpx lowercases the host but keeps the
    # path casing).
    request, _ = _post(api_url="https://ghe.example.com/apiX")
    assert str(request.url) == ("https://ghe.example.com/apiX/repos/octo/demo/statuses/abc123def")


def test_no_token_skip_logs_the_repository_sha_and_rollup(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:  # pragma: no cover
        raise AssertionError("no GitHub request should be made without a token")

    async def go() -> str:
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            reporter = GitHubStatusReporter(
                client, api_url="https://api.github.com", token="   ", context="c"
            )
            return await reporter.report_eval("octo/demo", "abc123", 7, 7)

    with caplog.at_level(logging.INFO, logger="curie_api.github_checks"):
        state = asyncio.run(go())
    assert state == "success"
    records = [r for r in caplog.records if r.name == "curie_api.github_checks"]
    assert len(records) == 1
    record = records[0]
    assert record.levelno == logging.INFO
    assert record.args == ("octo/demo", "abc123", "7/7 passed")
    assert record.getMessage() == (
        "no GitHub token configured; skipping commit-status post for octo/demo@abc123 (7/7 passed)"
    )


def test_report_eval_sends_the_exact_github_header_bytes() -> None:
    # Header names must go out with their canonical casing and the pinned API
    # version, exactly as the GitHub statuses API documents them. httpx looks up
    # headers case-insensitively, so assert on the raw wire pairs, which keep the
    # casing the reporter passed.
    request, _ = _post()
    raw = dict(request.headers.raw)
    assert raw[b"Accept"] == b"application/vnd.github+json"
    assert raw[b"Authorization"] == b"Bearer tok-123"
    assert raw[b"X-GitHub-Api-Version"] == b"2022-11-28"
