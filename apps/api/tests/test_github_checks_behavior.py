"""PR-check reporter: branch, boundary and error-path coverage for github_checks.py.

The GitHub client is a recording fake (no network). Each test names the input
that would make it fail, so a regression in that branch shows up as a red test.
"""

import asyncio
import logging
from typing import Any

import httpx
import pytest
from curie_api.github_checks import (
    GitHubReportError,
    GitHubStatusReporter,
    eval_state,
)


class FakeClient:
    """Records every post call and answers with a canned status and body."""

    def __init__(self, status_code: int = 201, text: str = "") -> None:
        self.calls: list[dict[str, Any]] = []
        self._status_code = status_code
        self._text = text

    async def post(self, url: str, **kwargs: Any) -> httpx.Response:
        self.calls.append({"url": url, **kwargs})
        return httpx.Response(
            self._status_code,
            text=self._text,
            request=httpx.Request("POST", url),
        )


def _reporter(
    client: Any,
    *,
    api_url: str = "https://api.github.com",
    token: str = "tok-123",
    context: str = "curie/evals",
) -> GitHubStatusReporter:
    return GitHubStatusReporter(client, api_url=api_url, token=token, context=context)


@pytest.mark.parametrize(
    ("passed", "total", "expected"),
    [
        (1, 1, ("success", "1/1 passed")),
        (36, 36, ("success", "36/36 passed")),
        (35, 36, ("failure", "35/36 passed")),
        (0, 1, ("failure", "0/1 passed")),
        # Zero total is never success, even though passed == total.
        (0, 0, ("failure", "0/0 passed")),
        # total > 0 guard: a negative total with equal counts is still failure.
        (-1, -1, ("failure", "-1/-1 passed")),
        # passed > total must not be read as all-passed (guards against a >= comparison).
        (5, 4, ("failure", "5/4 passed")),
        # passed > 0 with total 0 must not be success.
        (1, 0, ("failure", "1/0 passed")),
    ],
)
def test_eval_state_boundaries(passed: int, total: int, expected: tuple[str, str]) -> None:
    assert eval_state(passed, total) == expected


def test_eval_state_description_has_no_padding_or_extra_text() -> None:
    _, description = eval_state(3, 10)
    assert description == "3/10 passed"
    assert description.count("/") == 1
    assert " " not in description.replace(" passed", "")


def test_report_eval_posts_exactly_one_request_with_exact_url_and_headers() -> None:
    client = FakeClient()

    state = asyncio.run(_reporter(client).report_eval("octo/demo", "deadbeef", 2, 2))

    assert state == "success"
    assert len(client.calls) == 1
    call = client.calls[0]
    assert call["url"] == "https://api.github.com/repos/octo/demo/statuses/deadbeef"
    assert call["headers"] == {
        "Accept": "application/vnd.github+json",
        "Authorization": "Bearer tok-123",
        "X-GitHub-Api-Version": "2022-11-28",
    }


def test_report_eval_payload_omits_target_url_when_not_given() -> None:
    client = FakeClient()

    asyncio.run(_reporter(client).report_eval("octo/demo", "abc", 1, 2))

    assert client.calls[0]["json"] == {
        "state": "failure",
        "context": "curie/evals",
        "description": "1/2 passed",
    }


def test_report_eval_payload_omits_target_url_when_empty_string() -> None:
    # A falsy target_url is treated as absent, not sent as an empty link.
    client = FakeClient()

    asyncio.run(_reporter(client).report_eval("octo/demo", "abc", 1, 1, target_url=""))

    assert "target_url" not in client.calls[0]["json"]


def test_report_eval_payload_includes_target_url_and_custom_context() -> None:
    client = FakeClient()
    reporter = _reporter(client, context="ci/custom-gate")

    asyncio.run(
        reporter.report_eval("octo/demo", "abc", 4, 5, target_url="https://runs.example/run/9")
    )

    assert client.calls[0]["json"] == {
        "state": "failure",
        "context": "ci/custom-gate",
        "description": "4/5 passed",
        "target_url": "https://runs.example/run/9",
    }


def test_api_url_trailing_slashes_are_all_stripped() -> None:
    client = FakeClient()
    reporter = _reporter(client, api_url="https://ghe.example.com/api/v3///")

    asyncio.run(reporter.report_eval("octo/demo", "abc", 1, 1))

    assert client.calls[0]["url"] == ("https://ghe.example.com/api/v3/repos/octo/demo/statuses/abc")


def test_api_url_without_trailing_slash_is_used_as_is() -> None:
    client = FakeClient()
    reporter = _reporter(client, api_url="https://ghe.example.com/api/v3")

    asyncio.run(reporter.report_eval("octo/demo", "abc", 1, 1))

    assert client.calls[0]["url"] == ("https://ghe.example.com/api/v3/repos/octo/demo/statuses/abc")


@pytest.mark.parametrize("status_code", [200, 201, 204])
def test_any_2xx_response_returns_computed_state(status_code: int) -> None:
    client = FakeClient(status_code=status_code)

    state = asyncio.run(_reporter(client).report_eval("octo/demo", "abc", 0, 3))

    assert state == "failure"
    assert len(client.calls) == 1


@pytest.mark.parametrize("token", ["", "   ", "\t\n"])
def test_blank_token_makes_no_request_and_logs_the_skip(
    token: str, caplog: pytest.LogCaptureFixture
) -> None:
    client = FakeClient()

    with caplog.at_level(logging.INFO, logger="curie_api.github_checks"):
        state = asyncio.run(
            _reporter(client, token=token).report_eval(
                "octo/demo", "abc123", 7, 7, target_url="https://runs.example/1"
            )
        )

    assert state == "success"
    assert client.calls == []
    skip_messages = [
        record.getMessage() for record in caplog.records if record.name == "curie_api.github_checks"
    ]
    assert skip_messages == [
        "no GitHub token configured; skipping commit-status post for octo/demo@abc123 (7/7 passed)"
    ]


def test_blank_token_still_returns_failure_state_for_failing_rollup() -> None:
    client = FakeClient()

    state = asyncio.run(_reporter(client, token="").report_eval("octo/demo", "abc", 2, 3))

    assert state == "failure"
    assert client.calls == []


@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 422, 500, 502])
def test_rejection_raises_typed_error_with_upstream_status(status_code: int) -> None:
    client = FakeClient(status_code=status_code, text="  body text \n")

    with pytest.raises(GitHubReportError) as excinfo:
        asyncio.run(_reporter(client).report_eval("octo/demo", "abc", 1, 1))

    err = excinfo.value
    assert err.status_code == status_code
    # Upstream text is stripped of surrounding whitespace and exposed as detail.
    assert err.detail == "body text"
    assert str(err) == "body text"
    assert isinstance(err.__cause__, httpx.HTTPStatusError)
    assert err.__cause__.response.status_code == status_code


def test_rejection_with_empty_body_has_empty_detail() -> None:
    client = FakeClient(status_code=500, text="")

    with pytest.raises(GitHubReportError) as excinfo:
        asyncio.run(_reporter(client).report_eval("octo/demo", "abc", 1, 1))

    assert excinfo.value.status_code == 500
    assert excinfo.value.detail == ""


def test_rejection_is_not_swallowed_into_a_state() -> None:
    client = FakeClient(status_code=404, text="Not Found")

    with pytest.raises(GitHubReportError):
        asyncio.run(_reporter(client).report_eval("octo/ghost", "nope", 1, 1))

    assert len(client.calls) == 1


def test_github_report_error_carries_status_and_detail() -> None:
    err = GitHubReportError(418, "teapot")

    assert isinstance(err, Exception)
    assert err.status_code == 418
    assert err.detail == "teapot"
    assert str(err) == "teapot"
