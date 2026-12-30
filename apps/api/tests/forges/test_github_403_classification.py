"""Tests for transient vs permanent GitHub HTTP 403 classification.

References for GitHub REST API HTTP 403 shapes:
https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api
https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
https://docs.github.com/en/rest/actions/workflow-runs#re-run-failed-jobs-from-a-workflow-run
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import httpx
import pytest
from curie_api.forges import types
from curie_api.forges.errors import Unauthorized, Unavailable
from curie_api.forges.github import ci
from curie_api.forges.github.code_host import GitHubCodeHost
from curie_api.forges.github.scheduled_runs import _dispatch_refused
from curie_api.forges.github.transport import classify_github_403

REPO = "acme-corp/acme-bot"
REPO_ID = 4242
HEAD_SHA = "a" * 40
SECRET_SENTINEL = "ghs_secret_sentinel_value"


class _Credentials:
    app_configured = True

    def fresh_installation_token(
        self, repo_full_name: str, installation_id: int | None
    ) -> tuple[int, str]:
        return (installation_id or 101), "fixture-token"

    def token_for(self, repo_full_name: str) -> str:
        return "fixture-token"

    def resolve_repository_credential(self, path: str) -> tuple[str, str]:
        return f"https://github.com/{path}.git", "Basic Zml4dHVyZS10b2tlbg=="


def _repo() -> types.RepositoryRef:
    return types.RepositoryRef(types.GITHUB, "github.com", str(REPO_ID), REPO)


def _run_host(handler: Any, call: Any) -> Any:
    async def runner() -> Any:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            host = GitHubCodeHost(
                client,
                api_url="https://api.github.com",
                html_base="https://github.com",
                timeout_s=5.0,
                credentials=_Credentials(),
                installations={REPO: 101},
            )
            return await call(host)

    return asyncio.run(runner())


@pytest.mark.parametrize(
    ("response", "expected_reason", "flags"),
    [
        # Primary rate limit: x-ratelimit-remaining: 0
        (
            httpx.Response(
                403,
                headers={
                    "x-ratelimit-remaining": "0",
                    "X-GitHub-Request-Id": "REQ-1",
                    "content-type": "application/json; charset=utf-8",
                },
                json={"message": "API rate limit exceeded for 0.0.0.0"},
            ),
            "github_rate_limited",
            (True, False, True, True, "application/json"),
        ),
        # Primary rate limit even with empty body
        (
            httpx.Response(403, headers={"x-ratelimit-remaining": "0"}),
            "github_rate_limited",
            (False, False, True, False, "none"),
        ),
        # Secondary rate limit: Retry-After header (delta-seconds)
        (
            httpx.Response(
                403,
                headers={"Retry-After": "60", "content-type": "text/plain"},
                text="please wait",
            ),
            "github_rate_limited",
            (False, True, False, False, "text/plain"),
        ),
        # Secondary rate limit: Retry-After header with GitHub request id
        (
            httpx.Response(
                403,
                headers={
                    "Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT",
                    "X-GitHub-Request-Id": "REQ-2",
                },
                json={"message": "Resource not accessible by integration"},
            ),
            "github_rate_limited",
            (True, True, False, True, "application/json"),
        ),
        # Secondary rate limit phrase in JSON message
        (
            httpx.Response(
                403,
                headers={"X-GitHub-Request-Id": "REQ-3"},
                json={"message": "You have exceeded a secondary rate limit."},
            ),
            "github_rate_limited",
            (True, False, False, True, "application/json"),
        ),
        # Legacy abuse-detection phrase in JSON message (case-insensitive)
        (
            httpx.Response(
                403,
                json={"message": "You have triggered an ABUSE DETECTION mechanism."},
            ),
            "github_rate_limited",
            (False, False, False, True, "application/json"),
        ),
        # Edge/WAF/CDN 403: empty body, no X-GitHub-Request-Id
        (
            httpx.Response(403),
            "github_error",
            (False, False, False, False, "none"),
        ),
        # Edge/WAF/CDN 403: HTML body, no X-GitHub-Request-Id
        (
            httpx.Response(
                403,
                headers={"content-type": "text/html; charset=utf-8"},
                text="<html><body>403 Forbidden</body></html>",
            ),
            "github_error",
            (False, False, False, False, "text/html"),
        ),
        # Edge/WAF/CDN 403: plain text body, no X-GitHub-Request-Id
        (
            httpx.Response(403, text="Forbidden"),
            "github_error",
            (False, False, False, False, "text/plain"),
        ),
        # Edge/WAF/CDN 403: JSON object with empty message and no X-GitHub-Request-Id
        (
            httpx.Response(403, json={"message": "   "}),
            "github_error",
            (False, False, False, False, "application/json"),
        ),
        # Edge/WAF/CDN 403: JSON object with non-string message and no X-GitHub-Request-Id
        (
            httpx.Response(403, json={"message": 403}),
            "github_error",
            (False, False, False, False, "application/json"),
        ),
        # Authentic GitHub REST API permission refusal: JSON message
        (
            httpx.Response(
                403,
                json={"message": "Resource not accessible by integration"},
            ),
            "github_forbidden",
            (False, False, False, True, "application/json"),
        ),
        # Authentic GitHub REST API refusal: non-empty X-GitHub-Request-Id even with empty body
        (
            httpx.Response(
                403,
                headers={"X-GitHub-Request-Id": "ABCD:1234:5678"},
            ),
            "github_forbidden",
            (True, False, False, False, "none"),
        ),
        # Malformed Content-Type is sanitized to "unknown"
        (
            httpx.Response(
                403,
                headers={"content-type": f"not a valid header {SECRET_SENTINEL}"},
            ),
            "github_error",
            (False, False, False, False, "unknown"),
        ),
    ],
)
def test_classify_github_403_branches(
    response: httpx.Response,
    expected_reason: str,
    flags: tuple[bool, bool, bool, bool, str],
) -> None:
    result = classify_github_403(response)
    assert result.reason == expected_reason
    assert (
        result.has_request_id,
        result.has_retry_after,
        result.ratelimit_exhausted,
        result.has_json_message,
        result.content_type,
    ) == flags


@pytest.mark.parametrize(
    ("response", "expected_error", "expected_reason"),
    [
        (
            httpx.Response(403, headers={"x-ratelimit-remaining": "0"}),
            Unavailable,
            "github_rate_limited",
        ),
        (
            httpx.Response(403, headers={"Retry-After": "30"}),
            Unavailable,
            "github_rate_limited",
        ),
        (
            httpx.Response(403, json={"message": "You have exceeded a secondary rate limit."}),
            Unavailable,
            "github_rate_limited",
        ),
        (
            httpx.Response(
                403,
                headers={"content-type": "text/html"},
                text="<html>403</html>",
            ),
            Unavailable,
            "github_error",
        ),
        (
            httpx.Response(403, text=""),
            Unavailable,
            "github_error",
        ),
        (
            httpx.Response(403, json={"message": "Resource not accessible by integration"}),
            Unauthorized,
            "github_forbidden_list_check_runs",
        ),
        (
            httpx.Response(403, headers={"X-GitHub-Request-Id": "REQ-999"}),
            Unauthorized,
            "github_forbidden_list_check_runs",
        ),
    ],
)
def test_ci_read_and_code_host_classify_403_consistently(
    response: httpx.Response,
    expected_error: type[Exception],
    expected_reason: str,
) -> None:
    with pytest.raises(expected_error, match=f"^{expected_reason}$"):
        _run_host(
            lambda _request: response,
            lambda host: host.observe_ci(_repo(), HEAD_SHA),
        )


def test_code_host_send_classifies_transient_and_authentic_403() -> None:
    with pytest.raises(Unavailable, match="^github_error$"):
        _run_host(
            lambda _request: httpx.Response(
                403,
                headers={"content-type": "text/html"},
                text="<html>WAF block</html>",
            ),
            lambda host: host.branch_head(_repo(), "main"),
        )
    with pytest.raises(Unavailable, match="^github_rate_limited$"):
        _run_host(
            lambda _request: httpx.Response(
                403,
                json={"message": "You have triggered an abuse detection mechanism."},
            ),
            lambda host: host.branch_head(_repo(), "main"),
        )
    with pytest.raises(Unauthorized, match="^github_forbidden$"):
        _run_host(
            lambda _request: httpx.Response(
                403,
                json={"message": "Resource not accessible by integration"},
            ),
            lambda host: host.branch_head(_repo(), "main"),
        )


def test_rerun_status_classifies_transient_403_as_retry() -> None:
    edge = ci.status_rerun(
        httpx.Response(403, headers={"content-type": "text/html"}, text="<html>edge</html>"),
        ok=201,
    )
    assert edge == ci.ActionsRerun("retry", "github_error")

    secondary = ci.status_rerun(
        httpx.Response(403, headers={"Retry-After": "15"}),
        ok=201,
    )
    assert secondary == ci.ActionsRerun("retry", "github_rate_limited")

    authentic = ci.status_rerun(
        httpx.Response(403, json={"message": "Resource not accessible by integration"}),
        ok=201,
    )
    assert authentic == ci.ActionsRerun("refused", "github_forbidden")


def test_dispatch_refused_treats_edge_and_rate_limit_403_as_ambiguous() -> None:
    assert _dispatch_refused(httpx.Response(403)) is False
    assert (
        _dispatch_refused(
            httpx.Response(403, json={"message": "You have exceeded a secondary rate limit."})
        )
        is False
    )
    assert (
        _dispatch_refused(
            httpx.Response(403, json={"message": "Resource not accessible by integration"})
        )
        is True
    )


def test_403_logs_safe_diagnostic_flags_without_leaking_body_or_headers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    response = httpx.Response(
        403,
        headers={
            "content-type": f"text/html; charset={SECRET_SENTINEL}",
            "Retry-After": "60",
        },
        text=f"<html>{SECRET_SENTINEL} {REPO}</html>",
    )

    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.ci"):
        with pytest.raises(Unavailable, match="^github_rate_limited$"):
            _run_host(
                lambda _request: response,
                lambda host: host.observe_ci(_repo(), HEAD_SHA),
            )

    ci_logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "outcome=github_rate_limited" in ci_logged
    assert "has_request_id=False" in ci_logged
    assert "has_retry_after=True" in ci_logged
    assert "ratelimit_exhausted=False" in ci_logged
    assert "has_json_message=False" in ci_logged
    assert "content_type=text/html" in ci_logged
    assert SECRET_SENTINEL not in ci_logged
    assert REPO not in ci_logged

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="curie_api.forges.github.code_host"):
        with pytest.raises(Unavailable, match="^github_error$"):
            _run_host(
                lambda _request: httpx.Response(
                    403,
                    headers={"content-type": f"text/plain; x={SECRET_SENTINEL}"},
                    text=f"blocked {SECRET_SENTINEL} {REPO}",
                ),
                lambda host: host.required_checks(_repo(), "main"),
            )

    host_logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "outcome=github_error" in host_logged
    assert "has_request_id=False" in host_logged
    assert "has_retry_after=False" in host_logged
    assert "ratelimit_exhausted=False" in host_logged
    assert "has_json_message=False" in host_logged
    assert "content_type=text/plain" in host_logged
    assert SECRET_SENTINEL not in host_logged
    assert REPO not in host_logged
