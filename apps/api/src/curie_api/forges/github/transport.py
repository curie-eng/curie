"""The shared GitHub REST transport: headers, single reads and paged listings."""

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import httpx

from curie_api.github_review_events import FeedbackIgnored, FeedbackUnavailable

# Phrases GitHub returns in HTTP 403 JSON ``message`` bodies for primary and
# secondary rate limits (including the legacy abuse-detection wording).
# https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api
_RATE_LIMIT_MESSAGE_MARKERS = ("rate limit", "abuse detection")
_MEDIA_TYPE_ESSENCE = re.compile(r"[a-z0-9!#$&^_.+-]{1,64}/[a-z0-9!#$&^_.+-]{1,64}")


@dataclass(frozen=True)
class ForbiddenClassification:
    """Classification and safe diagnostic flags for a GitHub HTTP 403 response."""

    reason: Literal["github_rate_limited", "github_error", "github_forbidden"]
    has_request_id: bool
    has_retry_after: bool
    ratelimit_exhausted: bool
    has_json_message: bool
    content_type: str


def _content_type_essence(response: httpx.Response) -> str:
    raw = response.headers.get("content-type") or ""
    essence = raw.split(";", 1)[0].strip().lower()
    if _MEDIA_TYPE_ESSENCE.fullmatch(essence):
        return essence
    return "unknown" if essence else "none"


def _json_message_text(response: httpx.Response) -> str | None:
    try:
        payload = response.json()
    except ValueError:
        return None
    raw = payload.get("message") if isinstance(payload, dict) else None
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    return text or None


def classify_github_403(response: httpx.Response) -> ForbiddenClassification:
    """Classify a GitHub HTTP 403 as rate-limited, edge/WAF error, or forbidden.

    Primary rate limits carry ``x-ratelimit-remaining: 0``; secondary rate
    limits carry ``retry-after`` or a rate-limit / abuse-detection JSON
    ``message``. A 403 with neither ``X-GitHub-Request-Id`` nor a non-empty
    JSON string ``message`` did not come from GitHub's REST API authorization
    layer (for example, an edge or WAF block) and is treated as transient.
    """

    ratelimit_exhausted = (response.headers.get("x-ratelimit-remaining") or "").strip() == "0"
    has_retry_after = bool((response.headers.get("retry-after") or "").strip())
    has_request_id = bool((response.headers.get("X-GitHub-Request-Id") or "").strip())
    raw_message = _json_message_text(response)
    has_json_message = raw_message is not None
    content_type = _content_type_essence(response)
    rate_limited_message = raw_message is not None and any(
        marker in raw_message.casefold() for marker in _RATE_LIMIT_MESSAGE_MARKERS
    )
    reason: Literal["github_rate_limited", "github_error", "github_forbidden"]
    if ratelimit_exhausted or has_retry_after or rate_limited_message:
        reason = "github_rate_limited"
    elif not has_request_id and not has_json_message:
        reason = "github_error"
    else:
        reason = "github_forbidden"
    return ForbiddenClassification(
        reason=reason,
        has_request_id=has_request_id,
        has_retry_after=has_retry_after,
        ratelimit_exhausted=ratelimit_exhausted,
        has_json_message=has_json_message,
        content_type=content_type,
    )


def parse_time(value: Any) -> datetime | None:
    """A GitHub ISO-8601 timestamp as an aware datetime, or None."""

    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def github_headers(token: str) -> dict[str, str]:
    return {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2022-11-28",
    }


async def get_github_json(
    client: httpx.AsyncClient,
    *,
    api: str,
    token: str,
    path: str,
    refusal: str,
) -> dict[str, Any]:
    """Read one GitHub JSON object. Claimed webhook URLs are never fetched."""

    try:
        response = await client.get(
            f"{api}{path}",
            headers=github_headers(token),
            follow_redirects=False,
        )
    except httpx.HTTPError:
        raise FeedbackUnavailable(refusal) from None
    # A 404 can conceal missing App permissions; it cannot distinguish a
    # deleted resource from a temporary inability to prove current authority.
    if response.status_code in {401, 403, 404, 429} or response.status_code >= 500:
        raise FeedbackUnavailable(refusal)
    if response.status_code != 200:
        raise FeedbackIgnored(refusal)
    try:
        result = response.json()
    except ValueError:
        raise FeedbackIgnored(refusal) from None
    if not isinstance(result, dict):
        raise FeedbackIgnored(refusal)
    return result


def repository_identity_matches(value: Any, *, repository_id: int, repo_full_name: str) -> bool:
    return (
        isinstance(value, dict)
        and type(value.get("id")) is int
        and value["id"] == repository_id
        and isinstance(value.get("full_name"), str)
        and value["full_name"].casefold() == repo_full_name.casefold()
    )


_PER_PAGE = 100
# Listings longer than this many pages are not trusted to be complete.
_MAX_PAGES = 50


class Unavailable(Exception):
    """GitHub could not answer; try the repository again next pass."""


async def get_all(
    client: httpx.AsyncClient, *, api: str, token: str, path: str, params: dict[str, Any]
) -> list[Any]:
    """Every page of one listing, in GitHub's order, or Unavailable."""

    items: list[Any] = []
    for page in range(1, _MAX_PAGES + 1):
        try:
            response = await client.get(
                f"{api}{path}",
                params={**params, "per_page": _PER_PAGE, "page": page},
                headers=github_headers(token),
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise Unavailable(path) from None
        if response.status_code != 200:
            raise Unavailable(path)
        try:
            result = response.json()
        except ValueError:
            raise Unavailable(path) from None
        if not isinstance(result, list):
            raise Unavailable(path)
        items.extend(result)
        if len(result) < _PER_PAGE:
            return items
    # A partial listing could hide the newest label event; decide nothing.
    raise Unavailable(path)


class PollUnavailable(Exception):
    """GitHub could not answer; leave this repository's cursor where it is."""


async def list_pages(
    client: httpx.AsyncClient,
    *,
    api: str,
    token: str,
    path: str,
    params: dict[str, Any],
    etag: str | None,
) -> tuple[list[Any] | None, str | None]:
    """Pages of one listing. None means the first page was not modified."""

    headers = github_headers(token)
    if etag:
        headers["If-None-Match"] = etag
    items: list[Any] = []
    seen_etag = etag
    for page in range(1, _MAX_PAGES + 1):
        try:
            response = await client.get(
                f"{api}{path}",
                params={**params, "per_page": _PER_PAGE, "page": page},
                headers=headers,
                follow_redirects=False,
            )
        except httpx.HTTPError:
            raise PollUnavailable(path) from None
        if page == 1 and response.status_code == 304:
            return None, response.headers.get("etag") or etag
        if response.status_code != 200:
            raise PollUnavailable(path)
        try:
            result = response.json()
        except ValueError:
            raise PollUnavailable(path) from None
        if not isinstance(result, list):
            raise PollUnavailable(path)
        if page == 1:
            seen_etag = response.headers.get("etag") or etag
        items.extend(result)
        if len(result) < _PER_PAGE:
            return items, seen_etag
        headers = github_headers(token)
    raise PollUnavailable(path)
