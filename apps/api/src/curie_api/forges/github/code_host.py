"""The GitHub CodeHost adapter (ADR 0197, "Two ports" item 2).

It wraps the GitHub reads and writes the factory already makes: the App
installation token flow (`curie_api.github_app`), the CI read in
`curie_api.forges.github.ci`, and the review feedback reads the poller and the
truth verifier make. Every operation, the optional ones included, is
supported.

Failures surface only as the classes in `curie_api.forges.errors`. The reason
string (``str(error)``) stays a fixed code and never a response body, header,
URL or token. A 403 may also set ``Unauthorized.provider_message`` to GitHub's
clipped ``message`` so the CI notice can quote it. Addressing is by
``RepositoryRef.path`` (GitHub's ``owner/name``), as every GitHub call made
before the port did.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import re
from collections.abc import AsyncIterator, Collection, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, cast
from urllib.parse import quote, urlsplit

import httpx
from curie_telemetry.redact import redact_text
from starlette.concurrency import run_in_threadpool

from curie_api.forges import types
from curie_api.forges.capabilities import CODE_HOST_OPERATIONS, Operation, Support
from curie_api.forges.errors import (
    Ambiguous,
    ForgeError,
    NotFound,
    Unauthorized,
    Unavailable,
    Unsupported,
)
from curie_api.forges.github import ci
from curie_api.forges.github.transport import ForbiddenClassification, classify_github_403
from curie_api.forges.ports import MarkedComments
from curie_api.forges.retarget import retarget_checked
from curie_api.forges.types import (
    Actor,
    CheckSource,
    CheckState,
    CiAnnotation,
    CiDiagnostic,
    CiReport,
    CiRollup,
    Commit,
    Credential,
    CredentialExpiry,
    CredentialHeader,
    CredentialScope,
    EvidenceFile,
    FactoryPublication,
    FeedbackKind,
    FeedbackPage,
    NormalizedCheck,
    PullRequest,
    PullRequestRef,
    PullRequestState,
    RepositoryRef,
    RerunAttempt,
    RerunJob,
    RerunObserver,
    RerunOutcome,
    RerunRecord,
    ReviewFeedback,
    StoredEvidence,
    check_run_key,
    publication_body,
    status_key,
)
from curie_api.github_app import GitHubAppError, GitHubInstallationRefused
from curie_api.publication_policy import is_publication_branch
from curie_api.repo_full_name import repo_url_path
from curie_api.repository_auth import resolve_repository_credential

# A repository referenced by its GitHub path only, before a stored row carried
# its immutable id (see `curie_api.forges.hosts.repository_ref`).
PATH_ID_PREFIX = "path:"
# The app that reports GitHub Actions check runs; only its runs can be rerun.
ACTIONS_APP_SLUG = "github-actions"
_TRANSIENT_MINT_REASONS = frozenset(
    {"timeout", "observation_busy", "github_rate_limited", "github_error"}
)
_SHA = re.compile(r"[0-9a-f]{40,64}")
# UI evidence lives outside every branch, under one ref per key.
EVIDENCE_REF_PREFIX = "refs/curie/ui-evidence/"
_EVIDENCE_KEY = re.compile(r"[0-9A-Za-z][0-9A-Za-z_-]{0,63}")
_PER_PAGE = 100
_MAX_PAGES = 50
# The publication listing reads every pull request the repository has ever had;
# a repository with more than this many pages is refused rather than half read.
_MAX_PUBLICATION_PAGES = 1000
_EXCERPT_MAX = 6000
_FEEDBACK_EVENTS = {
    FeedbackKind.COMMENT: "issues/comments",
    FeedbackKind.REVIEW_COMMENT: "pulls/comments",
}
_PERMANENT_CI_REASONS = {
    "app_not_configured": Unauthorized,
    "installation_refused": Unauthorized,
    "github_unauthorized": Unauthorized,
    "github_forbidden": Unauthorized,
    # A 403 names the read GitHub refused (#5222); each stays permanent, so a
    # refused read is never read as an empty rollup or required-check set.
    # The one exception is a plan-gated branch-rules 403 on a private
    # repository, handled in ``required_checks`` before this map is consulted.
    ci.FORBIDDEN_LIST_CHECK_RUNS: Unauthorized,
    ci.FORBIDDEN_GET_COMBINED_STATUS: Unauthorized,
    ci.FORBIDDEN_GET_BRANCH_RULES: Unauthorized,
    ci.FORBIDDEN_GET_BRANCH: Unauthorized,
    "github_not_found": NotFound,
}


# GitHub Free serves repository rulesets on public repositories only.
# A private repository on that plan answers
# ``GET /repos/{owner}/{repo}/rules/branches/{branch}`` with HTTP 403 and this
# message. The plan boundary is documented at
# https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets
# and the read at https://docs.github.com/en/rest/repos/rules#get-rules-for-a-branch.
# The sentence is matched with or without the trailing period GitHub's prose
# sometimes adds. Any other message stays a refusal.
PLAN_GATED_BRANCH_RULES_MESSAGE = (
    "Upgrade to GitHub Pro or make this repository public to enable this feature"
)
_PLAN_GATED_BRANCH_RULES_MESSAGES = frozenset(
    {PLAN_GATED_BRANCH_RULES_MESSAGE, PLAN_GATED_BRANCH_RULES_MESSAGE + "."}
)
_GITHUB_MESSAGE_MAX = 200


def _github_message(response: httpx.Response) -> str | None:
    """GitHub's clipped ``message``, or None when the body has none.

    https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
    """

    try:
        payload = response.json()
    except ValueError:
        return None
    raw = payload.get("message") if isinstance(payload, dict) else None
    if not isinstance(raw, str):
        return None
    text = " ".join(redact_text(raw).split())
    if not text:
        return None
    return text[:_GITHUB_MESSAGE_MAX]


def _plan_gated_branch_rules_message(message: str | None) -> bool:
    return message in _PLAN_GATED_BRANCH_RULES_MESSAGES


def _ruleset_contexts(rules: Any) -> set[str]:
    """Contexts from required status check rules. Other rule types add none."""

    if not isinstance(rules, list):
        raise Unavailable("malformed_response")
    names: set[str] = set()
    for rule in rules:
        if not isinstance(rule, dict):
            raise Unavailable("malformed_response")
        if rule.get("type") != "required_status_checks":
            continue
        parameters = rule.get("parameters")
        if parameters is None:
            continue
        if not isinstance(parameters, dict):
            raise Unavailable("malformed_response")
        checks = parameters.get("required_status_checks")
        if checks is None:
            continue
        if not isinstance(checks, list):
            raise Unavailable("malformed_response")
        for item in checks:
            if not isinstance(item, dict):
                raise Unavailable("malformed_response")
            context = item.get("context")
            if not isinstance(context, str):
                raise Unavailable("malformed_response")
            if context:
                names.add(context)
    return names


def _protection_contexts(payload: Any) -> set[str]:
    """Branch protection contexts. A missing protection object adds none."""

    if not isinstance(payload, dict):
        raise Unavailable("malformed_response")
    protection = payload.get("protection")
    if protection is None:
        return set()
    if not isinstance(protection, dict):
        raise Unavailable("malformed_response")
    required = protection.get("required_status_checks")
    if required is None:
        return set()
    if not isinstance(required, dict):
        raise Unavailable("malformed_response")
    contexts = required.get("contexts")
    if contexts is None:
        return set()
    if not isinstance(contexts, list):
        raise Unavailable("malformed_response")
    names: set[str] = set()
    for context in contexts:
        if not isinstance(context, str):
            raise Unavailable("malformed_response")
        if context:
            names.add(context)
    return names


def _ci_error(reason: str) -> ForgeError:
    # The map mixes constructors. The call is a ForgeError. Mypy sees Any.
    return cast(ForgeError, _PERMANENT_CI_REASONS.get(reason, Unavailable)(reason))


def _run_state(run: Mapping[str, Any]) -> CheckState:
    if run.get("status") != "completed":
        return CheckState.PENDING
    conclusion = run.get("conclusion")
    if conclusion == "success":
        return CheckState.SUCCESS
    if conclusion == "neutral":
        return CheckState.NEUTRAL
    if conclusion == "skipped":
        return CheckState.SKIPPED
    if conclusion == "cancelled":
        return CheckState.CANCELLED
    if conclusion in {"failure", "timed_out", "action_required", "startup_failure"}:
        return CheckState.FAILURE
    # ``stale`` and anything unrecognized wait for a fresh conclusion.
    return CheckState.PENDING


def _status_state(item: Mapping[str, Any]) -> CheckState:
    state = item.get("state")
    if state == "success":
        return CheckState.SUCCESS
    if state in {"error", "failure"}:
        return CheckState.FAILURE
    return CheckState.PENDING


def _text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def _check_id(item: Mapping[str, Any]) -> str | None:
    value = item.get("id")
    return str(value) if type(value) is int and value > 0 else None


def base_rollup(detail: ci.CiDetail) -> CiRollup | None:
    """The checks read on the base branch head (#4105), or None when not read."""

    if detail.base_sha is None or detail.base_check_runs is None or detail.base_statuses is None:
        return None
    base = replace(detail, check_runs=detail.base_check_runs, statuses=detail.base_statuses)
    return CiRollup.on_head(detail.base_sha, normalize_checks(base, detail.base_sha))


def _latest_ci_entries(
    entries: list[dict[str, Any]], head_sha: str, *, statuses: bool = False
) -> list[dict[str, Any]]:
    """Retain ambiguous ordering rather than guessing which evidence is newest.

    Failed checks require the same suite to prove replacement. Pending runs
    remain evidence; cancelled runs retain their existing supersession rule.
    https://docs.github.com/en/rest/checks/runs#list-check-runs-for-a-git-reference
    https://docs.github.com/en/rest/commits/statuses#list-commit-statuses-for-a-reference
    """

    def identity(entry: dict[str, Any]) -> tuple[Any, ...]:
        if statuses:
            return (entry.get("context"),)
        app = entry.get("app")
        app_id = (app.get("id") or app.get("slug")) if isinstance(app, dict) else None
        if app_id is None:
            app_id = ("unidentified", id(entry))
        return app_id, entry.get("name"), entry.get("head_sha") or head_sha

    def later(candidate: dict[str, Any], earlier: dict[str, Any]) -> bool:
        key = "created_at" if statuses else "started_at"
        left, right = _timestamp(candidate.get(key)), _timestamp(earlier.get(key))
        if left is None or right is None:
            return False
        if left != right:
            return left > right
        left_id, right_id = _check_id(candidate), _check_id(earlier)
        return left_id is not None and right_id is not None and int(left_id) > int(right_id)

    def supersedes(candidate: dict[str, Any], earlier: dict[str, Any]) -> bool:
        if identity(candidate) != identity(earlier):
            return False
        if not statuses:
            state = _run_state(earlier)
            if state is CheckState.PENDING:
                return False
            if state is not CheckState.CANCELLED:
                suite, replacement = earlier.get("check_suite"), candidate.get("check_suite")
                suite_id = _check_id(suite) if isinstance(suite, dict) else None
                replacement_id = _check_id(replacement) if isinstance(replacement, dict) else None
                if suite_id is None or suite_id != replacement_id:
                    return False
        return later(candidate, earlier)

    return [entry for entry in entries if not any(supersedes(other, entry) for other in entries)]


def normalize_checks(detail: ci.CiDetail, head_sha: str) -> tuple[NormalizedCheck, ...]:
    """Check runs keyed by name and commit statuses keyed ``status:<context>``.

    A run's reported state is its status until it completes, then its
    conclusion; a status's is its state. Only a GitHub Actions run is native.
    """

    checks: list[NormalizedCheck] = []
    for run in _latest_ci_entries(detail.check_runs, head_sha):
        name = _text(run.get("name"))
        reported = run.get("head_sha")
        url = run.get("details_url") or run.get("html_url")
        status = _text(run.get("status"))
        app = run.get("app")
        checks.append(
            NormalizedCheck(
                key=check_run_key(name),
                state=_run_state(run),
                head_sha=reported if isinstance(reported, str) and reported else head_sha,
                name=name,
                url=url if isinstance(url, str) else None,
                source=CheckSource.RUN,
                reported_state=status if status != "completed" else _text(run.get("conclusion")),
                started_at=_timestamp(run.get("started_at")),
                check_id=_check_id(run),
                native=isinstance(app, dict) and app.get("slug") == ACTIONS_APP_SLUG,
            )
        )
    for item in _latest_ci_entries(detail.statuses, head_sha, statuses=True):
        context = _text(item.get("context"))
        url = item.get("target_url")
        checks.append(
            NormalizedCheck(
                key=status_key(context),
                state=_status_state(item),
                head_sha=head_sha,
                name=context,
                url=url if isinstance(url, str) else None,
                source=CheckSource.STATUS,
                reported_state=_text(item.get("state")),
                started_at=_since(item.get("created_at")),
                check_id=_check_id(item),
            )
        )
    return tuple(checks)


def _redacted(value: Any) -> str | None:
    return redact_text(value) if isinstance(value, str) else None


def diagnostics_of(detail: ci.CiDetail) -> tuple[CiDiagnostic, ...]:
    """What each failing check said: output, annotations and the job log tail.

    Every failing check run and commit status gets one, so a caller can tell
    a check that said nothing from one whose log could not be read.
    """

    found: list[CiDiagnostic] = []
    for run in detail.check_runs:
        if _run_state(run) not in {CheckState.FAILURE, CheckState.CANCELLED}:
            continue
        raw_output = run.get("output")
        output: dict[str, Any] = raw_output if isinstance(raw_output, dict) else {}
        parts = [_text(output.get("title")), _text(output.get("summary"))]
        annotations: list[CiAnnotation] = []
        log: str | None = None
        run_id = run.get("id")
        if isinstance(run_id, int) and not isinstance(run_id, bool):
            for note in detail.annotations.get(run_id, []):
                line = note.get("start_line")
                annotations.append(
                    CiAnnotation(
                        path=_redacted(note.get("path")),
                        line=line if isinstance(line, int) else None,
                        message=_redacted(note.get("message")),
                    )
                )
                where = _text(note.get("path")) + (f":{line}" if isinstance(line, int) else "")
                parts.append(f"{where}: {_text(note.get('message'))}")
            raw_log = detail.job_logs.get(run_id)
            if isinstance(raw_log, str):
                log = redact_text(raw_log)
                parts.append(raw_log)
        found.append(
            CiDiagnostic(
                check_key=check_run_key(_text(run.get("name"))),
                excerpt=redact_text("\n".join(part for part in parts if part))[-_EXCERPT_MAX:],
                check_id=_check_id(run),
                title=_redacted(output.get("title")),
                summary=_redacted(output.get("summary")),
                annotations=tuple(annotations),
                log=log,
                log_unavailable=log is None and run_id in detail.job_log_unavailable,
            )
        )
    for item in detail.statuses:
        if _status_state(item) is not CheckState.FAILURE:
            continue
        description = _redacted(item.get("description"))
        found.append(
            CiDiagnostic(
                check_key=status_key(_text(item.get("context"))),
                excerpt=(description or "")[-_EXCERPT_MAX:],
                check_id=_check_id(item),
                summary=description,
            )
        )
    return tuple(found)


def _since(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else None


def _timestamp(value: Any) -> datetime | None:
    """A GitHub timestamp as an aware UTC time, or None when it is not one."""

    return _since(value) if isinstance(value, str) else None


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _human(item: Mapping[str, Any]) -> Actor | None:
    """The human author of a comment or review; None for an App or a bot."""

    if item.get("performed_via_github_app") is not None:
        return None
    user = item.get("user")
    if not isinstance(user, dict) or user.get("type") == "Bot":
        return None
    user_id, login = user.get("id"), user.get("login")
    if type(user_id) is not int or user_id <= 0 or not isinstance(login, str) or not login:
        return None
    return Actor(id=str(user_id), login=login)


logger = logging.getLogger(__name__)


def _log_refusal(
    method: str,
    response: httpx.Response,
    *,
    operation: str = "",
    diagnostics: bool = True,
    forbidden: ForbiddenClassification | None = None,
) -> None:
    """Keep GitHub's diagnostics for an operator (#4159) without carrying them
    across the port: the status, request id and a clipped ``message``.

    ``diagnostics`` is false for a read whose refusal must not put a response
    body or request header into a log (#5222); only the method, the named
    operation and the status are then recorded, and neither the repository path
    nor any response text can reach an operator-facing log. For HTTP 403, fixed
    classification flags are also logged without leaking arbitrary headers or
    body text.

    https://docs.github.com/en/rest/using-the-rest-api/troubleshooting-the-rest-api
    """

    message = request_id = ""
    if diagnostics:
        try:
            payload = response.json()
            raw = payload.get("message") if isinstance(payload, dict) else None
        except ValueError:
            raw = None
        message = redact_text(raw.strip()[:200]) if isinstance(raw, str) else ""
        request_id = response.headers.get("X-GitHub-Request-Id") or ""
    if forbidden is not None:
        logger.warning(
            "GitHub code host call refused method=%s operation=%s status=%s "
            "request_id=%s message=%s outcome=%s has_request_id=%s "
            "has_retry_after=%s ratelimit_exhausted=%s has_json_message=%s "
            "content_type=%s",
            method,
            operation,
            response.status_code,
            request_id,
            message,
            forbidden.reason,
            forbidden.has_request_id,
            forbidden.has_retry_after,
            forbidden.ratelimit_exhausted,
            forbidden.has_json_message,
            forbidden.content_type,
        )
        return
    logger.warning(
        "GitHub code host call refused method=%s operation=%s status=%s request_id=%s message=%s",
        method,
        operation,
        response.status_code,
        request_id,
        message,
    )


# The operation names a 403 is attributed to (#5222). Only operations whose
# refusal must be told apart carry one; every other call keeps the generic
# ``github_forbidden``.
_FORBIDDEN_OPERATIONS = {
    "list_check_runs": ci.FORBIDDEN_LIST_CHECK_RUNS,
    "get_combined_status": ci.FORBIDDEN_GET_COMBINED_STATUS,
    "get_branch_rules": ci.FORBIDDEN_GET_BRANCH_RULES,
    "get_branch": ci.FORBIDDEN_GET_BRANCH,
}


def conflicted(payload: Mapping[str, Any]) -> bool | None:
    """Whether a pull request payload conflicts with its base; None when unknown.

    https://docs.github.com/en/rest/pulls/pulls#get-a-pull-request
    ``mergeable`` is null until GitHub computes it, and ``dirty`` is a conflict.
    """

    mergeable = payload.get("mergeable")
    if mergeable is True:
        return False
    if mergeable is False and payload.get("mergeable_state") == "dirty":
        return True
    return None


class GitHubCodeHost:
    """CodeHost over the GitHub REST API with today's App or token credential."""

    kind = types.GITHUB

    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        api_url: str,
        html_base: str,
        timeout_s: float,
        credentials: Any,
        marked_comments: MarkedComments | None = None,
        repository_paths: Mapping[str, str] | None = None,
        installations: Mapping[str, int] | None = None,
        page_size: int = _PER_PAGE,
    ) -> None:
        if page_size < 1:
            raise ValueError("page_size must be positive")
        self._client = client
        self._api = api_url.rstrip("/")
        self._html = html_base.rstrip("/")
        self._timeout = timeout_s
        # The code host's `GitHubCredentials`: every token this adapter mints
        # is minted with it, never with the install's own settings (#4397).
        self._credentials = credentials
        self.host = urlsplit(self._html).netloc.lower() or "github.com"
        self.capabilities: Mapping[Operation, Support] = dict.fromkeys(
            CODE_HOST_OPERATIONS, Support.SUPPORTED
        )
        self._marked_comments = marked_comments
        # Immutable id -> configured path, so a numeric id resolves with a
        # token minted for its installation (commit 10 feeds this from config).
        self._paths = dict(repository_paths or {})
        # Repository path -> the App installation stored when it was admitted.
        # A CI read mints only for that installation, so a reinstalled App is
        # refused instead of read under a different authority.
        self._installations = {
            path.casefold(): installation for path, installation in (installations or {}).items()
        }
        self._page_size = page_size

    @property
    def marked_comments(self) -> MarkedComments:
        if self._marked_comments is None:
            raise RuntimeError("GitHubCodeHost was built without its marked comments")
        return self._marked_comments

    def marked_comments_for(self, repository: RepositoryRef) -> MarkedComments:
        """Marked comments on ``repository``'s pull requests: the configured
        ones, else ones minted with this code host's own credential. Only the
        configured App's comments are ours, so without an App id this refuses
        with `Unsupported` rather than post one comment per write."""

        if self._marked_comments is not None:
            return self._marked_comments
        auth = getattr(self._credentials, "auth", None)
        app_id = str(getattr(auth, "app_id", "") or "").strip()
        if not app_id:
            raise Unsupported(Operation.UPSERT_MARKED)
        if repository.kind != self.kind or not repository.project_id.isdigit():
            raise NotFound("repository_id_invalid")
        from curie_api.forges.github.comments import GitHubMarkedComments

        async def token() -> str:
            return (await self.credential(repository, CredentialScope.CLONE)).secret

        return GitHubMarkedComments(
            self._client,
            api=self._api,
            host=self.host,
            repo_full_name=repository.path,
            repository_id=int(repository.project_id),
            token=token,
            app_id=app_id,
        )

    def _resolve_credential(self, path: str) -> tuple[str, str]:
        return resolve_repository_credential(
            path, html_base=self._html, credentials=self._credentials
        )

    # Transport -------------------------------------------------------------

    def _repo(self, path: str) -> str:
        try:
            return f"/repos/{repo_url_path(path)}"
        except ValueError:
            raise NotFound("repository_path_invalid") from None

    async def _token(self, path: str) -> str:
        """The ``Authorization`` value for REST reads and writes on ``path``.

        It is the git credential's own header (an App installation token, else
        the operator token, as ``x-access-token`` Basic auth), the form every
        pull request, branch and commit call carried before the port.
        """

        try:
            _, header = await run_in_threadpool(self._resolve_credential, path)
        except (GitHubAppError, ValueError):
            raise Unauthorized("credential_unresolved") from None
        return header

    async def _send(
        self,
        method: str,
        path: str,
        *,
        token: str,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
        ok: frozenset[int] = frozenset({200}),
        operation: str = "",
        diagnostics: bool = True,
    ) -> httpx.Response:
        try:
            response = await self._client.request(
                method,
                f"{self._api}{path}",
                params=dict(params) if params else None,
                json=dict(body) if body is not None else None,
                headers={
                    "Accept": "application/vnd.github+json",
                    "Authorization": token,
                    "X-GitHub-Api-Version": "2022-11-28",
                },
                timeout=self._timeout,
                follow_redirects=False,
            )
        except httpx.TimeoutException:
            raise Unavailable("timeout") from None
        except httpx.HTTPError:
            raise Unavailable("github_error") from None
        if response.status_code in ok:
            return response
        if response.status_code == 403:
            classification = classify_github_403(response)
            _log_refusal(
                method,
                response,
                operation=operation,
                diagnostics=diagnostics,
                forbidden=classification,
            )
            if classification.reason == "github_rate_limited":
                raise Unavailable("github_rate_limited")
            if classification.reason == "github_error":
                raise Unavailable("github_error")
            # Name the read GitHub refused (#5222); a bare reason stays generic.
            # The clipped message is for the status comment. ``diagnostics``
            # still decides whether the log records it.
            raise Unauthorized(
                _FORBIDDEN_OPERATIONS.get(operation, "github_forbidden"),
                provider_message=_github_message(response),
            )
        _log_refusal(method, response, operation=operation, diagnostics=diagnostics)
        if response.status_code == 401:
            raise Unauthorized("github_unauthorized")
        if response.status_code == 404:
            raise NotFound("github_not_found")
        if response.status_code == 429:
            raise Unavailable("github_rate_limited")
        raise Unavailable("github_error")

    async def _json(self, method: str, path: str, *, token: str, **kwargs: Any) -> Any:
        response = await self._send(method, path, token=token, **kwargs)
        try:
            return response.json()
        except ValueError:
            raise Unavailable("malformed_response") from None

    async def _pages(
        self, path: str, *, token: str, params: Mapping[str, Any] | None = None
    ) -> list[Any]:
        """Every page of a listing, or `Unavailable` when one cannot be read."""

        items: list[Any] = []
        for page in range(1, _MAX_PAGES + 1):
            payload = await self._json(
                "GET",
                path,
                token=token,
                params={**(params or {}), "per_page": self._page_size, "page": page},
            )
            if not isinstance(payload, list):
                raise Unavailable("malformed_response")
            items.extend(payload)
            if len(payload) < self._page_size:
                return items
        raise Unavailable("listing_incomplete")

    # Repository and credential ---------------------------------------------

    async def list_repository_labels(
        self, repository: RepositoryRef
    ) -> tuple[str, ...]:
        """The repository's actual labels, read-only for the team rule picker.

        https://docs.github.com/en/rest/issues/labels#list-labels-for-a-repository
        """

        if repository.kind != self.kind or repository.host != self.host:
            raise NotFound("repository")
        path = f"{self._repo(repository.path)}/labels"
        token = await self._token(repository.path)
        items = await self._pages(path, token=token)
        labels: list[str] = []
        for item in items:
            if not isinstance(item, dict) or not isinstance(item.get("name"), str):
                raise Unavailable("malformed_response")
            labels.append(item["name"])
        return tuple(sorted(dict.fromkeys(labels)))

    async def list_repository_workflows(
        self, repository: RepositoryRef
    ) -> tuple[dict[str, object], ...]:
        """The repository's actual Actions workflows, read-only for the picker.

        https://docs.github.com/en/rest/actions/workflows#list-repository-workflows
        """

        if repository.kind != self.kind or repository.host != self.host:
            raise NotFound("repository")
        path = f"{self._repo(repository.path)}/actions/workflows"
        token = await self._token(repository.path)
        payload = await self._json(
            "GET", path, token=token, operation="list_repository_workflows"
        )
        if not isinstance(payload, dict) or not isinstance(payload.get("workflows"), list):
            raise Unavailable("malformed_response")
        workflows: list[dict[str, object]] = []
        for item in payload["workflows"]:
            if not isinstance(item, dict):
                raise Unavailable("malformed_response")
            workflow_id = item.get("id")
            name = item.get("name")
            workflow_path = item.get("path")
            state = item.get("state")
            if (
                type(workflow_id) is not int
                or workflow_id <= 0
                or not isinstance(name, str)
                or not name
                or not isinstance(workflow_path, str)
                or not workflow_path
                or not isinstance(state, str)
                or not state
            ):
                raise Unavailable("malformed_response")
            workflows.append(
                {"id": workflow_id, "name": name, "path": workflow_path, "state": state}
            )
        return tuple(sorted(workflows, key=lambda row: (int(row["id"]), str(row["name"]))))

    async def resolve_repository(self, project_id: str) -> RepositoryRef:
        if project_id.startswith(PATH_ID_PREFIX):
            hint = project_id[len(PATH_ID_PREFIX) :]
            path = self._repo(hint)
        else:
            if not project_id.isdigit():
                raise NotFound("repository_id_invalid")
            hint = self._paths.get(project_id, "")
            if not hint:
                raise NotFound("repository_not_bound")
            path = f"/repositories/{project_id}"
        payload = await self._json(
            "GET",
            path,
            token=await self._token(hint),
            operation="resolve_repository",
            diagnostics=False,
        )
        if not isinstance(payload, dict):
            raise Unavailable("malformed_response")
        repository_id, full_name = payload.get("id"), payload.get("full_name")
        default_branch = payload.get("default_branch")
        if (
            type(repository_id) is not int
            or repository_id <= 0
            or not isinstance(full_name, str)
            or not isinstance(default_branch, str)
            or not default_branch
        ):
            raise Unavailable("malformed_response")
        if not project_id.startswith(PATH_ID_PREFIX) and str(repository_id) != project_id:
            raise NotFound("repository_mismatch")
        return RepositoryRef(
            self.kind,
            self.host,
            str(repository_id),
            full_name,
            default_branch=default_branch,
            is_public=(payload.get("visibility") == "public" and payload.get("private") is False),
        )

    async def current_installation_credential(self, repository: RepositoryRef) -> Credential:
        if repository.kind != self.kind or repository.host != self.host:
            raise NotFound("repository")
        try:
            _, token = await run_in_threadpool(
                self._credentials.fresh_installation_token, repository.path, None
            )
        except GitHubInstallationRefused:
            raise Unauthorized("installation_credential_refused") from None
        except GitHubAppError:
            raise Unavailable("installation_credential_unavailable") from None
        return Credential(
            origin=self._html,
            header=CredentialHeader.AUTHORIZATION_BASIC,
            secret=token,
            scope=CredentialScope.PUSH,
            expiry=CredentialExpiry.UNKNOWN,
            username="x-access-token",
        )

    async def credential(self, repository: RepositoryRef, scope: CredentialScope) -> Credential:
        """The App installation token (or the operator token) as git's Basic header.

        GitHub installation tokens are not scoped by clone or push, so both
        scopes carry the same token. Its lifetime is not reported here.
        """

        try:
            clone_url, header = await run_in_threadpool(self._resolve_credential, repository.path)
        except GitHubAppError:
            raise Unavailable("credential_unresolved") from None
        except ValueError:
            raise Unauthorized("credential_unresolved") from None
        kind, _, value = header.partition(" ")
        try:
            username, _, secret = base64.b64decode(value, validate=True).decode().partition(":")
        except (binascii.Error, UnicodeDecodeError):
            raise Unauthorized("credential_unresolved") from None
        if kind != "Basic" or not username or not secret:
            raise Unauthorized("credential_unresolved")
        # The origin is the host and base path git authenticates to, never the
        # repository URL: the clone URL is the origin plus the path.
        origin = clone_url.removesuffix(f"/{repository.path}.git")
        if origin == clone_url:
            raise Unauthorized("credential_unresolved")
        return Credential(
            origin=origin,
            header=CredentialHeader.AUTHORIZATION_BASIC,
            secret=secret,
            scope=scope,
            expiry=CredentialExpiry.UNKNOWN,
            username=username,
        )

    async def branch_head(self, repository: RepositoryRef, branch: str) -> str | None:
        path = f"{self._repo(repository.path)}/git/ref/heads/{quote(branch, safe='')}"
        token = await self._token(repository.path)
        try:
            payload = await self._json("GET", path, token=token)
        except NotFound:
            matches = await self._json(
                "GET",
                f"{self._repo(repository.path)}/git/matching-refs/heads/{quote(branch, safe='')}",
                token=token,
            )
            if not isinstance(matches, list):
                raise Unavailable("malformed_response") from None
            head = None
            for match in matches:
                ref = match.get("ref") if isinstance(match, dict) else None
                obj = match.get("object") if isinstance(match, dict) else None
                sha = obj.get("sha") if isinstance(obj, dict) else None
                if not isinstance(ref, str) or not isinstance(sha, str) or not _SHA.fullmatch(sha):
                    raise Unavailable("malformed_response") from None
                if ref == f"refs/heads/{branch}":
                    head = sha
            return head
        sha = payload.get("object", {}).get("sha") if isinstance(payload, dict) else None
        if not isinstance(sha, str) or _SHA.fullmatch(sha) is None:
            raise Unavailable("malformed_response")
        return sha

    async def read_commit(self, repository: RepositoryRef, sha: str) -> Commit:
        path = f"{self._repo(repository.path)}/git/commits/{quote(sha, safe='')}"
        payload = await self._json("GET", path, token=await self._token(repository.path))
        try:
            parents = tuple(str(parent["sha"]) for parent in payload["parents"])
            tree = payload.get("tree")
            tree_sha = tree.get("sha") if isinstance(tree, dict) else None
            return Commit(
                sha=str(payload["sha"]),
                parents=parents,
                message=str(payload["message"]),
                # A payload without a well-formed tree id leaves it unknown.
                tree=tree_sha if isinstance(tree_sha, str) and _SHA.fullmatch(tree_sha) else None,
            )
        except (KeyError, TypeError):
            raise Unavailable("malformed_response") from None

    # UI evidence -------------------------------------------------------------

    @staticmethod
    def _evidence_ref(key: str) -> str:
        if _EVIDENCE_KEY.fullmatch(key) is None:
            raise NotFound("evidence_key_invalid")
        return f"{EVIDENCE_REF_PREFIX}{key}"

    async def _created_sha(self, path: str, *, token: str, body: Mapping[str, Any]) -> str:
        payload = await self._json("POST", path, token=token, body=body, ok=frozenset({201}))
        sha = payload.get("sha") if isinstance(payload, dict) else None
        if not isinstance(sha, str) or _SHA.fullmatch(sha) is None:
            raise Unavailable("malformed_response")
        return sha

    async def store_evidence(
        self,
        repository: RepositoryRef,
        *,
        key: str,
        files: Sequence[EvidenceFile],
        message: str,
        stamp: datetime,
    ) -> StoredEvidence:
        """One parentless commit through the Git Data API, with the ref created
        or force-moved to it. Author and committer are fixed and dated ``stamp``
        to the second, so the same files, message and stamp give the same commit."""

        ref = self._evidence_ref(key)
        if not files:
            raise NotFound("evidence_empty")
        repo = self._repo(repository.path)
        token = await self._token(repository.path)
        entries = []
        for item in files:
            blob = await self._created_sha(
                f"{repo}/git/blobs",
                token=token,
                body={"content": base64.b64encode(item.content).decode(), "encoding": "base64"},
            )
            entries.append({"path": item.path, "mode": "100644", "type": "blob", "sha": blob})
        tree = await self._created_sha(f"{repo}/git/trees", token=token, body={"tree": entries})
        moment = (stamp if stamp.tzinfo is not None else stamp.replace(tzinfo=UTC)).astimezone(UTC)
        date = moment.replace(microsecond=0).isoformat().replace("+00:00", "Z")
        person = {"name": "Curie", "email": "ui-evidence@users.noreply.invalid", "date": date}
        commit = await self._created_sha(
            f"{repo}/git/commits",
            token=token,
            body={
                "message": message,
                "tree": tree,
                "parents": [],
                "author": person,
                "committer": person,
            },
        )
        created = await self._send(
            "POST",
            f"{repo}/git/refs",
            token=token,
            body={"ref": ref, "sha": commit},
            ok=frozenset({201, 422}),
        )
        if created.status_code == 422:
            # The ref exists: move it to this commit.
            await self._send(
                "PATCH",
                f"{repo}/git/{quote(ref, safe='/')}",
                token=token,
                body={"sha": commit, "force": True},
            )
        urls = {
            item.path: f"{self._html}/{repository.path}/raw/{commit}/{quote(item.path, safe='/')}"
            for item in files
        }
        return StoredEvidence(ref=ref, commit_sha=commit, urls=urls)

    async def delete_evidence(self, repository: RepositoryRef, *, key: str) -> bool:
        ref = self._evidence_ref(key)
        response = await self._send(
            "DELETE",
            f"{self._repo(repository.path)}/git/{quote(ref, safe='/')}",
            token=await self._token(repository.path),
            ok=frozenset({204, 404, 422}),
        )
        return response.status_code == 204

    async def is_ancestor(self, repository: RepositoryRef, ancestor: str, descendant: str) -> bool:
        if ancestor == descendant:
            return True
        # One three-dot compare; only its status answers, never the commit list.
        path = (
            f"{self._repo(repository.path)}/compare/"
            f"{quote(ancestor, safe='')}...{quote(descendant, safe='')}"
        )
        try:
            payload = await self._json("GET", path, token=await self._token(repository.path))
        except NotFound:
            raise Unavailable("ancestry_unknown") from None
        status = payload.get("status") if isinstance(payload, dict) else None
        if status in ("identical", "ahead"):
            return True
        if status in ("behind", "diverged"):
            return False
        raise Unavailable("malformed_response")

    # Pull requests ---------------------------------------------------------

    def _pull_request(
        self, repository: RepositoryRef, payload: Any, *, require_sides: bool
    ) -> PullRequest:
        """A pull request in ``repository``, from a payload GitHub returned.

        Its URL must be this repository's canonical pull URL. A side that names
        its repository must name this one, and with ``require_sides`` (a pull
        request found or opened by branch) both must: a fork's is never ours.
        """

        if not isinstance(payload, dict):
            raise Unavailable("malformed_response")
        number, url = payload.get("number"), payload.get("html_url")
        head, base = payload.get("head"), payload.get("base")
        if (
            type(number) is not int
            or number <= 0
            or not isinstance(url, str)
            or not isinstance(head, dict)
            or not isinstance(base, dict)
        ):
            raise Unavailable("malformed_response")
        expected = f"{self._html}/{repository.path}/pull/{number}"
        if url.casefold() != expected.casefold() or urlsplit(url).username is not None:
            raise Unavailable("pull_request_mismatch")
        for side in (head, base):
            repo = side.get("repo")
            # A captured immutable id needs both sides' evidence; only a
            # path-only row may skip an absent side.
            if repo is None and not require_sides and not repository.project_id.isdigit():
                continue
            name = repo.get("full_name") if isinstance(repo, dict) else None
            if not isinstance(name, str) or name.casefold() != repository.path.casefold():
                raise Unavailable("pull_request_mismatch")
            # A captured immutable id must equal the one GitHub reports: a path
            # can be taken over by another repository after the original
            # moved. A missing, null or malformed id is no evidence and is
            # refused like a different one. A row without a captured id names
            # its path only (``PATH_ID_PREFIX``).
            if repository.project_id.isdigit():
                reported = repo.get("id") if isinstance(repo, dict) else None
                if type(reported) is not int or str(reported) != repository.project_id:
                    raise Unavailable("pull_request_mismatch")
        head_sha, head_ref, base_ref = head.get("sha"), head.get("ref"), base.get("ref")
        if (
            not isinstance(head_sha, str)
            or _SHA.fullmatch(head_sha.lower()) is None
            or not isinstance(head_ref, str)
            or not head_ref
            or not isinstance(base_ref, str)
        ):
            raise Unavailable("malformed_response")
        merged = payload.get("merged") is True or payload.get("merged_at") is not None
        raw_state = payload.get("state")
        if raw_state not in {"open", "closed"} or (merged and raw_state != "closed"):
            raise Unavailable("malformed_response")
        state = (
            PullRequestState.MERGED
            if merged
            else PullRequestState.CLOSED
            if raw_state == "closed"
            else PullRequestState.OPEN
        )
        title, body = payload.get("title"), payload.get("body")
        raw_labels = payload.get("labels")
        labels = (
            tuple(
                item["name"]
                for item in raw_labels
                if isinstance(item, dict) and isinstance(item.get("name"), str)
            )
            if isinstance(raw_labels, list)
            else ()
        )
        return PullRequest(
            ref=PullRequestRef(repository, str(number)),
            head_sha=head_sha.lower(),
            head_ref=head_ref,
            base_ref=base_ref,
            state=state,
            url=url,
            title=title if isinstance(title, str) else "",
            body=body if isinstance(body, str) else "",
            draft=payload.get("draft") is True,
            conflicted=conflicted(payload),
            updated_at=_timestamp(payload.get("updated_at")),
            labels=labels,
            node_id=payload["node_id"] if isinstance(payload.get("node_id"), str) else None,
        )

    async def _own_login(self, repository: RepositoryRef) -> tuple[str, str]:
        """The login and account type this adapter's credential writes as.

        An App writes as its bot user, ``<slug>[bot]`` of type ``Bot``, with
        the slug read by `GitHubCredentials.app_slug` under the App JWT. A
        token writes as its own user (``GET /user``,
        https://docs.github.com/en/rest/users/users#get-the-authenticated-user).
        Neither readable is `Unavailable`.
        """

        credentials = self._credentials
        if credentials is not None and getattr(credentials, "app_configured", False):
            try:
                slug = await run_in_threadpool(credentials.app_slug)
            except GitHubAppError:
                raise Unavailable("own_identity_unreadable") from None
            return f"{slug}[bot]", "Bot"
        auth = getattr(credentials, "auth", None)
        if not getattr(auth, "token", ""):
            raise Unavailable("own_identity_unreadable")
        try:
            user = await self._json("GET", "/user", token=await self._token(repository.path))
        except ForgeError:
            raise Unavailable("own_identity_unreadable") from None
        login = user.get("login") if isinstance(user, dict) else None
        kind = user.get("type", "User") if isinstance(user, dict) else None
        if not isinstance(login, str) or not login or not isinstance(kind, str) or not kind:
            raise Unavailable("own_identity_unreadable")
        return login, kind

    async def _pull_pages(self, repository: RepositoryRef, token: str) -> AsyncIterator[list[Any]]:
        """Every pull request of ``repository`` in any state, one parsed page
        at a time, following the ``Link`` header's ``next`` to the end (#4892).
        A failed page, a ``next`` off this API, or a listing longer than
        `_MAX_PUBLICATION_PAGES` raises `Unavailable`.
        https://docs.github.com/en/rest/using-the-rest-api/using-pagination-in-the-rest-api
        """

        path: str = f"{self._repo(repository.path)}/pulls"
        params: Mapping[str, Any] | None = {"state": "all", "per_page": self._page_size}
        for _ in range(_MAX_PUBLICATION_PAGES):
            response = await self._send("GET", path, token=token, params=params)
            try:
                payload = response.json()
            except ValueError:
                raise Unavailable("malformed_response") from None
            if not isinstance(payload, list):
                raise Unavailable("malformed_response")
            following = response.links.get("next", {}).get("url")
            # Hold at most this one page of raw payloads: drop the response
            # before the yield and the payload after it. httpx binds each
            # response's stream back to the response, so without replacing it
            # the body bytes of every page stay in a reference cycle until a
            # full garbage collection; with it, reference counting frees the
            # page as soon as it is dropped (#4892).
            response.stream = httpx.ByteStream(b"")
            del response
            if following and not following.startswith(f"{self._api}/"):
                # Never send the token to another origin.
                raise Unavailable("pagination")
            yield payload
            del payload
            if not following:
                return
            # The ``next`` link carries the whole query.
            path, params = following[len(self._api) :], None
        raise Unavailable("listing_incomplete")

    async def list_factory_publications(
        self, repository: RepositoryRef
    ) -> tuple[FactoryPublication, ...]:
        """Every pull request this credential's identity opened from a
        publication branch of ``repository`` itself, in any state (#4629).

        ``GET /repos/{owner}/{repo}/pulls?state=all``
        (https://docs.github.com/en/rest/pulls/pulls#list-pull-requests) read
        to its last page, one page at a time so only the matching rows are
        kept (#4892). A pull request counts when its ``user`` is the own
        identity (`_own_login`, login compared case-insensitively, type
        equal) and both its head and base repository are ``repository``. Any
        item whose author, branch, state or body cannot be read fails the
        listing; a null body is an empty one (`types.publication_body`), and
        the URL must be the repository's canonical pull URL.
        """

        own_login, own_type = await self._own_login(repository)
        token = await self._token(repository.path)
        found: list[FactoryPublication] = []
        async for page in self._pull_pages(repository, token):
            for item in page:
                if not isinstance(item, dict):
                    raise Unavailable("malformed_response")
                user, head, base = item.get("user"), item.get("head"), item.get("base")
                if (
                    not isinstance(user, dict)
                    or not isinstance(head, dict)
                    or not isinstance(base, dict)
                ):
                    raise Unavailable("malformed_response")
                login, kind, head_ref = user.get("login"), user.get("type"), head.get("ref")
                if (
                    not isinstance(login, str)
                    or not isinstance(kind, str)
                    or not isinstance(head_ref, str)
                    or not head_ref
                    or item.get("state") not in {"open", "closed"}
                ):
                    raise Unavailable("malformed_response")
                if (
                    login.casefold() != own_login.casefold()
                    or kind != own_type
                    or not is_publication_branch(head_ref)
                ):
                    continue
                sides = [side.get("repo") for side in (head, base)]
                if not all(
                    isinstance(repo, dict)
                    and isinstance(repo.get("full_name"), str)
                    and repo["full_name"].casefold() == repository.path.casefold()
                    for repo in sides
                ):
                    # A fork's branch (or a deleted fork, ``repo: null``) is never ours.
                    continue
                pull = self._pull_request(repository, item, require_sides=True)
                found.append(
                    FactoryPublication(
                        ref=pull.ref,
                        url=pull.url,
                        head_ref=pull.head_ref,
                        state=pull.state,
                        body=publication_body(item, "body"),
                        closed_at=_timestamp(item.get("merged_at"))
                        or _timestamp(item.get("closed_at")),
                        owner_verified=True,
                    )
                )
            # Keep no raw page alive while the next one is fetched.
            del page
        return tuple(found)

    async def find_pull_request(
        self, repository: RepositoryRef, *, head_ref: str
    ) -> PullRequest | None:
        owner = repository.path.split("/", 1)[0]
        rows = await self._json(
            "GET",
            f"{self._repo(repository.path)}/pulls",
            token=await self._token(repository.path),
            params={"state": "all", "head": f"{owner}:{head_ref}"},
        )
        if not isinstance(rows, list):
            raise Unavailable("malformed_response")
        if not rows:
            return None
        if len(rows) != 1:
            raise Ambiguous("multiple_pull_requests")
        return self._pull_request(repository, rows[0], require_sides=True)

    async def open_pull_request(
        self,
        repository: RepositoryRef,
        *,
        head_ref: str,
        base_ref: str,
        title: str,
        body: str,
        draft: bool = False,
    ) -> PullRequest:
        payload = await self._json(
            "POST",
            f"{self._repo(repository.path)}/pulls",
            token=await self._token(repository.path),
            body={
                "title": title,
                "head": head_ref,
                "base": base_ref,
                "body": body,
                **({"draft": True} if draft else {}),
            },
            ok=frozenset({201}),
        )
        return self._pull_request(repository, payload, require_sides=True)

    async def _pinned_installation_token(self, repository: RepositoryRef) -> str:
        """A Bearer token minted for this repository's pinned App installation.

        Unlike ``_token``, no operator token is accepted: the installation
        stored at admission must still own the repository, revalidated by
        discovery on every mint (#6416).
        """

        installation_id = self._installations.get(repository.path.casefold())
        if installation_id is None:
            raise Unauthorized("installation_refused")
        try:
            found_id, token = await run_in_threadpool(
                self._credentials.fresh_installation_token,
                repository.path,
                installation_id,
            )
        except GitHubInstallationRefused:
            raise Unauthorized("installation_refused") from None
        except GitHubAppError:
            raise Unavailable("installation_credential_unavailable") from None
        if found_id != installation_id:
            raise Unauthorized("installation_refused")
        return f"Bearer {token}"

    async def add_pull_request_labels(
        self, pull_request: PullRequestRef, labels: Sequence[str], *, pinned: bool = False
    ) -> None:
        repository = pull_request.repository
        if pinned:
            if repository.kind != self.kind or repository.host != self.host:
                raise NotFound("repository")
            if not pull_request.number.isdigit():
                raise NotFound("pull_request_number_invalid")
            token = await self._pinned_installation_token(repository)
        else:
            token = await self._token(repository.path)
        await self._send(
            "POST",
            f"{self._repo(repository.path)}/issues/{int(pull_request.number)}/labels",
            token=token,
            body={"labels": list(labels)},
        )

    async def update_pull_request(
        self, pull_request: PullRequestRef, *, title: str | None, body: str | None
    ) -> PullRequest:
        changes = {
            name: value for name, value in (("title", title), ("body", body)) if value is not None
        }
        repository = pull_request.repository
        payload = await self._json(
            "PATCH",
            f"{self._repo(repository.path)}/pulls/{int(pull_request.number)}",
            token=await self._token(repository.path),
            body=changes,
        )
        return self._checked(pull_request, payload)

    async def retarget_pull_request(
        self,
        pull_request: PullRequestRef,
        *,
        base_ref: str,
        expected_head_sha: str,
    ) -> PullRequest:
        repository = pull_request.repository
        if repository.kind != self.kind or repository.host != self.host:
            raise NotFound("repository")
        if not pull_request.number.isdigit():
            raise NotFound("pull_request_number_invalid")
        path = f"{self._repo(repository.path)}/pulls/{int(pull_request.number)}"
        token = await self._token(repository.path)

        def parse(payload: Any) -> PullRequest:
            pull = self._pull_request(repository, payload, require_sides=True)
            if any(
                str(payload[side]["repo"].get("id")) != repository.project_id
                for side in ("head", "base")
            ):
                raise Unavailable("pull_request_mismatch")
            return pull

        async def read() -> PullRequest:
            return parse(await self._json("GET", path, token=token))

        async def update() -> PullRequest:
            return parse(await self._json("PATCH", path, token=token, body={"base": base_ref}))

        return await retarget_checked(
            pull_request,
            base_ref=base_ref,
            expected_head_sha=expected_head_sha,
            read=read,
            update=update,
        )

    def _checked(self, pull_request: PullRequestRef, payload: Any) -> PullRequest:
        pull = self._pull_request(pull_request.repository, payload, require_sides=False)
        if pull.ref.number != pull_request.number:
            raise Unavailable("pull_request_mismatch")
        return pull

    async def read_pull_request(self, pull_request: PullRequestRef) -> PullRequest:
        repository = pull_request.repository
        if not pull_request.number.isdigit():
            raise NotFound("pull_request_number_invalid")
        payload = await self._json(
            "GET",
            f"{self._repo(repository.path)}/pulls/{int(pull_request.number)}",
            token=await self._token(repository.path),
        )
        return self._checked(pull_request, payload)

    # CI ----------------------------------------------------------------------

    async def _detail(
        self,
        repository: RepositoryRef,
        head_sha: str,
        *,
        diagnostics: bool,
        base_ref: str | None = None,
    ) -> ci.CiDetail:
        deadline = (
            ci.CI_DETAIL_DEADLINE_SECONDS if diagnostics else ci.CI_OBSERVATION_DEADLINE_SECONDS
        )
        loop = asyncio.get_running_loop()
        try:
            detail = await asyncio.wait_for(
                ci.read_ci_detail(
                    self._client,
                    api_url=self._api,
                    timeout_s=self._timeout,
                    credentials=self._credentials,
                    repo_full_name=repository.path,
                    installation_id=self._installations.get(repository.path.casefold()),
                    head_sha=head_sha,
                    log_deadline=loop.time() + deadline - 0.5,
                    diagnostics=diagnostics,
                    base_ref=base_ref,
                ),
                timeout=deadline,
            )
        except TimeoutError:
            raise Unavailable("timeout") from None
        if detail.state != "observed" or detail.reason is not None:
            raise _ci_error(detail.reason or "github_error")
        return detail

    async def _repository_private(self, repository: RepositoryRef, token: str) -> bool | None:
        """Whether ``repository`` is private, or None when that cannot be read.

        https://docs.github.com/en/rest/repos/repos#get-a-repository
        ``private`` is the visibility boolean. Anything else, including a
        failed read, is not private.
        """

        try:
            payload = await self._json(
                "GET",
                self._repo(repository.path),
                token=token,
                diagnostics=False,
            )
        except ForgeError:
            return None
        if not isinstance(payload, dict):
            return None
        private = payload.get("private")
        if type(private) is not bool:
            return None
        return private

    async def _branch_rules(
        self, repository: RepositoryRef, token: str, repo: str, encoded: str
    ) -> Any:
        """Rules for ``encoded``, or an empty list when that source has none.

        A plan-gated 403 on a private repository is an empty list. Every other
        refusal propagates.
        """

        try:
            return await self._json(
                "GET",
                f"{repo}/rules/branches/{encoded}",
                token=token,
                operation="get_branch_rules",
                diagnostics=False,
            )
        except NotFound:
            return []
        except Unauthorized as failure:
            if (
                str(failure) == ci.FORBIDDEN_GET_BRANCH_RULES
                and _plan_gated_branch_rules_message(failure.provider_message)
                and await self._repository_private(repository, token) is True
            ):
                return []
            raise

    async def required_checks(self, repository: RepositoryRef, branch: str) -> frozenset[str]:
        """Names required on ``branch`` before GitHub will merge.

        The union of ruleset contexts from
        ``GET /repos/{owner}/{repo}/rules/branches/{branch}`` and branch
        protection contexts from ``GET /repos/{owner}/{repo}/branches/{branch}``.
        HTTP 404 on the rules endpoint, an empty rules list, a rules list with
        no required status checks rule, a missing protection object, and a
        protection object with no required status checks all contribute no
        names from that source. A plan-gated 403 on the rules endpoint does
        the same, and only then: the repository's ``private`` field is true
        (https://docs.github.com/en/rest/repos/repos#get-a-repository) and
        GitHub's message is ``PLAN_GATED_BRANCH_RULES_MESSAGE``. HTTP 404 on
        the branch endpoint is ``github_not_found``. Any other 403 names the
        read it refused (``github_forbidden_get_branch_rules`` or
        ``github_forbidden_get_branch``, #5222), carries GitHub's message, and
        never yields an empty set. A plan-gated message on a public repository,
        a different message, or a visibility read that does not answer
        ``private: true`` stays that refusal. A 403 with
        ``x-ratelimit-remaining: 0`` is ``github_rate_limited`` and stays
        transient: the wait retries until the CI deadline and then ends
        ``ci_timeout``. It is not this empty-list fallback. HTTP 401 and 5xx use the same
        reason ``observe_ci`` raises for that failure.
        """

        token = await self._token(repository.path)
        repo = self._repo(repository.path)
        encoded = quote(branch, safe="")
        rules = await self._branch_rules(repository, token, repo, encoded)
        names = _ruleset_contexts(rules)
        payload = await self._json(
            "GET",
            f"{repo}/branches/{encoded}",
            token=token,
            operation="get_branch",
            diagnostics=False,
        )
        names.update(_protection_contexts(payload))
        return frozenset(names)

    async def observe_ci(self, repository: RepositoryRef, head_sha: str) -> CiRollup:
        """Check runs and commit statuses on exactly ``head_sha``."""

        detail = await self._detail(repository, head_sha, diagnostics=False)
        return CiRollup.on_head(head_sha, normalize_checks(detail, head_sha))

    async def ci_diagnostics(
        self, repository: RepositoryRef, head_sha: str, *, base_ref: str | None
    ) -> CiReport:
        """Checks, annotations and job logs on ``head_sha``; for a failing head,
        also the checks on ``base_ref``'s current head (#4105).
        https://docs.github.com/en/rest/branches/branches#get-a-branch
        """

        detail = await self._detail(repository, head_sha, diagnostics=True, base_ref=base_ref)
        return CiReport(
            CiRollup.on_head(head_sha, normalize_checks(detail, head_sha)),
            diagnostics_of(detail),
            base_rollup(detail),
        )

    async def rerun_failed(
        self,
        repository: RepositoryRef,
        jobs: Sequence[RerunJob],
        *,
        settled: Collection[str] = (),
        on_attempt: RerunObserver | None = None,
    ) -> RerunRecord:
        """Rerun the failed jobs of each GitHub Actions workflow run they belong to (#3741).

        A job's workflow run is read from its Actions URL, else asked of
        ``GET /repos/{owner}/{repo}/actions/jobs/{job_id}``. Each workflow run
        not in ``settled`` is then asked once with ``POST
        /repos/{owner}/{repo}/actions/runs/{run_id}/rerun-failed-jobs``, under
        an installation token minted for the repository.
        https://docs.github.com/en/rest/actions/workflow-jobs#get-a-job-for-a-workflow-run
        https://docs.github.com/en/rest/actions/workflow-runs#re-run-failed-jobs-from-a-workflow-run
        """

        record = RerunRecord(tuple(jobs))
        if not jobs:
            return record
        base = f"{self._api}{self._repo(repository.path)}"
        token, refused = await ci.mint_repository_token(
            self._credentials, repository.path, None, None
        )
        if refused is not None:
            reason = refused.reason or "github_error"
            outcome = (
                RerunOutcome.RETRY if reason in _TRANSIENT_MINT_REASONS else RerunOutcome.REFUSED
            )
            return replace(record, stopped=outcome, reason=reason)
        assert token is not None
        headers = ci.rerun_headers(token)
        del token
        timeout = self._timeout
        try:
            resolved: list[RerunJob] = []
            for job in jobs:
                unit = job.unit
                if unit is None:
                    run_id = ci.run_id_from_details(job.url)
                    if run_id is None:
                        if not job.check_id.isdigit():
                            return replace(
                                record, stopped=RerunOutcome.REFUSED, reason="rerun_rejected"
                            )
                        looked = await ci.lookup_run_id(
                            self._client, base, headers, timeout, int(job.check_id)
                        )
                        if looked.outcome != "requested" or looked.run_id is None:
                            return replace(
                                record, stopped=RerunOutcome(looked.outcome), reason=looked.reason
                            )
                        run_id = looked.run_id
                    unit = str(run_id)
                resolved.append(replace(job, unit=unit))
            record = replace(record, jobs=tuple(resolved))
            units = [job.unit for job in resolved if job.unit is not None]
            for unit in dict.fromkeys(unit for unit in units if unit not in settled):
                posted = await ci.post_failed_run(self._client, base, headers, timeout, int(unit))
                outcome = (
                    RerunOutcome.ACCEPTED
                    if posted.outcome == "requested"
                    else RerunOutcome(posted.outcome)
                )
                attempt = RerunAttempt(unit, outcome, posted.reason)
                record = replace(record, attempts=(*record.attempts, attempt))
                if on_attempt is not None and not await on_attempt(record):
                    break
                if outcome in {RerunOutcome.RETRY, RerunOutcome.UNCONFIRMED}:
                    break
        finally:
            headers.clear()
        return record

    # Review feedback ---------------------------------------------------------

    async def list_review_feedback(
        self, pull_request: PullRequestRef, cursor: str | None
    ) -> FeedbackPage:
        """Human comments, review comments and reviews newer than ``cursor``.

        The cursor is the newest creation or submission time already listed.
        A listing that cannot be read to its end raises `Unavailable`.
        """

        since = _since(json.loads(cursor).get("since") if cursor else None)
        if cursor and since is None:
            raise ValueError("a GitHub feedback cursor carries an ISO-8601 'since'")
        pull = await self.read_pull_request(pull_request)
        repository = pull_request.repository
        token = await self._token(repository.path)
        repo = self._repo(repository.path)
        number = int(pull_request.number)
        params = {"since": _iso(since)} if since is not None else {}
        listed: list[tuple[datetime, ReviewFeedback]] = []

        def keep(item: Any, kind: FeedbackKind, stamp_key: str, head: str) -> None:
            if not isinstance(item, dict):
                return
            stamp, author, item_id = _since(item.get(stamp_key)), _human(item), item.get("id")
            if stamp is None or author is None or type(item_id) is not int:
                return
            if since is not None and stamp <= since:
                return
            thread = item.get("in_reply_to_id") or item_id
            listed.append(
                (
                    stamp,
                    ReviewFeedback(
                        id=str(item_id),
                        author=author,
                        body=_text(item.get("body")),
                        pull_request=pull_request,
                        head_sha=_text(item.get("commit_id")) or head,
                        kind=kind,
                        thread_id=str(thread) if kind is FeedbackKind.REVIEW_COMMENT else None,
                    ),
                )
            )

        issue_comments = await self._pages(
            f"{repo}/issues/{number}/comments", token=token, params=params
        )
        for comment in issue_comments:
            keep(comment, FeedbackKind.COMMENT, "created_at", pull.head_sha)
        review_comments = await self._pages(
            f"{repo}/pulls/{number}/comments", token=token, params=params
        )
        for comment in review_comments:
            keep(comment, FeedbackKind.REVIEW_COMMENT, "created_at", pull.head_sha)
        for review in await self._pages(f"{repo}/pulls/{number}/reviews", token=token):
            keep(review, FeedbackKind.REVIEW, "submitted_at", pull.head_sha)
        listed.sort(key=lambda pair: (pair[0], pair[1].id))
        newest = listed[-1][0] if listed else since
        next_cursor = json.dumps({"since": _iso(newest)}) if newest is not None else ""
        return FeedbackPage(tuple(item for _, item in listed), next_cursor)

    async def verify_feedback(self, feedback: ReviewFeedback) -> bool:
        pull_request = feedback.pull_request
        try:
            pull = await self.read_pull_request(pull_request)
        except NotFound:
            return False
        if pull.state is not PullRequestState.OPEN:
            return False
        repository = pull_request.repository
        repo = self._repo(repository.path)
        if not feedback.id.isdigit():
            return False
        if feedback.kind is FeedbackKind.REVIEW:
            path = f"{repo}/pulls/{int(pull_request.number)}/reviews/{int(feedback.id)}"
        else:
            path = f"{repo}/{_FEEDBACK_EVENTS[feedback.kind]}/{int(feedback.id)}"
        try:
            current = await self._json("GET", path, token=await self._token(repository.path))
        except NotFound:
            return False
        if not isinstance(current, dict) or _human(current) != feedback.author:
            return False
        if _text(current.get("body")) != feedback.body:
            return False
        target = {
            FeedbackKind.COMMENT: ("issue_url", f"{self._api}{repo}/issues/{pull_request.number}"),
            FeedbackKind.REVIEW_COMMENT: (
                "pull_request_url",
                f"{self._api}{repo}/pulls/{pull_request.number}",
            ),
        }.get(feedback.kind)
        return target is None or current.get(target[0]) == target[1]

    async def user_can_write(self, repository: RepositoryRef, actor: Actor) -> bool:
        """Write, maintain or admin for the immutable account id, read now.

        The legacy ``permission`` field folds maintain into write; the
        descriptive role name and any other value grant nothing.
        """

        path = (
            f"{self._repo(repository.path)}/collaborators/{quote(actor.login, safe='')}/permission"
        )
        try:
            payload = await self._json("GET", path, token=await self._token(repository.path))
        except NotFound:
            return False
        user = payload.get("user") if isinstance(payload, dict) else None
        if not isinstance(user, dict) or str(user.get("id")) != actor.id:
            return False
        return payload.get("permission") in ("write", "admin")

    async def account_login(self, repository: RepositoryRef, account_id: str) -> str | None:
        """The current login of the account with immutable id ``account_id``.

        https://docs.github.com/en/rest/users/users#get-a-user-using-their-id
        The login is trusted only when the payload's own id is the one asked
        for; an unknown account is no login.
        """

        if not account_id.isascii() or not account_id.isdigit():
            return None
        try:
            payload = await self._json(
                "GET", f"/user/{int(account_id)}", token=await self._token(repository.path)
            )
        except NotFound:
            return None
        if not isinstance(payload, dict) or str(payload.get("id")) != account_id:
            return None
        login = payload.get("login")
        return login if isinstance(login, str) and login else None
