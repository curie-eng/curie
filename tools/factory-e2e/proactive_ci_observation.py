"""Judge a scheduled fixture run through the candidate's scheduled-run resolver.

The live smoke runs this file inside the installed candidate API pod, so it
imports only the standard library at module level and reaches the candidate's
own `curie_api` code inside the functions that need it.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit

_SHA = re.compile(r"[0-9a-f]{40}")
_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_REASON = re.compile(r"[a-z_]{1,40}")
# The scripted replay serves recorded responses as this API origin.
REPLAY_API = "https://api.github.com"
# The live Slack decision answer travels over GitHub: an app-issued user token
# posts bot-tagged messages, which the dispatcher's loop guard refuses by design.
SLACK_ANSWER_SUBSTITUTION = "slack answer via github"
SLACK_ANSWER_PENDING = ("slack_answer_transport",)


class Unverified(Exception):
    """A stable evidence refusal code without provider-controlled text."""


def read_object(path: Path) -> dict[str, Any]:
    result = json.loads(path.read_text())
    if not isinstance(result, dict):
        raise Unverified("configuration_not_an_object")
    return result


def write_observation(path: Path, data: dict[str, Any]) -> None:
    with tempfile.NamedTemporaryFile(
        mode="w",
        dir=path.parent,
        prefix=path.stem + "-",
        delete=False,
    ) as output:
        temp = Path(output.name)
        try:
            json.dump(data, output, indent=2)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


@dataclass(frozen=True)
class FixtureTarget:
    repository: str
    repository_id: int
    ref: str
    head_sha: str
    wrapper_workflow_id: int
    child_workflow_id: int
    cron: str
    job: str  # the required job's name, as the real nightly's child names it
    test_step: str  # the step in that job that runs Vitest
    assertion: str  # the Vitest failure annotation title, "<file> > <test name>"
    wrapper_run_id: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.repository, str)
            or not _REPOSITORY.fullmatch(self.repository)
            or set(self.repository.split("/")) & {".", ".."}
            or not isinstance(self.head_sha, str)
            or not _SHA.fullmatch(self.head_sha)
            or not self.ref
            or not self.cron
            or not self.job
            or not self.test_step
            or not self.assertion
        ):
            raise Unverified("malformed_fixture_target")
        for value in (
            self.repository_id,
            self.wrapper_workflow_id,
            self.child_workflow_id,
            self.wrapper_run_id,
        ):
            positive_id(value)


def positive_id(value: Any) -> int:
    if type(value) is not int or value <= 0:
        raise Unverified("malformed_run_identity")
    return value


def scheduled_source(target: FixtureTarget, repository: Any) -> Any:
    from curie_api.factory_autonomy import BoundWorkflow, ScheduledSource

    return ScheduledSource(
        workflow=BoundWorkflow(repository, target.wrapper_workflow_id),
        cron=target.cron,
        target_ref=target.ref,
        child_workflow_id=target.child_workflow_id,
        job=target.job,
        test_step=target.test_step,
    )


async def resolve(
    target: FixtureTarget, http: Any, *, api: str, token: str, repository: Any
) -> Any:
    """Ask the production resolver what the wrapper run admits."""
    from curie_api.config import ScheduledPilot
    from curie_api.factory_autonomy import ScheduledRunPending, ScheduledRunUnavailable
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    pilot = ScheduledPilot(
        target_ref=target.ref,
        job=target.job,
        test_step=target.test_step,
        dispatch_job="Dispatch scheduled kind CI",
        verify_job="Verify scheduled kind CI",
    )
    runs = GitHubScheduledRuns(http, api=api, token=token, repository=repository, pilot=pilot)
    try:
        return await runs(scheduled_source(target, repository), target.wrapper_run_id)
    except ScheduledRunPending:
        raise Unverified("wrapper_pending") from None
    except ScheduledRunUnavailable:
        raise Unverified("observation_retryable") from None


def judge_fixture(target: FixtureTarget, required: Any, result: Any) -> dict[str, Any]:
    """Pass only when the resolver admits the seeded assertion from this run.

    `required` is the target ref's required check names, read independently of
    the resolver; the job must be one of them.

    The fixture seeds one more failing test in a shared module, so the resolver
    may admit other titles too. Each admission must still name this wrapper
    run, cron, target ref, child workflow, head and job, and exactly one must
    carry the seeded assertion.
    """
    from curie_api.factory_autonomy import ScheduledAdmission, ScheduledExclusion

    if not isinstance(required, (list, tuple, set, frozenset)) or target.job not in required:
        raise Unverified("required_check_not_bound")
    if isinstance(result, ScheduledExclusion):
        reason = result.reason if _REASON.fullmatch(str(result.reason)) else "unknown"
        raise Unverified(f"scheduled_exclusion_{reason}")
    if (
        not isinstance(result, tuple)
        or not result
        or not all(isinstance(item, ScheduledAdmission) for item in result)
    ):
        raise Unverified("scheduled_result_malformed")
    for item in result:
        if (
            item.repository.project_id != str(target.repository_id)
            or item.wrapper.workflow_id != target.wrapper_workflow_id
            or item.wrapper.run_id != target.wrapper_run_id
            or item.wrapper.attempt != 1
            or item.wrapper.cron != target.cron
            or item.target_ref != target.ref
            or item.child.workflow_id != target.child_workflow_id
            or item.child.attempt != 1
            or item.head_sha != target.head_sha
            or item.failing_test.job != target.job
        ):
            raise Unverified("scheduled_admission_mismatch")
    if len({item.work_item_key for item in result}) != len(result):
        raise Unverified("scheduled_admission_duplicate")
    matches = [item for item in result if item.failing_test.assertion == target.assertion]
    if len(matches) != 1:
        raise Unverified("original_assertion_unadmitted")
    admitted = matches[0]
    return {
        "repository_id": target.repository_id,
        "wrapper_id": target.wrapper_run_id,
        "wrapper_attempt": admitted.wrapper.attempt,
        "event": "schedule",
        "cron": admitted.wrapper.cron,
        "target_ref": admitted.target_ref,
        "fixture_head_sha": admitted.head_sha,
        "child_id": admitted.child.run_id,
        "child_attempt": admitted.child.attempt,
        "job": admitted.failing_test.job,
        "assertion": admitted.failing_test.assertion,
        "work_item_key": admitted.work_item_key,
        "admitted_assertions": [item.failing_test.assertion for item in result],
        "original_assertion": "failed",
    }


def _query(text: str) -> tuple[tuple[str, str], ...]:
    # A first page may be requested with or without page=1.
    return tuple(
        sorted(pair for pair in parse_qsl(text, keep_blank_values=True) if pair != ("page", "1"))
    )


class _Replay:
    """Serve a resolver recording at the HTTP boundary.

    The recording is {"source", "repository", "exchanges": [...]}; each
    exchange holds method, url (the path and query after /repos/{owner}/{name},
    or an absolute log URL), status, optional headers and a json or text body.
    The harness adds "required_checks", the target ref's required check names.
    """

    def __init__(self, recording: dict[str, Any], repository: str) -> None:
        exchanges = recording.get("exchanges")
        if not isinstance(exchanges, list) or not exchanges:
            raise Unverified("recording_malformed")
        self.prefix = "/repos/" + repository
        self.served: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
        for exchange in exchanges:
            if (
                not isinstance(exchange, dict)
                or not isinstance(exchange.get("method"), str)
                or not isinstance(exchange.get("url"), str)
                or type(exchange.get("status")) is not int
            ):
                raise Unverified("recording_malformed")
            key = self._key(exchange["method"], exchange["url"])
            self.served.setdefault(key, []).append(exchange)
        self.unmatched = 0

    def _key(self, method: str, url: str) -> tuple[Any, ...]:
        parts = urlsplit(url)
        if parts.scheme:
            return (
                method.upper(),
                parts.scheme,
                parts.netloc,
                unquote(parts.path),
                _query(parts.query),
            )
        return (method.upper(), "api", unquote(parts.path), _query(parts.query))

    def __call__(self, request: Any) -> Any:
        import httpx

        url = str(request.url)
        if url.startswith(REPLAY_API + "/"):
            parts = urlsplit(url)
            path = unquote(parts.path)
            if not path.startswith(self.prefix + "/"):
                self.unmatched += 1
                return httpx.Response(404, json={"message": "Not Found"})
            url = path[len(self.prefix) :] + ("?" + parts.query if parts.query else "")
        queue = self.served.get(self._key(request.method, url))
        if not queue:
            self.unmatched += 1
            return httpx.Response(404, json={"message": "Not Found"})
        # Serve recorded responses in order and repeat the last one.
        exchange = queue.pop(0) if len(queue) > 1 else queue[0]
        headers = exchange.get("headers") or {}
        if "json" in exchange:
            return httpx.Response(exchange["status"], headers=headers, json=exchange["json"])
        return httpx.Response(
            exchange["status"], headers=headers, content=str(exchange.get("text", "")).encode()
        )


async def replay_observation(target: FixtureTarget, recording: dict[str, Any]) -> dict[str, Any]:
    """Run the recorded fixture run through the resolver and the same judgment."""
    try:
        import httpx
        from curie_api.forges import types
    except ImportError:
        raise Unverified("scheduled_resolver_unavailable") from None
    replay = _Replay(recording, target.repository)
    repository = types.RepositoryRef(
        types.GITHUB, "github.com", str(target.repository_id), target.repository
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay)) as http:
        try:
            result = await resolve(
                target, http, api=REPLAY_API, token="recorded", repository=repository
            )
        except ImportError:
            raise Unverified("scheduled_resolver_unavailable") from None
        except Unverified:
            # The resolver reads a transport error as a retryable read, so an
            # unmatched request outranks whatever it concluded.
            if replay.unmatched:
                raise Unverified("recording_request_unmatched") from None
            raise
    if replay.unmatched:
        raise Unverified("recording_request_unmatched")
    # A scripted recording also records the target ref's required check names.
    return judge_fixture(target, recording.get("required_checks"), result)


async def installed_observation(target: FixtureTarget) -> dict[str, Any]:
    import httpx
    from curie_api.code_host_trust import code_host_verify
    from curie_api.config import get_settings
    from curie_api.forges import types
    from curie_api.forges.registry import forges_registry

    settings = get_settings()
    connection = forges_registry(settings).github_code_host()
    if connection is None:
        raise Unverified("candidate_github_adapter_missing")
    origin = connection.config.api_url.rstrip("/")
    if urlsplit(origin).scheme != "https":
        raise Unverified("candidate_github_origin_invalid")
    hint = types.RepositoryRef(
        types.GITHUB, connection.config.host, str(target.repository_id), target.repository
    )
    async with httpx.AsyncClient(
        timeout=20,
        verify=code_host_verify(settings),
        trust_env=False,
    ) as http:
        code_host = connection.adapter(http, repository=hint)
        resolved = await code_host.resolve_repository(hint.project_id)
        if resolved != hint or resolved.path.casefold() != target.repository.casefold():
            raise Unverified("candidate_repository_mismatch")
        if resolved.default_branch != target.ref or not resolved.is_public:
            raise Unverified("candidate_fixture_target_mismatch")
        required = await code_host.required_checks(resolved, target.ref)
        credential = await code_host.current_installation_credential(resolved)
        result = await resolve(
            target, http, api=origin, token=credential.secret, repository=resolved
        )
        return judge_fixture(target, tuple(required), result)


def main() -> int:
    try:
        target = FixtureTarget(**json.load(sys.stdin))
        outcome = asyncio.run(installed_observation(target))
    except Unverified as error:
        print(json.dumps({"status": "fail", "reason": str(error)}))
        return 1
    except Exception:  # noqa: BLE001
        print(json.dumps({"status": "fail", "reason": "candidate_observation_unavailable"}))
        return 1
    print(json.dumps({"status": "pass", **outcome}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
