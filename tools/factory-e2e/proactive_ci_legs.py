"""The two legs of the scheduled CI admission proof, judged on the harness host.

Leg 1 (schedule read) asks the production resolver, live and read-only, about
the newest genuine schedule-event run of the real nightly wrapper, and checks
every identity it records against independent Runs API reads. Leg 2
(substituted admission) judges what `proactive_ci_admission` reports from the
candidate pod for a manual fixture run whose event and fired cron were
substituted. Scripted mode replays recordings of both through the same code.

`curie_api` and `httpx` are imported inside the functions that need them, so
the driver can import this module without the workspace environment.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import binascii
import json
import re
import sys
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlsplit, urlunsplit

from proactive_ci_admission import (
    GENUINE_TRIGGER,
    SUBSTITUTED_TRIGGER,
    WRAPPER_DISPATCH_JOB,
    WRAPPER_VERIFY_JOB,
    Refused,
    judge_with_post_rules,
    observation_facts,
    resolution_facts,
    resolve_substituted,
    scheduled_pilot,
)
from proactive_ci_observation import (
    REPLAY_API,
    FixtureTarget,
    Unverified,
    _Replay,
    read_object,
    scheduled_source,
    write_observation,
)

GITHUB_API = "https://api.github.com"
ACTIONS_BOT_LOGIN = "github-actions[bot]"
# Synthetic identities a fixture recording is published under.
ANONYMOUS_OWNER = "acme-corp"
ANONYMOUS_REPOSITORY = "acme-corp/acme-fixture"
ANONYMOUS_REPOSITORY_ID = "701"
REDACTED_LOG_QUERY = "sv=recorded&sig=redacted"
_REASON = re.compile(r"[a-z_]{1,60}")
_TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ")
_CRON = re.compile(r"^\s*-\s*cron:\s*([\"']?)(.+?)\1\s*(?:#.*)?$", re.MULTILINE)
_LOG_HOST_SUFFIXES = (".blob.core.windows.net", ".actions.githubusercontent.com")
_TOKEN_EDGE = "A-Za-z0-9_.-"
_NIGHTLY_TEXT = ("repository", "cron", "target_ref", "job", "test_step", "workflow_path")
_NIGHTLY_IDS = ("repository_id", "wrapper_workflow_id", "child_workflow_id")


def _reason(value: Any, fallback: str) -> str:
    return value if isinstance(value, str) and _REASON.fullmatch(value) else fallback


# --- recording ---------------------------------------------------------------------------


class RecordingTransport:
    """Record every exchange an `httpx.AsyncClient` makes through ``inner``.

    Each exchange keeps method, url (the path and query after
    ``/repos/{owner}/{name}`` on the API origin, else the absolute URL), status,
    the ``location`` header and the body (json when it parses, else text), the
    format `proactive_ci_observation._Replay` serves. With ``read_only`` any
    method other than GET is refused before it is forwarded.
    """

    def __init__(
        self, inner: Any, *, read_only: bool, repository: str, api: str = GITHUB_API
    ) -> None:
        self._inner = inner
        self._read_only = read_only
        origin = urlsplit(api)
        self._origin = (origin.scheme, origin.netloc)
        self._prefix = origin.path.rstrip("/") + "/repos/" + repository
        self.exchanges: list[dict[str, Any]] = []

    def _recorded_url(self, url: str) -> str:
        parts = urlsplit(url)
        path = unquote(parts.path)
        if (parts.scheme, parts.netloc) == self._origin and path.startswith(self._prefix + "/"):
            return path[len(self._prefix) :] + ("?" + parts.query if parts.query else "")
        return url

    async def handle_async_request(self, request: Any) -> Any:
        import httpx

        if self._read_only and request.method != "GET":
            raise Unverified("read_only_write_refused")
        response = await self._inner.handle_async_request(request)
        try:
            raw = b"".join([chunk async for chunk in response.aiter_raw()])
        except httpx.StreamConsumed:
            # A response built in memory (a mock) was already read; it has no encoding.
            raw = response.content
        finally:
            await response.aclose()
        exchange: dict[str, Any] = {
            "method": request.method,
            "url": self._recorded_url(str(request.url)),
            "status": response.status_code,
        }
        location = response.headers.get("location")
        if location:
            exchange["headers"] = {"location": location}
        try:
            body = httpx.Response(response.status_code, headers=response.headers, content=raw)
            content = body.content
        except httpx.DecodingError:
            content = raw
        if content:
            try:
                exchange["json"] = json.loads(content)
            except ValueError:
                exchange["text"] = content.decode("utf-8", errors="replace")
        self.exchanges.append(exchange)
        return httpx.Response(
            response.status_code,
            headers=response.headers,
            stream=httpx.ByteStream(raw),
            extensions=response.extensions,
            request=request,
        )

    async def aclose(self) -> None:
        await self._inner.aclose()

    async def __aenter__(self) -> RecordingTransport:
        await self._inner.__aenter__()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self._inner.__aexit__(*exc)


# --- trimming ----------------------------------------------------------------------------

_RUN_FIELDS = (
    "id",
    "workflow_id",
    "event",
    "run_attempt",
    "status",
    "conclusion",
    "head_sha",
    "head_branch",
    "created_at",
)
_JOB_FIELDS = (
    "id",
    "name",
    "run_id",
    "run_attempt",
    "status",
    "conclusion",
    "head_sha",
    "started_at",
    "completed_at",
)
_ANNOTATION_FIELDS = ("annotation_level", "title", "message", "path")
_CONTENT_FIELDS = ("content", "encoding", "path", "sha")
_ISSUE_FIELDS = ("number", "state", "title")
_RELATIVE = (
    ("run", re.compile(r"/actions/runs/\d+")),
    ("listing", re.compile(r"/actions/workflows/\d+/runs(?:\?.*)?")),
    ("jobs", re.compile(r"/actions/runs/\d+/attempts/\d+/jobs(?:\?.*)?")),
    ("annotations", re.compile(r"/check-runs/\d+/annotations(?:\?.*)?")),
    ("compare", re.compile(r"/compare/[^?]+")),
    ("contents", re.compile(r"/contents/[^?]+(?:\?.*)?")),
    ("issues", re.compile(r"/issues(?:/\d+)?(?:\?.*)?")),
    ("log", re.compile(r"/actions/jobs/\d+/logs")),
)


def _is_bot(actor: dict[str, Any]) -> bool:
    login = actor.get("login")
    return actor.get("type") == "Bot" or (isinstance(login, str) and login.endswith("[bot]"))


def _human_logins(value: Any, found: set[str]) -> set[str]:
    """Logins of every non-bot actor, triggering actor and user owner in ``value``."""

    if isinstance(value, dict):
        for key in ("actor", "triggering_actor", "owner"):
            person = value.get(key)
            if (
                isinstance(person, dict)
                and isinstance(person.get("login"), str)
                and not _is_bot(person)
                and (key != "owner" or person.get("type") == "User")
            ):
                found.add(person["login"])
        for item in value.values():
            _human_logins(item, found)
    elif isinstance(value, list):
        for item in value:
            _human_logins(item, found)
    return found


def _pick(source: Any, fields: tuple[str, ...]) -> Any:
    if not isinstance(source, dict):
        return source
    return {key: source[key] for key in fields if key in source}


def _trim_run(run: Any) -> Any:
    if not isinstance(run, dict):
        return run
    trimmed = _pick(run, _RUN_FIELDS)
    repository = run.get("repository")
    if isinstance(repository, dict) and "id" in repository:
        trimmed["repository"] = {"id": repository["id"]}
    actor = run.get("actor")
    if (
        isinstance(actor, dict)
        and actor.get("login") == ACTIONS_BOT_LOGIN
        and actor.get("type") == "Bot"
    ):
        trimmed["actor"] = {"login": ACTIONS_BOT_LOGIN, "type": "Bot"}
    return trimmed


def _trim_job(job: Any, jobs: set[str]) -> Any:
    if not isinstance(job, dict):
        return job
    if job.get("name") not in jobs:
        return _pick(job, ("id", "name"))
    trimmed = _pick(job, _JOB_FIELDS)
    steps = job.get("steps")
    if isinstance(steps, list):
        trimmed["steps"] = [_pick(step, ("number", "name", "conclusion")) for step in steps]
    return trimmed


def _trim_body(kind: str, body: Any, jobs: set[str]) -> Any:
    if kind == "run":
        return _trim_run(body)
    if kind == "listing" and isinstance(body, dict):
        trimmed = _pick(body, ("total_count",))
        runs = body.get("workflow_runs")
        trimmed["workflow_runs"] = [_trim_run(r) for r in runs] if isinstance(runs, list) else runs
        return trimmed
    if kind == "jobs" and isinstance(body, dict):
        trimmed = _pick(body, ("total_count",))
        listed = body.get("jobs")
        trimmed["jobs"] = (
            [_trim_job(job, jobs) for job in listed] if isinstance(listed, list) else listed
        )
        return trimmed
    if kind == "annotations" and isinstance(body, list):
        return [_pick(item, _ANNOTATION_FIELDS) for item in body]
    if kind == "compare":
        return _pick(body, ("status",))
    if kind == "contents":
        return _pick(body, _CONTENT_FIELDS)
    if kind == "issues":
        if isinstance(body, list):
            return [_pick(item, _ISSUE_FIELDS) for item in body]
        return _pick(body, _ISSUE_FIELDS)
    return body


def trim_log(text: str) -> str:
    """Keep the BOM and only complete ``##[group]Run`` groups with an ``env:``
    block: the group line, the first script line, the ``shell:`` line and every
    line from ``env:`` through ``##[endgroup]``."""

    bom = "\ufeff" if text.startswith("\ufeff") else ""
    raw_lines = text.removeprefix("\ufeff").split("\n")
    kept: list[str] = []
    group: list[tuple[str, str | None]] | None = None
    for raw in raw_lines:
        line = raw.removesuffix("\r")
        stamp = _TIMESTAMP.match(line)
        body = line[stamp.end() :] if stamp else None
        if body is not None and body.startswith("##[group]"):
            group = [(raw, body)] if body.startswith("##[group]Run ") else None
            continue
        if group is None:
            continue
        group.append((raw, body))
        if body != "##[endgroup]":
            continue
        bodies = [b for _, b in group]
        if "env:" in bodies:
            env_at = bodies.index("env:")
            kept.append(group[0][0])
            if len(group) > 1 and env_at > 1 and not (group[1][1] or "").startswith("shell:"):
                kept.append(group[1][0])
            shell = [r for r, b in group[1:env_at] if (b or "").startswith("shell:")]
            kept.extend(shell[:1])
            kept.extend(r for r, _ in group[env_at:])
        group = None
    trailing = "\n" if text.endswith("\n") and kept else ""
    return bom + "\n".join(kept) + trailing


def _redacted_location(url: str) -> str:
    parts = urlsplit(url)
    return urlunsplit(parts._replace(query=REDACTED_LOG_QUERY))


_JOB_LOGS = re.compile(r"/actions/jobs/(\d+)/logs")
SYNTHETIC_LOG_HOST = "recorded.blob.core.windows.net"


def synthetic_log_urls(exchanges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Replace each job-log redirect target, and the GET that follows it, with
    one synthetic URL named by the job id the recording already holds. The
    signed URL's storage account and object path name the real run's private
    storage; replay still follows the redirect to the recorded body.
    Idempotent: a synthetic URL maps to itself."""

    def key(url: str) -> str:
        return urlunsplit(urlsplit(url)._replace(query=""))

    targets: dict[str, str] = {}
    for exchange in exchanges:
        match = _JOB_LOGS.fullmatch(str(exchange.get("url", "")))
        location = (exchange.get("headers") or {}).get("location")
        if match and isinstance(location, str):
            synthetic = urlunsplit(
                (
                    "https",
                    SYNTHETIC_LOG_HOST,
                    f"/actions-results/recorded/job-{match.group(1)}/logs/job/job-logs.txt",
                    REDACTED_LOG_QUERY,
                    "",
                )
            )
            targets[key(location)] = synthetic
            exchange["headers"] = {"location": synthetic}
    for exchange in exchanges:
        url = str(exchange.get("url", ""))
        if _is_log_url(url):
            if key(url) not in targets:
                raise Unverified("recording_log_blob_unlinked")
            exchange["url"] = targets[key(url)]
    return exchanges


def _is_log_url(url: str) -> bool:
    parts = urlsplit(url)
    host = parts.hostname or ""
    return parts.scheme == "https" and any(
        host.endswith(s) and len(host) > len(s) for s in _LOG_HOST_SUFFIXES
    )


def _kind(url: str) -> str:
    if _is_log_url(url):
        return "log_blob"
    for kind, pattern in _RELATIVE:
        if pattern.fullmatch(url):
            return kind
    raise Unverified("recording_exchange_unclassified")


def _token(key: str) -> re.Pattern[str]:
    return re.compile(
        f"(?<![{_TOKEN_EDGE}]){re.escape(key)}(?![{_TOKEN_EDGE}])", flags=re.IGNORECASE
    )


def trim_recording(
    recording: dict[str, Any], *, jobs: set[str], anonymize: dict[str, str]
) -> dict[str, Any]:
    """Keep only what the resolver and the judges read, then anonymize.

    Mirrors apps/api/tests/fixtures/scheduled_nightly/README.md. ``anonymize``
    is applied as exact-token replacement over the serialized recording;
    refuses when any human login seen in the raw recording, or any anonymized
    key, still appears.
    """

    exchanges = recording.get("exchanges")
    if not isinstance(exchanges, list) or not exchanges:
        raise Unverified("recording_malformed")
    humans: set[str] = set()
    trimmed_exchanges: list[dict[str, Any]] = []
    for exchange in exchanges:
        if not isinstance(exchange, dict) or not isinstance(exchange.get("url"), str):
            raise Unverified("recording_malformed")
        _human_logins(exchange.get("json"), humans)
        url = exchange["url"]
        kind = _kind(url)
        status = exchange.get("status")
        out: dict[str, Any] = {"method": exchange.get("method"), "status": status}
        if kind == "log_blob":
            out["url"] = _redacted_location(url)
            if status == 200:
                out["text"] = trim_log(str(exchange.get("text", "")))
        else:
            out["url"] = url
            location = (exchange.get("headers") or {}).get("location")
            if kind == "log" and isinstance(location, str):
                out["headers"] = {"location": _redacted_location(location)}
            elif status == 200 and "json" in exchange:
                out["json"] = _trim_body(kind, exchange["json"], jobs)
        trimmed_exchanges.append(out)
    trimmed = {key: value for key, value in recording.items() if key != "exchanges"}
    trimmed["exchanges"] = synthetic_log_urls(trimmed_exchanges)
    serialized = json.dumps(trimmed)
    for key in sorted(anonymize, key=len, reverse=True):
        serialized = _token(key).sub(lambda _m, k=key: anonymize[k], serialized)
    if any(_token(key).search(serialized) for key in anonymize if key != anonymize[key]):
        raise Unverified("recording_anonymization_incomplete")
    folded = serialized.casefold()
    if any(login.casefold() in folded for login in humans):
        raise Unverified("recording_human_login_retained")
    return json.loads(serialized)


# --- fidelity ----------------------------------------------------------------------------


def _repository_ref(path: str, repository_id: int) -> Any:
    from curie_api.forges import types

    return types.RepositoryRef(types.GITHUB, "github.com", str(repository_id), path)


def _source_record(source: Any) -> dict[str, Any]:
    return {
        "workflow_id": source.workflow.workflow_id,
        "cron": source.cron,
        "target_ref": source.target_ref,
        "child_workflow_id": source.child_workflow_id,
        "job": source.job,
        "test_step": source.test_step,
    }


def _repository_record(repository: Any) -> dict[str, Any]:
    return {
        "kind": repository.kind,
        "host": repository.host,
        "project_id": repository.project_id,
        "path": repository.path,
    }


def _tracked_jobs(job: str) -> set[str]:
    return {WRAPPER_DISPATCH_JOB, WRAPPER_VERIFY_JOB, job}


async def assert_faithful(
    source: Any, repository: Any, raw_observation: Any, trimmed_recording: dict[str, Any]
) -> None:
    """Refuse unless the trimmed recording replays to the live observation's facts."""

    import httpx
    from curie_api.factory_autonomy import ScheduledRunPending
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    expected = raw_observation
    if not isinstance(expected, dict):
        expected = observation_facts(raw_observation)
    replay = _Replay(trimmed_recording, repository.path)
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay)) as http:
        resolver = GitHubScheduledRuns(
            http,
            api=REPLAY_API,
            token="recorded",
            repository=repository,
            pilot=scheduled_pilot(source),
        )
        try:
            replayed = await resolver.observe(source, expected["wrapper_run_id"])
        except ScheduledRunPending:
            raise Unverified("recording_not_faithful") from None
    if replay.unmatched:
        raise Unverified("recording_request_unmatched")
    if observation_facts(replayed) != expected:
        raise Unverified("recording_not_faithful")


# --- leg 1: genuine schedule read --------------------------------------------------------


def _nightly(nightly: Any) -> dict[str, Any]:
    if (
        not isinstance(nightly, dict)
        or not all(isinstance(nightly.get(k), str) and nightly[k] for k in _NIGHTLY_TEXT)
        or not all(type(nightly.get(k)) is int and nightly[k] > 0 for k in _NIGHTLY_IDS)
        or type(nightly.get("lookback_hours")) not in (int, float)
        or not 0 < nightly["lookback_hours"] <= 24 * 14
    ):
        raise Unverified("nightly_configuration_invalid")
    return nightly


def _nightly_source(nightly: dict[str, Any]) -> tuple[Any, Any]:
    from curie_api.factory_autonomy import BoundWorkflow, ScheduledSource

    repository = _repository_ref(nightly["repository"], nightly["repository_id"])
    source = ScheduledSource(
        workflow=BoundWorkflow(repository, nightly["wrapper_workflow_id"]),
        cron=nightly["cron"],
        target_ref=nightly["target_ref"],
        child_workflow_id=nightly["child_workflow_id"],
        job=nightly["job"],
        test_step=nightly["test_step"],
    )
    return source, repository


def workflow_crons(contents: Any) -> list[str]:
    """The ``cron:`` entries of a contents API answer for a workflow file."""

    if not isinstance(contents, dict) or contents.get("encoding") != "base64":
        raise Unverified("workflow_contents_unreadable")
    try:
        text = base64.b64decode(str(contents.get("content", "")), validate=False).decode()
    except (binascii.Error, UnicodeDecodeError):
        raise Unverified("workflow_contents_unreadable") from None
    return [match.group(2) for match in _CRON.finditer(text)]


def _run_facts(run: Any) -> dict[str, Any]:
    if not isinstance(run, dict):
        raise Unverified("runs_api_malformed")
    facts = {key: run.get(key) for key in _RUN_FIELDS}
    repository = run.get("repository")
    facts["repository_id"] = repository.get("id") if isinstance(repository, dict) else None
    return facts


async def _runs_api(
    client: Any,
    *,
    api: str,
    token: str,
    nightly: dict[str, Any],
    wrapper_run_id: int,
    child_run_id: Any,
) -> dict[str, Any]:
    """Independent Runs and contents reads, never through the resolver."""

    import httpx
    from curie_api.forges.github.transport import github_headers

    owner, _, name = nightly["repository"].partition("/")
    base = f"{api.rstrip('/')}/repos/{quote(owner, safe='')}/{quote(name, safe='')}"

    async def read(path: str, params: dict[str, str] | None = None) -> Any:
        try:
            response = await client.get(
                base + path, params=params, headers=github_headers(token), follow_redirects=False
            )
        except httpx.HTTPError:
            raise Unverified("runs_api_unavailable") from None
        if response.status_code != 200:
            raise Unverified("runs_api_unavailable")
        try:
            return response.json()
        except ValueError:
            raise Unverified("runs_api_malformed") from None

    wrapper = _run_facts(await read(f"/actions/runs/{wrapper_run_id}"))
    child = None
    if type(child_run_id) is int and child_run_id > 0:
        child = _run_facts(await read(f"/actions/runs/{child_run_id}"))
    head = wrapper.get("head_sha")
    if not isinstance(head, str) or not head:
        raise Unverified("runs_api_malformed")
    contents = await read(f"/contents/{quote(nightly['workflow_path'], safe='/')}", {"ref": head})
    return {
        "wrapper": wrapper,
        "child": child,
        "workflow_path": nightly["workflow_path"],
        "workflow_ref": head,
        "crons": workflow_crons(contents),
    }


async def schedule_read(
    nightly: dict[str, Any],
    http: Any,
    token: str,
    *,
    api: str = GITHUB_API,
    since: datetime | None = None,
) -> dict[str, Any]:
    """Leg 1: the production listing, `observe` and `judge` (plus the post rules)
    on the newest genuine schedule run, and independent Runs API reads.

    ``http`` is the inner `httpx.AsyncBaseTransport`; every request goes
    through `RecordingTransport(read_only=True)`, and the raw recording is
    returned with the facts.
    """

    import httpx
    from curie_api.factory_autonomy import ScheduledRunPending, ScheduledRunUnavailable
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    nightly = _nightly(nightly)
    source, repository = _nightly_source(nightly)
    pilot = scheduled_pilot(source)
    if since is None:
        since = datetime.now(UTC) - timedelta(hours=nightly["lookback_hours"])
    recorder = RecordingTransport(http, read_only=True, repository=nightly["repository"], api=api)
    async with httpx.AsyncClient(transport=recorder, timeout=30) as client:
        resolver = GitHubScheduledRuns(
            client, api=api, token=token, repository=repository, pilot=pilot
        )
        try:
            listed = await resolver.completed_schedule_runs(source, since=since)
        except ScheduledRunUnavailable:
            raise Unverified("schedule_listing_unavailable") from None
        if not listed:
            raise Unverified("no_genuine_schedule_run")
        wrapper_run_id = listed[-1]  # oldest first: the last is the newest
        try:
            observation = await resolver.observe(source, wrapper_run_id)
        except ScheduledRunPending:
            raise Unverified("wrapper_pending") from None
        try:
            result = judge_with_post_rules(source, repository, wrapper_run_id, observation, pilot)
        except ScheduledRunUnavailable:
            raise Unverified("observation_retryable") from None
        runs_api = await _runs_api(
            client,
            api=api,
            token=token,
            nightly=nightly,
            wrapper_run_id=wrapper_run_id,
            child_run_id=observation.child_run_id,
        )
    return {
        "since": since.isoformat(),
        "wrapper_run_id": wrapper_run_id,
        "observation": observation_facts(observation),
        "result": resolution_facts(result),
        "runs_api": runs_api,
        "recording": {
            "kind": "schedule_read",
            "nightly": nightly,
            "since": since.isoformat(),
            "source": _source_record(source),
            "repository": _repository_record(repository),
            "exchanges": recorder.exchanges,
        },
    }


def _time(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def judge_schedule_read(
    nightly: dict[str, Any],
    observation_facts: dict[str, Any],
    result: dict[str, Any],
    runs_api: dict[str, Any],
) -> dict[str, Any]:
    """Pass when the resolver read a genuine schedule run whose every recorded
    identity the Runs API confirms and whose fired cron the wrapper file holds."""

    obs = observation_facts
    wrapper = runs_api.get("wrapper") if isinstance(runs_api, dict) else None
    child = runs_api.get("child") if isinstance(runs_api, dict) else None
    if not isinstance(obs, dict) or not isinstance(wrapper, dict):
        raise Unverified("schedule_read_malformed")
    if wrapper.get("event") != "schedule" or obs.get("event") != "schedule":
        raise Unverified("wrapper_not_scheduled")
    if not isinstance(result, dict):
        raise Unverified("scheduled_result_malformed")
    if "exclusion" in result:
        reason = _reason(result["exclusion"], "unknown")
        if reason == "unresolved":
            raise Unverified("scheduled_exclusion_unresolved")
        outcome: dict[str, Any] = {"exclusion": reason}
    elif isinstance(result.get("admissions"), list) and result["admissions"]:
        outcome = {"admissions": result["admissions"]}
    else:
        raise Unverified("scheduled_result_malformed")
    if not isinstance(child, dict):
        raise Unverified("schedule_read_child_unobserved")
    created = _time(child.get("created_at"))
    started = _time(obs.get("dispatch_started_at"))
    completed = _time(obs.get("dispatch_completed_at"))
    in_window = (
        created is not None
        and started is not None
        and completed is not None
        and started <= created <= completed
    )
    checks = (
        ("wrapper_id", wrapper.get("id") == obs.get("wrapper_run_id")),
        ("wrapper_matches", obs.get("wrapper_matches") is True),
        ("wrapper_workflow", wrapper.get("workflow_id") == nightly["wrapper_workflow_id"]),
        ("wrapper_repository", wrapper.get("repository_id") == nightly["repository_id"]),
        ("wrapper_attempt", wrapper.get("run_attempt") == obs.get("wrapper_attempt")),
        # The workflow file is read at the Runs API's wrapper head, so that
        # head must be the one the resolver observed.
        ("wrapper_head", wrapper.get("head_sha") == obs.get("wrapper_head_sha")),
        ("attempt_read", obs.get("child_attempt_read") == 1),
        ("child_id", child.get("id") == obs.get("child_run_id")),
        ("child_head", child.get("head_sha") == obs.get("child_head_sha")),
        (
            "child_branch",
            child.get("head_branch") == obs.get("target_ref") == obs.get("child_head_branch"),
        ),
        ("child_workflow", child.get("workflow_id") == nightly["child_workflow_id"]),
        ("child_attempt", child.get("run_attempt") == obs.get("child_run_attempt")),
        ("child_created", created is not None and created == _time(obs.get("child_created_at"))),
        ("child_window", in_window),
        # The authoritative child: the resolver confirmed it, and the Runs API
        # independently shows a dispatch in the same repository.
        ("child_confirmed", obs.get("child_confirmed") is True),
        ("child_event", child.get("event") == "workflow_dispatch"),
        ("child_repository", child.get("repository_id") == nightly["repository_id"]),
    )
    for name, holds in checks:
        if not holds:
            raise Unverified(f"schedule_read_{name}_mismatch")
    crons = runs_api.get("crons")
    if not isinstance(crons, list) or obs.get("cron") not in crons:
        raise Unverified("fired_cron_not_in_workflow")
    return {
        "status": "pass",
        "trigger": GENUINE_TRIGGER,
        "wrapper_run_id": obs["wrapper_run_id"],
        "event": "schedule",
        "fired_cron": obs["cron"],
        "workflow_crons": crons,
        "target_ref": obs.get("target_ref"),
        "child_run_id": obs.get("child_run_id"),
        "child_attempt": obs.get("child_run_attempt"),
        "head_sha": obs.get("child_head_sha"),
        "outcome": outcome,
    }


async def replay_schedule_read(
    nightly: dict[str, Any], recording: dict[str, Any]
) -> dict[str, Any]:
    """Leg 1 over a recording: the same reads and judgment, no network."""

    try:
        import curie_api  # noqa: F401
        import httpx
    except ImportError:
        raise Unverified("scheduled_resolver_unavailable") from None

    since = _time(recording.get("since"))
    if since is None:
        raise Unverified("recording_malformed")
    replay = _Replay(recording, _nightly(nightly)["repository"])
    read = await schedule_read(
        nightly, httpx.MockTransport(replay), "recorded", api=REPLAY_API, since=since
    )
    if replay.unmatched:
        raise Unverified("recording_request_unmatched")
    return judge_schedule_read(nightly, read["observation"], read["result"], read["runs_api"])


# --- leg 2: substituted-trigger admission ------------------------------------------------


def _changed(original: dict[str, Any], substituted: dict[str, Any]) -> list[str]:
    return sorted(key for key in original if original[key] != substituted.get(key))


def judge_substituted_resolution(
    target: FixtureTarget,
    original_facts: Any,
    substituted_facts: Any,
    record: Any,
    resolution: Any,
) -> dict[str, Any]:
    """Pass only when the substitution changed exactly event and cron of a
    manual run (or nothing of a genuine schedule run) and the production
    judgment admits the target assertion from this run."""

    if (
        not isinstance(original_facts, dict)
        or not isinstance(substituted_facts, dict)
        or not isinstance(record, dict)
        or set(original_facts) != set(substituted_facts)
    ):
        raise Unverified("observation_facts_malformed")
    event, cron = original_facts.get("event"), original_facts.get("cron")
    basis = record.get("basis")
    changed = _changed(original_facts, substituted_facts)
    if event == "workflow_dispatch":
        if basis != SUBSTITUTED_TRIGGER:
            raise Unverified("substitution_basis_mismatch")
        if not set(changed) <= {"event", "cron"} or "event" not in changed:
            raise Unverified("substitution_exceeds_event_and_cron")
        if record.get("substituted") != {"event": "schedule", "cron": target.cron}:
            raise Unverified("substitution_record_mismatch")
    elif event == "schedule":
        if basis != GENUINE_TRIGGER:
            raise Unverified("substitution_basis_mismatch")
        if changed:
            raise Unverified("substitution_exceeds_event_and_cron")
    else:
        raise Unverified("trigger_not_substitutable")
    if record.get("original") != {"event": event, "cron": cron}:
        raise Unverified("substitution_record_mismatch")
    if substituted_facts.get("event") != "schedule" or substituted_facts.get("cron") != target.cron:
        raise Unverified("substituted_trigger_mismatch")
    if original_facts.get("wrapper_run_id") != target.wrapper_run_id:
        raise Unverified("scheduled_run_mismatch")
    if not isinstance(resolution, dict):
        raise Unverified("scheduled_result_malformed")
    if "exclusion" in resolution:
        raise Unverified(f"scheduled_exclusion_{_reason(resolution['exclusion'], 'unknown')}")
    admissions = resolution.get("admissions")
    if (
        not isinstance(admissions, list)
        or not admissions
        or not all(isinstance(item, dict) for item in admissions)
    ):
        raise Unverified("scheduled_result_malformed")
    expected_wrapper = {
        "workflow_id": target.wrapper_workflow_id,
        "run_id": target.wrapper_run_id,
        "attempt": 1,
        "cron": target.cron,
    }
    for item in admissions:
        child = item.get("child")
        if (
            item.get("repository_project_id") != str(target.repository_id)
            or item.get("wrapper") != expected_wrapper
            or item.get("target_ref") != target.ref
            or not isinstance(child, dict)
            or child.get("workflow_id") != target.child_workflow_id
            or child.get("attempt") != 1
            or item.get("head_sha") != target.head_sha
            or item.get("job") != target.job
        ):
            raise Unverified("scheduled_admission_mismatch")
    if len({item.get("work_item_key") for item in admissions}) != len(admissions):
        raise Unverified("scheduled_admission_duplicate")
    matches = [item for item in admissions if item.get("assertion") == target.assertion]
    if len(matches) != 1:
        raise Unverified("original_assertion_unadmitted")
    admitted = matches[0]
    return {
        "trigger": basis,
        "original_event": event,
        "original_cron": cron,
        "substituted_fields": changed,
        "wrapper_id": target.wrapper_run_id,
        "cron": target.cron,
        "target_ref": admitted["target_ref"],
        "fixture_head_sha": admitted["head_sha"],
        "child_id": admitted["child"].get("run_id"),
        "child_attempt": admitted["child"].get("attempt"),
        "job": admitted["job"],
        "assertion": admitted["assertion"],
        "work_item_key": admitted.get("work_item_key"),
        "admitted_assertions": [item.get("assertion") for item in admissions],
    }


def judge_substituted_admission(
    target: FixtureTarget, resolution_report: dict[str, Any], pod_output: Any
) -> dict[str, Any]:
    """Pass only when the run settled ``admitted`` and the target assertion's
    key holds exactly one item with one open, titled, marked tracking issue and
    a WorkItem. Other assertions' items are reported, not judged."""

    try:
        from curie_api.factory_scheduled_intake import issue_title
    except ImportError:
        raise Unverified("leg_2_judge_needs_api_package") from None

    if not isinstance(pod_output, dict):
        raise Unverified("admission_facts_malformed")
    if pod_output.get("wrapper_run_id") != target.wrapper_run_id:
        raise Unverified("scheduled_run_mismatch")
    observation = pod_output.get("observation")
    outcome = observation.get("outcome") if isinstance(observation, dict) else None
    if outcome != "admitted":
        raise Unverified(f"observation_settled_{_reason(outcome, 'never')}")
    items = pod_output.get("items")
    issues = pod_output.get("issues")
    if not isinstance(items, list) or not isinstance(issues, list):
        raise Unverified("admission_facts_malformed")
    key = resolution_report.get("work_item_key")
    mine = [item for item in items if isinstance(item, dict) and item.get("work_item_key") == key]
    if len(mine) != 1:
        raise Unverified("tracking_item_count_mismatch")
    item = mine[0]
    if item.get("assertion") != target.assertion:
        raise Unverified("tracking_item_assertion_mismatch")
    number = item.get("issue_number")
    found = [i for i in issues if isinstance(i, dict) and i.get("number") == number]
    if number is None or len(found) != 1:
        raise Unverified("tracking_issue_count_mismatch")
    issue = found[0]
    # The fixture listing: it shows the linked issue (a listing that never
    # caught up proves nothing), no other issue carries this item's marker,
    # and no other open issue has its title.
    if issue.get("listed") is not True:
        raise Unverified("fixture_issue_listing_stale")
    if issue.get("marker_numbers") != [number] or issue.get("open_title_numbers") != [number]:
        raise Unverified("tracking_issue_count_mismatch")
    if issue.get("readable") is not True:
        raise Unverified("tracking_issue_unreadable")
    if issue.get("state") != "open":
        raise Unverified("tracking_issue_not_open")
    if issue.get("title") != issue_title(target.assertion):
        raise Unverified("tracking_issue_title_mismatch")
    if issue.get("carries_marker") is not True:
        raise Unverified("tracking_issue_marker_missing")
    if not item.get("work_item_id"):
        raise Unverified("work_item_missing")
    if item.get("terminal_reason"):
        raise Unverified(f"tracking_item_ended_{_reason(item['terminal_reason'], 'unknown')}")
    return {
        "trigger": resolution_report.get("trigger"),
        "original_event": resolution_report.get("original_event"),
        "original_cron": resolution_report.get("original_cron"),
        "observation_outcome": outcome,
        "work_item_key": key,
        "issue_number": number,
        "work_item_id": item["work_item_id"],
        "generation": item.get("generation"),
        "other_items": [
            {k: other.get(k) for k in ("assertion", "issue_number", "work_item_id")}
            for other in items
            if isinstance(other, dict) and other is not item
        ],
    }


def judge_production_listing(event: Any, output: dict[str, Any]) -> None:
    """What the production listing must have shown of leg 2's run. A manual
    run passes only when the listing was read and did not list it; a schedule
    run counts as genuine only when production discovery listed it. An
    unavailable listing proves neither."""

    listed = output.get("production_listing_lists_run")
    if event == "workflow_dispatch":
        if listed is True:
            raise Unverified("production_listing_listed_manual_run")
        if listed is not False:
            raise Unverified("production_listing_unobserved")
    elif event == "schedule" and listed is not True:
        raise Unverified("genuine_run_not_discovered")


def leg_2_trigger_fields(target: FixtureTarget, output: dict[str, Any]) -> dict[str, Any]:
    """The trigger basis and original event and cron every leg 2 report carries."""

    substitution = output.get("substitution")
    original = substitution.get("original") if isinstance(substitution, dict) else None
    return {
        "trigger": substitution.get("basis") if isinstance(substitution, dict) else None,
        "original_event": original.get("event") if isinstance(original, dict) else None,
        "original_cron": original.get("cron") if isinstance(original, dict) else None,
        "wrapper_run_id": target.wrapper_run_id,
        "selection": output.get("selection"),
        "production_listing_lists_run": output.get("production_listing_lists_run"),
    }


def leg_2_report(target: FixtureTarget, pod_output: Any) -> dict[str, Any]:
    """The leg 2 report from the candidate pod's output, pass or fail."""

    output = pod_output if isinstance(pod_output, dict) else {}
    substitution = output.get("substitution")
    report = leg_2_trigger_fields(target, output)
    try:
        if not isinstance(substitution, dict):
            raise Unverified(_reason(output.get("reason"), "candidate_admission_unavailable"))
        resolution = judge_substituted_resolution(
            target,
            output.get("original"),
            output.get("substituted"),
            substitution,
            output.get("resolution"),
        )
        judge_production_listing(report["original_event"], output)
        admission = judge_substituted_admission(target, resolution, output)
    except Unverified as error:
        return {**report, "status": "fail", "reason": str(error)}
    return {**report, "status": "pass", "resolution": resolution, "admission": admission}


async def replay_substituted_resolution(
    target: FixtureTarget, recording: dict[str, Any]
) -> dict[str, Any]:
    """Leg 2's resolution over a fixture recording: production `observe`,
    `substitute_trigger`, production `judge` and the post rules, then
    `judge_substituted_resolution`. No database: admission is not replayed."""

    try:
        import httpx
        from curie_api.factory_autonomy import ScheduledRunPending, ScheduledRunUnavailable
        from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns
    except ImportError:
        raise Unverified("scheduled_resolver_unavailable") from None

    replay = _Replay(recording, target.repository)
    repository = _repository_ref(target.repository, target.repository_id)
    source = scheduled_source(target, repository)
    pilot = scheduled_pilot(source)
    record: dict[str, Any] = {}
    async with httpx.AsyncClient(transport=httpx.MockTransport(replay)) as http:
        resolver = GitHubScheduledRuns(
            http, api=REPLAY_API, token="recorded", repository=repository, pilot=pilot
        )
        try:
            await resolve_substituted(
                resolver, source, repository, target.wrapper_run_id, record, pilot
            )
        except ScheduledRunPending:
            raise Unverified("wrapper_pending") from None
        except ScheduledRunUnavailable:
            if replay.unmatched:
                raise Unverified("recording_request_unmatched") from None
            raise Unverified("observation_retryable") from None
        except Refused as refusal:
            raise Unverified(str(refusal)) from None
    if replay.unmatched:
        raise Unverified("recording_request_unmatched")
    return judge_substituted_resolution(
        target,
        record["original"],
        record["substituted"],
        record["substitution"],
        record["resolution"],
    )


async def scripted_substituted_admission(
    recording: dict[str, Any], admission_facts: dict[str, Any]
) -> dict[str, Any]:
    """Leg 2 in scripted mode: the replayed resolution and a recorded pod output."""

    target = FixtureTarget(**recording["target"])
    output = admission_facts if isinstance(admission_facts, dict) else {}
    # The recorded pod output carries the same run's substitution record.
    base = leg_2_trigger_fields(target, output)
    try:
        resolution = await replay_substituted_resolution(target, recording)
        judge_production_listing(resolution["original_event"], output)
        admission = judge_substituted_admission(target, resolution, output)
    except Unverified as error:
        return {**base, "status": "fail", "reason": str(error)}
    return {
        **base,
        "status": "pass",
        "trigger": resolution["trigger"],
        "original_event": resolution["original_event"],
        "original_cron": resolution["original_cron"],
        "resolution": resolution,
        "admission": admission,
    }


# --- live recording ----------------------------------------------------------------------


def _read_token(config: dict[str, Any]) -> str:
    token = Path(config["token_ref"]).read_text().strip()
    if not token:
        raise Unverified("token_unavailable")
    return token


def _require_api_package() -> None:
    try:
        import curie_api  # noqa: F401
        import httpx  # noqa: F401
    except ImportError:
        raise Unverified("schedule_read_needs_api_package") from None


def live_schedule_read(config: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    """Leg 1 live: read, trim, prove the recording faithful, judge."""

    _require_api_package()
    import httpx

    nightly = _nightly(config["nightly"])
    token = _read_token(config)
    read = asyncio.run(schedule_read(nightly, httpx.AsyncHTTPTransport(), token))
    trimmed = trim_recording(read["recording"], jobs=_tracked_jobs(nightly["job"]), anonymize={})
    source, repository = _nightly_source(nightly)
    asyncio.run(assert_faithful(source, repository, read["observation"], trimmed))
    report = judge_schedule_read(nightly, read["observation"], read["result"], read["runs_api"])
    if asyncio.run(replay_schedule_read(nightly, trimmed)) != report:
        raise Unverified("recording_not_faithful")
    return report, {**trimmed, "report": report}


async def _observe_fixture(target: FixtureTarget, token: str) -> tuple[Any, dict[str, Any]]:
    import httpx
    from curie_api.factory_autonomy import ScheduledRunPending
    from curie_api.forges.github.scheduled_runs import GitHubScheduledRuns

    repository = _repository_ref(target.repository, target.repository_id)
    source = scheduled_source(target, repository)
    recorder = RecordingTransport(
        httpx.AsyncHTTPTransport(), read_only=True, repository=target.repository
    )
    async with httpx.AsyncClient(transport=recorder, timeout=30) as client:
        resolver = GitHubScheduledRuns(
            client,
            api=GITHUB_API,
            token=token,
            repository=repository,
            pilot=scheduled_pilot(source),
        )
        try:
            observation = await resolver.observe(source, target.wrapper_run_id)
        except ScheduledRunPending:
            raise Unverified("wrapper_pending") from None
    return observation, {
        "kind": "fixture_run",
        "source": _source_record(source),
        "repository": _repository_record(repository),
        "exchanges": recorder.exchanges,
    }


def record_fixture_run(config: dict[str, Any]) -> dict[str, Any]:
    """Observe one fixture wrapper run read-only and return its trimmed,
    anonymized recording, refused unless it replays to the same observation."""

    _require_api_package()
    target = FixtureTarget(**config["fixture"])
    observation, raw = asyncio.run(_observe_fixture(target, _read_token(config)))
    owner = target.repository.split("/", 1)[0]
    anonymize = {
        target.repository: ANONYMOUS_REPOSITORY,
        owner: ANONYMOUS_OWNER,
        str(target.repository_id): ANONYMOUS_REPOSITORY_ID,
    }
    trimmed = trim_recording(raw, jobs=_tracked_jobs(target.job), anonymize=anonymize)
    published = replace(
        target, repository=ANONYMOUS_REPOSITORY, repository_id=int(ANONYMOUS_REPOSITORY_ID)
    )
    repository = _repository_ref(published.repository, published.repository_id)
    asyncio.run(
        assert_faithful(scheduled_source(published, repository), repository, observation, trimmed)
    )
    return {**trimmed, "target": asdict(published)}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("record-schedule-read", "record-fixture-run"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    try:
        config = read_object(args.config)
        if args.command == "record-schedule-read":
            report, recording = live_schedule_read(config)
            summary = {"wrapper_run_id": report["wrapper_run_id"], "outcome": report["outcome"]}
        else:
            recording = record_fixture_run(config)
            summary = {"wrapper_run_id": recording["target"]["wrapper_run_id"]}
        write_observation(args.out, recording)
    except Unverified as error:
        print(json.dumps({"status": "fail", "reason": str(error)}))
        return 1
    except (KeyError, TypeError, ValueError, OSError):
        print(json.dumps({"status": "fail", "reason": "input_or_environment_unavailable"}))
        return 1
    print(
        json.dumps(
            {"status": "pass", "exchanges": len(recording["exchanges"]), **summary},
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
