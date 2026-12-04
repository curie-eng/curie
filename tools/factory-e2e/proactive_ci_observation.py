"""Read a scheduled fixture run using the candidate's installed GitHub adapter."""

from __future__ import annotations

import asyncio
import io
import json
import os
import re
import sys
import tempfile
import zipfile
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

_SHA = re.compile(r"[0-9a-f]{40}")
_REPOSITORY = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")
_MAX_ARTIFACT_BYTES = 1024 * 1024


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
    job: str
    assertion: str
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


def run_attempt(
    run: dict[str, Any],
    target: FixtureTarget,
    *,
    run_id: int,
    workflow_id: int,
    event: str,
    conclusion: str,
) -> int:
    if run.get("event") != event:
        raise Unverified(
            "wrapper_event_mismatch" if event == "schedule" else "child_event_mismatch"
        )
    if (
        run.get("id") != run_id
        or run.get("workflow_id") != workflow_id
        or not isinstance(run.get("repository"), dict)
        or run["repository"].get("id") != target.repository_id
        or not isinstance(run.get("head_repository"), dict)
        or run["head_repository"].get("id") != target.repository_id
        or run.get("head_branch") != target.ref
    ):
        raise Unverified("run_identity_mismatch")
    if run.get("head_sha") != target.head_sha:
        raise Unverified("fixture_head_mismatch")
    if run.get("status") != "completed":
        raise Unverified("run_pending")
    if run.get("conclusion") != conclusion:
        raise Unverified("unexpected_run_conclusion")
    attempt = positive_id(run.get("run_attempt"))
    if event == "schedule" and attempt != 1:
        raise Unverified("wrapper_rerun_ineligible")
    return attempt


def child_identity(receipt: dict[str, Any], target: FixtureTarget, wrapper_attempt: int) -> int:
    expected = {
        "repository_id": target.repository_id,
        "wrapper_id": target.wrapper_run_id,
        "wrapper_attempt": wrapper_attempt,
        "event": "schedule",
        "cron": target.cron,
        "target_ref": target.ref,
    }
    if any(
        type(receipt.get(key)) is not type(value) or receipt[key] != value
        for key, value in expected.items()
    ):
        raise Unverified("dispatch_receipt_mismatch")
    child_id = positive_id(receipt.get("child_id"))
    if child_id == target.wrapper_run_id:
        raise Unverified("dispatch_receipt_mismatch")
    return child_id


def judge_fixture(
    target: FixtureTarget,
    wrapper: dict[str, Any],
    receipt: dict[str, Any],
    child: dict[str, Any],
    jobs: dict[str, Any],
    vitest: dict[str, Any],
    checks: list[dict[str, Any]],
) -> dict[str, Any]:
    attempt = run_attempt(
        wrapper,
        target,
        run_id=target.wrapper_run_id,
        workflow_id=target.wrapper_workflow_id,
        event="schedule",
        conclusion="success",
    )
    child_id = child_identity(receipt, target, attempt)
    child_attempt = run_attempt(
        child,
        target,
        run_id=child_id,
        workflow_id=target.child_workflow_id,
        event="workflow_dispatch",
        conclusion="failure",
    )
    title = f"Fixture UI CI (wrapper {target.wrapper_run_id} attempt {attempt})"
    if child_attempt != 1 or child.get("display_title") != title:
        raise Unverified("child_dispatch_mismatch")
    rows = jobs.get("jobs")
    if not isinstance(rows, list) or jobs.get("total_count") != len(rows):
        raise Unverified("incomplete_attempt_jobs")
    ui = [job for job in rows if isinstance(job, dict) and job.get("name") == target.job]
    if len(ui) != 1:
        raise Unverified("required_job_unresolved")
    job = ui[0]
    if (
        job.get("run_id") != child_id
        or job.get("run_attempt") != child_attempt
        or job.get("head_sha") != target.head_sha
        or job.get("conclusion") != "failure"
    ):
        raise Unverified("required_job_identity_mismatch")
    job_id = positive_id(job.get("id"))
    steps = {
        row.get("name"): row.get("conclusion")
        for row in job.get("steps", [])
        if isinstance(row, dict)
    }
    if steps.get("Vitest") != "failure" or any(
        steps.get(name) != "success" for name in ("Lint", "Build", "Playwright")
    ):
        raise Unverified("expected_ui_step_outcomes_missing")
    suites = vitest.get("testResults")
    if not isinstance(suites, list) or vitest.get("success") is not False:
        raise Unverified("original_assertion_unverified")
    matches = [
        assertion
        for suite in suites
        if isinstance(suite, dict)
        for assertion in suite.get("assertionResults", [])
        if isinstance(assertion, dict) and assertion.get("fullName") == target.assertion
    ]
    if len(matches) != 1 or matches[0].get("status") != "failed":
        raise Unverified("original_assertion_unverified")
    if not any(
        check.get("head_sha") == target.head_sha
        and check.get("name") == target.job
        and check.get("native") is True
        and check.get("check_id") == str(job_id)
        and check.get("reported_state") == "failure"
        for check in checks
    ):
        raise Unverified("candidate_ci_observation_missing")
    return {
        "repository_id": target.repository_id,
        "wrapper_id": target.wrapper_run_id,
        "wrapper_attempt": attempt,
        "event": "schedule",
        "cron": target.cron,
        "target_ref": target.ref,
        "fixture_head_sha": target.head_sha,
        "child_id": child_id,
        "child_attempt": child_attempt,
        "job_id": job_id,
        "assertion": target.assertion,
        "original_assertion": "failed",
    }


def unpack_artifact(payload: bytes, filename: str) -> dict[str, Any]:
    if len(payload) > _MAX_ARTIFACT_BYTES:
        raise Unverified("artifact_too_large")
    try:
        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            files = archive.infolist()
            if len(files) != 1 or files[0].filename != filename:
                raise Unverified("unexpected_artifact_members")
            if files[0].file_size > _MAX_ARTIFACT_BYTES:
                raise Unverified("artifact_too_large")
            data = json.loads(archive.read(files[0]))
    except (OSError, TypeError, ValueError, zipfile.BadZipFile) as exc:
        raise Unverified("invalid_artifact") from exc
    if not isinstance(data, dict):
        raise Unverified("invalid_artifact")
    return data


async def installed_observation(target: FixtureTarget) -> dict[str, Any]:
    import httpx
    from curie_api.code_host_trust import code_host_verify
    from curie_api.config import get_settings
    from curie_api.forges import types
    from curie_api.forges.github.transport import get_github_json, github_headers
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
        credential = await code_host.current_installation_credential(resolved)
        token = credential.secret
        repo = "/repos/" + "/".join(quote(part, safe="") for part in resolved.path.split("/"))

        async def get(path: str) -> dict[str, Any]:
            return await get_github_json(
                http,
                api=origin,
                token=token,
                path=repo + path,
                refusal="github_read_unavailable",
            )

        async def artifact(run_id: int, name: str, filename: str) -> dict[str, Any]:
            listing = await get(f"/actions/runs/{run_id}/artifacts?per_page=100")
            entries = listing.get("artifacts", [])
            if not isinstance(entries, list) or listing.get("total_count") != len(entries):
                raise Unverified("artifact_listing_incomplete")
            matches = [
                row
                for row in entries
                if isinstance(row, dict) and row.get("name") == name and row.get("expired") is False
            ]
            if len(matches) != 1:
                raise Unverified("artifact_unresolved")
            artifact_id = positive_id(matches[0].get("id"))
            url = f"{origin}{repo}/actions/artifacts/{artifact_id}/zip"
            redirect = await http.get(url, headers=github_headers(token), follow_redirects=False)
            location = urlsplit(redirect.headers.get("location", ""))
            if (
                redirect.status_code != 302
                or location.scheme != "https"
                or not location.hostname
                or location.username is not None
                or location.password is not None
                or not location.hostname.endswith(
                    (
                        ".blob.core.windows.net",
                        ".actions.githubusercontent.com",
                    )
                )
            ):
                raise Unverified("artifact_download_unavailable")
            data = bytearray()
            async with http.stream("GET", location.geturl(), follow_redirects=False) as download:
                if download.status_code != 200:
                    raise Unverified("artifact_download_unavailable")
                async for part in download.aiter_bytes():
                    if len(data) + len(part) > _MAX_ARTIFACT_BYTES:
                        raise Unverified("artifact_too_large")
                    data.extend(part)
            return unpack_artifact(bytes(data), filename)

        wrapper = await get(f"/actions/runs/{target.wrapper_run_id}")
        attempt = run_attempt(
            wrapper,
            target,
            run_id=target.wrapper_run_id,
            workflow_id=target.wrapper_workflow_id,
            event="schedule",
            conclusion="success",
        )
        receipt = await artifact(target.wrapper_run_id, f"dispatch-{attempt}", "dispatch.json")
        child_id = child_identity(receipt, target, attempt)
        child = await get(f"/actions/runs/{child_id}")
        child_attempt = run_attempt(
            child,
            target,
            run_id=child_id,
            workflow_id=target.child_workflow_id,
            event="workflow_dispatch",
            conclusion="failure",
        )
        jobs = await get(f"/actions/runs/{child_id}/attempts/{child_attempt}/jobs?per_page=100")
        vitest = await artifact(child_id, f"vitest-{child_attempt}", "vitest-results.json")
        required = await code_host.required_checks(resolved, target.ref)
        if target.job not in required:
            raise Unverified("required_check_not_bound")
        rollup = await code_host.observe_ci(resolved, target.head_sha)
        return judge_fixture(
            target,
            wrapper,
            receipt,
            child,
            jobs,
            vitest,
            [asdict(check) for check in rollup.checks],
        )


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
