"""Single-user local Docker publication cluster (ADR 0314).

Implements the six-method ``PublicationCluster`` protocol using an ephemeral
``curie-runner`` container so ``curie local up`` (``CURIE_SANDBOX_SUBSTRATE=docker``)
can execute approval-gated pull request publication without Kubernetes.

Security boundaries:
- Strictly scoped to single-user local development and laptop trials; Kubernetes
  remains the sole substrate for production and multi-tenant deployments.
- Reuses the exact push scripts, redaction helpers, marker contract, and
  validators from ``publication_spec.py``.
- Mounts the patch and short-lived credential as read-only mode-``0600`` files;
  neither value appears in container env, argv, labels, or logs.
- Uses deterministic container names and labels so a restarting worker adopts,
  validates, observes, and cleans up in-flight containers like Kubernetes Jobs.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from .publication_loop import PublicationJobObservation
from .publication_spec import (
    _CONFLICT_PREPARE_SCRIPT,
    _CONFLICT_PUBLISH_SCRIPT,
    _HEADER_FORM_ENV,
    _MARKER_LOG_LINE,
    _MAX_JOB_ERROR,
    _ORIGIN_ENV,
    _PUBLISH_SCRIPT,
    HEADER_FORMS,
    MAX_PATCH_BYTES,
    HeaderForm,
    PublicationPayload,
    PublicationResourceError,
    PublicationResourceNames,
    PublicationScriptMismatch,
    PublicationTransport,
    _redact,
    _valid_publication_branch,
    clean_origin,
    marker_adopted_revision,
    publication_resource_names,
    valid_base_branch,
    valid_repository_path,
)

LABEL_JOB = "curie.publication.job"
LABEL_ORIGIN = "curie.publication.origin"
LABEL_HEADER_FORM = "curie.publication.header_form"
LABEL_SCRIPT_SHA256 = "curie.publication.script_sha256"

DockerCommand = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]

_CHECKED_ENV_KEYS = (
    "CLEAN_CLONE_URL",
    _ORIGIN_ENV,
    _HEADER_FORM_ENV,
    "BASE_BRANCH",
    "BASE_SHA",
    "BRANCH",
    "REVISION_ID",
    "EXPECTED_PRIOR_HEAD",
    "EXPECTED_REMOTE_HEAD",
)


def _default_docker(args: Sequence[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        text=True,
        capture_output=True,
        check=False,
    )


def _is_not_found(proc: subprocess.CompletedProcess[str]) -> bool:
    stderr = (proc.stderr or "").lower()
    return "no such container" in stderr or "no such object" in stderr


def _write_private(path: Path, data: bytes, mode: int) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    os.chmod(tmp, mode)
    os.replace(tmp, path)


@dataclass(frozen=True)
class DockerPublicationSettings:
    runner_image: str
    git_user_name: str
    git_user_email: str
    staging_root: Path
    git_timeout_seconds: int = 60
    network: str | None = None


@dataclass(frozen=True)
class DockerPublicationResources:
    names: PublicationResourceNames
    container_name: str
    image: str
    staging_dir: Path
    script: str
    script_sha256: str
    patch: bytes
    credential: str
    env: dict[str, str]
    transport: PublicationTransport
    network: str | None = None


def _check_transport(payload: PublicationPayload) -> None:
    transport = payload.transport
    if not clean_origin(transport.origin):
        raise PublicationResourceError("publication code host origin is not clean HTTPS")
    if transport.header_form not in HEADER_FORMS:
        raise PublicationResourceError("publication credential header form is unknown")
    if not valid_repository_path(payload.repo_full_name):
        raise PublicationResourceError("publication repository path is invalid")
    parsed_clone = urlsplit(payload.clean_clone_url)
    if (
        parsed_clone.username is not None
        or parsed_clone.password is not None
        or payload.clean_clone_url != f"{transport.origin}/{payload.repo_full_name}.git"
    ):
        raise PublicationResourceError(
            "publication clone URL does not match the requested repository"
        )


def build_docker_publication_resources(
    payload: PublicationPayload,
    settings: DockerPublicationSettings,
    *,
    credential: str,
    prepare_merge: bool = False,
) -> DockerPublicationResources:
    """Validate and construct deterministic local Docker publication resources."""

    _check_transport(payload)
    if not settings.runner_image.strip():
        raise PublicationResourceError("publication runner image is required")
    if not _valid_publication_branch(payload):
        raise PublicationResourceError("publication branch is invalid")
    if not valid_base_branch(payload.base_branch):
        raise PublicationResourceError("publication base branch is invalid")
    if not payload.patch:
        raise PublicationResourceError("publication patch is empty")
    if len(payload.patch) > MAX_PATCH_BYTES:
        raise PublicationResourceError("publication patch exceeds maximum allowed size")
    if not credential or any(ch in credential for ch in "\r\n\0"):
        raise PublicationResourceError("publication credential is missing or malformed")

    conflict = payload.publication_mode == "base_conflict_merge"
    if conflict:
        if prepare_merge:
            script = _CONFLICT_PREPARE_SCRIPT
        else:
            if payload.expected_merge_sha is None:
                raise PublicationResourceError("conflict publication requires expected_merge_sha")
            script = _CONFLICT_PUBLISH_SCRIPT
        if not payload.lineage_base_sha:
            raise PublicationResourceError("conflict publication requires lineage_base_sha")
    else:
        if prepare_merge:
            raise PublicationResourceError("prepare_merge requires base_conflict_merge mode")
        script = _PUBLISH_SCRIPT

    names = publication_resource_names(payload.publication_id, prepare_merge=prepare_merge)
    env: dict[str, str] = {
        "REPO_FULL_NAME": payload.repo_full_name,
        "CLEAN_CLONE_URL": payload.clean_clone_url,
        _ORIGIN_ENV: payload.transport.origin,
        _HEADER_FORM_ENV: payload.transport.header_form,
        "BASE_BRANCH": payload.base_branch,
        "BASE_SHA": payload.base_sha,
        "BRANCH": payload.branch,
        "REVISION_ID": str(payload.revision_id),
        "REVISION_NUMBER": str(payload.revision_number),
        "EXPECTED_PRIOR_HEAD": payload.expected_prior_head,
        "EXPECTED_REMOTE_HEAD": payload.expected_remote_head or "",
        "COMMIT_TITLE": payload.title,
        "PUBLICATION_BRANCH_PREFIX": payload.branch_prefix or "",
        "GIT_USER_NAME": settings.git_user_name,
        "GIT_USER_EMAIL": settings.git_user_email,
        "GIT_TIMEOUT_SECONDS": str(settings.git_timeout_seconds),
    }
    if payload.expected_merge_sha is not None:
        env["EXPECTED_MERGE_SHA"] = payload.expected_merge_sha
    if conflict:
        env["PUBLICATION_MODE"] = "base_conflict_merge"
        assert payload.lineage_base_sha is not None
        env["LINEAGE_BASE_SHA"] = payload.lineage_base_sha
    if payload.adoptable_revision_ids:
        env["ADOPTABLE_REVISION_IDS"] = " ".join(
            str(rev_id) for rev_id in payload.adoptable_revision_ids
        )

    staging_dir = settings.staging_root / names.job
    return DockerPublicationResources(
        names=names,
        container_name=names.job,
        image=settings.runner_image,
        staging_dir=staging_dir,
        script=script,
        script_sha256=hashlib.sha256(script.encode("utf-8")).hexdigest(),
        patch=payload.patch,
        credential=credential,
        env=env,
        transport=payload.transport,
        network=settings.network,
    )


def _container_env(inspect_obj: Mapping[str, Any]) -> dict[str, str]:
    config = inspect_obj.get("Config") or {}
    env_list = config.get("Env") or []
    parsed: dict[str, str] = {}
    for entry in env_list:
        if isinstance(entry, str) and "=" in entry:
            key, val = entry.split("=", 1)
            parsed[key] = val
    return parsed


def _container_transport(inspect_obj: Mapping[str, Any]) -> PublicationTransport | None:
    labels = (inspect_obj.get("Config") or {}).get("Labels") or {}
    origin = labels.get(LABEL_ORIGIN)
    header_form = labels.get(LABEL_HEADER_FORM)
    if (
        isinstance(origin, str)
        and clean_origin(origin)
        and isinstance(header_form, str)
        and header_form in HEADER_FORMS
    ):
        typed_form: HeaderForm = header_form  # type: ignore[assignment]
        return PublicationTransport(origin=origin, header_form=typed_form)
    return None


class DockerPublicationCluster:
    """Ephemeral Docker container backend for ``PublicationCluster``."""

    def __init__(
        self,
        staging_root: Path,
        *,
        docker: DockerCommand | None = None,
    ) -> None:
        self._staging_root = staging_root
        self._docker = docker or _default_docker

    def _inspect(self, container_name: str) -> dict[str, Any] | None:
        proc = self._docker(["inspect", container_name])
        if proc.returncode != 0:
            if _is_not_found(proc):
                return None
            raise PublicationResourceError(
                f"docker inspect failed for {container_name}: {_redact(proc.stderr.strip())}"
            )
        try:
            items = json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            raise PublicationResourceError(
                f"docker inspect returned invalid JSON for {container_name}"
            ) from exc
        if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
            raise PublicationResourceError(
                f"docker inspect returned unexpected shape for {container_name}"
            )
        return items[0]

    def _validate_inspected(
        self,
        inspected: Mapping[str, Any],
        resources: DockerPublicationResources,
    ) -> None:
        name = str(inspected.get("Name") or "").lstrip("/")
        if name != resources.container_name:
            raise PublicationResourceError(
                "publication container name mismatch: "
                f"expected {resources.container_name!r}, got {name!r}"
            )
        config = inspected.get("Config") or {}
        image = config.get("Image")
        if image != resources.image:
            raise PublicationResourceError(
                f"publication container image mismatch: expected {resources.image!r}, got {image!r}"
            )
        labels = config.get("Labels") or {}
        if labels.get(LABEL_JOB) != resources.container_name:
            raise PublicationResourceError("publication container job label mismatch")
        if labels.get(LABEL_ORIGIN) != resources.transport.origin:
            raise PublicationResourceError("publication container origin label mismatch")
        if labels.get(LABEL_HEADER_FORM) != resources.transport.header_form:
            raise PublicationResourceError("publication container header form label mismatch")

        observed_env = _container_env(inspected)
        for key in _CHECKED_ENV_KEYS:
            expected_val = resources.env.get(key, "")
            if observed_env.get(key, "") != expected_val:
                raise PublicationResourceError(f"publication container env mismatch for {key}")

        observed_script = labels.get(LABEL_SCRIPT_SHA256)
        if observed_script != resources.script_sha256:
            raise PublicationScriptMismatch("publication container script digest mismatch")

    def apply(self, resources: Any) -> None:
        if not isinstance(resources, DockerPublicationResources):
            raise TypeError(
                "DockerPublicationCluster requires DockerPublicationResources, "
                f"got {type(resources).__name__}"
            )
        existing = self._inspect(resources.container_name)
        if existing is not None:
            self._validate_inspected(existing, resources)
            return

        resources.staging_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(resources.staging_dir, 0o700)
        pub_dir = resources.staging_dir / "publication"
        pub_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(pub_dir, 0o700)
        script_path = pub_dir / "publish.sh"
        patch_path = pub_dir / "changes.patch"
        cred_path = resources.staging_dir / "credential"

        _write_private(script_path, resources.script.encode("utf-8"), 0o700)
        _write_private(patch_path, resources.patch, 0o600)
        _write_private(cred_path, resources.credential.encode("utf-8"), 0o600)

        args: list[str] = [
            "create",
            "--name",
            resources.container_name,
            "--label",
            f"{LABEL_JOB}={resources.container_name}",
            "--label",
            f"{LABEL_ORIGIN}={resources.transport.origin}",
            "--label",
            f"{LABEL_HEADER_FORM}={resources.transport.header_form}",
            "--label",
            f"{LABEL_SCRIPT_SHA256}={resources.script_sha256}",
            "--mount",
            f"type=bind,src={pub_dir},dst=/publication,readonly",
            "--mount",
            f"type=bind,src={cred_path},dst=/credentials/credential,readonly",
        ]
        if resources.network:
            args.extend(["--network", resources.network])
        for key, value in resources.env.items():
            args.extend(["-e", f"{key}={value}"])
        args.extend([resources.image, "/bin/bash", "/publication/publish.sh"])

        created = self._docker(args)
        if created.returncode != 0:
            raise PublicationResourceError(
                f"docker create failed for {resources.container_name}: "
                f"{_redact(created.stderr.strip())}"
            )
        started = self._docker(["start", resources.container_name])
        if started.returncode != 0:
            raise PublicationResourceError(
                f"docker start failed for {resources.container_name}: "
                f"{_redact(started.stderr.strip())}"
            )

    def validate_existing(self, resources: Any) -> None:
        if not isinstance(resources, DockerPublicationResources):
            raise TypeError(
                "DockerPublicationCluster requires DockerPublicationResources, "
                f"got {type(resources).__name__}"
            )
        existing = self._inspect(resources.container_name)
        if existing is None:
            raise PublicationResourceError(
                f"publication container {resources.container_name!r} does not exist"
            )
        self._validate_inspected(existing, resources)

    def observe(self, job_name: str) -> PublicationJobObservation:
        inspected = self._inspect(job_name)
        if inspected is None:
            return PublicationJobObservation(
                phase="pending",
                commit_sha=None,
                logs="",
                error=None,
                exists=False,
            )
        container_id = inspected.get("Id")
        if not isinstance(container_id, str) or not container_id:
            raise PublicationResourceError(f"publication container {job_name!r} has no stable ID")

        state = inspected.get("State") or {}
        status = str(state.get("Status") or "").lower()
        exit_code = state.get("ExitCode")
        if status in {"created", "running", "restarting"}:
            phase = "running"
        elif status == "exited" and exit_code == 0:
            phase = "succeeded"
        elif status in {"exited", "dead"}:
            phase = "failed"
        else:
            phase = "running"

        logs = ""
        logs_proc = self._docker(["logs", "--tail", "200", job_name])
        if logs_proc.returncode == 0:
            combined = "\n".join(part for part in (logs_proc.stdout, logs_proc.stderr) if part)
            logs = _redact(combined[-65_536:])

        error: str | None = None
        if phase == "failed":
            parts = [f"container exited with exit code {exit_code}"]
            meaningful = [
                line.strip()
                for line in logs.splitlines()
                if line.strip() and not _MARKER_LOG_LINE.match(line.strip())
            ]
            if meaningful:
                parts.append("; ".join(meaningful[-5:]))
            error = _redact("; ".join(parts))
            if len(error) > _MAX_JOB_ERROR:
                head = _MAX_JOB_ERROR // 3
                tail = _MAX_JOB_ERROR - head - len(" ... ")
                error = error[:head] + " ... " + error[-tail:]

        commit_match = re.search(r"^CURIE_COMMIT_SHA=([0-9a-f]{40,64})$", logs, re.MULTILINE)
        return PublicationJobObservation(
            phase=phase,
            commit_sha=commit_match.group(1) if commit_match else None,
            adopted_revision_id=marker_adopted_revision(logs),
            logs=logs,
            error=error,
            transport=_container_transport(inspected),
            job_uid=container_id,
        )

    def rejected_job_quiescent(self, job_name: str, job_uid: str) -> bool:
        if not job_uid:
            return False
        try:
            inspected = self._inspect(job_name)
            if inspected is None:
                return False
            if inspected.get("Id") != job_uid:
                return False
            state = inspected.get("State") or {}
            status = str(state.get("Status") or "").lower()
            exit_code = state.get("ExitCode")
            running = state.get("Running")
            return (
                running is False
                and status in {"exited", "dead"}
                and type(exit_code) is int
            )
        except Exception:  # noqa: BLE001 - incomplete proof is never authority
            return False

    def cleanup_credentials(self, names: PublicationResourceNames) -> None:
        cred_path = self._staging_root / names.job / "credential"
        cred_path.unlink(missing_ok=True)

    def cleanup_terminal(self, names: PublicationResourceNames) -> None:
        proc = self._docker(["rm", "-f", names.job])
        if proc.returncode != 0 and not _is_not_found(proc):
            raise PublicationResourceError(
                f"docker rm failed for {names.job}: {_redact(proc.stderr.strip())}"
            )
        staging_dir = self._staging_root / names.job
        shutil.rmtree(staging_dir, ignore_errors=True)
