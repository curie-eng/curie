"""Single-user local Docker publication cluster (ADR 0314).

Implements the six-method ``PublicationCluster`` protocol using an ephemeral
``curie-runner`` container so ``curie local up`` (``CURIE_SANDBOX_SUBSTRATE=docker``)
can execute approval-gated pull request publication without Kubernetes.

Security boundaries:
- Strictly scoped to single-user local development and laptop trials; Kubernetes
  remains the sole substrate for production and multi-tenant deployments.
- Reuses the exact push scripts, redaction helpers, marker contract, and
  validators from ``publication_spec.py``.
- Seeds per-publication Docker volumes (``<job>-pub`` and ``<job>-cred``) via
  an in-memory tar stream piped over stdin to a ``--network none`` helper so
  Docker-out-of-Docker works without host bind mounts and files are owned by
  UID/GID ``1000:1000`` (matching ``curie-runner``) with mode ``0600``/``0700``.
  Neither the patch nor the credential appears in container env, argv, labels,
  or logs.
- Uses deterministic container names and labels so a restarting worker adopts,
  validates, observes, and cleans up in-flight containers like Kubernetes Jobs.
"""

from __future__ import annotations

import hashlib
import io
import json
import posixpath
import re
import subprocess
import tarfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

from .publication_loop import PublicationJobObservation
from .publication_spec import (
    _CA_BUNDLE_ENV,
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
LABEL_CA_BUNDLE_REF = "curie.publication.ca_bundle_ref"
LABEL_CA_BUNDLE_SHA256 = "curie.publication.ca_bundle_sha256"

RUNNER_UID = 1000
RUNNER_GID = 1000

_CA_BUNDLE_FILE = "code-host-ca.pem"
_CA_BUNDLE_CONTAINER_PATH = f"/publication/{_CA_BUNDLE_FILE}"
_CA_BUNDLE_MAX_BYTES = 950_000

_OPTIONAL_ENV_KEYS = (
    "EXPECTED_MERGE_SHA",
    "PUBLICATION_MODE",
    "LINEAGE_BASE_SHA",
    "ADOPTABLE_REVISION_IDS",
    _CA_BUNDLE_ENV,
    "GIT_SSL_CAINFO",
    "SSL_CERT_FILE",
    "REQUESTS_CA_BUNDLE",
)

_VOLUME_SEED_SCRIPT = (
    "import os, sys, tarfile; "
    "tarfile.open(fileobj=sys.stdin.buffer, mode='r|*').extractall("
    "'/seed', filter='fully_trusted', numeric_owner=True); "
    "os.chmod('/seed', 0o700); "
    f"os.chown('/seed', {RUNNER_UID}, {RUNNER_GID})"
)

_VOLUME_WIPE_CRED_SCRIPT = (
    "import os; "
    "path = '/seed/credential'; "
    "os.path.exists(path) and os.unlink(path)"
)

DockerCommand = Callable[[Sequence[str], bytes | None], subprocess.CompletedProcess[bytes]]

_DOCKER_TIMEOUT_S = 60.0
# These two may pull the runner image first.
_DOCKER_IMAGE_TIMEOUT_S = 300.0
_DOCKER_IMAGE_COMMANDS = frozenset({"run", "create"})


class PublicationDockerTimeout(RuntimeError):
    """Docker did not answer in time, so the command may or may not have worked.

    Not a ``PublicationResourceError``: nothing is known to be wrong with the
    container, and the reconciler looks at it again before it decides.
    """


def _default_docker(
    args: Sequence[str], stdin_bytes: bytes | None = None
) -> subprocess.CompletedProcess[bytes]:
    timeout = _DOCKER_IMAGE_TIMEOUT_S if args[0] in _DOCKER_IMAGE_COMMANDS else _DOCKER_TIMEOUT_S
    try:
        return subprocess.run(
            ["docker", *args],
            input=stdin_bytes,
            capture_output=True,
            check=False,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        # Its text repeats every argument, and this one can reach the thread.
        raise PublicationDockerTimeout(
            f"docker {args[0]} did not answer within {timeout:.0f} seconds"
        ) from None


def _decode(data: bytes | str | None) -> str:
    if data is None:
        return ""
    if isinstance(data, bytes):
        return data.decode("utf-8", errors="replace")
    return data


def _is_not_found(proc: subprocess.CompletedProcess[bytes]) -> bool:
    stderr = _decode(proc.stderr).lower()
    return (
        "no such container" in stderr
        or "no such object" in stderr
        or "no such volume" in stderr
    )


def _is_volume_in_use(proc: subprocess.CompletedProcess[bytes]) -> bool:
    stderr = _decode(proc.stderr).lower()
    return "volume is in use" in stderr


def _is_name_conflict(proc: subprocess.CompletedProcess[bytes]) -> bool:
    stderr = _decode(proc.stderr).lower()
    return "already in use" in stderr or "conflict" in stderr


def _pub_volume_name(job_name: str) -> str:
    return f"{job_name}-pub"


def _cred_volume_name(job_name: str) -> str:
    return f"{job_name}-cred"


def _build_tar(entries: Sequence[tuple[str, bytes, int]]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as archive:
        for name, content, mode in entries:
            info = tarfile.TarInfo(name=name)
            info.size = len(content)
            info.mode = mode
            info.uid = RUNNER_UID
            info.gid = RUNNER_GID
            info.uname = "runner"
            info.gname = "runner"
            archive.addfile(info, io.BytesIO(content))
    return buf.getvalue()


@dataclass(frozen=True)
class DockerPublicationSettings:
    runner_image: str
    git_user_name: str
    git_user_email: str
    git_timeout_seconds: int = 60
    ca_bundle_path: str = ""
    network: str | None = None
    memory_limit: str = "1g"
    pids_limit: int = 256


@dataclass(frozen=True)
class DockerPublicationResources:
    names: PublicationResourceNames
    container_name: str
    pub_volume: str
    cred_volume: str
    image: str
    script: str
    script_sha256: str
    patch: bytes
    credential: str
    env: dict[str, str]
    transport: PublicationTransport
    ca_bundle_pem: bytes | None = None
    ca_bundle_sha256: str | None = None
    network: str | None = None
    memory_limit: str = "1g"
    pids_limit: int = 256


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
    ref = transport.ca_bundle_ref
    if ref is not None:
        directory, filename = posixpath.split(posixpath.normpath(ref))
        if (
            not ref.startswith("/")
            or posixpath.normpath(ref) != ref
            or not filename
            or directory in {"", "/"}
            or directory.startswith(("/publication", "/credentials", "/work", "/tmp"))
        ):
            raise PublicationResourceError(
                "publication CA bundle reference is not a mountable path"
            )


def _read_ca_bundle(settings: DockerPublicationSettings) -> bytes:
    """Read the worker's configured code-host CA PEM for seeding into the pub volume."""

    if not settings.ca_bundle_path:
        raise PublicationResourceError(
            "the credential names a code host CA bundle but the worker has no "
            "codeHostTrust bundle configured for DockerPublicationCluster"
        )
    try:
        with open(settings.ca_bundle_path, encoding="utf-8") as handle:
            pem = handle.read(_CA_BUNDLE_MAX_BYTES + 1)
    except (OSError, UnicodeDecodeError) as exc:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} is unreadable"
        ) from exc
    if len(pem.encode("utf-8")) > _CA_BUNDLE_MAX_BYTES:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} exceeds size limit"
        )
    if "-----BEGIN CERTIFICATE-----" not in pem:
        raise PublicationResourceError(
            f"the worker's code host CA bundle at {settings.ca_bundle_path} holds no "
            "PEM certificate"
        )
    return pem.encode("utf-8")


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

    ca_bundle_pem: bytes | None = None
    ca_bundle_sha256: str | None = None
    if payload.transport.ca_bundle_ref is not None:
        ca_bundle_pem = _read_ca_bundle(settings)
        ca_bundle_sha256 = hashlib.sha256(ca_bundle_pem).hexdigest()
        for trust_key in (
            _CA_BUNDLE_ENV,
            "GIT_SSL_CAINFO",
            "SSL_CERT_FILE",
            "REQUESTS_CA_BUNDLE",
        ):
            env[trust_key] = _CA_BUNDLE_CONTAINER_PATH

    return DockerPublicationResources(
        names=names,
        container_name=names.job,
        pub_volume=_pub_volume_name(names.job),
        cred_volume=_cred_volume_name(names.job),
        image=settings.runner_image,
        script=script,
        script_sha256=hashlib.sha256(script.encode("utf-8")).hexdigest(),
        patch=payload.patch,
        credential=credential,
        env=env,
        transport=payload.transport,
        ca_bundle_pem=ca_bundle_pem,
        ca_bundle_sha256=ca_bundle_sha256,
        network=settings.network,
        memory_limit=settings.memory_limit,
        pids_limit=settings.pids_limit,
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
    ca_bundle_ref = labels.get(LABEL_CA_BUNDLE_REF)
    if (
        isinstance(origin, str)
        and clean_origin(origin)
        and isinstance(header_form, str)
        and header_form in HEADER_FORMS
    ):
        typed_form: HeaderForm = header_form  # type: ignore[assignment]
        parsed_ca_ref = (
            ca_bundle_ref if isinstance(ca_bundle_ref, str) and ca_bundle_ref else None
        )
        return PublicationTransport(
            origin=origin,
            header_form=typed_form,
            ca_bundle_ref=parsed_ca_ref,
        )
    return None


def _never_started(inspect_obj: Mapping[str, Any]) -> bool:
    """Whether the container was created but never ran, as when its worker died.

    It has pushed nothing, so it counts as absent and ``apply`` replaces it.
    """

    return str((inspect_obj.get("State") or {}).get("Status") or "").lower() == "created"


class DockerPublicationCluster:
    """Ephemeral Docker container backend for ``PublicationCluster``."""

    def __init__(
        self,
        settings: DockerPublicationSettings | None = None,
        *,
        docker: DockerCommand | None = None,
    ) -> None:
        self._settings = settings
        self._docker = docker or _default_docker

    def build_resources(
        self,
        payload: PublicationPayload,
        *,
        credential: str,
        prepare_merge: bool = False,
    ) -> DockerPublicationResources:
        if self._settings is None:
            raise PublicationResourceError(
                "DockerPublicationCluster requires DockerPublicationSettings to build resources"
            )
        return build_docker_publication_resources(
            payload,
            self._settings,
            credential=credential,
            prepare_merge=prepare_merge,
        )

    def _run_docker(
        self, args: Sequence[str], *, stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        return self._docker(args, stdin_bytes)

    def _inspect(self, container_name: str) -> dict[str, Any] | None:
        proc = self._run_docker(["inspect", container_name])
        if proc.returncode != 0:
            if _is_not_found(proc):
                return None
            raise PublicationResourceError(
                f"docker inspect failed for {container_name}: "
                f"{_redact(_decode(proc.stderr).strip())}"
            )
        try:
            items = json.loads(_decode(proc.stdout))
        except json.JSONDecodeError as exc:
            raise PublicationResourceError(
                f"docker inspect returned invalid JSON for {container_name}"
            ) from exc
        if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
            raise PublicationResourceError(
                f"docker inspect returned unexpected shape for {container_name}"
            )
        return items[0]

    def _seed_volume(
        self,
        volume_name: str,
        job_name: str,
        image: str,
        entries: Sequence[tuple[str, bytes, int]],
    ) -> None:
        created = self._run_docker(
            ["volume", "create", "--label", f"{LABEL_JOB}={job_name}", volume_name]
        )
        if created.returncode != 0:
            raise PublicationResourceError(
                f"docker volume create failed for {volume_name}: "
                f"{_redact(_decode(created.stderr).strip())}"
            )
        tar_bytes = _build_tar(entries)
        seeded = self._run_docker(
            [
                "run",
                "--rm",
                "-i",
                "--network",
                "none",
                "--user",
                "0:0",
                "--read-only",
                "--cap-drop",
                "ALL",
                "--cap-add",
                "CHOWN",
                "--cap-add",
                "FOWNER",
                "--security-opt",
                "no-new-privileges",
                "--mount",
                f"type=volume,src={volume_name},dst=/seed,volume-nocopy",
                "--entrypoint",
                "python",
                image,
                "-c",
                _VOLUME_SEED_SCRIPT,
            ],
            stdin_bytes=tar_bytes,
        )
        if seeded.returncode != 0:
            raise PublicationResourceError(
                f"docker volume seed failed for {volume_name}: "
                f"{_redact(_decode(seeded.stderr).strip())}"
            )

    def _remove_volume(self, volume_name: str) -> None:
        proc = self._run_docker(["volume", "rm", "-f", volume_name])
        if proc.returncode != 0 and not _is_not_found(proc):
            raise PublicationResourceError(
                f"docker volume rm failed for {volume_name}: "
                f"{_redact(_decode(proc.stderr).strip())}"
            )

    def _remove_never_started(
        self, container_name: str, inspected: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        """Remove a container that never ran; return the one that holds the name after all.

        Without force, Docker refuses when another worker has started the
        container since it was inspected. It may be pushing then, so it stays.
        """

        removed = self._run_docker(["rm", str(inspected.get("Id") or container_name)])
        if removed.returncode == 0:
            return None
        current = self._inspect(container_name)
        if current is not None and _never_started(current):
            raise PublicationResourceError(
                f"docker rm failed for {container_name}: {_redact(_decode(removed.stderr).strip())}"
            )
        return current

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
        if labels.get(LABEL_CA_BUNDLE_REF) != resources.transport.ca_bundle_ref:
            raise PublicationResourceError("publication container CA bundle ref label mismatch")
        if labels.get(LABEL_CA_BUNDLE_SHA256) != resources.ca_bundle_sha256:
            raise PublicationResourceError("publication container CA bundle digest mismatch")

        observed_env = _container_env(inspected)
        for key, expected_val in resources.env.items():
            if observed_env.get(key) != expected_val:
                raise PublicationResourceError(f"publication container env mismatch for {key}")
        for key in _OPTIONAL_ENV_KEYS:
            if key not in resources.env and key in observed_env:
                raise PublicationResourceError(
                    f"publication container has unexpected env key {key}"
                )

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
        if existing is not None and _never_started(existing):
            existing = self._remove_never_started(resources.container_name, existing)
        if existing is not None:
            self._validate_inspected(existing, resources)
            return
        # A worker that died before the start leaves its volumes behind. The
        # seed cannot write into a used volume, and the old credential may have
        # expired, so start from nothing.
        self._remove_volume(resources.cred_volume)
        self._remove_volume(resources.pub_volume)

        container_id: str | None = None
        try:
            pub_entries: list[tuple[str, bytes, int]] = [
                ("publish.sh", resources.script.encode("utf-8"), 0o700),
                ("changes.patch", resources.patch, 0o600),
            ]
            if resources.ca_bundle_pem is not None:
                pub_entries.append((_CA_BUNDLE_FILE, resources.ca_bundle_pem, 0o600))
            self._seed_volume(
                resources.pub_volume,
                resources.container_name,
                resources.image,
                pub_entries,
            )
            self._seed_volume(
                resources.cred_volume,
                resources.container_name,
                resources.image,
                [("credential", resources.credential.encode("utf-8"), 0o600)],
            )

            args: list[str] = [
                "create",
                "--name",
                resources.container_name,
                "--user",
                f"{RUNNER_UID}:{RUNNER_GID}",
                "--read-only",
                "--cap-drop",
                "ALL",
                "--security-opt",
                "no-new-privileges",
                "--memory",
                resources.memory_limit,
                "--pids-limit",
                str(resources.pids_limit),
                "--label",
                f"{LABEL_JOB}={resources.container_name}",
                "--label",
                f"{LABEL_ORIGIN}={resources.transport.origin}",
                "--label",
                f"{LABEL_HEADER_FORM}={resources.transport.header_form}",
                "--label",
                f"{LABEL_SCRIPT_SHA256}={resources.script_sha256}",
                "--mount",
                f"type=volume,src={resources.pub_volume},dst=/publication,readonly",
                "--mount",
                f"type=volume,src={resources.cred_volume},dst=/credentials,readonly",
                "--tmpfs",
                f"/work:rw,noexec,nosuid,size=2g,uid={RUNNER_UID},gid={RUNNER_GID},mode=0700",
                "--tmpfs",
                f"/tmp:rw,exec,nosuid,size=16m,uid={RUNNER_UID},gid={RUNNER_GID},mode=0700",
            ]
            if resources.transport.ca_bundle_ref is not None:
                args.extend(
                    ["--label", f"{LABEL_CA_BUNDLE_REF}={resources.transport.ca_bundle_ref}"]
                )
            if resources.ca_bundle_sha256 is not None:
                args.extend(["--label", f"{LABEL_CA_BUNDLE_SHA256}={resources.ca_bundle_sha256}"])
            if resources.network:
                args.extend(["--network", resources.network])
            for key, value in resources.env.items():
                args.extend(["-e", f"{key}={value}"])
            args.extend([resources.image, "/bin/bash", "/publication/publish.sh"])

            created = self._run_docker(args)
            if created.returncode != 0:
                if _is_name_conflict(created):
                    raced = self._inspect(resources.container_name)
                    if raced is not None:
                        self._validate_inspected(raced, resources)
                        return
                raise PublicationResourceError(
                    f"docker create failed for {resources.container_name}: "
                    f"{_redact(_decode(created.stderr).strip())}"
                )
            # By ID: another worker may have replaced this container since.
            container_id = _decode(created.stdout).strip()

            started = self._run_docker(["start", container_id])
            if started.returncode != 0:
                if _is_not_found(started):
                    # Replaced, so the name and the volumes are no longer ours.
                    current = self._inspect(resources.container_name)
                    if current is not None:
                        self._validate_inspected(current, resources)
                    return
                raise PublicationResourceError(
                    f"docker start failed for {resources.container_name}: "
                    f"{_redact(_decode(started.stderr).strip())}"
                )
        except PublicationDockerTimeout:
            # The container may be running and about to push. Leave it for the
            # next observation, which adopts it or finds that nothing started.
            raise
        except BaseException:
            if container_id:
                self._run_docker(["rm", "-f", container_id])
            self._run_docker(["volume", "rm", "-f", resources.cred_volume])
            self._run_docker(["volume", "rm", "-f", resources.pub_volume])
            raise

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
        if inspected is None or _never_started(inspected):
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
        if status in {"running", "restarting"}:
            phase = "running"
        elif status == "exited" and exit_code == 0:
            phase = "succeeded"
        elif status in {"exited", "dead"}:
            phase = "failed"
        else:
            phase = "running"

        logs = ""
        logs_proc = self._run_docker(["logs", "--tail", "200", job_name])
        if logs_proc.returncode == 0:
            combined = "\n".join(
                part for part in (_decode(logs_proc.stdout), _decode(logs_proc.stderr)) if part
            )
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
        cred_volume = _cred_volume_name(names.job)
        # Skip wiping if the volume is already gone so `docker run --mount`
        # does not auto-create an empty phantom volume only to delete it.
        inspected = self._run_docker(["volume", "inspect", cred_volume])
        if inspected.returncode != 0:
            if _is_not_found(inspected):
                return
            raise PublicationResourceError(
                f"docker volume inspect failed for {cred_volume}: "
                f"{_redact(_decode(inspected.stderr).strip())}"
            )
        # First unlink the secret file inside the volume so credentials are
        # immediately gone even while an exited container still references the
        # volume (Docker refuses `volume rm` while any container mounts it).
        if self._settings is not None:
            wipe = self._run_docker(
                [
                    "run",
                    "--rm",
                    "--network",
                    "none",
                    "--user",
                    f"{RUNNER_UID}:{RUNNER_GID}",
                    "--read-only",
                    "--cap-drop",
                    "ALL",
                    "--security-opt",
                    "no-new-privileges",
                    "--mount",
                    f"type=volume,src={cred_volume},dst=/seed,volume-nocopy",
                    "--entrypoint",
                    "python",
                    self._settings.runner_image,
                    "-c",
                    _VOLUME_WIPE_CRED_SCRIPT,
                ]
            )
            if wipe.returncode != 0 and not _is_not_found(wipe):
                raise PublicationResourceError(
                    f"docker credential wipe failed for {cred_volume}: "
                    f"{_redact(_decode(wipe.stderr).strip())}"
                )
        proc = self._run_docker(["volume", "rm", "-f", cred_volume])
        if proc.returncode != 0 and not _is_not_found(proc) and not _is_volume_in_use(proc):
            raise PublicationResourceError(
                f"docker volume rm failed for {cred_volume}: "
                f"{_redact(_decode(proc.stderr).strip())}"
            )

    def cleanup_terminal(self, names: PublicationResourceNames) -> None:
        proc = self._run_docker(["rm", "-f", names.job])
        if proc.returncode != 0 and not _is_not_found(proc):
            raise PublicationResourceError(
                f"docker rm failed for {names.job}: {_redact(_decode(proc.stderr).strip())}"
            )
        self._remove_volume(_cred_volume_name(names.job))
        self._remove_volume(_pub_volume_name(names.job))
