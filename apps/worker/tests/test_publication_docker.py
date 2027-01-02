"""Unit and negative-path tests for DockerPublicationCluster (ADR 0314).

All tests run against an in-memory ``FakeDocker`` subprocess stub so the suite
stays fast, deterministic, and independent of a live Docker daemon.

Tests in this module:

1. ``test_apply_seeds_uid1000_volumes_hardens_container_and_hides_secrets`` —
   Verifies per-publication volume seeding with UID/GID 1000:1000 and mode
   0600/0700, container hardening flags (``--read-only``, ``--cap-drop``,
   ``--tmpfs`` for ``/work`` and ``/tmp``), absence of secrets in argv/env,
   and idempotent adoption on repeat ``apply``.

2. ``test_build_resources_rejects_bad_inputs_and_custom_ca_bundle`` —
   Verifies fail-closed validation for non-HTTPS origins, missing or invalid
   custom ``ca_bundle_ref`` / ``ca_bundle_path``, empty/oversized patches,
   malformed credentials, invalid branches, and clone URLs carrying embedded
   userinfo.

3. ``test_apply_cleans_up_on_start_failure_and_adopts_on_create_conflict`` —
   Verifies that a failed ``docker start`` cleans up the container and both
   seeded volumes (no leaked credential volume), and that a racing
   ``docker create`` name conflict adopts and validates the existing container.

4. ``test_validate_existing_detects_script_label_and_full_env_mismatches`` —
   Verifies ``validate_existing`` raises ``PublicationScriptMismatch`` on a
   script SHA-256 mismatch and ``PublicationResourceError`` on tampered origin,
   header form, job label, unexpected optional env keys, or modified env values.

5. ``test_observe_states_redaction_and_marker_parsing`` —
   Verifies ``observe`` across missing, running, succeeded, and failed
   containers, including ``CURIE_COMMIT_SHA`` / ``CURIE_ADOPTED_REVISION``
   marker extraction and redaction of bearer tokens and URL userinfo.

6. ``test_rejected_job_quiescent_and_volume_cleanup`` —
   Verifies ``rejected_job_quiescent`` (fail-closed on empty/wrong UID or
   running container; true only when exited with matching ID), selective
   credential-volume removal in ``cleanup_credentials``, full container +
   volume removal in ``cleanup_terminal``, and idempotency when already absent.

7. ``test_conflict_merge_prepare_and_publish_modes`` —
   Verifies ``base_conflict_merge`` script selection, ``-verify`` naming,
   ``PUBLICATION_MODE`` / ``LINEAGE_BASE_SHA`` / ``EXPECTED_MERGE_SHA`` env
   wiring, and fail-closed errors on missing conflict fields or invalid
   ``prepare_merge=True`` usage.

8. ``test_optional_header_forms_adoptable_revisions_and_network`` —
   Verifies ``authorization_bearer`` and ``private_token`` transport
   round-tripping through ``observe``, ``ADOPTABLE_REVISION_IDS`` env
   formatting, and ``--network`` forwarding to ``docker create``.

9. ``test_daemon_and_caller_error_paths_fail_closed`` —
   Verifies fail-closed errors on malformed ``docker inspect`` JSON/shape,
   missing container ``Id``, wrong resource types in ``apply`` /
   ``validate_existing``, missing container in ``validate_existing``,
   ``build_resources`` without settings, and ``_MAX_JOB_ERROR`` log truncation.

10. ``test_custom_ca_bundle_seeds_pem_sets_trust_env_and_roundtrips_transport`` —
    Verifies that configuring ``ca_bundle_path`` alongside ``ca_bundle_ref``
    seeds ``code-host-ca.pem`` into the publication volume with UID/GID
    1000:1000 and mode 0600, exports all four TLS trust env vars, pins the
    CA labels on the container, and round-trips ``ca_bundle_ref`` in
    ``observe()``.

11. ``test_container_a_killed_worker_never_started_is_replaced`` —
    Verifies that a container left between ``create`` and ``start`` counts as
    absent and that the next ``apply`` runs it with a fresh credential.
    ``test_container_started_after_it_was_inspected_is_adopted`` and
    ``test_late_start_leaves_the_container_of_the_next_worker_alone`` cover two
    workers that meet between ``create`` and ``start``.

12. ``test_docker_that_does_not_answer_ends_in_an_error`` and
    ``test_start_that_timed_out_but_landed_is_adopted`` —
    Verify that a hung daemon ends each call with ``PublicationDockerTimeout``
    and that a container whose start lost its answer is kept.
"""

from __future__ import annotations

import io
import json
import os
import subprocess
import tarfile
import time
import uuid
from collections.abc import Sequence
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest
from curie_worker import publication_docker
from curie_worker.publication_docker import (
    LABEL_CA_BUNDLE_REF,
    LABEL_CA_BUNDLE_SHA256,
    LABEL_HEADER_FORM,
    LABEL_JOB,
    LABEL_ORIGIN,
    LABEL_SCRIPT_SHA256,
    RUNNER_GID,
    RUNNER_UID,
    DockerPublicationCluster,
    DockerPublicationSettings,
    build_docker_publication_resources,
)
from curie_worker.publication_spec import (
    _CONFLICT_PREPARE_SCRIPT,
    _CONFLICT_PUBLISH_SCRIPT,
    _MAX_JOB_ERROR,
    MAX_PATCH_BYTES,
    HeaderForm,
    PublicationPayload,
    PublicationResourceError,
    PublicationScriptMismatch,
    PublicationTransport,
    publication_resource_names,
)

PUB_ID = uuid.UUID("11111111-1111-1111-1111-111111111111")
REV_ID = uuid.UUID("22222222-2222-2222-2222-222222222222")
BASE_SHA = "a" * 40
PRIOR_SHA = "b" * 40
COMMIT_SHA = "c" * 40
ORIGIN = "https://github.com"
REPO = "acme-corp/acme-bot"
CLONE_URL = f"{ORIGIN}/{REPO}.git"
FAKE_CRED = "Basic dG9rZW46c2VjcmV0"


def _payload(**overrides: Any) -> PublicationPayload:
    defaults: dict[str, Any] = {
        "publication_id": PUB_ID,
        "revision_id": REV_ID,
        "revision_number": 1,
        "repo_full_name": REPO,
        "clean_clone_url": CLONE_URL,
        "base_branch": "main",
        "base_sha": BASE_SHA,
        "expected_prior_head": PRIOR_SHA,
        "expected_remote_head": None,
        "patch": b"diff --git a/a.txt b/a.txt\n+hi\n",
        "branch": f"curie/publication-{PUB_ID.hex}",
        "title": "Test change",
        "transport": PublicationTransport(origin=ORIGIN, header_form="authorization_basic"),
        "adoptable_revision_ids": (),
    }
    defaults.update(overrides)
    return PublicationPayload(**defaults)


def _settings(**overrides: Any) -> DockerPublicationSettings:
    defaults: dict[str, Any] = {
        "runner_image": "ghcr.io/curie-eng/curie-runner:dev",
        "git_user_name": "Curie Bot",
        "git_user_email": "curie@example.com",
    }
    defaults.update(overrides)
    return DockerPublicationSettings(**defaults)


class FakeDocker:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.containers: dict[str, dict[str, Any]] = {}
        self.volumes: dict[str, dict[str, tuple[bytes, int, int, int]]] = {}
        self.logs: dict[str, tuple[bytes, bytes]] = {}
        self.fail_start: bool = False
        self.conflict_on_create: bool = False
        self.created = 0

    def _name(self, ref: str) -> str:
        """The name of the container with this name or ID, as Docker resolves it."""
        return next((name for name, row in self.containers.items() if row["Id"] == ref), ref)

    def __call__(
        self, args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        cmd = list(args)
        self.calls.append(cmd)
        sub = cmd[0]
        if sub == "volume":
            action = cmd[1]
            if action == "inspect":
                vol = cmd[-1]
                if vol not in self.volumes:
                    return subprocess.CompletedProcess(
                        cmd, 1, b"", f"Error: No such volume: {vol}\n".encode()
                    )
                payload = json.dumps([{"Name": vol}]).encode()
                return subprocess.CompletedProcess(cmd, 0, payload, b"")
            if action == "create":
                vol = cmd[-1]
                self.volumes.setdefault(vol, {})
                return subprocess.CompletedProcess(cmd, 0, f"{vol}\n".encode(), b"")
            if action == "rm":
                vol = cmd[-1]
                if vol not in self.volumes:
                    return subprocess.CompletedProcess(
                        cmd, 1, b"", f"Error: No such volume: {vol}\n".encode()
                    )
                if any(
                    vol in {f"{cname}-cred", f"{cname}-pub"} for cname in self.containers
                ):
                    return subprocess.CompletedProcess(
                        cmd, 1, b"", f"Error: remove {vol}: volume is in use\n".encode()
                    )
                del self.volumes[vol]
                return subprocess.CompletedProcess(cmd, 0, f"{vol}\n".encode(), b"")
        if sub == "run":
            mount_spec = cmd[cmd.index("--mount") + 1]
            vol = mount_spec.split("src=", 1)[1].split(",", 1)[0]
            if stdin_bytes is None:
                # Credential wipe helper.
                if vol in self.volumes:
                    self.volumes[vol].pop("credential", None)
                return subprocess.CompletedProcess(cmd, 0, b"", b"")
            files: dict[str, tuple[bytes, int, int, int]] = {}
            with tarfile.open(fileobj=io.BytesIO(stdin_bytes), mode="r:*") as archive:
                for member in archive.getmembers():
                    extracted = archive.extractfile(member)
                    assert extracted is not None
                    files[member.name] = (
                        extracted.read(),
                        member.mode,
                        member.uid,
                        member.gid,
                    )
            self.volumes[vol] = files
            return subprocess.CompletedProcess(cmd, 0, b"", b"")
        if sub == "inspect":
            name = cmd[1]
            if name not in self.containers:
                return subprocess.CompletedProcess(
                    cmd, 1, b"", f"Error: No such container: {name}\n".encode()
                )
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps([self.containers[name]]).encode(), b""
            )
        if sub == "create":
            name = cmd[cmd.index("--name") + 1]
            labels: dict[str, str] = {}
            env: list[str] = []
            for idx, token in enumerate(cmd):
                if token == "--label":
                    k, v = cmd[idx + 1].split("=", 1)
                    labels[k] = v
                elif token == "-e":
                    env.append(cmd[idx + 1])
            image = cmd[-3]
            if self.conflict_on_create:
                self.conflict_on_create = False
                self.containers[name] = {
                    "Id": f"cid-{name}",
                    "Name": f"/{name}",
                    "Config": {"Image": image, "Labels": labels, "Env": env},
                    "State": {"Status": "running", "Running": True, "ExitCode": 0},
                }
                return subprocess.CompletedProcess(
                    cmd,
                    1,
                    b"",
                    f'Conflict. The container name "/{name}" is already in use.\n'.encode(),
                )
            self.created += 1
            container_id = f"cid-{name}" if self.created == 1 else f"cid-{name}-{self.created}"
            self.containers[name] = {
                "Id": container_id,
                "Name": f"/{name}",
                "Config": {"Image": image, "Labels": labels, "Env": env},
                "State": {"Status": "created", "Running": False, "ExitCode": 0},
            }
            return subprocess.CompletedProcess(cmd, 0, f"{container_id}\n".encode(), b"")
        if sub == "start":
            name = self._name(cmd[1])
            if self.fail_start:
                return subprocess.CompletedProcess(cmd, 1, b"", b"start boom\n")
            if name not in self.containers:
                return subprocess.CompletedProcess(
                    cmd, 1, b"", f"No such container: {name}".encode()
                )
            self.containers[name]["State"] = {"Status": "running", "Running": True, "ExitCode": 0}
            return subprocess.CompletedProcess(cmd, 0, f"{name}\n".encode(), b"")
        if sub == "logs":
            name = cmd[-1]
            out, err = self.logs.get(name, (b"", b""))
            return subprocess.CompletedProcess(cmd, 0, out, err)
        if sub == "rm":
            name = self._name(cmd[-1])
            if name not in self.containers:
                return subprocess.CompletedProcess(
                    cmd, 1, b"", f"No such container: {name}".encode()
                )
            if "-f" not in cmd and self.containers[name]["State"]["Running"]:
                return subprocess.CompletedProcess(
                    cmd, 1, b"", f"cannot remove container {name}: container is running".encode()
                )
            del self.containers[name]
            return subprocess.CompletedProcess(cmd, 0, f"{name}\n".encode(), b"")
        return subprocess.CompletedProcess(
            cmd, 1, b"", f"unexpected docker command: {cmd}".encode()
        )


def test_apply_seeds_uid1000_volumes_hardens_container_and_hides_secrets() -> None:
    """Seed UID 1000 volumes, harden container flags, hide secrets, and adopt idempotently."""
    docker = FakeDocker()
    settings = _settings()
    cluster = DockerPublicationCluster(settings, docker=docker)
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)

    cluster.apply(resources)

    # Secrets live only in UID 1000:1000 mode-0600/0700 seeded volumes.
    cred_data, cred_mode, cred_uid, cred_gid = docker.volumes[resources.cred_volume]["credential"]
    assert cred_data.decode() == FAKE_CRED
    assert (cred_mode, cred_uid, cred_gid) == (0o600, RUNNER_UID, RUNNER_GID)

    _, patch_mode, patch_uid, patch_gid = docker.volumes[resources.pub_volume]["changes.patch"]
    _, script_mode, script_uid, script_gid = docker.volumes[resources.pub_volume]["publish.sh"]
    assert (patch_mode, patch_uid, patch_gid) == (0o600, RUNNER_UID, RUNNER_GID)
    assert (script_mode, script_uid, script_gid) == (0o700, RUNNER_UID, RUNNER_GID)

    create_call = next(c for c in docker.calls if c[0] == "create")
    joined = " ".join(create_call)
    assert FAKE_CRED not in joined
    assert "dG9rZW46c2VjcmV0" not in joined
    assert "diff --git" not in joined
    assert "--read-only" in create_call
    assert "--cap-drop" in create_call
    assert f"type=volume,src={resources.pub_volume},dst=/publication,readonly" in create_call
    assert f"type=volume,src={resources.cred_volume},dst=/credentials,readonly" in create_call
    work_tmpfs = f"/work:rw,noexec,nosuid,size=2g,uid={RUNNER_UID},gid={RUNNER_GID},mode=0700"
    assert work_tmpfs in create_call
    tmp_tmpfs = f"/tmp:rw,exec,nosuid,size=16m,uid={RUNNER_UID},gid={RUNNER_GID},mode=0700"
    assert tmp_tmpfs in create_call

    # Idempotent adoption on second apply.
    cluster.apply(resources)
    assert sum(1 for c in docker.calls if c[0] == "create") == 1


def test_build_resources_rejects_bad_inputs_and_custom_ca_bundle() -> None:
    """Fail closed on unsafe origins, custom CA bundles, bad patches, credentials, or refs."""
    settings = _settings()
    with pytest.raises(PublicationResourceError, match="clean HTTPS"):
        build_docker_publication_resources(
            _payload(transport=PublicationTransport("http://github.com", "authorization_basic")),
            settings,
            credential=FAKE_CRED,
        )
    with pytest.raises(PublicationResourceError, match="no codeHostTrust bundle configured"):
        build_docker_publication_resources(
            _payload(
                transport=PublicationTransport(
                    ORIGIN, "authorization_basic", ca_bundle_ref="/etc/ssl/custom.pem"
                )
            ),
            settings,
            credential=FAKE_CRED,
        )
    with pytest.raises(PublicationResourceError, match="not a mountable path"):
        build_docker_publication_resources(
            _payload(
                transport=PublicationTransport(
                    ORIGIN, "authorization_basic", ca_bundle_ref="/publication/escape.pem"
                )
            ),
            settings,
            credential=FAKE_CRED,
        )
    with pytest.raises(PublicationResourceError, match="empty"):
        build_docker_publication_resources(_payload(patch=b""), settings, credential=FAKE_CRED)
    with pytest.raises(PublicationResourceError, match="maximum allowed size"):
        build_docker_publication_resources(
            _payload(patch=b"x" * (MAX_PATCH_BYTES + 1)), settings, credential=FAKE_CRED
        )
    with pytest.raises(PublicationResourceError, match="credential"):
        build_docker_publication_resources(_payload(), settings, credential="bad\ncred")
    with pytest.raises(PublicationResourceError, match="branch"):
        build_docker_publication_resources(
            _payload(branch="main"), settings, credential=FAKE_CRED
        )
    with pytest.raises(PublicationResourceError, match="clone URL"):
        build_docker_publication_resources(
            _payload(clean_clone_url="https://user:pass@github.com/acme-corp/acme-bot.git"),
            settings,
            credential=FAKE_CRED,
        )


def test_apply_cleans_up_on_start_failure_and_adopts_on_create_conflict() -> None:
    """Apply cleans up volumes/containers on start failure and adopts on a create-name race."""
    # Partial failure cleans up container and both volumes (no leaked credential volume).
    docker_fail = FakeDocker()
    docker_fail.fail_start = True
    cluster_fail = DockerPublicationCluster(_settings(), docker=docker_fail)
    resources = cluster_fail.build_resources(_payload(), credential=FAKE_CRED)
    with pytest.raises(PublicationResourceError, match="docker start failed"):
        cluster_fail.apply(resources)
    assert resources.container_name not in docker_fail.containers
    assert resources.cred_volume not in docker_fail.volumes
    assert resources.pub_volume not in docker_fail.volumes

    # Name conflict during create adopts and validates the racing container.
    docker_race = FakeDocker()
    docker_race.conflict_on_create = True
    cluster_race = DockerPublicationCluster(_settings(), docker=docker_race)
    cluster_race.apply(resources)
    assert resources.container_name in docker_race.containers


class _WorkerKilled(BaseException):
    """The worker process is gone, so its cleanup code reaches Docker no more."""


class _KilledAfter:
    """A Docker client whose worker is killed once ``command`` has succeeded."""

    def __init__(self, docker: FakeDocker, command: str) -> None:
        self._docker = docker
        self._command = command
        self._killed = False

    def __call__(
        self, args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        if self._killed:
            raise _WorkerKilled
        result = self._docker(args, stdin_bytes)
        self._killed = args[0] == self._command
        return result


def test_container_a_killed_worker_never_started_is_replaced() -> None:
    """A container left between create and start runs under the next worker's credential."""
    docker = FakeDocker()
    first = DockerPublicationCluster(_settings(), docker=_KilledAfter(docker, "create"))
    resources = first.build_resources(_payload(), credential=FAKE_CRED)
    with pytest.raises(_WorkerKilled):
        first.apply(resources)
    name = resources.container_name
    assert docker.containers[name]["State"]["Status"] == "created"

    # Nothing ran, so nothing is in flight and the reconciler applies again.
    restarted = DockerPublicationCluster(_settings(), docker=docker)
    assert restarted.observe(name).exists is False
    fresh_credential = "Basic ZnJlc2g6c2VjcmV0"
    restarted.apply(restarted.build_resources(_payload(), credential=fresh_credential))

    assert docker.containers[name]["State"]["Status"] == "running"
    assert docker.volumes[resources.cred_volume]["credential"][0].decode() == fresh_credential
    assert restarted.observe(name).exists is True


def test_container_started_after_it_was_inspected_is_adopted() -> None:
    """A slow worker starts its container just before the next worker would replace it."""
    docker = FakeDocker()
    slow = DockerPublicationCluster(_settings(), docker=_KilledAfter(docker, "create"))
    resources = slow.build_resources(_payload(), credential=FAKE_CRED)
    with pytest.raises(_WorkerKilled):
        slow.apply(resources)
    name = resources.container_name
    container_id = docker.containers[name]["Id"]

    def started_after_inspect(
        args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        result = docker(args, stdin_bytes)
        if args[0] == "inspect":
            docker(["start", container_id])
        return result

    DockerPublicationCluster(_settings(), docker=started_after_inspect).apply(resources)

    assert docker.created == 1
    assert docker.containers[name]["Id"] == container_id
    assert docker.containers[name]["State"]["Status"] == "running"
    assert docker.volumes[resources.cred_volume]["credential"][0].decode() == FAKE_CRED
    assert docker.volumes[resources.pub_volume]
    observed = DockerPublicationCluster(_settings(), docker=docker).observe(name)
    assert (observed.exists, observed.phase) == (True, "running")


@pytest.mark.parametrize("next_worker_reached", ["start", "run"])
def test_late_start_leaves_the_container_of_the_next_worker_alone(
    next_worker_reached: str,
) -> None:
    """A worker whose container was replaced touches neither the new one nor its volumes."""
    docker = FakeDocker()
    fresh_credential = "Basic ZnJlc2g6c2VjcmV0"
    after_next: list[Any] = []

    def replaced_before_start(
        args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        if args[0] == "start":
            following = DockerPublicationCluster(
                _settings(), docker=_KilledAfter(docker, next_worker_reached)
            )
            fresh = following.build_resources(_payload(), credential=fresh_credential)
            try:
                following.apply(fresh)
            except _WorkerKilled:
                pass
            after_next.append((deepcopy(docker.containers), deepcopy(docker.volumes)))
        return docker(args, stdin_bytes)

    late = DockerPublicationCluster(_settings(), docker=replaced_before_start)
    resources = late.build_resources(_payload(), credential=FAKE_CRED)
    late.apply(resources)

    assert after_next == [(docker.containers, docker.volumes)]
    assert docker.volumes[resources.pub_volume]
    if next_worker_reached == "start":
        container = docker.containers[resources.container_name]
        assert container["Id"].endswith("-2")
        assert container["State"]["Status"] == "running"


def test_docker_that_does_not_answer_ends_in_an_error(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A hung daemon costs one bounded call, and the error repeats no argument."""
    hung = tmp_path / "docker"
    hung.write_text("#!/bin/sh\nexec sleep 5\n")
    hung.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path), prepend=os.pathsep)
    monkeypatch.setattr(publication_docker, "_DOCKER_TIMEOUT_S", 0.2, raising=False)
    monkeypatch.setattr(publication_docker, "_DOCKER_IMAGE_TIMEOUT_S", 0.2, raising=False)
    cluster = DockerPublicationCluster(_settings())
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)

    started = time.monotonic()
    for call in (
        lambda: cluster.observe(resources.container_name),
        lambda: cluster.apply(resources),
        lambda: cluster.cleanup_credentials(resources.names),
        lambda: cluster.cleanup_terminal(resources.names),
        lambda: publication_docker._default_docker(["create", "-e", "COMMIT_TITLE=private"]),
    ):
        with pytest.raises(RuntimeError, match="did not answer") as error:
            call()
        assert not isinstance(error.value, PublicationResourceError)
        assert "private" not in str(error.value)
    assert time.monotonic() - started < 5


def test_start_that_timed_out_but_landed_is_adopted() -> None:
    """A start with a lost answer keeps its container, which may already be pushing."""
    docker = FakeDocker()

    def lost_start(
        args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        result = docker(args, stdin_bytes)
        if args[0] == "start":
            raise publication_docker.PublicationDockerTimeout("docker start did not answer")
        return result

    cluster = DockerPublicationCluster(_settings(), docker=lost_start)
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)
    with pytest.raises(publication_docker.PublicationDockerTimeout):
        cluster.apply(resources)

    observed = cluster.observe(resources.container_name)
    assert (observed.exists, observed.phase) == (True, "running")
    cluster.validate_existing(resources)
    assert set(docker.volumes) == {resources.pub_volume, resources.cred_volume}


def test_validate_existing_detects_script_label_and_full_env_mismatches() -> None:
    """validate_existing catches script digest, label, optional env key, and env value tampering."""
    docker = FakeDocker()
    cluster = DockerPublicationCluster(_settings(), docker=docker)
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)
    cluster.apply(resources)
    cluster.validate_existing(resources)

    labels = docker.containers[resources.container_name]["Config"]["Labels"]
    labels[LABEL_SCRIPT_SHA256] = "deadbeef"
    with pytest.raises(PublicationScriptMismatch):
        cluster.validate_existing(resources)
    labels[LABEL_SCRIPT_SHA256] = resources.script_sha256

    labels[LABEL_ORIGIN] = "https://evil.example.com"
    with pytest.raises(PublicationResourceError, match="origin label mismatch"):
        cluster.validate_existing(resources)
    labels[LABEL_ORIGIN] = ORIGIN

    labels[LABEL_HEADER_FORM] = "private_token"
    with pytest.raises(PublicationResourceError, match="header form label mismatch"):
        cluster.validate_existing(resources)
    labels[LABEL_HEADER_FORM] = "authorization_basic"

    labels[LABEL_JOB] = "other"
    with pytest.raises(PublicationResourceError, match="job label mismatch"):
        cluster.validate_existing(resources)
    labels[LABEL_JOB] = resources.container_name

    # Full env validation catches tampered COMMIT_TITLE or unexpected PUBLICATION_MODE.
    env_list = docker.containers[resources.container_name]["Config"]["Env"]
    env_list.append("PUBLICATION_MODE=base_conflict_merge")
    with pytest.raises(PublicationResourceError, match="unexpected env key PUBLICATION_MODE"):
        cluster.validate_existing(resources)
    env_list.pop()

    idx = next(i for i, e in enumerate(env_list) if e.startswith("COMMIT_TITLE="))
    env_list[idx] = "COMMIT_TITLE=Tampered"
    with pytest.raises(PublicationResourceError, match="env mismatch for COMMIT_TITLE"):
        cluster.validate_existing(resources)


def test_observe_states_redaction_and_marker_parsing() -> None:
    """observe maps container lifecycle phases, parses commit/adoption markers, and redacts logs."""
    docker = FakeDocker()
    cluster = DockerPublicationCluster(_settings(), docker=docker)
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)

    missing = cluster.observe(resources.container_name)
    assert missing.exists is False
    assert missing.phase == "pending"

    cluster.apply(resources)
    running = cluster.observe(resources.container_name)
    assert running.phase == "running"
    assert running.transport == PublicationTransport(ORIGIN, "authorization_basic")
    assert running.job_uid == f"cid-{resources.container_name}"

    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 0,
    }
    docker.logs[resources.container_name] = (
        f"CURIE_ADOPTED_REVISION={REV_ID}\nCURIE_COMMIT_SHA={COMMIT_SHA}\n".encode(),
        b"Authorization: Bearer topsecret\n",
    )
    succeeded = cluster.observe(resources.container_name)
    assert succeeded.phase == "succeeded"
    assert succeeded.commit_sha == COMMIT_SHA
    assert succeeded.adopted_revision_id == REV_ID
    assert "topsecret" not in succeeded.logs
    assert "[REDACTED]" in succeeded.logs

    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 128,
    }
    docker.logs[resources.container_name] = (
        b"",
        b"fatal: https://x-access-token:ghp_secret@github.com/acme-corp/acme-bot.git failed\n",
    )
    failed = cluster.observe(resources.container_name)
    assert failed.phase == "failed"
    assert failed.error is not None
    assert "exit code 128" in failed.error
    assert "ghp_secret" not in failed.error
    assert "[REDACTED]" in failed.error


def test_rejected_job_quiescent_and_volume_cleanup() -> None:
    """Quiescence fails closed until exited with matching ID; cleanup is idempotent."""
    docker = FakeDocker()
    cluster = DockerPublicationCluster(_settings(), docker=docker)
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)
    cluster.apply(resources)

    uid = f"cid-{resources.container_name}"
    assert cluster.rejected_job_quiescent(resources.container_name, "") is False
    assert cluster.rejected_job_quiescent(resources.container_name, "wrong-uid") is False
    assert cluster.rejected_job_quiescent(resources.container_name, uid) is False

    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 1,
    }
    assert cluster.rejected_job_quiescent(resources.container_name, uid) is True

    names = publication_resource_names(PUB_ID)
    cluster.cleanup_credentials(names)
    # Credential file is wiped immediately even while the exited container still mounts the volume.
    assert "credential" not in docker.volumes[resources.cred_volume]
    assert resources.pub_volume in docker.volumes

    cluster.cleanup_terminal(names)
    assert resources.container_name not in docker.containers
    assert resources.cred_volume not in docker.volumes
    assert resources.pub_volume not in docker.volumes

    # Cleanup is idempotent when already gone and spawns no wipe container.
    runs_before = sum(1 for c in docker.calls if c[0] == "run")
    cluster.cleanup_credentials(names)
    assert sum(1 for c in docker.calls if c[0] == "run") == runs_before
    cluster.cleanup_terminal(names)


def test_conflict_merge_prepare_and_publish_modes() -> None:
    """base_conflict_merge selects the right script/env and fails closed on missing fields."""
    settings = _settings()
    lineage_base = "d" * 40
    merge_sha = "e" * 40

    prepared = build_docker_publication_resources(
        _payload(
            publication_mode="base_conflict_merge",
            lineage_base_sha=lineage_base,
            expected_remote_head=PRIOR_SHA,
        ),
        settings,
        credential=FAKE_CRED,
        prepare_merge=True,
    )
    assert prepared.script == _CONFLICT_PREPARE_SCRIPT
    assert prepared.container_name.endswith("-verify")
    assert prepared.env["PUBLICATION_MODE"] == "base_conflict_merge"
    assert prepared.env["LINEAGE_BASE_SHA"] == lineage_base
    assert "EXPECTED_MERGE_SHA" not in prepared.env

    published = build_docker_publication_resources(
        _payload(
            publication_mode="base_conflict_merge",
            lineage_base_sha=lineage_base,
            expected_remote_head=PRIOR_SHA,
            expected_merge_sha=merge_sha,
        ),
        settings,
        credential=FAKE_CRED,
        prepare_merge=False,
    )
    assert published.script == _CONFLICT_PUBLISH_SCRIPT
    assert not published.container_name.endswith("-verify")
    assert published.env["EXPECTED_MERGE_SHA"] == merge_sha

    with pytest.raises(PublicationResourceError, match="expected_merge_sha"):
        build_docker_publication_resources(
            _payload(publication_mode="base_conflict_merge", lineage_base_sha=lineage_base),
            settings,
            credential=FAKE_CRED,
            prepare_merge=False,
        )
    with pytest.raises(PublicationResourceError, match="lineage_base_sha"):
        build_docker_publication_resources(
            _payload(publication_mode="base_conflict_merge", expected_merge_sha=merge_sha),
            settings,
            credential=FAKE_CRED,
            prepare_merge=False,
        )
    with pytest.raises(PublicationResourceError, match="base_conflict_merge mode"):
        build_docker_publication_resources(
            _payload(),
            settings,
            credential=FAKE_CRED,
            prepare_merge=True,
        )


@pytest.mark.parametrize("header_form", ["authorization_bearer", "private_token"])
def test_optional_header_forms_adoptable_revisions_and_network(header_form: HeaderForm) -> None:
    """Header forms round-trip through observe; adoptable IDs and --network are wired."""
    docker = FakeDocker()
    rev2 = uuid.UUID("33333333-3333-3333-3333-333333333333")
    settings = _settings(network="curie-pub-net")
    cluster = DockerPublicationCluster(settings, docker=docker)
    resources = cluster.build_resources(
        _payload(
            transport=PublicationTransport(ORIGIN, header_form),
            adoptable_revision_ids=(REV_ID, rev2),
        ),
        credential="Bearer tok" if header_form == "authorization_bearer" else "glpat-tok",
    )
    cluster.apply(resources)

    create_call = next(c for c in docker.calls if c[0] == "create")
    net_idx = create_call.index("--network")
    assert create_call[net_idx + 1] == "curie-pub-net"
    assert resources.env["ADOPTABLE_REVISION_IDS"] == f"{REV_ID} {rev2}"

    obs = cluster.observe(resources.container_name)
    assert obs.transport == PublicationTransport(ORIGIN, header_form)


def test_daemon_and_caller_error_paths_fail_closed() -> None:
    """Malformed inspect output, wrong resource types, missing settings, and long logs fail safe."""
    no_settings_cluster = DockerPublicationCluster(None, docker=FakeDocker())
    with pytest.raises(PublicationResourceError, match="DockerPublicationSettings"):
        no_settings_cluster.build_resources(_payload(), credential=FAKE_CRED)
    with pytest.raises(TypeError, match="DockerPublicationResources"):
        no_settings_cluster.apply({"not": "resources"})
    with pytest.raises(TypeError, match="DockerPublicationResources"):
        no_settings_cluster.validate_existing({"not": "resources"})

    docker = FakeDocker()
    cluster = DockerPublicationCluster(_settings(), docker=docker)
    resources = cluster.build_resources(_payload(), credential=FAKE_CRED)
    with pytest.raises(PublicationResourceError, match="does not exist"):
        cluster.validate_existing(resources)

    def _static_docker(stdout: bytes) -> Any:
        def _run(
            args: Sequence[str], _stdin: bytes | None = None
        ) -> subprocess.CompletedProcess[bytes]:
            return subprocess.CompletedProcess(list(args), 0, stdout, b"")

        return _run

    # Malformed JSON from docker inspect.
    bad_json_cluster = DockerPublicationCluster(_settings(), docker=_static_docker(b"{not-json"))
    with pytest.raises(PublicationResourceError, match="invalid JSON"):
        bad_json_cluster.observe(resources.container_name)

    # Unexpected list shape from docker inspect.
    bad_shape_cluster = DockerPublicationCluster(_settings(), docker=_static_docker(b"[]"))
    with pytest.raises(PublicationResourceError, match="unexpected shape"):
        bad_shape_cluster.observe(resources.container_name)

    # Missing Id on inspected container.
    cluster.apply(resources)
    docker.containers[resources.container_name]["Id"] = ""
    with pytest.raises(PublicationResourceError, match="no stable ID"):
        cluster.observe(resources.container_name)

    # Restore Id and verify error truncation at _MAX_JOB_ERROR.
    docker.containers[resources.container_name]["Id"] = f"cid-{resources.container_name}"
    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 2,
    }
    docker.logs[resources.container_name] = (b"", ("err " * 1000).encode())
    obs = cluster.observe(resources.container_name)
    assert obs.phase == "failed"
    assert obs.error is not None
    assert len(obs.error) <= _MAX_JOB_ERROR
    assert " ... " in obs.error


def test_custom_ca_bundle_seeds_pem_sets_trust_env_and_roundtrips_transport(
    tmp_path: Path,
) -> None:
    """Seed custom CA PEM into pub volume, set trust env/labels, and round-trip transport."""
    ca_file = tmp_path / "ca.pem"
    pem_text = "-----BEGIN CERTIFICATE-----\nMIIBFAKE\n-----END CERTIFICATE-----\n"
    ca_file.write_text(pem_text, encoding="utf-8")

    ca_ref = "/etc/curie/code-host-trust/ca.crt"
    docker = FakeDocker()
    settings = _settings(ca_bundle_path=str(ca_file))
    cluster = DockerPublicationCluster(settings, docker=docker)
    payload = _payload(
        transport=PublicationTransport(
            origin=ORIGIN,
            header_form="authorization_basic",
            ca_bundle_ref=ca_ref,
        )
    )
    resources = cluster.build_resources(payload, credential=FAKE_CRED)

    cluster.apply(resources)

    ca_data, ca_mode, ca_uid, ca_gid = docker.volumes[resources.pub_volume]["code-host-ca.pem"]
    assert ca_data.decode() == pem_text
    assert (ca_mode, ca_uid, ca_gid) == (0o600, RUNNER_UID, RUNNER_GID)

    for key in ("CURIE_REPO_CA_BUNDLE", "GIT_SSL_CAINFO", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"):
        assert resources.env[key] == "/publication/code-host-ca.pem"

    labels = docker.containers[resources.container_name]["Config"]["Labels"]
    assert labels[LABEL_CA_BUNDLE_REF] == ca_ref
    assert labels[LABEL_CA_BUNDLE_SHA256] == resources.ca_bundle_sha256

    cluster.validate_existing(resources)

    obs = cluster.observe(resources.container_name)
    assert obs.transport == PublicationTransport(
        origin=ORIGIN,
        header_form="authorization_basic",
        ca_bundle_ref=ca_ref,
    )

    # Tampered CA digest fails adoption.
    labels[LABEL_CA_BUNDLE_SHA256] = "0" * 64
    with pytest.raises(PublicationResourceError, match="CA bundle digest mismatch"):
        cluster.validate_existing(resources)
