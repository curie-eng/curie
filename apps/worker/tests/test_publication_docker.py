"""Unit and negative-path tests for DockerPublicationCluster (ADR 0314)."""

from __future__ import annotations

import json
import stat
import subprocess
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from curie_worker.publication_docker import (
    LABEL_HEADER_FORM,
    LABEL_JOB,
    LABEL_ORIGIN,
    LABEL_SCRIPT_SHA256,
    DockerPublicationCluster,
    DockerPublicationSettings,
    build_docker_publication_resources,
)
from curie_worker.publication_spec import (
    MAX_PATCH_BYTES,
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


def _settings(tmp_path: Path, **overrides: Any) -> DockerPublicationSettings:
    defaults: dict[str, Any] = {
        "runner_image": "ghcr.io/curie-eng/curie-runner:dev",
        "git_user_name": "Curie Bot",
        "git_user_email": "curie@example.com",
        "staging_root": tmp_path / "pub",
    }
    defaults.update(overrides)
    return DockerPublicationSettings(**defaults)


class FakeDocker:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.containers: dict[str, dict[str, Any]] = {}
        self.logs: dict[str, tuple[str, str]] = {}

    def __call__(self, args: Sequence[str]) -> subprocess.CompletedProcess[str]:
        cmd = list(args)
        self.calls.append(cmd)
        sub = cmd[0]
        if sub == "inspect":
            name = cmd[1]
            if name not in self.containers:
                return subprocess.CompletedProcess(
                    cmd, 1, "", f"Error: No such container: {name}\n"
                )
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps([self.containers[name]]), ""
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
            self.containers[name] = {
                "Id": f"cid-{name}",
                "Name": f"/{name}",
                "Config": {"Image": image, "Labels": labels, "Env": env},
                "State": {"Status": "created", "Running": False, "ExitCode": 0},
            }
            return subprocess.CompletedProcess(cmd, 0, f"cid-{name}\n", "")
        if sub == "start":
            name = cmd[1]
            if name not in self.containers:
                return subprocess.CompletedProcess(cmd, 1, "", f"No such container: {name}")
            self.containers[name]["State"] = {"Status": "running", "Running": True, "ExitCode": 0}
            return subprocess.CompletedProcess(cmd, 0, f"{name}\n", "")
        if sub == "logs":
            name = cmd[-1]
            out, err = self.logs.get(name, ("", ""))
            return subprocess.CompletedProcess(cmd, 0, out, err)
        if sub == "rm":
            name = cmd[-1]
            if name not in self.containers:
                return subprocess.CompletedProcess(cmd, 1, "", f"No such container: {name}")
            del self.containers[name]
            return subprocess.CompletedProcess(cmd, 0, f"{name}\n", "")
        return subprocess.CompletedProcess(cmd, 1, "", f"unexpected docker command: {cmd}")


def test_build_resources_and_apply_keep_secrets_out_of_env_argv_and_labels(tmp_path: Path) -> None:
    docker = FakeDocker()
    settings = _settings(tmp_path)
    resources = build_docker_publication_resources(
        _payload(), settings, credential=FAKE_CRED
    )
    cluster = DockerPublicationCluster(settings.staging_root, docker=docker)

    cluster.apply(resources)

    # Secrets live only in mode-0600 mounted files.
    cred_path = resources.staging_dir / "credential"
    patch_path = resources.staging_dir / "publication" / "changes.patch"
    script_path = resources.staging_dir / "publication" / "publish.sh"
    assert cred_path.read_text() == FAKE_CRED
    assert stat.S_IMODE(cred_path.stat().st_mode) == 0o600
    assert stat.S_IMODE(patch_path.stat().st_mode) == 0o600
    assert stat.S_IMODE(script_path.stat().st_mode) == 0o700

    create_call = next(c for c in docker.calls if c[0] == "create")
    joined = " ".join(create_call)
    assert FAKE_CRED not in joined
    assert "dG9rZW46c2VjcmV0" not in joined
    assert "diff --git" not in joined
    assert "readonly" in joined

    # Idempotent adoption on second apply.
    cluster.apply(resources)
    assert sum(1 for c in docker.calls if c[0] == "create") == 1


def test_build_resources_rejects_bad_inputs(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    with pytest.raises(PublicationResourceError, match="clean HTTPS"):
        build_docker_publication_resources(
            _payload(transport=PublicationTransport("http://github.com", "authorization_basic")),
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


def test_validate_existing_detects_script_and_env_mismatches(tmp_path: Path) -> None:
    docker = FakeDocker()
    settings = _settings(tmp_path)
    resources = build_docker_publication_resources(_payload(), settings, credential=FAKE_CRED)
    cluster = DockerPublicationCluster(settings.staging_root, docker=docker)
    cluster.apply(resources)

    cluster.validate_existing(resources)

    # Script digest mismatch raises PublicationScriptMismatch.
    labels = docker.containers[resources.container_name]["Config"]["Labels"]
    labels[LABEL_SCRIPT_SHA256] = "deadbeef"
    with pytest.raises(PublicationScriptMismatch):
        cluster.validate_existing(resources)

    # Restore script digest, tamper with origin label.
    docker.containers[resources.container_name]["Config"]["Labels"][LABEL_SCRIPT_SHA256] = (
        resources.script_sha256
    )
    docker.containers[resources.container_name]["Config"]["Labels"][LABEL_ORIGIN] = (
        "https://evil.example.com"
    )
    with pytest.raises(PublicationResourceError, match="origin label mismatch"):
        cluster.validate_existing(resources)

    # Restore origin, verify header form mismatch.
    docker.containers[resources.container_name]["Config"]["Labels"][LABEL_ORIGIN] = ORIGIN
    docker.containers[resources.container_name]["Config"]["Labels"][LABEL_HEADER_FORM] = (
        "private_token"
    )
    with pytest.raises(PublicationResourceError, match="header form label mismatch"):
        cluster.validate_existing(resources)

    # Verify job label check.
    docker.containers[resources.container_name]["Config"]["Labels"][LABEL_HEADER_FORM] = (
        "authorization_basic"
    )
    docker.containers[resources.container_name]["Config"]["Labels"][LABEL_JOB] = "other"
    with pytest.raises(PublicationResourceError, match="job label mismatch"):
        cluster.validate_existing(resources)


def test_observe_states_redaction_and_marker_parsing(tmp_path: Path) -> None:
    docker = FakeDocker()
    settings = _settings(tmp_path)
    resources = build_docker_publication_resources(_payload(), settings, credential=FAKE_CRED)
    cluster = DockerPublicationCluster(settings.staging_root, docker=docker)

    # Missing container.
    missing = cluster.observe(resources.container_name)
    assert missing.exists is False
    assert missing.phase == "pending"

    cluster.apply(resources)
    running = cluster.observe(resources.container_name)
    assert running.phase == "running"
    assert running.transport == PublicationTransport(ORIGIN, "authorization_basic")
    assert running.job_uid == f"cid-{resources.container_name}"

    # Succeeded with commit + adopted revision markers and redacted secret.
    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 0,
    }
    docker.logs[resources.container_name] = (
        f"CURIE_ADOPTED_REVISION={REV_ID}\nCURIE_COMMIT_SHA={COMMIT_SHA}\n",
        "Authorization: Bearer topsecret\n",
    )
    succeeded = cluster.observe(resources.container_name)
    assert succeeded.phase == "succeeded"
    assert succeeded.commit_sha == COMMIT_SHA
    assert succeeded.adopted_revision_id == REV_ID
    assert "topsecret" not in succeeded.logs
    assert "[REDACTED]" in succeeded.logs

    # Failed container includes bounded redacted error.
    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 128,
    }
    docker.logs[resources.container_name] = (
        "",
        "fatal: https://x-access-token:ghp_secret@github.com/acme-corp/acme-bot.git failed\n",
    )
    failed = cluster.observe(resources.container_name)
    assert failed.phase == "failed"
    assert failed.error is not None
    assert "exit code 128" in failed.error
    assert "ghp_secret" not in failed.error
    assert "[REDACTED]" in failed.error


def test_rejected_job_quiescent_and_cleanup(tmp_path: Path) -> None:
    docker = FakeDocker()
    settings = _settings(tmp_path)
    resources = build_docker_publication_resources(_payload(), settings, credential=FAKE_CRED)
    cluster = DockerPublicationCluster(settings.staging_root, docker=docker)
    cluster.apply(resources)

    uid = f"cid-{resources.container_name}"
    assert cluster.rejected_job_quiescent(resources.container_name, "") is False
    assert cluster.rejected_job_quiescent(resources.container_name, "wrong-uid") is False
    assert cluster.rejected_job_quiescent(resources.container_name, uid) is False  # still running

    docker.containers[resources.container_name]["State"] = {
        "Status": "exited",
        "Running": False,
        "ExitCode": 1,
    }
    assert cluster.rejected_job_quiescent(resources.container_name, uid) is True

    names = publication_resource_names(PUB_ID)
    cluster.cleanup_credentials(names)
    assert not (resources.staging_dir / "credential").exists()
    assert (resources.staging_dir / "publication" / "changes.patch").exists()

    cluster.cleanup_terminal(names)
    assert resources.container_name not in docker.containers
    assert not resources.staging_dir.exists()

    # Cleanup is idempotent when already gone.
    cluster.cleanup_credentials(names)
    cluster.cleanup_terminal(names)
