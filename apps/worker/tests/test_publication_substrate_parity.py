"""Substrate parity tests comparing KubernetesPublicationCluster and DockerPublicationCluster.

Every test is parametrized across both substrates (``kubernetes`` and
``docker``) using lightweight in-memory control-plane fakes so the full
six-method ``PublicationCluster`` contract and builder negative controls stay
aligned between Kubernetes Jobs and local Docker containers (ADR 0314).

Tests in this module:

1. ``test_parity_apply_adopt_and_validate_existing`` —
   Verifies idempotent ``apply`` (no duplicate creation on repeat call),
   ``validate_existing`` acceptance of matching resources, ``PublicationScriptMismatch``
   on a tampered script, and ``PublicationResourceError`` on a tampered origin.

2. ``test_parity_observe_missing_running_succeeded_and_failed`` —
   Verifies identical ``PublicationJobObservation`` semantics for missing,
   running, succeeded (commit + adopted revision markers + bearer redaction),
   and failed (bounded redacted error without URL userinfo) states.

3. ``test_parity_rejected_job_quiescent`` —
   Verifies both substrates fail closed on empty UID, wrong UID, and a still
   running workload, and return ``True`` only once terminated with matching UID.

4. ``test_parity_cleanup_credentials_and_cleanup_terminal`` —
   Verifies ``cleanup_credentials`` removes the secret while leaving the
   workload observable, ``cleanup_terminal`` removes the workload so
   ``observe`` reports ``exists=False``, and repeated cleanup is idempotent.

5. ``test_parity_builder_negative_inputs`` —
   Verifies both ``build_publication_resources`` and
   ``build_docker_publication_resources`` fail closed with
   ``PublicationResourceError`` across the shared negative-input corpus.
"""

from __future__ import annotations

import base64
import io
import json
import subprocess
import tarfile
import uuid
from collections.abc import Sequence
from copy import deepcopy
from dataclasses import dataclass
from typing import Any, Literal, cast

import pytest
from curie_worker.publication_docker import (
    LABEL_ORIGIN,
    LABEL_SCRIPT_SHA256,
    DockerPublicationCluster,
    DockerPublicationSettings,
    build_docker_publication_resources,
)
from curie_worker.publication_k8s import (
    KubernetesPublicationCluster,
    PublicationJobSettings,
    build_publication_resources,
)
from curie_worker.publication_loop import PublicationCluster
from curie_worker.publication_spec import (
    MAX_PATCH_BYTES,
    PublicationPayload,
    PublicationResourceError,
    PublicationTransport,
    publication_resource_names,
)
from kubernetes.client import ApiException

PUB_ID = uuid.UUID("aaaaaaaa-1111-4111-8111-111111111111")
REV_ID = uuid.UUID("bbbbbbbb-2222-4222-8222-222222222222")
BASE_SHA = "a" * 40
PRIOR_SHA = BASE_SHA
COMMIT_SHA = "c" * 40
ORIGIN = "https://github.com"
REPO = "acme-corp/acme-bot"
CLONE_URL = f"{ORIGIN}/{REPO}.git"
FAKE_CRED = "Basic dG9rZW46c2VjcmV0"
OWNER_NAME = "curie-publication-owner"
OWNER_UID = "live-owner-uid"
RUNNER_IMAGE = "ghcr.io/curie-eng/curie-runner:dev"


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
        "title": "Parity test change",
        "transport": PublicationTransport(origin=ORIGIN, header_form="authorization_basic"),
        "adoptable_revision_ids": (),
    }
    defaults.update(overrides)
    return PublicationPayload(**defaults)


def _k8s_settings() -> PublicationJobSettings:
    return PublicationJobSettings(
        namespace="curie-publication",
        runner_image=RUNNER_IMAGE,
        image_pull_policy="IfNotPresent",
        image_pull_secrets=(),
        priority_class_name="curie-publication",
        service_account_name="curie-publication",
        owner_name=OWNER_NAME,
        owner_uid=OWNER_UID,
        git_user_name="Curie Publisher",
        git_user_email="curie@example.com",
        cpu_request="100m",
        cpu_limit="1",
        memory_request="256Mi",
        memory_limit="1Gi",
        ephemeral_request="1Gi",
        ephemeral_limit="4Gi",
    )


def _docker_settings() -> DockerPublicationSettings:
    return DockerPublicationSettings(
        runner_image=RUNNER_IMAGE,
        git_user_name="Curie Publisher",
        git_user_email="curie@example.com",
    )


class _FakeK8sCore:
    def __init__(self) -> None:
        self.config_maps: dict[str, dict[str, Any]] = {
            OWNER_NAME: {"metadata": {"name": OWNER_NAME, "uid": OWNER_UID}}
        }
        self.secrets: dict[str, dict[str, Any]] = {}
        self.pods: dict[str, dict[str, Any]] = {}
        self.pod_logs: dict[str, str] = {}

    def read_namespaced_config_map(self, name: str, namespace: str) -> dict[str, Any]:
        if name not in self.config_maps:
            raise ApiException(status=404)
        return deepcopy(self.config_maps[name])

    def read_namespaced_secret(self, name: str, namespace: str) -> dict[str, Any]:
        if name not in self.secrets:
            raise ApiException(status=404)
        return deepcopy(self.secrets[name])

    def create_namespaced_config_map(self, namespace: str, body: dict[str, Any]) -> None:
        val = deepcopy(body)
        val["metadata"]["uid"] = f"cm-uid-{body['metadata']['name']}"
        self.config_maps[body["metadata"]["name"]] = val

    def create_namespaced_secret(self, namespace: str, body: dict[str, Any]) -> None:
        val = deepcopy(body)
        val["metadata"]["uid"] = f"sec-uid-{body['metadata']['name']}"
        val["data"] = {
            k: base64.b64encode(v.encode()).decode() for k, v in val.pop("stringData").items()
        }
        self.secrets[body["metadata"]["name"]] = val

    def delete_namespaced_config_map(self, name: str, namespace: str, **_kw: Any) -> None:
        if name not in self.config_maps:
            raise ApiException(status=404)
        del self.config_maps[name]

    def delete_namespaced_secret(self, name: str, namespace: str, **_kw: Any) -> None:
        if name not in self.secrets:
            raise ApiException(status=404)
        del self.secrets[name]

    def list_namespaced_pod(
        self, namespace: str, *, label_selector: str | None = None
    ) -> dict[str, Any]:
        items = list(self.pods.values())
        if label_selector and label_selector.startswith("job-name="):
            want = label_selector.split("=", 1)[1]
            items = [
                p
                for p in items
                if (p.get("metadata", {}).get("labels") or {}).get("job-name") == want
            ]
        return {"metadata": {}, "items": deepcopy(items)}

    def read_namespaced_pod_log(self, name: str, namespace: str, **_kw: Any) -> bytes:
        if name not in self.pod_logs:
            raise ApiException(status=404)
        return self.pod_logs[name].encode("utf-8")


class _FakeK8sBatch:
    def __init__(self, core: _FakeK8sCore) -> None:
        self._core = core
        self.jobs: dict[str, dict[str, Any]] = {}
        self.create_count = 0

    def read_namespaced_job(self, name: str, namespace: str) -> dict[str, Any]:
        if name not in self.jobs:
            raise ApiException(status=404)
        return deepcopy(self.jobs[name])

    def create_namespaced_job(self, namespace: str, body: dict[str, Any]) -> None:
        self.create_count += 1
        name = body["metadata"]["name"]
        uid = f"job-uid-{name}"
        val = deepcopy(body)
        val["metadata"]["uid"] = uid
        val["status"] = {"active": 1, "succeeded": 0, "failed": 0, "conditions": []}
        self.jobs[name] = val
        pod_name = f"{name}-pod0"
        self._core.pods[pod_name] = {
            "metadata": {
                "name": pod_name,
                "labels": {"job-name": name},
                "ownerReferences": [{"kind": "Job", "name": name, "uid": uid}],
            },
            "spec": {"containers": [{"name": "publisher"}]},
            "status": {
                "phase": "Running",
                "containerStatuses": [{"name": "publisher", "state": {"running": {}}}],
            },
        }
        self._core.pod_logs[pod_name] = ""

    def delete_namespaced_job(self, name: str, namespace: str, **_kw: Any) -> None:
        if name not in self.jobs:
            raise ApiException(status=404)
        del self.jobs[name]
        self._core.pods.pop(f"{name}-pod0", None)


class _FakeDocker:
    def __init__(self) -> None:
        self.containers: dict[str, dict[str, Any]] = {}
        self.volumes: dict[str, dict[str, bytes]] = {}
        self.logs: dict[str, tuple[bytes, bytes]] = {}
        self.create_count = 0

    def __call__(
        self, args: Sequence[str], stdin_bytes: bytes | None = None
    ) -> subprocess.CompletedProcess[bytes]:
        cmd = list(args)
        sub = cmd[0]
        if sub == "volume":
            vol = cmd[-1]
            if cmd[1] == "inspect":
                if vol not in self.volumes:
                    return subprocess.CompletedProcess(cmd, 1, b"", b"No such volume\n")
                return subprocess.CompletedProcess(
                    cmd, 0, json.dumps([{"Name": vol}]).encode(), b""
                )
            if cmd[1] == "create":
                self.volumes.setdefault(vol, {})
                return subprocess.CompletedProcess(cmd, 0, f"{vol}\n".encode(), b"")
            if cmd[1] == "rm":
                if vol not in self.volumes:
                    return subprocess.CompletedProcess(cmd, 1, b"", b"No such volume\n")
                if any(vol in {f"{c}-cred", f"{c}-pub"} for c in self.containers):
                    return subprocess.CompletedProcess(cmd, 1, b"", b"volume is in use\n")
                del self.volumes[vol]
                return subprocess.CompletedProcess(cmd, 0, f"{vol}\n".encode(), b"")
        if sub == "run":
            vol = cmd[cmd.index("--mount") + 1].split("src=", 1)[1].split(",", 1)[0]
            if stdin_bytes is None:
                if vol in self.volumes:
                    self.volumes[vol].pop("credential", None)
                return subprocess.CompletedProcess(cmd, 0, b"", b"")
            files: dict[str, bytes] = {}
            with tarfile.open(fileobj=io.BytesIO(stdin_bytes), mode="r:*") as archive:
                for member in archive.getmembers():
                    f = archive.extractfile(member)
                    assert f is not None
                    files[member.name] = f.read()
            self.volumes[vol] = files
            return subprocess.CompletedProcess(cmd, 0, b"", b"")
        if sub == "inspect":
            name = cmd[1]
            if name not in self.containers:
                return subprocess.CompletedProcess(cmd, 1, b"", b"No such container\n")
            return subprocess.CompletedProcess(
                cmd, 0, json.dumps([self.containers[name]]).encode(), b""
            )
        if sub == "create":
            self.create_count += 1
            name = cmd[cmd.index("--name") + 1]
            labels: dict[str, str] = {}
            env: list[str] = []
            for idx, tok in enumerate(cmd):
                if tok == "--label":
                    k, v = cmd[idx + 1].split("=", 1)
                    labels[k] = v
                elif tok == "-e":
                    env.append(cmd[idx + 1])
            self.containers[name] = {
                "Id": f"cid-{name}",
                "Name": f"/{name}",
                "Config": {"Image": cmd[-3], "Labels": labels, "Env": env},
                "State": {"Status": "created", "Running": False, "ExitCode": 0},
            }
            return subprocess.CompletedProcess(cmd, 0, f"cid-{name}\n".encode(), b"")
        if sub == "start":
            name = cmd[1].removeprefix("cid-")
            self.containers[name]["State"] = {"Status": "running", "Running": True, "ExitCode": 0}
            return subprocess.CompletedProcess(cmd, 0, f"{name}\n".encode(), b"")
        if sub == "logs":
            out, err = self.logs.get(cmd[-1], (b"", b""))
            return subprocess.CompletedProcess(cmd, 0, out, err)
        if sub == "rm":
            name = cmd[-1]
            if name not in self.containers:
                return subprocess.CompletedProcess(cmd, 1, b"", b"No such container\n")
            del self.containers[name]
            return subprocess.CompletedProcess(cmd, 0, f"{name}\n".encode(), b"")
        return subprocess.CompletedProcess(cmd, 1, b"", f"unexpected: {cmd}".encode())


@dataclass
class _Harness:
    substrate: Literal["kubernetes", "docker"]
    cluster: PublicationCluster
    build: Any
    create_count: Any
    tamper_script: Any
    tamper_origin: Any
    set_terminal: Any
    credential_present: Any


def _make_harness(substrate: Literal["kubernetes", "docker"]) -> _Harness:
    if substrate == "kubernetes":
        cluster = object.__new__(KubernetesPublicationCluster)
        cluster.namespace = "curie-publication"
        core = _FakeK8sCore()
        batch = _FakeK8sBatch(core)
        cluster._core = cast(Any, core)
        cluster._batch = cast(Any, batch)
        settings = _k8s_settings()

        def build(payload: PublicationPayload, *, credential: str = FAKE_CRED) -> Any:
            return build_publication_resources(payload, credential=credential, settings=settings)

        def tamper_script(job_name: str) -> None:
            core.config_maps[job_name]["data"]["publish.sh"] = "#!/bin/bash\necho tampered\n"

        def tamper_origin(job_name: str) -> None:
            for item in batch.jobs[job_name]["spec"]["template"]["spec"]["containers"][0]["env"]:
                if item["name"] == "CODE_HOST_ORIGIN":
                    item["value"] = "https://evil.example.com"

        def set_terminal(job_name: str, *, exit_code: int, logs: str) -> None:
            succeeded = 1 if exit_code == 0 else 0
            failed = 0 if exit_code == 0 else 1
            cond_type = "Complete" if exit_code == 0 else "Failed"
            batch.jobs[job_name]["status"] = {
                "active": 0,
                "succeeded": succeeded,
                "failed": failed,
                "conditions": [{"type": cond_type, "status": "True", "reason": cond_type}],
            }
            pod_name = f"{job_name}-pod0"
            core.pods[pod_name]["status"] = {
                "phase": "Succeeded" if exit_code == 0 else "Failed",
                "containerStatuses": [
                    {
                        "name": "publisher",
                        "state": {"terminated": {"exitCode": exit_code, "reason": cond_type}},
                    }
                ],
            }
            core.pod_logs[pod_name] = logs

        return _Harness(
            substrate="kubernetes",
            cluster=cluster,
            build=build,
            create_count=lambda: batch.create_count,
            tamper_script=tamper_script,
            tamper_origin=tamper_origin,
            set_terminal=set_terminal,
            credential_present=lambda job_name: job_name in core.secrets,
        )

    docker = _FakeDocker()
    settings_d = _docker_settings()
    cluster_d = DockerPublicationCluster(settings_d, docker=docker)

    def build_d(payload: PublicationPayload, *, credential: str = FAKE_CRED) -> Any:
        return cluster_d.build_resources(payload, credential=credential)

    def tamper_script_d(job_name: str) -> None:
        docker.containers[job_name]["Config"]["Labels"][LABEL_SCRIPT_SHA256] = "0" * 64

    def tamper_origin_d(job_name: str) -> None:
        docker.containers[job_name]["Config"]["Labels"][LABEL_ORIGIN] = "https://evil.example.com"

    def set_terminal_d(job_name: str, *, exit_code: int, logs: str) -> None:
        docker.containers[job_name]["State"] = {
            "Status": "exited",
            "Running": False,
            "ExitCode": exit_code,
        }
        docker.logs[job_name] = (logs.encode("utf-8"), b"")

    return _Harness(
        substrate="docker",
        cluster=cluster_d,
        build=build_d,
        create_count=lambda: docker.create_count,
        tamper_script=tamper_script_d,
        tamper_origin=tamper_origin_d,
        set_terminal=set_terminal_d,
        credential_present=lambda job_name: (
            "credential" in docker.volumes.get(f"{job_name}-cred", {})
        ),
    )


@pytest.mark.parametrize("substrate", ["kubernetes", "docker"])
def test_parity_apply_adopt_and_validate_existing(
    substrate: Literal["kubernetes", "docker"],
) -> None:
    """Both substrates adopt idempotently and reject tampered scripts or origins."""
    h = _make_harness(substrate)
    resources = h.build(_payload())

    h.cluster.apply(resources)
    assert h.create_count() == 1
    h.cluster.apply(resources)
    assert h.create_count() == 1
    h.cluster.validate_existing(resources)

    h.tamper_script(resources.names.job)
    with pytest.raises(PublicationResourceError):
        h.cluster.validate_existing(resources)

    h2 = _make_harness(substrate)
    res2 = h2.build(_payload())
    h2.cluster.apply(res2)
    h2.tamper_origin(res2.names.job)
    with pytest.raises(PublicationResourceError):
        h2.cluster.validate_existing(res2)


@pytest.mark.parametrize("substrate", ["kubernetes", "docker"])
def test_parity_observe_missing_running_succeeded_and_failed(
    substrate: Literal["kubernetes", "docker"],
) -> None:
    """Both substrates produce identical observe phases, markers, and redacted errors."""
    h = _make_harness(substrate)
    resources = h.build(_payload())
    job_name = resources.names.job

    missing = h.cluster.observe(job_name)
    assert not isinstance(missing, type(None))
    assert missing.exists is False  # type: ignore[union-attr]
    assert missing.phase == "pending"  # type: ignore[union-attr]

    h.cluster.apply(resources)
    running = h.cluster.observe(job_name)
    assert running.exists is True  # type: ignore[union-attr]
    assert running.phase == "running"  # type: ignore[union-attr]
    assert running.transport == PublicationTransport(ORIGIN, "authorization_basic")  # type: ignore[union-attr]
    assert running.job_uid  # type: ignore[union-attr]

    h.set_terminal(
        job_name,
        exit_code=0,
        logs=(
            f"CURIE_ADOPTED_REVISION={REV_ID}\n"
            f"CURIE_COMMIT_SHA={COMMIT_SHA}\n"
            "Authorization: Bearer topsecret\n"
        ),
    )
    succeeded = h.cluster.observe(job_name)
    assert succeeded.phase == "succeeded"  # type: ignore[union-attr]
    assert succeeded.commit_sha == COMMIT_SHA  # type: ignore[union-attr]
    assert succeeded.adopted_revision_id == REV_ID  # type: ignore[union-attr]
    assert "topsecret" not in succeeded.logs  # type: ignore[union-attr]
    assert "[REDACTED]" in succeeded.logs  # type: ignore[union-attr]

    h.set_terminal(
        job_name,
        exit_code=128,
        logs="fatal: https://x-access-token:ghp_secret@github.com/acme-corp/acme-bot.git failed\n",
    )
    failed = h.cluster.observe(job_name)
    assert failed.phase == "failed"  # type: ignore[union-attr]
    assert failed.error is not None  # type: ignore[union-attr]
    assert "ghp_secret" not in failed.error  # type: ignore[union-attr]
    assert "[REDACTED]" in failed.error  # type: ignore[union-attr]


@pytest.mark.parametrize("substrate", ["kubernetes", "docker"])
def test_parity_rejected_job_quiescent(substrate: Literal["kubernetes", "docker"]) -> None:
    """Both substrates fail closed until the exact workload UID has terminated."""
    h = _make_harness(substrate)
    resources = h.build(_payload())
    job_name = resources.names.job
    h.cluster.apply(resources)
    obs = h.cluster.observe(job_name)
    uid = obs.job_uid or ""  # type: ignore[union-attr]

    assert h.cluster.rejected_job_quiescent(job_name, "") is False
    assert h.cluster.rejected_job_quiescent(job_name, "wrong-uid") is False
    assert h.cluster.rejected_job_quiescent(job_name, uid) is False

    h.set_terminal(job_name, exit_code=1, logs="push failed\n")
    assert h.cluster.rejected_job_quiescent(job_name, uid) is True


@pytest.mark.parametrize("substrate", ["kubernetes", "docker"])
def test_parity_cleanup_credentials_and_cleanup_terminal(
    substrate: Literal["kubernetes", "docker"],
) -> None:
    """Both substrates scrub credentials first, then remove workloads idempotently."""
    h = _make_harness(substrate)
    resources = h.build(_payload())
    names = publication_resource_names(PUB_ID)
    h.cluster.apply(resources)
    assert h.credential_present(names.job) is True

    h.cluster.cleanup_credentials(names)
    assert h.credential_present(names.job) is False
    assert h.cluster.observe(names.job).exists is True  # type: ignore[union-attr]

    h.cluster.cleanup_terminal(names)
    assert h.cluster.observe(names.job).exists is False  # type: ignore[union-attr]

    # Idempotent repeat cleanup.
    h.cluster.cleanup_credentials(names)
    h.cluster.cleanup_terminal(names)


@pytest.mark.parametrize(
    ("payload_overrides", "credential"),
    [
        (
            {"transport": PublicationTransport("http://github.com", "authorization_basic")},
            FAKE_CRED,
        ),
        ({"patch": b""}, FAKE_CRED),
        ({"patch": b"x" * (MAX_PATCH_BYTES + 1)}, FAKE_CRED),
        ({}, ""),
        ({"branch": "main"}, FAKE_CRED),
        ({"clean_clone_url": "https://user:pass@github.com/acme-corp/acme-bot.git"}, FAKE_CRED),
    ],
)
def test_parity_builder_negative_inputs(
    payload_overrides: dict[str, Any], credential: str
) -> None:
    """Both K8s and Docker builders fail closed on the exact same negative-input corpus."""
    payload = _payload(**payload_overrides)
    with pytest.raises(PublicationResourceError):
        build_publication_resources(payload, credential=credential, settings=_k8s_settings())
    with pytest.raises(PublicationResourceError):
        build_docker_publication_resources(payload, _docker_settings(), credential=credential)
