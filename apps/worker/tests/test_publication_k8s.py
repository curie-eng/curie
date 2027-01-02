"""Secret-free deterministic Kubernetes publication resources."""

from __future__ import annotations

import base64
import hashlib
import importlib
import json
import os
import re
import shutil
import subprocess
import uuid
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from kubernetes.client import (
    ApiClient,
    ApiException,
    V1Job,
    V1JobCondition,
    V1JobStatus,
    V1ObjectMeta,
)

PUBLICATION_ID = uuid.UUID("22222222-2222-4222-8222-222222222222")
WRITE_CREDENTIAL = "publication-write-credential-value"
ORIGIN = "https://github.com"
CLEAN_URL = f"{ORIGIN}/acme-corp/acme-bot.git"
GITLAB_ORIGIN = "https://gitlab.example.com/forge"
GITLAB_REPO = "group/sub/acme-bot"
GITLAB_URL = f"{GITLAB_ORIGIN}/{GITLAB_REPO}.git"
REVISION_ID = uuid.UUID("44444444-4444-4444-8444-444444444444")
LINEAGE_BRANCH = "curie/thread-lineage-example"
PRIOR_HEAD = "b" * 40
REVISION_HEAD = "d" * 40
CA_REF = "/etc/curie/code-host-trust/ca.crt"
BASIC_TEST_CREDENTIAL = "Basic " + base64.b64encode(b"x-access-token:local-test-token").decode()


@pytest.fixture
def publication_k8s() -> Any:
    return importlib.import_module("curie_worker.publication_k8s")


def _settings(module: Any) -> Any:
    return module.PublicationJobSettings(
        namespace="curie",
        runner_image="ghcr.io/curie-eng/curie-runner:v0.7.0",
        image_pull_policy="IfNotPresent",
        image_pull_secrets=("registry-creds",),
        priority_class_name="curie-platform-critical",
        service_account_name="curie-publication",
        owner_name="curie-publication-owner",
        git_user_name="Curie Publisher",
        git_user_email="publisher@example.com",
        cpu_request="100m",
        cpu_limit="1",
        memory_request="256Mi",
        memory_limit="1Gi",
        ephemeral_request="1Gi",
        ephemeral_limit="4Gi",
    )


def _transport(
    module: Any,
    *,
    origin: str = ORIGIN,
    header_form: str = "authorization_basic",
    ca_bundle_ref: str | None = None,
) -> Any:
    return module.PublicationTransport(
        origin=origin, header_form=header_form, ca_bundle_ref=ca_bundle_ref
    )


def _payload(module: Any, patch: bytes = b"diff --git a/a b/a\n") -> Any:
    return module.PublicationPayload(
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        repo_full_name="acme-corp/acme-bot",
        clean_clone_url=CLEAN_URL,
        base_branch="main",
        base_sha="a" * 40,
        expected_prior_head="a" * 40,
        expected_remote_head=None,
        patch=patch,
        branch=LINEAGE_BRANCH,
        title="Update repository",
        transport=_transport(module),
        adoptable_revision_ids=(),
    )


def _gitlab_payload(module: Any, header_form: str = "private_token") -> Any:
    return replace(
        _payload(module),
        repo_full_name=GITLAB_REPO,
        clean_clone_url=GITLAB_URL,
        transport=_transport(module, origin=GITLAB_ORIGIN, header_form=header_form),
    )


def _resources(module: Any, patch: bytes = b"diff --git a/a b/a\n") -> Any:
    return module.build_publication_resources(
        _payload(module, patch),
        credential=WRITE_CREDENTIAL,
        settings=_settings(module),
    )


def _build(module: Any, payload: Any, settings: Any | None = None) -> Any:
    return module.build_publication_resources(
        payload,
        credential=WRITE_CREDENTIAL,
        settings=settings or _settings(module),
    )


CA_PEM = "-----BEGIN CERTIFICATE-----\nMIIBfixtureonly\n-----END CERTIFICATE-----\n"


def _ca_settings(module: Any, directory: Path) -> Any:
    """Settings whose worker-mounted codeHostTrust bundle holds ``CA_PEM``."""

    bundle = directory / "worker-code-host-trust.crt"
    bundle.write_text(CA_PEM, encoding="utf-8")
    return replace(_settings(module), ca_bundle_path=str(bundle))


def _container(resources: Any) -> dict[str, Any]:
    container: dict[str, Any] = resources.job["spec"]["template"]["spec"]["containers"][0]
    return container


def _job_env(resources: Any) -> dict[str, str]:
    return {item["name"]: item["value"] for item in _container(resources)["env"]}


def _lineage_resources(module: Any) -> Any:
    payload = replace(
        _payload(module),
        revision_number=2,
        base_sha=PRIOR_HEAD,
        expected_prior_head=PRIOR_HEAD,
        expected_remote_head=PRIOR_HEAD,
    )
    return _build(module, payload)


def test_branch_prefix_mismatch_exits_before_any_git_call(
    publication_k8s: Any,
    tmp_path: Path,
) -> None:
    payload = replace(
        _payload(publication_k8s),
        branch="factory/publication-abc",
        branch_prefix="factory/",
    )
    resources = _build(publication_k8s, payload)
    script = tmp_path / "publish.sh"
    script.write_text(resources.config_map["data"]["publish.sh"])
    completed = subprocess.run(
        ["bash", str(script)],
        env={**os.environ, **_job_env(resources), "BRANCH": "curie/publication-abc"},
        text=True,
        capture_output=True,
        check=False,
    )
    assert completed.returncode == 1
    assert "required prefix" in completed.stderr


def test_a_cleared_prefix_still_accepts_the_stored_platform_branch(
    publication_k8s: Any,
) -> None:
    payload = replace(
        _payload(publication_k8s),
        branch="factory/publication-abc",
        branch_prefix=None,
    )
    resources = _build(publication_k8s, payload)
    assert _job_env(resources)["BRANCH"] == "factory/publication-abc"
    assert _job_env(resources)["PUBLICATION_BRANCH_PREFIX"] == ""

    unsafe = replace(_payload(publication_k8s), branch="release/v1", branch_prefix=None)
    with pytest.raises(publication_k8s.PublicationResourceError, match="lineage branch"):
        _build(publication_k8s, unsafe)


def test_900000_raw_patch_bytes_fit_binary_data_and_900001_is_refused(
    publication_k8s: Any,
) -> None:
    patch = b"x" * 900_000
    resources = _resources(publication_k8s, patch)
    encoded = resources.config_map["binaryData"]["changes.patch"]

    assert base64.b64decode(encoded) == patch
    assert len(base64.b64decode(encoded)) == 900_000
    with pytest.raises(publication_k8s.PublicationResourceError, match="900000"):
        _resources(publication_k8s, b"x" * 900_001)


def test_an_empty_patch_builds_no_job(publication_k8s: Any) -> None:
    with pytest.raises(publication_k8s.PublicationResourceError, match="non-empty patch"):
        _resources(publication_k8s, b"")


@pytest.mark.parametrize(
    "base_sha",
    ["abc", "A" * 40, "g" * 40, "a" * 65, "a" * 39, "a" * 40 + ";touch /tmp/x"],
)
def test_publication_base_sha_is_revalidated_before_entering_job_argv(
    publication_k8s: Any,
    base_sha: str,
) -> None:
    invalid = replace(_payload(publication_k8s), base_sha=base_sha)

    with pytest.raises(publication_k8s.PublicationResourceError, match="base SHA"):
        _build(publication_k8s, invalid)


def test_publication_resource_names_and_stored_lineage_branch_are_deterministic(
    publication_k8s: Any,
) -> None:
    first = _resources(publication_k8s)
    second = _resources(publication_k8s)

    assert first.names == second.names
    assert first.job == second.job
    assert first.config_map == second.config_map
    assert first.secret["metadata"]["name"] == first.names.secret
    assert _job_env(first)["BRANCH"] == LINEAGE_BRANCH


@pytest.mark.parametrize(
    ("old_image", "new_image"),
    [
        ("registry.example.com/curie-runner:A", "registry.example.com/curie-runner:B"),
        (
            "registry.example.com/curie-runner:A",
            "registry.example.com/curie-runner@sha256:" + "b" * 64,
        ),
        (
            "registry.example.com:5000/curie-runner@sha256:" + "a" * 64,
            "registry.example.com:5000/curie-runner:B",
        ),
        ("registry.example.com/curie-runner", "registry.example.com/curie-runner:B"),
    ],
)
def test_same_repository_runner_tags_and_digests_are_adoptable(
    publication_k8s: Any, old_image: str, new_image: str
) -> None:
    old = _build(
        publication_k8s,
        _payload(publication_k8s),
        replace(_settings(publication_k8s), runner_image=old_image),
    )
    new = _build(
        publication_k8s,
        _payload(publication_k8s),
        replace(_settings(publication_k8s), runner_image=new_image),
    )

    assert _container(old)["image"] == old_image
    assert _container(new)["image"] == new_image
    for kind, expected, observed in (
        ("Job", new.job, old.job),
        ("ConfigMap", new.config_map, old.config_map),
        ("Secret", new.secret, old.secret),
    ):
        publication_k8s.validate_adopted_resource(
            kind, expected, observed, compare_secret_value=False
        )


@pytest.mark.parametrize(
    "image",
    [
        "registry.example.com/other-runner:B",
        "other.example.com/curie-runner:B",
        "registry.example.com/curie-runner-extra:B",
        "registry.example.com:5000/curie-runner:B",
    ],
)
def test_a_different_runner_repository_cannot_be_adopted(publication_k8s: Any, image: str) -> None:
    resources = _build(
        publication_k8s,
        _payload(publication_k8s),
        replace(_settings(publication_k8s), runner_image="registry.example.com/curie-runner:B"),
    )
    observed = deepcopy(resources.job)
    observed["spec"]["template"]["spec"]["containers"][0]["image"] = image

    with pytest.raises(publication_k8s.PublicationResourceError):
        publication_k8s.validate_adopted_resource("Job", resources.job, observed)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("spec", "activeDeadlineSeconds"), 301),
        (("spec", "template", "spec", "serviceAccountName"), "another-account"),
        (("spec", "template", "spec", "restartPolicy"), "OnFailure"),
        (("spec", "template", "spec", "containers", 0, "command"), ["/bin/true"]),
        (("spec", "template", "spec", "containers", 0, "env", 0, "value"), "foreign-value"),
        (("spec", "template", "spec", "containers", 0, "resources", "limits", "cpu"), "2"),
        (("spec", "template", "spec", "containers", 0, "imagePullPolicy"), "Always"),
    ],
)
def test_runner_version_tolerance_preserves_every_other_job_field(
    publication_k8s: Any, path: tuple[str | int, ...], value: Any
) -> None:
    old = _build(
        publication_k8s,
        _payload(publication_k8s),
        replace(_settings(publication_k8s), runner_image="registry.example.com/curie-runner:A"),
    )
    expected = _build(
        publication_k8s,
        _payload(publication_k8s),
        replace(_settings(publication_k8s), runner_image="registry.example.com/curie-runner:B"),
    )
    observed = deepcopy(old.job)
    parent = observed
    for key in path[:-1]:
        parent = parent[key]
    parent[path[-1]] = value

    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", expected.job, observed)


def test_built_job_is_bounded_secret_free_and_outside_sandbox_selectors(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)
    job = resources.job
    pod = job["spec"]["template"]
    pod_spec = pod["spec"]
    container = pod_spec["containers"][0]
    serialized_public = json.dumps({"job": job, "config_map": resources.config_map}, sort_keys=True)

    assert job["spec"]["backoffLimit"] == 0
    assert job["spec"]["activeDeadlineSeconds"] == 300
    assert pod_spec["restartPolicy"] == "Never"
    assert pod_spec["serviceAccountName"] == "curie-publication"
    assert pod_spec["automountServiceAccountToken"] is False
    assert pod_spec["priorityClassName"] == "curie-platform-critical"
    assert pod_spec["imagePullSecrets"] == [{"name": "registry-creds"}]
    assert container["image"] == "ghcr.io/curie-eng/curie-runner:v0.7.0"
    assert container["command"] == ["/bin/bash", "/publication/publish.sh"]
    env_by_name = {item["name"]: item["value"] for item in container["env"]}
    assert {
        ("GIT_TIMEOUT_SECONDS", "60"),
        ("CODE_HOST_ORIGIN", ORIGIN),
        ("CODE_HOST_HEADER_FORM", "authorization_basic"),
        ("CLEAN_CLONE_URL", CLEAN_URL),
    } <= set(env_by_name.items())
    assert not [name for name in env_by_name if name.startswith(("GITHUB_", "PR_"))]
    assert container["resources"] == {
        "requests": {"cpu": "100m", "memory": "256Mi", "ephemeral-storage": "1Gi"},
        "limits": {"cpu": "1", "memory": "1Gi", "ephemeral-storage": "4Gi"},
    }
    assert pod["metadata"]["labels"].get("curietech.ai/component") == "publication"
    assert pod["metadata"]["labels"].get("sandbox.agent-sandbox.io/runner") is None
    assert WRITE_CREDENTIAL not in serialized_public
    assert "secretKeyRef" not in json.dumps(container.get("env", []))
    assert resources.secret["stringData"]["credential"] == WRITE_CREDENTIAL


def test_publish_script_only_pushes_and_calls_no_code_host_api(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)
    script = resources.config_map["data"]["publish.sh"]
    serialized_job = json.dumps(resources.job)

    assert "GIT_ASKPASS" in script
    assert "/credentials/credential" in script
    assert 'git_with_timeout clone "$CLEAN_CLONE_URL"' in script
    assert 'git_with_timeout remote set-url origin "$CLEAN_CLONE_URL"' in script
    assert (
        'git_with_timeout -c user.name="$GIT_USER_NAME" '
        '-c user.email="$GIT_USER_EMAIL" commit' in script
    )
    assert "git_with_timeout apply --check" in script
    assert "git_with_timeout push" in script
    assert (
        'timeout --signal=TERM "${GIT_TIMEOUT_SECONDS}s" git -c http.followRedirects=false \\\n'
        '    -c include.path=/tmp/curie-git-auth.config "$@"' in script
    )
    # No REST client, no forge URL, no pull request marker: the API owns all of it.
    for forbidden in (
        "urllib",
        "http.client",
        "api.github.com",
        "GITHUB_",
        "CURIE_PR_",
        "/pulls",
        "set -x",
    ):
        assert forbidden not in script, forbidden
    assert re.search(r"(^|[\s;|(])gh\s", script) is None, "no gh CLI"
    assert "redact" in script.lower()
    assert WRITE_CREDENTIAL not in script
    assert WRITE_CREDENTIAL not in serialized_job


def test_lineage_revision_job_marks_one_commit_and_uses_exact_head_occupancy_cas(
    publication_k8s: Any,
) -> None:
    """Revision two may advance only the stored head of the stable lineage branch."""

    resources = _lineage_resources(publication_k8s)
    script = resources.config_map["data"]["publish.sh"]
    env = _job_env(resources)

    assert env["BRANCH"] == LINEAGE_BRANCH
    assert env["EXPECTED_PRIOR_HEAD"] == PRIOR_HEAD
    assert env["EXPECTED_REMOTE_HEAD"] == PRIOR_HEAD
    assert env["REVISION_ID"] == str(REVISION_ID)
    assert "Curie-Revision: $REVISION_ID" in script
    assert "--force-with-lease=refs/heads/$BRANCH:$EXPECTED_REMOTE_HEAD" in script
    assert "git push --force " not in script
    assert f"publication-{PUBLICATION_ID.hex}" not in LINEAGE_BRANCH
    # The recovery adoption proof (#5429) is a function defined before the head
    # check; the ordinary path is ordered after it.
    head_check = script.index('git_with_timeout ls-remote origin "refs/heads/$BRANCH"')
    apply = script.index(
        'git_with_timeout apply --whitespace=nowarn --binary "$patch_path"', head_check
    )
    commit = script.index("commit \\\n", head_check)
    push = script.index("git_with_timeout push")
    success = script.index('echo "CURIE_COMMIT_SHA=$commit_sha"')
    assert head_check < apply < commit < push < success
    assert script.index("git_with_timeout push") > head_check
    assert script.rstrip().endswith('echo "CURIE_COMMIT_SHA=$commit_sha"')


def test_lineage_job_refuses_every_remote_head_except_the_expected_one(
    publication_k8s: Any,
) -> None:
    script = _lineage_resources(publication_k8s).config_map["data"]["publish.sh"]

    assert "ls-remote" in script
    assert '"$remote_head" != "$EXPECTED_REMOTE_HEAD"' in script
    assert "publication branch head conflict" in script
    assert "force-with-lease=refs/heads/$BRANCH:$EXPECTED_REMOTE_HEAD" in script


def test_lineage_revision_payload_rejects_checkout_and_expected_head_disagreement(
    publication_k8s: Any,
) -> None:
    payload = replace(
        _payload(publication_k8s),
        revision_number=2,
        base_sha="c" * 40,
        expected_prior_head=PRIOR_HEAD,
        expected_remote_head=PRIOR_HEAD,
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="expected prior head"):
        _build(publication_k8s, payload)


def test_publish_job_refuses_redirects_for_git(
    publication_k8s: Any,
) -> None:
    """The credential-bearing transport may not follow an attacker-controlled redirect."""

    script = _resources(publication_k8s).config_map["data"]["publish.sh"]

    assert "git -c http.followRedirects=false" in script
    # Every git call goes through the wrapper, so none can skip the flag.
    git_calls = [
        line.strip()
        for line in script.splitlines()
        if not line.strip().startswith("#")
        and (line.strip().startswith("git ") or " git " in f" {line.strip()}")
    ]
    assert git_calls, "the script must call git"
    for line in git_calls:
        assert line.startswith(("git_with_timeout", "timeout --signal=TERM")), line


# Transport: origin, header form, CA bundle (ADR 0197).


@pytest.mark.parametrize(
    ("clone_url", "repo"),
    [
        pytest.param("https://gitlab.example.com/acme-corp/acme-bot.git", None, id="other-host"),
        pytest.param("http://github.com/acme-corp/acme-bot.git", None, id="plain-http"),
        pytest.param(
            "https://x-access-token:tok@github.com/acme-corp/acme-bot.git",
            None,
            id="userinfo",
        ),
        pytest.param("https://github.com/acme-corp/acme-bot", None, id="no-dot-git"),
        pytest.param("https://github.com.evil.example/acme-corp/acme-bot.git", None, id="suffix"),
        pytest.param(CLEAN_URL, "acme-corp/../acme-bot", id="dot-dot-repo"),
    ],
)
def test_builder_refuses_a_clone_url_outside_the_origin(
    publication_k8s: Any, clone_url: str, repo: str | None
) -> None:
    payload = replace(_payload(publication_k8s), clean_clone_url=clone_url)
    if repo is not None:
        payload = replace(payload, repo_full_name=repo)

    with pytest.raises(publication_k8s.PublicationResourceError, match="clone URL|repository path"):
        _build(publication_k8s, payload)


@pytest.mark.parametrize(
    "origin",
    [
        "http://github.com",
        "https://github.com/",
        "https://user:pw@github.com",
        "https://github.com?x=1",
        "https://",
    ],
)
def test_builder_refuses_an_unclean_origin(publication_k8s: Any, origin: str) -> None:
    payload = replace(
        _payload(publication_k8s),
        clean_clone_url=f"{origin}/acme-corp/acme-bot.git",
        transport=_transport(publication_k8s, origin=origin),
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="origin"):
        _build(publication_k8s, payload)


def test_builder_refuses_an_unknown_header_form(publication_k8s: Any) -> None:
    payload = replace(
        _payload(publication_k8s),
        transport=_transport(publication_k8s, header_form="cookie"),
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="header form"):
        _build(publication_k8s, payload)


def test_script_refuses_a_clone_url_outside_the_origin_before_reading_the_credential(
    publication_k8s: Any, tmp_path: Path
) -> None:
    resources = _build(publication_k8s, _gitlab_payload(publication_k8s))
    script = tmp_path / "publish.sh"
    script.write_text(resources.config_map["data"]["publish.sh"])
    missing_credential = tmp_path / "never-read"

    completed = subprocess.run(
        ["/bin/bash", str(script)],
        env={
            **os.environ,
            **_job_env(resources),
            # A same-prefix host must not pass as "under" the origin.
            "CLEAN_CLONE_URL": "https://gitlab.example.com/forgery/group/acme-bot.git",
            "CURIE_CREDENTIAL_PATH": str(missing_credential),
            "CURIE_WORK_DIR": str(tmp_path / "work"),
        },
        text=True,
        capture_output=True,
        check=False,
    )

    assert completed.returncode == 1
    assert "not under the code host origin" in completed.stderr
    assert not (tmp_path / "work").exists()


def test_a_non_github_origin_with_a_nested_repository_path_builds(
    publication_k8s: Any,
) -> None:
    resources = _build(publication_k8s, _gitlab_payload(publication_k8s))
    env = _job_env(resources)

    assert env["CODE_HOST_ORIGIN"] == GITLAB_ORIGIN
    assert env["CODE_HOST_HEADER_FORM"] == "private_token"
    assert env["CLEAN_CLONE_URL"] == GITLAB_URL
    assert env["REPO_FULL_NAME"] == GITLAB_REPO
    assert "github" not in json.dumps(resources.job).lower()


def test_a_ca_bundle_mounts_from_the_jobs_own_configmap_and_points_every_client_at_it(
    publication_k8s: Any,
    tmp_path: Path,
) -> None:
    payload = replace(
        _payload(publication_k8s),
        transport=_transport(publication_k8s, ca_bundle_ref=CA_REF),
    )
    resources = _build(publication_k8s, payload, _ca_settings(publication_k8s, tmp_path))
    pod_spec = resources.job["spec"]["template"]["spec"]
    container = _container(resources)
    env = _job_env(resources)

    # The Job runs in the publication namespace, so the PEM travels in the
    # per-publication ConfigMap the worker creates there, never a reference
    # to the release namespace's codeHostTrust ConfigMap.
    assert resources.config_map["data"]["code-host-ca.pem"] == CA_PEM
    trust_volumes = [v for v in pod_spec["volumes"] if v["name"] == "code-host-trust"]
    assert trust_volumes == [
        {
            "name": "code-host-trust",
            "configMap": {
                "name": resources.names.config_map,
                "items": [{"key": "code-host-ca.pem", "path": "ca.crt"}],
            },
        }
    ]
    # Every object the pod references is one this publication owns.
    referenced = {v["configMap"]["name"] for v in pod_spec["volumes"] if "configMap" in v} | {
        v["secret"]["secretName"] for v in pod_spec["volumes"] if "secret" in v
    }
    assert referenced == {resources.names.config_map, resources.names.secret}
    assert {
        resources.config_map["metadata"]["namespace"],
        resources.secret["metadata"]["namespace"],
        resources.job["metadata"]["namespace"],
    } == {"curie"}
    trust_mounts = [m for m in container["volumeMounts"] if m["name"] == "code-host-trust"]
    assert trust_mounts == [
        {
            "name": "code-host-trust",
            "mountPath": "/etc/curie/code-host-trust",
            "readOnly": True,
        }
    ]
    for name in ("CURIE_REPO_CA_BUNDLE", "GIT_SSL_CAINFO", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE"):
        assert env[name] == CA_REF, name
    # The bundle is public trust material, never the credential's Secret.
    assert "secret" not in trust_volumes[0]


def test_no_ca_bundle_adds_no_volume_mount_or_trust_env(
    publication_k8s: Any, tmp_path: Path
) -> None:
    # A mounted worker bundle alone does not mount anything; the credential's ref does.
    for settings in (_settings(publication_k8s), _ca_settings(publication_k8s, tmp_path)):
        resources = _build(publication_k8s, _payload(publication_k8s), settings)
        pod_spec = resources.job["spec"]["template"]["spec"]
        container = _container(resources)
        env = _job_env(resources)

        assert [v["name"] for v in pod_spec["volumes"]] == [
            "publication",
            "credentials",
            "work",
            "tmp",
        ]
        assert [m["name"] for m in container["volumeMounts"]] == [
            "publication",
            "credentials",
            "work",
            "tmp",
        ]
        for name in (
            "CURIE_REPO_CA_BUNDLE",
            "GIT_SSL_CAINFO",
            "SSL_CERT_FILE",
            "REQUESTS_CA_BUNDLE",
        ):
            assert name not in env, name
        assert "code-host-ca.pem" not in resources.config_map["data"]
    # The two builds are identical, so the operator setting cannot drift a running Job.
    plain = _build(publication_k8s, _payload(publication_k8s))
    with_bundle = _build(
        publication_k8s, _payload(publication_k8s), _ca_settings(publication_k8s, tmp_path)
    )
    assert plain.job == with_bundle.job
    assert plain.config_map == with_bundle.config_map


def test_a_liveness_publication_with_no_ca_builds_when_the_bundle_path_is_missing(
    publication_k8s: Any, tmp_path: Path
) -> None:
    # A public-trust credential never reads the worker's bundle, so a stale
    # or absent path cannot block it.
    settings = replace(_settings(publication_k8s), ca_bundle_path=str(tmp_path / "absent.crt"))
    resources = _build(publication_k8s, _payload(publication_k8s), settings)
    assert "code-host-ca.pem" not in resources.config_map["data"]


def test_a_ca_bundle_ref_without_a_worker_bundle_is_refused(publication_k8s: Any) -> None:
    payload = replace(
        _payload(publication_k8s),
        transport=_transport(publication_k8s, ca_bundle_ref=CA_REF),
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="no codeHostTrust"):
        _build(publication_k8s, payload)


@pytest.mark.parametrize(
    "content",
    [None, b"", b"   \n", b"not a certificate\n", b"\xff\xfe-----BEGIN CERTIFICATE-----"],
)
def test_a_ca_bundle_ref_with_an_unusable_worker_bundle_is_refused(
    publication_k8s: Any, tmp_path: Path, content: bytes | None
) -> None:
    bundle = tmp_path / "worker-code-host-trust.crt"
    if content is not None:
        bundle.write_bytes(content)
    payload = replace(
        _payload(publication_k8s),
        transport=_transport(publication_k8s, ca_bundle_ref=CA_REF),
    )
    settings = replace(_settings(publication_k8s), ca_bundle_path=str(bundle))

    with pytest.raises(publication_k8s.PublicationResourceError, match="CA bundle") as raised:
        _build(publication_k8s, payload, settings)
    # The refusal names the path, never the bundle's bytes.
    assert str(bundle) in str(raised.value)
    assert "not a certificate" not in str(raised.value)


def test_a_ca_bundle_that_overflows_the_configmap_is_refused(
    publication_k8s: Any, tmp_path: Path
) -> None:
    bundle = tmp_path / "worker-code-host-trust.crt"
    bundle.write_text(CA_PEM * 4_000, encoding="utf-8")
    payload = replace(
        _payload(publication_k8s, b"x" * publication_k8s.MAX_PATCH_BYTES),
        transport=_transport(publication_k8s, ca_bundle_ref=CA_REF),
    )
    settings = replace(_settings(publication_k8s), ca_bundle_path=str(bundle))

    with pytest.raises(publication_k8s.PublicationResourceError, match="ConfigMap size"):
        _build(publication_k8s, payload, settings)


@pytest.mark.parametrize(
    "ref",
    [
        "relative/ca.crt",
        "/ca.crt",
        "/etc/curie/../ca.crt",
        "/etc/curie/trust/",
        "/tmp/trust/ca.crt",
        "/credentials/ca.crt",
        "/publication/ca.crt",
        "/work/ca.crt",
    ],
)
def test_a_ca_bundle_ref_that_cannot_be_mounted_safely_is_refused(
    publication_k8s: Any, ref: str, tmp_path: Path
) -> None:
    payload = replace(
        _payload(publication_k8s),
        transport=_transport(publication_k8s, ca_bundle_ref=ref),
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="CA bundle"):
        _build(publication_k8s, payload, _ca_settings(publication_k8s, tmp_path))


@pytest.mark.parametrize(
    ("origin", "header_form", "ca_bundle_ref"),
    [
        (ORIGIN, "authorization_basic", None),
        (GITLAB_ORIGIN, "private_token", None),
        (GITLAB_ORIGIN, "authorization_bearer", CA_REF),
    ],
)
def test_job_transport_round_trips_what_the_builder_wrote(
    publication_k8s: Any,
    origin: str,
    header_form: str,
    ca_bundle_ref: str | None,
    tmp_path: Path,
) -> None:
    transport = _transport(
        publication_k8s, origin=origin, header_form=header_form, ca_bundle_ref=ca_bundle_ref
    )
    repo = "acme-corp/acme-bot" if origin == ORIGIN else GITLAB_REPO
    payload = replace(
        _payload(publication_k8s),
        repo_full_name=repo,
        clean_clone_url=f"{origin}/{repo}.git",
        transport=transport,
    )
    resources = _build(publication_k8s, payload, _ca_settings(publication_k8s, tmp_path))

    assert publication_k8s.job_transport(resources.job) == transport
    # The real client hands back a V1Job model, not a dict.
    model = ApiClient().deserialize(json.dumps(resources.job), "V1Job", "application/json")
    assert isinstance(model, V1Job)
    assert publication_k8s.job_transport(model) == transport
    # The rebuilt resources match the adopted Job exactly.
    rebuilt = _build(
        publication_k8s,
        replace(payload, transport=publication_k8s.job_transport(model)),
        _ca_settings(publication_k8s, tmp_path),
    )
    publication_k8s.validate_adopted_resource("Job", rebuilt.job, model)


def test_job_transport_is_none_when_the_job_names_no_valid_transport(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)

    no_origin = deepcopy(resources.job)
    container = no_origin["spec"]["template"]["spec"]["containers"][0]
    container["env"] = [e for e in container["env"] if e["name"] != "CODE_HOST_ORIGIN"]
    assert publication_k8s.job_transport(no_origin) is None

    unknown_form = deepcopy(resources.job)
    for item in unknown_form["spec"]["template"]["spec"]["containers"][0]["env"]:
        if item["name"] == "CODE_HOST_HEADER_FORM":
            item["value"] = "cookie"
    assert publication_k8s.job_transport(unknown_form) is None

    two_containers = deepcopy(resources.job)
    pod_spec = two_containers["spec"]["template"]["spec"]
    pod_spec["containers"].append(deepcopy(pod_spec["containers"][0]))
    assert publication_k8s.job_transport(two_containers) is None


def test_an_adopted_job_with_an_altered_transport_fails_the_contract(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)
    altered = deepcopy(resources.job)
    for item in altered["spec"]["template"]["spec"]["containers"][0]["env"]:
        if item["name"] == "CODE_HOST_ORIGIN":
            item["value"] = "https://evil.example"

    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, altered)

    bearer = _build(
        publication_k8s,
        replace(
            _payload(publication_k8s),
            transport=_transport(publication_k8s, header_form="authorization_bearer"),
        ),
    )
    annotation = "curietech.ai/publication-contract-sha256"
    assert (
        bearer.job["metadata"]["annotations"][annotation]
        != resources.job["metadata"]["annotations"][annotation]
    )
    with pytest.raises(publication_k8s.PublicationResourceError, match="metadata contract"):
        publication_k8s.validate_adopted_resource(
            "ConfigMap", bearer.config_map, resources.config_map
        )


# Executing the generated script against local bare repositories.


def _git() -> str:
    git = shutil.which("git")
    assert git is not None
    return git


def _seed_remote(tmp_path: Path) -> tuple[Path, str]:
    git = _git()
    remote = tmp_path / "remote.git"
    seed = tmp_path / "seed"
    subprocess.run([git, "init", "--bare", str(remote)], check=True, capture_output=True)
    subprocess.run([git, "init", "-b", "main", str(seed)], check=True, capture_output=True)
    subprocess.run([git, "-C", str(seed), "config", "user.name", "Test Publisher"], check=True)
    subprocess.run(
        [git, "-C", str(seed), "config", "user.email", "publisher@example.com"],
        check=True,
    )
    (seed / "README.md").write_text("base\n")
    subprocess.run([git, "-C", str(seed), "add", "README.md"], check=True)
    subprocess.run([git, "-C", str(seed), "commit", "-m", "Base"], check=True, capture_output=True)
    base_sha = subprocess.run(
        [git, "-C", str(seed), "rev-parse", "HEAD"],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()
    subprocess.run(
        [git, "-C", str(seed), "remote", "add", "origin", remote.resolve().as_uri()],
        check=True,
    )
    subprocess.run(
        [git, "-C", str(seed), "push", "origin", "main"], check=True, capture_output=True
    )
    subprocess.run(
        [git, "--git-dir", str(remote), "symbolic-ref", "HEAD", "refs/heads/main"],
        check=True,
    )
    return remote, base_sha


def _branch_head(remote: Path) -> str:
    return subprocess.run(
        [_git(), "--git-dir", str(remote), "rev-parse", f"refs/heads/{LINEAGE_BRANCH}"],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()


def _run_generated_publish_script(
    tmp_path: Path,
    resources: Any,
    *,
    remote: Path,
    ordinal: str,
    credential: str = BASIC_TEST_CREDENTIAL,
    path_prefix: Path | None = None,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    return _run_publish_script(
        tmp_path,
        script_text=resources.config_map["data"]["publish.sh"],
        patch_bytes=base64.b64decode(resources.config_map["binaryData"]["changes.patch"]),
        job_env=_job_env(resources),
        remote=remote,
        ordinal=ordinal,
        credential=credential,
        path_prefix=path_prefix,
        extra_env=extra_env,
    )


def _run_publish_script(
    tmp_path: Path,
    *,
    script_text: str,
    patch_bytes: bytes,
    job_env: dict[str, str],
    remote: Path,
    ordinal: str,
    credential: str = BASIC_TEST_CREDENTIAL,
    path_prefix: Path | None = None,
    extra_env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    root = tmp_path / f"run-{ordinal}"
    root.mkdir()
    credential_file = root / "credential"
    credential_file.write_text(credential)
    patch = root / "changes.patch"
    patch.write_bytes(patch_bytes)
    # In the pod /tmp is a private emptyDir. Here it is the host's shared /tmp,
    # so each run gets its own directory for the auth files; nothing else changes.
    private_tmp = root / "tmp"
    private_tmp.mkdir()
    assert "/tmp/curie-git-auth.config" in script_text
    script = root / "publish.sh"
    script.write_text(script_text.replace("/tmp/curie-", f"{private_tmp}/curie-"))
    env = job_env
    env = {
        **os.environ,
        **env,
        "CURIE_CREDENTIAL_PATH": str(credential_file),
        "CURIE_PATCH_PATH": str(patch),
        "CURIE_WORK_DIR": str(root / "work"),
        "GIT_ALLOW_PROTOCOL": "file",
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": f"url.{remote.resolve().as_uri()}.insteadOf",
        "GIT_CONFIG_VALUE_0": env["CLEAN_CLONE_URL"],
    }
    if path_prefix is not None:
        env["PATH"] = f"{path_prefix}{os.pathsep}{env['PATH']}"
    if extra_env is not None:
        env.update(extra_env)
    for identity_key in (
        "GIT_AUTHOR_NAME",
        "GIT_AUTHOR_EMAIL",
        "GIT_COMMITTER_NAME",
        "GIT_COMMITTER_EMAIL",
    ):
        env.pop(identity_key, None)
    completed = subprocess.run(
        ["/bin/bash", str(script)],
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    # The EXIT trap leaves no credential material behind, on success or failure.
    assert sorted(path.name for path in private_tmp.iterdir()) == []
    return completed


def _publication_resources_for_commit(
    module: Any,
    *,
    publication_id: uuid.UUID,
    revision_id: uuid.UUID,
    revision_number: int,
    base_sha: str,
    expected_remote_head: str | None,
    patch: bytes,
    transport: Any | None = None,
    repo_full_name: str = "acme-corp/acme-bot",
    adoptable_revision_ids: tuple[uuid.UUID, ...] = (),
) -> Any:
    transport = transport or _transport(module)
    return module.build_publication_resources(
        module.PublicationPayload(
            publication_id=publication_id,
            revision_id=revision_id,
            revision_number=revision_number,
            repo_full_name=repo_full_name,
            clean_clone_url=f"{transport.origin}/{repo_full_name}.git",
            base_branch="main",
            base_sha=base_sha,
            expected_prior_head=base_sha,
            expected_remote_head=expected_remote_head,
            patch=patch,
            branch=LINEAGE_BRANCH,
            title="Update repository",
            transport=transport,
            adoptable_revision_ids=adoptable_revision_ids,
        ),
        credential=BASIC_TEST_CREDENTIAL,
        settings=_settings(module),
    )


_FIRST_PATCH = (
    b"diff --git a/README.md b/README.md\n"
    b"--- a/README.md\n+++ b/README.md\n"
    b"@@ -1 +1,2 @@\n base\n+first\n"
)


def _commit_message(remote: Path, sha: str) -> str:
    return subprocess.run(
        [_git(), "--git-dir", str(remote), "log", "-1", "--format=%B", sha],
        text=True,
        capture_output=True,
        check=True,
    ).stdout


def _repo_git(repository: Path, *args: str) -> str:
    return subprocess.run(
        [_git(), "-C", str(repository), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def _approved_patch(seed: Path) -> bytes:
    (seed / "README.md").write_text("base\napproved\n")
    patch = subprocess.run(
        [_git(), "-C", str(seed), "diff", "--binary", "HEAD"],
        check=True,
        capture_output=True,
    ).stdout
    _repo_git(seed, "restore", "README.md")
    return patch


def _advance_seed(seed: Path, path: str, contents: str) -> str:
    target = seed / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(contents)
    _repo_git(seed, "add", path)
    _repo_git(seed, "commit", "-m", "Advance fixture base")
    _repo_git(seed, "push", "origin", "HEAD:refs/heads/main")
    return _repo_git(seed, "rev-parse", "HEAD")


def _assert_remote_publication(
    remote: Path, *, parent: str, patch: bytes, revision_id: uuid.UUID = REVISION_ID
) -> str:
    head = _branch_head(remote)
    assert _repo_git(remote, "rev-list", "--parents", "-n", "1", head).split() == [head, parent]
    actual_patch = subprocess.run(
        [_git(), "-C", str(remote), "diff", "--binary", parent, head],
        check=True,
        capture_output=True,
    ).stdout
    assert actual_patch == patch
    assert _repo_git(remote, "rev-list", "--count", f"{parent}..{head}") == "1"
    assert _commit_message(remote, head).rstrip("\n").splitlines() == [
        "Update repository",
        "",
        f"Curie-Revision: {revision_id}",
    ]
    return head


def _assert_no_publication(remote: Path, result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode != 0
    assert "CURIE_COMMIT_SHA=" not in result.stdout
    ref = subprocess.run(
        [_git(), "-C", str(remote), "show-ref", "--verify", f"refs/heads/{LINEAGE_BRANCH}"],
        capture_output=True,
        text=True,
    )
    assert ref.returncode == 128 or ref.returncode == 1
    assert ref.stdout == ""


def _conflict_payload(module: Any, tmp_path: Path) -> tuple[Path, Any]:
    remote, lineage_base = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    _repo_git(seed, "switch", "-c", LINEAGE_BRANCH)
    (seed / "README.md").write_text("proposed\n")
    _repo_git(seed, "commit", "-am", "Proposed change")
    _repo_git(seed, "push", "origin", LINEAGE_BRANCH)
    prior = _branch_head(remote)
    _repo_git(seed, "switch", "main")
    target = _advance_seed(seed, "README.md", "target\n")
    patch = _approved_patch(seed)
    payload = replace(
        _payload(module, patch),
        revision_number=2,
        publication_mode="base_conflict_merge",
        expected_remote_head=prior,
        expected_prior_head=prior,
        base_sha=target,
        lineage_base_sha=lineage_base,
    )
    prepare = module.build_publication_resources(
        payload, credential=BASIC_TEST_CREDENTIAL, settings=_settings(module), prepare_merge=True
    )
    prepared = _run_generated_publish_script(tmp_path, prepare, remote=remote, ordinal="prepare")
    assert prepared.returncode == 0, prepared.stderr
    markers = re.findall(r"^CURIE_PREPARED_MERGE_SHA=([0-9a-f]{40,64})$", prepared.stdout, re.M)
    assert len(markers) == 1
    assert _branch_head(remote) == prior
    return remote, replace(payload, expected_merge_sha=markers[0])


def test_conflict_job_publishes_exact_merge_and_adopts_it_after_a_lost_response(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    later = _advance_seed(tmp_path / "seed", "later.txt", "not admitted\n")
    resources = _build(publication_k8s, payload)
    pushed = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="push")
    assert pushed.returncode == 0, pushed.stderr
    head = _branch_head(remote)
    assert _repo_git(remote, "rev-list", "--parents", "-n1", head).split() == [
        head,
        payload.expected_prior_head,
        payload.base_sha,
    ]
    assert _repo_git(
        remote, "diff", "--binary", payload.base_sha, head
    ) == payload.patch.decode().rstrip("\n")
    assert _commit_message(remote, head).splitlines().count(f"Curie-Revision: {REVISION_ID}") == 1
    assert _repo_git(remote, "rev-parse", "refs/heads/main") == later
    updates = _record_pushes(remote)
    retried = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="retry")
    assert retried.returncode == 0, retried.stderr
    assert f"CURIE_COMMIT_SHA={head}" in retried.stdout
    assert updates.read_text() == ""


def test_empty_conflict_patch_is_refused_before_any_push(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    updates = _record_pushes(remote)
    with pytest.raises(publication_k8s.PublicationResourceError, match="non-empty patch"):
        _build(publication_k8s, replace(payload, patch=b""))

    resources = _build(publication_k8s, payload)
    refused = _run_publish_script(
        tmp_path,
        script_text=resources.config_map["data"]["publish.sh"],
        patch_bytes=b"",
        job_env=_job_env(resources),
        remote=remote,
        ordinal="empty",
    )
    assert refused.returncode != 0
    assert "non-empty patch" in refused.stderr
    assert "CURIE_COMMIT_SHA=" not in refused.stdout
    assert _branch_head(remote) == payload.expected_prior_head
    assert updates.read_text() == ""


def test_conflict_push_refuses_a_recorded_sha_that_differs_from_prepare(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    updates = _record_pushes(remote)
    wrong_sha = "f" * 40
    assert wrong_sha != payload.expected_merge_sha
    resources = _build(publication_k8s, replace(payload, expected_merge_sha=wrong_sha))
    result = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="mismatch")
    assert result.returncode != 0
    assert "prepared merge SHA does not match" in result.stderr
    assert _branch_head(remote) == payload.expected_prior_head
    assert updates.read_text() == ""
    with pytest.raises(publication_k8s.PublicationResourceError, match="recorded merge SHA"):
        _build(publication_k8s, replace(payload, expected_merge_sha=None))
    matching = _build(publication_k8s, payload)
    assert _job_env(matching)["EXPECTED_MERGE_SHA"] == payload.expected_merge_sha
    with pytest.raises(publication_k8s.PublicationResourceError, match="contract mismatch"):
        publication_k8s.validate_adopted_resource("Job", matching.job, resources.job)


@pytest.mark.parametrize("interrupt", ["lost_response", "moved_head"])
def test_conflict_push_handles_the_exact_lease_and_an_ambiguous_response(
    publication_k8s: Any, tmp_path: Path, interrupt: str
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    # Intercept the git transport boundary once. All reads, writes and
    # lease checks still run against the bare origin.
    wrapper_dir = tmp_path / "transport"
    wrapper_dir.mkdir()
    wrapper = wrapper_dir / "git"
    wrapper.write_text(
        """#!/bin/bash
set -eu
for arg in "$@"; do
  if [[ "$arg" == push ]]; then
    if [[ "$TEST_INTERRUPT" == moved_head ]]; then
      "$TEST_GIT" -C "$TEST_ORIGIN" update-ref "refs/heads/$BRANCH" "$BASE_SHA"
    else
      "$TEST_GIT" "$@"
      exit 1
    fi
    break
  fi
done
exec "$TEST_GIT" "$@"
"""
    )
    wrapper.chmod(0o755)
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        _build(publication_k8s, payload),
        remote=remote,
        ordinal=interrupt,
        path_prefix=wrapper_dir,
        extra_env={"TEST_GIT": _git(), "TEST_INTERRUPT": interrupt, "TEST_ORIGIN": str(remote)},
    )
    head = _branch_head(remote)
    if interrupt == "lost_response":
        assert result.returncode == 0, result.stderr
        assert f"CURIE_COMMIT_SHA={head}" in result.stdout
        assert updates.read_text().splitlines() == [
            f"{payload.expected_prior_head} {head} refs/heads/{LINEAGE_BRANCH}"
        ]
    else:
        assert result.returncode != 0
        assert "CURIE_COMMIT_SHA=" not in result.stdout
        assert updates.read_text() == ""
        assert head == payload.base_sha


def test_conflict_job_refuses_predecessor_adoption_without_pushing(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    pushed = _run_generated_publish_script(
        tmp_path, _build(publication_k8s, payload), remote=remote, ordinal="predecessor"
    )
    assert pushed.returncode == 0, pushed.stderr
    head = _branch_head(remote)
    updates = _record_pushes(remote)
    successor = replace(
        payload, publication_id=uuid.uuid4(), revision_id=uuid.uuid4(), revision_number=3
    )
    with pytest.raises(publication_k8s.PublicationResourceError, match="cannot adopt predecessor"):
        _build(publication_k8s, replace(successor, adoptable_revision_ids=(payload.revision_id,)))
    refused = _run_generated_publish_script(
        tmp_path, _build(publication_k8s, successor), remote=remote, ordinal="refused"
    )
    assert refused.returncode != 0
    assert "CURIE_COMMIT_SHA=" not in refused.stdout
    assert _branch_head(remote) == head
    assert updates.read_text() == ""


def test_conflict_title_cannot_add_a_revision_marker_before_push(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    title = f"Update repository\n\nCurie-Revision: {payload.revision_id}"
    updates = _record_pushes(remote)
    with pytest.raises(publication_k8s.PublicationResourceError, match="title contains"):
        _build(publication_k8s, replace(payload, title=title))
    refused = _run_generated_publish_script(
        tmp_path,
        _build(publication_k8s, payload),
        remote=remote,
        ordinal="duplicate-marker",
        extra_env={"COMMIT_TITLE": title},
    )
    assert refused.returncode != 0
    assert "exactly one revision marker" in refused.stderr
    assert "CURIE_COMMIT_SHA=" not in refused.stdout
    assert _branch_head(remote) == payload.expected_prior_head
    assert updates.read_text() == ""


@pytest.mark.parametrize(
    "violation", ["foreign_tree", "wrong_parents", "lineage", "rewind", "already_contains"]
)
def test_conflict_job_refuses_unapproved_head_or_ancestry_without_push(
    publication_k8s: Any, tmp_path: Path, violation: str
) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    seed = tmp_path / "seed"
    prior = payload.expected_prior_head
    if violation in {"foreign_tree", "wrong_parents"}:
        parents = (
            [prior, payload.base_sha] if violation == "foreign_tree" else [payload.base_sha, prior]
        )
        foreign = _repo_git(
            seed,
            "commit-tree",
            f"{prior}^{{tree}}",
            "-p",
            parents[0],
            "-p",
            parents[1],
            "-m",
            payload.title,
            "-m",
            f"Curie-Revision: {REVISION_ID}",
        )
        _repo_git(seed, "push", "origin", f"{foreign}:refs/heads/{LINEAGE_BRANCH}")
    elif violation == "lineage":
        payload = replace(payload, lineage_base_sha=prior)
    elif violation == "rewind":
        _repo_git(remote, "update-ref", "refs/heads/main", payload.lineage_base_sha)
    else:
        payload = replace(payload, base_sha=payload.lineage_base_sha)
    original = _branch_head(remote)
    updates = _record_pushes(remote)
    refused = _run_generated_publish_script(
        tmp_path, _build(publication_k8s, payload), remote=remote, ordinal="refused"
    )
    assert refused.returncode != 0
    assert "CURIE_COMMIT_SHA=" not in refused.stdout
    assert _branch_head(remote) == original
    assert updates.read_text() == ""


def test_moved_base_first_publication_pushes_approved_patch_on_current_tip(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    patch = _approved_patch(seed)
    workflow = "name: Fixture\non: workflow_dispatch\njobs: {}\n"
    tip = _advance_seed(seed, ".github/workflows/example.yaml", workflow)

    # #4943: execute the production script without the changing payload constructor
    # so reversing the repair fails on the remote Git objects below.
    result = _run_publish_script(
        tmp_path,
        script_text=publication_k8s._PUBLISH_SCRIPT,
        patch_bytes=patch,
        job_env={
            "REPO_FULL_NAME": "acme-corp/acme-bot",
            "CLEAN_CLONE_URL": CLEAN_URL,
            "CODE_HOST_ORIGIN": ORIGIN,
            "CODE_HOST_HEADER_FORM": "authorization_basic",
            "BASE_SHA": original,
            "BASE_BRANCH": "main",
            "BRANCH": LINEAGE_BRANCH,
            "REVISION_ID": str(REVISION_ID),
            "REVISION_NUMBER": "1",
            "EXPECTED_PRIOR_HEAD": original,
            "EXPECTED_REMOTE_HEAD": "",
            "COMMIT_TITLE": "Update repository",
            "PUBLICATION_BRANCH_PREFIX": "",
            "GIT_USER_NAME": "Curie Publisher",
            "GIT_USER_EMAIL": "publisher@example.com",
            "GIT_TIMEOUT_SECONDS": "60",
        },
        remote=remote,
        ordinal="moved",
        extra_env={"GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull},
    )

    assert result.returncode == 0, result.stderr
    head = _assert_remote_publication(remote, parent=tip, patch=patch)
    assert _repo_git(remote, "show", f"{head}:.github/workflows/example.yaml") == workflow.strip()
    assert _repo_git(remote, "show", f"{head}:README.md") == "base\napproved"
    assert result.stdout.strip().splitlines()[-1] == f"CURIE_COMMIT_SHA={head}"


def test_moved_base_conflict_pushes_nothing_and_names_both_shas(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    patch = _approved_patch(seed)
    tip = _advance_seed(seed, "README.md", "conflicting replacement\n")
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )

    result = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="conflict")

    _assert_no_publication(remote, result)
    assert (
        f"publication_base_moved_conflict: base branch main moved from {original} to {tip}; "
        "approved patch does not apply to the new tip"
    ) in result.stderr
    assert _repo_git(remote, "rev-parse", "refs/heads/main") == tip

    _advance_seed(seed, "README.md", "base\n")
    valid_tip = _advance_seed(seed, "unrelated.txt", "healthy retry\n")
    valid = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="valid")
    assert valid.returncode == 0, valid.stderr
    _assert_remote_publication(remote, parent=valid_tip, patch=patch)


def test_moved_base_unchanged_keeps_original_parent(publication_k8s: Any, tmp_path: Path) -> None:
    remote, original = _seed_remote(tmp_path)
    patch = _approved_patch(tmp_path / "seed")
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )
    result = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="unchanged")
    assert result.returncode == 0, result.stderr
    head = _assert_remote_publication(remote, parent=original, patch=patch)
    assert result.stdout.strip().splitlines()[-1] == f"CURIE_COMMIT_SHA={head}"


def test_moved_base_first_remote_publication_after_failed_revision(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    patch = _approved_patch(seed)
    tip = _advance_seed(seed, "unrelated.txt", "advanced\n")
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=3,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )
    result = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="third")
    assert result.returncode == 0, result.stderr
    _assert_remote_publication(remote, parent=tip, patch=patch)


def test_moved_base_is_fetched_after_constructing_the_approved_commit(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    patch = _approved_patch(seed)
    tip = _advance_seed(seed, "unrelated.txt", "arrived while committing\n")
    _repo_git(remote, "update-ref", "refs/heads/main", original)
    _repo_git(remote, "update-ref", "refs/heads/future-base", tip)
    hooks = tmp_path / "move-hooks"
    hooks.mkdir()
    hook = hooks / "post-commit"
    hook.write_text(
        '#!/bin/sh\nexec git --git-dir="$CURIE_TEST_REMOTE" update-ref refs/heads/main '
        '"$CURIE_TEST_BASE_TIP"\n'
    )
    hook.chmod(0o700)
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="late-move",
        extra_env={
            "GIT_CONFIG_COUNT": "2",
            "GIT_CONFIG_KEY_1": "core.hooksPath",
            "GIT_CONFIG_VALUE_1": str(hooks),
            "CURIE_TEST_REMOTE": str(remote),
            "CURIE_TEST_BASE_TIP": tip,
        },
    )
    assert result.returncode == 0, result.stderr
    assert _repo_git(remote, "rev-parse", "refs/heads/main") == tip
    _assert_remote_publication(remote, parent=tip, patch=patch)


@pytest.mark.parametrize("remote_state", ["exact", "missing", "moved"])
def test_moved_base_revision_keeps_exact_pr_head(
    publication_k8s: Any, tmp_path: Path, remote_state: str
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    first_resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=_FIRST_PATCH,
    )
    first = _run_generated_publish_script(tmp_path, first_resources, remote=remote, ordinal="first")
    assert first.returncode == 0, first.stderr
    prior_head = _branch_head(remote)
    tip = _advance_seed(seed, "unrelated.txt", "base moved\n")
    _repo_git(seed, "fetch", "origin", LINEAGE_BRANCH)
    _repo_git(seed, "checkout", "--detach", prior_head)
    patch = _approved_patch(seed)
    if remote_state == "missing":
        _repo_git(remote, "update-ref", "-d", f"refs/heads/{LINEAGE_BRANCH}")
    elif remote_state == "moved":
        _repo_git(remote, "update-ref", f"refs/heads/{LINEAGE_BRANCH}", tip)
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=2,
        base_sha=prior_head,
        expected_remote_head=prior_head,
        patch=patch,
    )
    result = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="revision")
    if remote_state == "exact":
        assert result.returncode == 0, result.stderr
        head = _assert_remote_publication(remote, parent=prior_head, patch=patch)
        assert _repo_git(remote, "ls-tree", "--name-only", head, "unrelated.txt") == ""
    else:
        assert result.returncode != 0
        assert "publication branch head conflict" in result.stderr
        assert "CURIE_COMMIT_SHA=" not in result.stdout
        if remote_state == "missing":
            _assert_no_publication(remote, result)
        else:
            assert _branch_head(remote) == tip
        _repo_git(remote, "update-ref", f"refs/heads/{LINEAGE_BRANCH}", prior_head)
        valid = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="valid")
        assert valid.returncode == 0, valid.stderr
        _assert_remote_publication(remote, parent=prior_head, patch=patch)


@pytest.mark.parametrize("case", ["unrelated", "rewound", "missing", "empty"])
def test_moved_base_unproved_or_empty_replay_pushes_nothing_and_can_recover(
    publication_k8s: Any, tmp_path: Path, case: str
) -> None:
    remote, root = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    original = _advance_seed(seed, "seed.txt", "approved base\n")
    patch = _approved_patch(seed)
    _repo_git(seed, "push", "origin", f"{original}:refs/heads/approved-base")
    if case == "unrelated":
        _repo_git(seed, "checkout", "--orphan", "unrelated")
        _repo_git(seed, "rm", "-rf", ".")
        (seed / "README.md").write_text("foreign base\n")
        _repo_git(seed, "add", "README.md")
        _repo_git(seed, "commit", "-m", "Unrelated fixture history")
        tip = _repo_git(seed, "rev-parse", "HEAD")
        _repo_git(seed, "push", "--force", "origin", "HEAD:refs/heads/main")
    elif case == "rewound":
        tip = root
        _repo_git(remote, "update-ref", "refs/heads/main", tip)
    elif case == "empty":
        tip = _advance_seed(seed, "README.md", "base\napproved\n")
    else:
        tip = original
        _repo_git(remote, "update-ref", "-d", "refs/heads/main")
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )
    result = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal=case)
    _assert_no_publication(remote, result)
    if case in {"unrelated", "rewound", "empty"}:
        reason = "empty" if case == "empty" else "unrelated"
        assert f"publication_base_moved_{reason}" in result.stderr
        assert original in result.stderr and tip in result.stderr
        assert "publication_base_moved_conflict" not in result.stderr
    _repo_git(seed, "checkout", "--detach", original)
    _repo_git(remote, "update-ref", "refs/heads/main", original)
    valid_tip = _advance_seed(seed, "healthy.txt", "healthy\n")
    valid = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="valid")
    assert valid.returncode == 0, valid.stderr
    _assert_remote_publication(remote, parent=valid_tip, patch=patch)


def test_moved_base_publication_branch_created_before_push_keeps_the_lease(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    patch = _approved_patch(seed)
    tip = _advance_seed(seed, "unrelated.txt", "advanced\n")
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )
    wrapper_dir = tmp_path / "race-wrapper"
    wrapper_dir.mkdir()
    wrapper = wrapper_dir / "git"
    wrapper.write_text(
        """#!/usr/bin/env python3
import os
import subprocess
import sys
from pathlib import Path

real_git = os.environ["CURIE_TEST_REAL_GIT"]
marker = Path(os.environ["CURIE_TEST_RACE_MARKER"])
if "push" in sys.argv[1:] and not marker.exists():
    marker.touch()
    subprocess.run(
        [real_git, "-C", os.environ["CURIE_TEST_REMOTE"], "update-ref",
         os.environ["CURIE_TEST_RACE_REF"], os.environ["CURIE_TEST_RACE_SHA"]],
        check=True,
    )
os.execv(real_git, [real_git, *sys.argv[1:]])
"""
    )
    wrapper.chmod(0o700)
    marker = tmp_path / "race-fired"
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="race",
        path_prefix=wrapper_dir,
        extra_env={
            "CURIE_TEST_REAL_GIT": _git(),
            "CURIE_TEST_REMOTE": str(remote),
            "CURIE_TEST_RACE_REF": f"refs/heads/{LINEAGE_BRANCH}",
            "CURIE_TEST_RACE_SHA": original,
            "CURIE_TEST_RACE_MARKER": str(marker),
        },
    )
    assert marker.is_file()
    assert result.returncode != 0
    assert "CURIE_COMMIT_SHA=" not in result.stdout
    assert _branch_head(remote) == original
    assert _repo_git(remote, "rev-parse", "refs/heads/main") == tip
    _repo_git(remote, "update-ref", "-d", f"refs/heads/{LINEAGE_BRANCH}")
    valid = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="valid")
    assert valid.returncode == 0, valid.stderr
    _assert_remote_publication(remote, parent=tip, patch=patch)


def test_moved_base_replay_git_failure_is_not_reported_as_a_content_conflict(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    patch = _approved_patch(seed)
    tip = _advance_seed(seed, "unrelated.txt", "advanced\n")
    hooks = tmp_path / "git-hooks"
    hooks.mkdir()
    hook = hooks / "prepare-commit-msg"
    hook.write_text(
        '#!/bin/sh\nif test -f "$(git rev-parse --git-path CHERRY_PICK_HEAD)"; then\n'
        '  echo "fixture replay commit refused" >&2\n  exit 1\nfi\n'
    )
    hook.chmod(0o700)
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=original,
        expected_remote_head=None,
        patch=patch,
    )
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="replay-failed",
        extra_env={
            "GIT_CONFIG_COUNT": "2",
            "GIT_CONFIG_KEY_1": "core.hooksPath",
            "GIT_CONFIG_VALUE_1": str(hooks),
        },
    )
    _assert_no_publication(remote, result)
    assert "fixture replay commit refused" in result.stderr
    assert "publication_base_moved_replay_failed" in result.stderr
    assert original in result.stderr and tip in result.stderr
    assert "publication_base_moved_conflict" not in result.stderr
    valid = _run_generated_publish_script(tmp_path, resources, remote=remote, ordinal="valid")
    assert valid.returncode == 0, valid.stderr
    _assert_remote_publication(remote, parent=tip, patch=patch)


def test_generated_publish_script_keeps_one_lineage_and_refuses_lease_race(
    publication_k8s: Any,
    tmp_path: Path,
) -> None:
    git = _git()
    remote, base_sha = _seed_remote(tmp_path)

    first_resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=base_sha,
        expected_remote_head=None,
        patch=_FIRST_PATCH,
    )
    first = _run_generated_publish_script(tmp_path, first_resources, remote=remote, ordinal="one")
    assert first.returncode == 0, first.stderr
    first_head = _branch_head(remote)
    assert first.stdout.strip().splitlines()[-1] == f"CURIE_COMMIT_SHA={first_head}"
    assert "CURIE_PR_" not in first.stdout
    first_parents = subprocess.run(
        [git, "--git-dir", str(remote), "rev-list", "--parents", "-n", "1", first_head],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.split()
    assert first_parents == [first_head, base_sha]
    assert _commit_message(remote, first_head).rstrip("\n") == (
        f"Update repository\n\nCurie-Revision: {REVISION_ID}"
    )
    author = subprocess.run(
        [git, "--git-dir", str(remote), "log", "-1", "--format=%an <%ae>", first_head],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()
    assert author == "Curie Publisher <publisher@example.com>"

    second_revision = uuid.UUID("77777777-7777-4777-8777-777777777777")
    second_resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=uuid.UUID("66666666-6666-4666-8666-666666666666"),
        revision_id=second_revision,
        revision_number=2,
        base_sha=first_head,
        expected_remote_head=first_head,
        patch=(
            b"diff --git a/README.md b/README.md\n"
            b"--- a/README.md\n+++ b/README.md\n"
            b"@@ -1,2 +1,3 @@\n base\n first\n+second\n"
        ),
    )
    second = _run_generated_publish_script(tmp_path, second_resources, remote=remote, ordinal="two")
    assert second.returncode == 0, second.stderr
    second_head = _branch_head(remote)
    assert f"CURIE_COMMIT_SHA={second_head}" in second.stdout
    second_parents = subprocess.run(
        [git, "--git-dir", str(remote), "rev-list", "--parents", "-n", "1", second_head],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.split()
    assert second_parents == [second_head, first_head]
    assert f"Curie-Revision: {second_revision}" in _commit_message(remote, second_head)
    commit_count = subprocess.run(
        [git, "--git-dir", str(remote), "rev-list", "--count", f"{base_sha}..{second_head}"],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()
    assert commit_count == "2"

    contender = tmp_path / "contender"
    subprocess.run(
        [git, "clone", remote.resolve().as_uri(), str(contender)],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [git, "-C", str(contender), "fetch", "origin", LINEAGE_BRANCH],
        check=True,
        capture_output=True,
    )
    subprocess.run(
        [git, "-C", str(contender), "checkout", "--detach", second_head],
        check=True,
        capture_output=True,
    )
    subprocess.run([git, "-C", str(contender), "config", "user.name", "Race Writer"], check=True)
    subprocess.run(
        [git, "-C", str(contender), "config", "user.email", "race@example.com"],
        check=True,
    )
    (contender / "race.txt").write_text("replacement\n")
    subprocess.run([git, "-C", str(contender), "add", "race.txt"], check=True)
    subprocess.run(
        [git, "-C", str(contender), "commit", "-m", "Race"], check=True, capture_output=True
    )
    replacement_head = subprocess.run(
        [git, "-C", str(contender), "rev-parse", "HEAD"],
        text=True,
        capture_output=True,
        check=True,
    ).stdout.strip()
    subprocess.run(
        [
            git,
            "-C",
            str(contender),
            "push",
            "origin",
            f"{replacement_head}:refs/curie-test/race-candidate",
        ],
        check=True,
        capture_output=True,
    )

    wrapper_dir = tmp_path / "git-wrapper"
    wrapper_dir.mkdir()
    wrapper = wrapper_dir / "git"
    wrapper.write_text(
        """#!/usr/bin/env python3
import os
import subprocess
import sys
from pathlib import Path

args = sys.argv[1:]
real_git = os.environ["CURIE_TEST_REAL_GIT"]
marker = Path(os.environ["CURIE_TEST_RACE_MARKER"])
if "push" in args and not marker.exists():
    marker.touch()
    subprocess.run(
        [
            real_git,
            "--git-dir",
            os.environ["CURIE_TEST_REMOTE"],
            "update-ref",
            os.environ["CURIE_TEST_RACE_REF"],
            os.environ["CURIE_TEST_RACE_SHA"],
        ],
        check=True,
    )
os.execv(real_git, [real_git, *args])
"""
    )
    wrapper.chmod(0o700)
    third_resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=uuid.UUID("88888888-8888-4888-8888-888888888888"),
        revision_id=uuid.UUID("99999999-9999-4999-8999-999999999999"),
        revision_number=3,
        base_sha=second_head,
        expected_remote_head=second_head,
        patch=(
            b"diff --git a/README.md b/README.md\n"
            b"--- a/README.md\n+++ b/README.md\n"
            b"@@ -1,3 +1,4 @@\n base\n first\n second\n+third\n"
        ),
    )
    raced = _run_generated_publish_script(
        tmp_path,
        third_resources,
        remote=remote,
        ordinal="race",
        path_prefix=wrapper_dir,
        extra_env={
            "CURIE_TEST_REAL_GIT": git,
            "CURIE_TEST_REMOTE": str(remote),
            "CURIE_TEST_RACE_REF": f"refs/heads/{LINEAGE_BRANCH}",
            "CURIE_TEST_RACE_SHA": replacement_head,
            "CURIE_TEST_RACE_MARKER": str(tmp_path / "race-fired"),
        },
    )
    assert raced.returncode != 0
    assert "CURIE_COMMIT_SHA=" not in raced.stdout
    assert (tmp_path / "race-fired").is_file()
    assert _branch_head(remote) == replacement_head


@pytest.mark.parametrize(
    "expected_is_none",
    [
        pytest.param(True, id="branch-exists-but-expected-absent"),
        pytest.param(False, id="branch-moved-past-expected"),
    ],
)
def test_generated_publish_script_refuses_an_unexpected_remote_head_before_committing(
    publication_k8s: Any, tmp_path: Path, expected_is_none: bool
) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    first = _run_generated_publish_script(
        tmp_path,
        _publication_resources_for_commit(
            publication_k8s,
            publication_id=PUBLICATION_ID,
            revision_id=REVISION_ID,
            revision_number=1,
            base_sha=base_sha,
            expected_remote_head=None,
            patch=_FIRST_PATCH,
        ),
        remote=remote,
        ordinal="one",
    )
    assert first.returncode == 0, first.stderr
    head = _branch_head(remote)

    stale = _publication_resources_for_commit(
        publication_k8s,
        publication_id=uuid.UUID("66666666-6666-4666-8666-666666666666"),
        revision_id=uuid.UUID("77777777-7777-4777-8777-777777777777"),
        revision_number=2,
        base_sha=base_sha,
        expected_remote_head=None if expected_is_none else base_sha,
        patch=_FIRST_PATCH,
    )
    refused = _run_generated_publish_script(tmp_path, stale, remote=remote, ordinal="stale")

    assert refused.returncode == 1
    assert "publication branch head conflict" in refused.stderr
    assert "CURIE_COMMIT_SHA=" not in refused.stdout
    assert _branch_head(remote) == head


# A publication recovery adopts an earlier failed revision's pushed commit only
# with proof (#5429).

_PREDECESSOR_PUBLICATION = uuid.UUID("88888888-8888-4888-8888-888888888888")
_PREDECESSOR_REVISION = uuid.UUID("99999999-9999-4999-8999-999999999999")
_RECOVERY_PUBLICATION = uuid.UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
_RECOVERY_REVISION = uuid.UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
_UNRELATED_REVISION = uuid.UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc")
_OTHER_PATCH = (
    b"diff --git a/README.md b/README.md\n"
    b"--- a/README.md\n+++ b/README.md\n"
    b"@@ -1 +1,2 @@\n base\n+other\n"
)


def _record_pushes(remote: Path) -> Path:
    """Log every ref update the bare remote receives from now on."""

    log = remote.parent / f"{remote.name}.pushes"
    hook = remote / "hooks" / "pre-receive"
    hook.write_text(f"#!/bin/sh\ncat >> '{log}'\n")
    hook.chmod(0o755)
    log.write_text("")
    return log


def _push_predecessor(
    module: Any, tmp_path: Path, remote: Path, base_sha: str, *, patch: bytes = _FIRST_PATCH
) -> str:
    """The predecessor revision's Job pushes; its publication later fails."""

    pushed = _run_generated_publish_script(
        tmp_path,
        _publication_resources_for_commit(
            module,
            publication_id=_PREDECESSOR_PUBLICATION,
            revision_id=_PREDECESSOR_REVISION,
            revision_number=1,
            base_sha=base_sha,
            expected_remote_head=None,
            patch=patch,
        ),
        remote=remote,
        ordinal="predecessor",
    )
    assert pushed.returncode == 0, pushed.stderr
    return _branch_head(remote)


def _run_recovery(
    module: Any,
    tmp_path: Path,
    remote: Path,
    base_sha: str,
    *,
    ordinal: str,
    adoptable: tuple[uuid.UUID, ...] = (_PREDECESSOR_REVISION,),
    patch: bytes = _FIRST_PATCH,
) -> subprocess.CompletedProcess[str]:
    return _run_generated_publish_script(
        tmp_path,
        _publication_resources_for_commit(
            module,
            publication_id=_RECOVERY_PUBLICATION,
            revision_id=_RECOVERY_REVISION,
            revision_number=2,
            base_sha=base_sha,
            expected_remote_head=None,
            patch=patch,
            adoptable_revision_ids=adoptable,
        ),
        remote=remote,
        ordinal=ordinal,
    )


def _assert_adopted(
    result: subprocess.CompletedProcess[str], remote: Path, head: str, pushes: Path
) -> None:
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-2:] == [
        f"CURIE_ADOPTED_REVISION={_PREDECESSOR_REVISION}",
        f"CURIE_COMMIT_SHA={head}",
    ]
    assert _branch_head(remote) == head
    assert pushes.read_text() == ""


def _assert_refused(
    result: subprocess.CompletedProcess[str], remote: Path, head: str, pushes: Path
) -> None:
    assert result.returncode == 1
    assert "publication branch head conflict" in result.stderr
    assert "CURIE_COMMIT_SHA=" not in result.stdout
    assert "CURIE_ADOPTED_REVISION=" not in result.stdout
    assert _branch_head(remote) == head
    assert pushes.read_text() == ""


def test_recovery_job_adopts_a_proven_predecessor_commit_without_pushing(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    head = _push_predecessor(publication_k8s, tmp_path, remote, base_sha)
    pushes = _record_pushes(remote)

    adopted = _run_recovery(publication_k8s, tmp_path, remote, base_sha, ordinal="recovery")

    _assert_adopted(adopted, remote, head, pushes)
    resources = _publication_resources_for_commit(
        publication_k8s,
        publication_id=_RECOVERY_PUBLICATION,
        revision_id=_RECOVERY_REVISION,
        revision_number=2,
        base_sha=base_sha,
        expected_remote_head=None,
        patch=_FIRST_PATCH,
        adoptable_revision_ids=(_PREDECESSOR_REVISION,),
    )
    assert _job_env(resources)["ADOPTABLE_REVISION_IDS"] == str(_PREDECESSOR_REVISION)


def test_recovery_job_adopts_a_predecessor_replayed_onto_a_moved_base(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, original = _seed_remote(tmp_path)
    seed = tmp_path / "seed"
    tip = _advance_seed(seed, "NOTES.md", "moved\n")
    head = _push_predecessor(publication_k8s, tmp_path, remote, original)
    assert _repo_git(remote, "rev-list", "--parents", "-n", "1", head).split() == [head, tip]
    pushes = _record_pushes(remote)

    adopted = _run_recovery(publication_k8s, tmp_path, remote, original, ordinal="recovery")

    _assert_adopted(adopted, remote, head, pushes)


def test_ordinary_publication_still_refuses_a_matching_predecessor_commit(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    head = _push_predecessor(publication_k8s, tmp_path, remote, base_sha)
    pushes = _record_pushes(remote)

    refused = _run_recovery(
        publication_k8s, tmp_path, remote, base_sha, ordinal="ordinary", adoptable=()
    )
    _assert_refused(refused, remote, head, pushes)
    # Liveness: the same Job with the predecessor adoptable adopts it.
    _assert_adopted(
        _run_recovery(publication_k8s, tmp_path, remote, base_sha, ordinal="control"),
        remote,
        head,
        pushes,
    )


def test_recovery_job_refuses_a_marker_outside_its_adoptable_set(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    head = _push_predecessor(publication_k8s, tmp_path, remote, base_sha)
    pushes = _record_pushes(remote)

    refused = _run_recovery(
        publication_k8s,
        tmp_path,
        remote,
        base_sha,
        ordinal="outside",
        adoptable=(_UNRELATED_REVISION,),
    )
    _assert_refused(refused, remote, head, pushes)
    _assert_adopted(
        _run_recovery(publication_k8s, tmp_path, remote, base_sha, ordinal="control"),
        remote,
        head,
        pushes,
    )


def test_recovery_job_refuses_a_predecessor_commit_with_a_different_tree(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    head = _push_predecessor(publication_k8s, tmp_path, remote, base_sha)
    pushes = _record_pushes(remote)

    refused = _run_recovery(
        publication_k8s, tmp_path, remote, base_sha, ordinal="tree", patch=_OTHER_PATCH
    )
    _assert_refused(refused, remote, head, pushes)
    _assert_adopted(
        _run_recovery(publication_k8s, tmp_path, remote, base_sha, ordinal="control"),
        remote,
        head,
        pushes,
    )


def test_recovery_job_refuses_a_marked_merge_commit(publication_k8s: Any, tmp_path: Path) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    head = _push_predecessor(publication_k8s, tmp_path, remote, base_sha)
    seed = tmp_path / "seed"
    side = _advance_seed(seed, "SIDE.md", "side\n")
    # The predecessor's exact tree and marked message, on two parents.
    merge = _repo_git(
        remote,
        # The bare origin has no configured identity of its own.
        "-c",
        "user.name=Predecessor",
        "-c",
        "user.email=predecessor@example.com",
        "commit-tree",
        f"{head}^{{tree}}",
        "-p",
        base_sha,
        "-p",
        side,
        "-m",
        _commit_message(remote, head).rstrip("\n"),
    )
    _repo_git(remote, "update-ref", f"refs/heads/{LINEAGE_BRANCH}", merge)
    pushes = _record_pushes(remote)

    refused = _run_recovery(publication_k8s, tmp_path, remote, base_sha, ordinal="merge")
    _assert_refused(refused, remote, merge, pushes)
    # Liveness: the single-parent commit with the same tree and marker adopts.
    _repo_git(remote, "update-ref", f"refs/heads/{LINEAGE_BRANCH}", head)
    _assert_adopted(
        _run_recovery(publication_k8s, tmp_path, remote, base_sha, ordinal="control"),
        remote,
        head,
        pushes,
    )


_AUTH_CAPTURE_WRAPPER = """#!/usr/bin/env python3
import os
import shutil
import subprocess
import sys
from pathlib import Path

args = sys.argv[1:]
real_git = os.environ["CURIE_TEST_REAL_GIT"]
capture = Path(os.environ["CURIE_TEST_CAPTURE"])
if "clone" in args and not capture.exists():
    capture.mkdir()
    include = next(a.split("=", 1)[1] for a in args if a.startswith("include.path="))
    shutil.copy(include, capture / "auth.config")
    (capture / "argv").write_text("\\n".join(args))
    origin = os.environ["CODE_HOST_ORIGIN"]
    for prompt, name in (
        (f"Username for '{origin}': ", "askpass-user"),
        (f"Password for '{origin}': ", "askpass-pass"),
    ):
        answer = subprocess.run(
            [os.environ["GIT_ASKPASS"], prompt], capture_output=True, text=True, check=True
        )
        (capture / name).write_text(answer.stdout)
os.execv(real_git, [real_git, *args])
"""


def _run_with_auth_capture(
    module: Any, tmp_path: Path, *, header_form: str, credential: str
) -> tuple[subprocess.CompletedProcess[str], Path, Path]:
    remote, base_sha = _seed_remote(tmp_path)
    wrapper_dir = tmp_path / "git-wrapper"
    wrapper_dir.mkdir()
    (wrapper_dir / "git").write_text(_AUTH_CAPTURE_WRAPPER)
    (wrapper_dir / "git").chmod(0o700)
    capture = tmp_path / "capture"
    resources = _publication_resources_for_commit(
        module,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=base_sha,
        expected_remote_head=None,
        patch=_FIRST_PATCH,
        transport=_transport(module, origin=GITLAB_ORIGIN, header_form=header_form),
        repo_full_name=GITLAB_REPO,
    )
    completed = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="auth",
        credential=credential,
        path_prefix=wrapper_dir,
        extra_env={"CURIE_TEST_REAL_GIT": _git(), "CURIE_TEST_CAPTURE": str(capture)},
    )
    return completed, capture, remote


def _url_matched_header(config: Path, url: str) -> str | None:
    """What git itself would send for ``url`` from the generated include file."""

    found = subprocess.run(
        [_git(), "config", "--file", str(config), "--get-urlmatch", "http.extraHeader", url],
        text=True,
        capture_output=True,
        check=False,
    )
    return found.stdout.strip() if found.returncode == 0 else None


def test_basic_header_form_answers_askpass_and_writes_no_header(
    publication_k8s: Any, tmp_path: Path
) -> None:
    completed, capture, remote = _run_with_auth_capture(
        publication_k8s,
        tmp_path,
        header_form="authorization_basic",
        credential=BASIC_TEST_CREDENTIAL + "\n",
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip().endswith(f"CURIE_COMMIT_SHA={_branch_head(remote)}")
    assert (capture / "askpass-user").read_text() == "x-access-token"
    assert (capture / "askpass-pass").read_text() == "local-test-token"
    assert (capture / "auth.config").read_text() == ""
    argv = (capture / "argv").read_text().splitlines()
    assert "http.followRedirects=false" in argv
    assert argv[-2:] == [GITLAB_URL, "repo"]
    assert "local-test-token" not in completed.stdout + completed.stderr


@pytest.mark.parametrize(
    ("header_form", "credential", "header"),
    [
        pytest.param(
            "authorization_bearer",
            "Bearer glpat-local-token",
            "Authorization: Bearer glpat-local-token",
            id="bearer",
        ),
        pytest.param(
            "private_token",
            "glpat-local-token",
            "PRIVATE-TOKEN: glpat-local-token",
            id="private-token",
        ),
    ],
)
def test_header_forms_scope_one_extra_header_to_the_origin_only(
    publication_k8s: Any, tmp_path: Path, header_form: str, credential: str, header: str
) -> None:
    completed, capture, remote = _run_with_auth_capture(
        publication_k8s, tmp_path, header_form=header_form, credential=credential
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.strip().endswith(f"CURIE_COMMIT_SHA={_branch_head(remote)}")
    config = capture / "auth.config"
    assert config.read_text() == f'[http "{GITLAB_ORIGIN}/"]\n\textraHeader = "{header}"\n'
    # Real git URL matching: the header goes to the origin's repositories only.
    assert _url_matched_header(config, GITLAB_URL) == header
    assert _url_matched_header(config, "https://gitlab.example.com/other/repo.git") is None
    assert _url_matched_header(config, "https://evil.example/forge/group/repo.git") is None
    # Askpass has nothing to give, so git cannot fall back to sending the token as Basic.
    assert (capture / "askpass-user").read_text() == ""
    assert (capture / "askpass-pass").read_text() == ""
    assert "glpat-local-token" not in completed.stdout + completed.stderr


@pytest.mark.parametrize(
    ("header_form", "credential", "message"),
    [
        pytest.param(
            "authorization_basic", "Bearer abc", "not Basic authorization", id="basic-got-bearer"
        ),
        pytest.param(
            "authorization_basic", "Basic !!!not-base64", "not valid Basic", id="basic-garbage"
        ),
        pytest.param(
            "authorization_basic",
            "Basic " + base64.b64encode(b"no-colon").decode(),
            "not valid Basic",
            id="basic-no-colon",
        ),
        pytest.param(
            "authorization_bearer", BASIC_TEST_CREDENTIAL, "not Bearer", id="bearer-got-basic"
        ),
        pytest.param(
            "private_token", 'tok"\n[http]\n\textraHeader = x', "forbidden", id="config-injection"
        ),
        pytest.param("private_token", "tok\\x", "forbidden", id="backslash"),
    ],
)
def test_a_credential_that_does_not_fit_its_header_form_is_refused_before_clone(
    publication_k8s: Any, tmp_path: Path, header_form: str, credential: str, message: str
) -> None:
    completed, capture, remote = _run_with_auth_capture(
        publication_k8s, tmp_path, header_form=header_form, credential=credential
    )

    assert completed.returncode != 0
    assert message in completed.stderr
    assert not capture.exists(), "git clone must not run"
    assert "CURIE_COMMIT_SHA=" not in completed.stdout
    if "abc" in credential or "tok" in credential:
        assert credential not in completed.stderr


# Redaction.


def _assert_script_redacts_credentials(script: str) -> None:
    redact_function = script[
        script.index("redact() {") : script.index("\n}\n\ngit_with_timeout") + 2
    ]
    sensitive = (
        "Authorization: Basic dXNlcjp3cml0ZS10b2tlbg==\n"
        "authorization: Bearer github_pat_sensitive\n"
        "PRIVATE-TOKEN: glpat-sensitive\n"
        "fatal: unable to access "
        "'https://oauth2:glpat-userinfo@gitlab.example.com/forge/group/acme-bot.git/'\n"
    )
    completed = subprocess.run(
        ["/bin/bash", "-c", f"{redact_function}\nredact"],
        input=sensitive,
        text=True,
        capture_output=True,
        check=True,
    )
    assert completed.stdout == (
        "Authorization: [REDACTED]\n"
        "Authorization: [REDACTED]\n"
        "Authorization: [REDACTED]\n"
        "fatal: unable to access 'https://gitlab.example.com/forge/group/acme-bot.git/'\n"
    )
    for secret in ("dXNlc", "github_pat_sensitive", "glpat-sensitive", "glpat-userinfo"):
        assert secret not in completed.stdout


@pytest.mark.parametrize(
    ("original", "mutated"),
    [
        pytest.param("[Bb][Ee][Aa][Rr][Ee][Rr]", "[Xx][Ee][Aa][Rr][Ee][Rr]", id="bearer"),
        pytest.param("|PRIVATE-TOKEN):", "|PRIVATE-XOKEN):", id="private-token"),
        pytest.param("s#(https?://)[^/@", "s#(xttps?://)[^/@", id="userinfo"),
    ],
)
def test_publish_script_executes_redaction_and_the_assertion_catches_a_mutation(
    publication_k8s: Any, original: str, mutated: str
) -> None:
    script = _resources(publication_k8s).config_map["data"]["publish.sh"]

    subprocess.run(["/bin/bash", "-n"], input=script, text=True, check=True)
    _assert_script_redacts_credentials(script)
    assert original in script
    with pytest.raises(AssertionError):
        _assert_script_redacts_credentials(script.replace(original, mutated))


def test_worker_side_redaction_scrubs_a_non_github_origin(publication_k8s: Any) -> None:
    text = (
        "fatal: unable to access "
        "'https://oauth2:glpat-userinfo@gitlab.example.com/forge/group/acme-bot.git/'\n"
        "PRIVATE-TOKEN: glpat-header\n"
        "private-token:glpat-lower\n"
        "Authorization: Bearer glpat-bearer\n"
    )

    redacted = publication_k8s._redact(text)

    for secret in ("glpat-userinfo", "oauth2", "glpat-header", "glpat-lower", "glpat-bearer"):
        assert secret not in redacted, secret
    assert "https://[REDACTED]@gitlab.example.com/forge/group/acme-bot.git/" in redacted


def test_every_dynamic_resource_has_the_helm_owner_reference(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)
    for obj in (resources.config_map, resources.secret, resources.job):
        refs = obj["metadata"]["ownerReferences"]
        assert refs == [
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "name": "curie-publication-owner",
                "uid": resources.owner_uid,
                "controller": False,
                "blockOwnerDeletion": False,
            }
        ]


class _FakeCoreApi:
    def __init__(self, owner_name: str) -> None:
        self.config_maps: dict[str, dict[str, Any]] = {
            owner_name: {"metadata": {"name": owner_name, "uid": "live-owner-uid"}}
        }
        self.secrets: dict[str, dict[str, Any]] = {}
        self.created: list[tuple[str, str]] = []
        self.config_map_deletes: list[tuple[str, dict[str, Any]]] = []
        self.secret_deletes: list[tuple[str, dict[str, Any]]] = []

    def _read(self, rows: dict[str, dict[str, Any]], name: str) -> dict[str, Any]:
        if name not in rows:
            raise ApiException(status=404)
        return deepcopy(rows[name])

    def read_namespaced_config_map(self, name: str, namespace: str) -> dict[str, Any]:
        return self._read(self.config_maps, name)

    def read_namespaced_secret(self, name: str, namespace: str) -> dict[str, Any]:
        return self._read(self.secrets, name)

    def create_namespaced_config_map(self, namespace: str, body: dict[str, Any]) -> None:
        value = deepcopy(body)
        value["metadata"]["uid"] = f"uid-{body['metadata']['name']}"
        self.config_maps[body["metadata"]["name"]] = value
        self.created.append(("ConfigMap", body["metadata"]["name"]))

    def create_namespaced_secret(self, namespace: str, body: dict[str, Any]) -> None:
        value = deepcopy(body)
        value["metadata"]["uid"] = f"uid-{body['metadata']['name']}"
        value["data"] = {
            key: base64.b64encode(raw.encode()).decode()
            for key, raw in value.pop("stringData").items()
        }
        self.secrets[body["metadata"]["name"]] = value
        self.created.append(("Secret", body["metadata"]["name"]))

    def delete_namespaced_config_map(
        self, name: str, namespace: str, *, body: dict[str, Any]
    ) -> None:
        self.config_map_deletes.append((name, deepcopy(body)))
        del self.config_maps[name]

    def delete_namespaced_secret(self, name: str, namespace: str, *, body: dict[str, Any]) -> None:
        self.secret_deletes.append((name, deepcopy(body)))
        del self.secrets[name]


class _FakeBatchApi:
    def __init__(self) -> None:
        self.jobs: dict[str, dict[str, Any]] = {}
        self.created: list[str] = []

    def read_namespaced_job(self, name: str, namespace: str) -> dict[str, Any]:
        if name not in self.jobs:
            raise ApiException(status=404)
        return deepcopy(self.jobs[name])

    def create_namespaced_job(self, namespace: str, body: dict[str, Any]) -> None:
        value = deepcopy(body)
        value["metadata"]["uid"] = f"uid-{body['metadata']['name']}"
        self.jobs[body["metadata"]["name"]] = value
        self.created.append(body["metadata"]["name"])


def _fake_cluster(module: Any) -> tuple[Any, _FakeCoreApi, _FakeBatchApi]:
    cluster = object.__new__(module.KubernetesPublicationCluster)
    cluster.namespace = "curie"
    core = _FakeCoreApi("curie-publication-owner")
    batch = _FakeBatchApi()
    cluster._core = core
    cluster._batch = batch
    return cluster, core, batch


def test_create_or_adopt_validates_immutable_spec_and_live_owner_before_mutating(
    publication_k8s: Any,
) -> None:
    cluster, core, batch = _fake_cluster(publication_k8s)
    resources = _resources(publication_k8s)
    cluster.apply(resources)
    first_creates = (list(core.created), list(batch.created))

    cluster.apply(resources)
    assert (core.created, batch.created) == first_creates

    batch.jobs[resources.names.job]["spec"]["backoffLimit"] = 1
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        cluster.apply(resources)
    assert (core.created, batch.created) == first_creates

    batch.jobs[resources.names.job]["spec"]["backoffLimit"] = 0
    original_credential = core.secrets[resources.names.secret]["data"]["credential"]
    core.secrets[resources.names.secret]["data"]["credential"] = base64.b64encode(
        b"collision-credential"
    ).decode()
    with pytest.raises(publication_k8s.PublicationResourceError, match="credential mismatch"):
        cluster.apply(resources)
    core.secrets[resources.names.secret]["data"]["credential"] = original_credential

    core.config_maps[resources.names.config_map]["metadata"]["ownerReferences"][0]["uid"] = (
        "different-owner-uid"
    )
    with pytest.raises(publication_k8s.PublicationResourceError, match="metadata contract"):
        cluster.apply(resources)


def test_stale_immutable_secret_is_uid_replaced_only_when_job_is_gone(
    publication_k8s: Any,
) -> None:
    cluster, core, batch = _fake_cluster(publication_k8s)
    resources = _resources(publication_k8s)
    cluster.apply(resources)
    old_uid = core.secrets[resources.names.secret]["metadata"]["uid"]
    del batch.jobs[resources.names.job]
    rotated = publication_k8s.build_publication_resources(
        _payload(publication_k8s),
        credential="rotated-publication-write-credential",
        settings=_settings(publication_k8s),
    )

    cluster.apply(rotated)

    assert core.secret_deletes == [(resources.names.secret, {"preconditions": {"uid": old_uid}})]
    assert batch.created == [resources.names.job, resources.names.job]
    assert (
        base64.b64decode(core.secrets[resources.names.secret]["data"]["credential"]).decode()
        == "rotated-publication-write-credential"
    )


def _v1_job(
    uid: str,
    *,
    succeeded: int = 0,
    failed: int = 0,
    conditions: list[V1JobCondition] | None = None,
) -> V1Job:
    """The model the real BatchV1Api.read_namespaced_job returns."""

    return V1Job(
        metadata=V1ObjectMeta(uid=uid),
        status=V1JobStatus(succeeded=succeeded, failed=failed, conditions=conditions),
    )


def test_observe_reads_logs_only_from_a_pod_owned_by_the_exact_job(
    publication_k8s: Any,
) -> None:
    cluster = object.__new__(publication_k8s.KubernetesPublicationCluster)
    cluster.namespace = "curie-publications"
    job_uid = "job-uid-123"
    cluster._batch = SimpleNamespace(
        read_namespaced_job=lambda *_args: _v1_job(job_uid, succeeded=1)
    )
    log_reads: list[str] = []
    hostile = SimpleNamespace(
        metadata=SimpleNamespace(
            name="hostile-pod",
            owner_references=[SimpleNamespace(kind="Job", uid="different-job")],
        )
    )
    owned = SimpleNamespace(
        metadata=SimpleNamespace(
            name="owned-pod",
            owner_references=[SimpleNamespace(kind="Job", uid=job_uid)],
        )
    )

    def read_log(name: str, *_args: object, **_kwargs: object) -> str:
        log_reads.append(name)
        if name == "hostile-pod":
            return f"CURIE_COMMIT_SHA={'e' * 40}\n"
        return f"CURIE_COMMIT_SHA={REVISION_HEAD}\n"

    cluster._core = SimpleNamespace(
        list_namespaced_pod=lambda *_args, **_kwargs: SimpleNamespace(items=[hostile, owned]),
        read_namespaced_pod_log=read_log,
    )

    observed = cluster.observe("curie-publication-22222222222242228222")

    assert log_reads == ["owned-pod"]
    assert observed.phase == "succeeded"
    assert observed.commit_sha == REVISION_HEAD
    assert observed.error is None
    assert observed.job_uid == job_uid


def test_observe_reads_terminal_status_from_dict_shaped_kubernetes_objects(
    publication_k8s: Any,
) -> None:
    cluster = object.__new__(publication_k8s.KubernetesPublicationCluster)
    cluster.namespace = "curie-publications"
    cluster._batch = SimpleNamespace(
        read_namespaced_job=lambda *_args: {
            "metadata": {"uid": "job-uid-123"},
            "status": {
                "succeeded": 0,
                "failed": 1,
                "conditions": [{"status": "True", "reason": "DeadlineExceeded"}],
            },
        }
    )
    cluster._core = SimpleNamespace(list_namespaced_pod=lambda *_args, **_kwargs: {"items": []})

    observed = cluster.observe("curie-publication-22222222222242228222")

    assert observed.phase == "failed"
    assert observed.error == "DeadlineExceeded; pod logs were unavailable"
    assert observed.transport is None
    assert observed.job_uid == "job-uid-123"


def test_observe_reports_the_transport_the_existing_job_was_built_with(
    publication_k8s: Any,
    tmp_path: Path,
) -> None:
    payload = replace(
        _gitlab_payload(publication_k8s, "authorization_bearer"),
        transport=_transport(
            publication_k8s,
            origin=GITLAB_ORIGIN,
            header_form="authorization_bearer",
            ca_bundle_ref=CA_REF,
        ),
    )
    resources = _build(publication_k8s, payload, _ca_settings(publication_k8s, tmp_path))
    live = deepcopy(resources.job)
    live["metadata"]["uid"] = "job-uid-live"
    live["status"] = {"active": 1}
    model = ApiClient().deserialize(json.dumps(live), "V1Job", "application/json")
    cluster = object.__new__(publication_k8s.KubernetesPublicationCluster)
    cluster.namespace = "curie"
    cluster._batch = SimpleNamespace(read_namespaced_job=lambda *_args: model)
    cluster._core = SimpleNamespace(list_namespaced_pod=lambda *_args, **_kwargs: {"items": []})

    observed = cluster.observe(resources.names.job)

    assert observed.phase == "running"
    assert observed.commit_sha is None
    assert observed.transport == payload.transport
    assert observed.job_uid == "job-uid-live"


def test_observe_of_a_missing_job_reports_not_existing(publication_k8s: Any) -> None:
    cluster = object.__new__(publication_k8s.KubernetesPublicationCluster)
    cluster.namespace = "curie"

    def missing(*_args: object) -> None:
        raise ApiException(status=404)

    cluster._batch = SimpleNamespace(read_namespaced_job=missing)

    observed = cluster.observe("curie-publication-22222222222242228222")

    assert observed.exists is False
    assert observed.phase == "pending"
    assert observed.transport is None
    assert observed.job_uid is None


def _real_client_pod_log(raw: bytes) -> Any:
    """Mimic kubernetes-python 36.0.3's read_namespaced_pod_log shape.

    Without ``_preload_content=False`` the generated client decodes the
    urllib3 response body with ``str(bytes_body)``, i.e. the Python repr of
    the raw bytes. With ``_preload_content=False`` it hands back the raw
    HTTPResponse-like object whose ``.data`` is the actual bytes.
    """

    def read_log(
        _name: str,
        _namespace: str,
        *_args: object,
        _preload_content: bool = True,
        **_kwargs: object,
    ) -> Any:
        if _preload_content is False:
            return SimpleNamespace(data=raw)
        return repr(raw)

    return read_log


def _owned_pod(name: str, job_uid: str) -> Any:
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=name,
            owner_references=[SimpleNamespace(kind="Job", uid=job_uid)],
        )
    )


def test_observe_parses_the_commit_marker_from_the_real_clients_pod_log_shape(
    publication_k8s: Any,
) -> None:
    cluster = object.__new__(publication_k8s.KubernetesPublicationCluster)
    cluster.namespace = "curie-publications"
    job_uid = "job-uid-success"
    cluster._batch = SimpleNamespace(
        read_namespaced_job=lambda *_args: _v1_job(job_uid, succeeded=1)
    )
    raw = (
        b"Cloning into 'repo'...\n"
        b"[curie/thread-lineage-example 0123456] Update repository\n"
        + f"CURIE_COMMIT_SHA={REVISION_HEAD}\n".encode()
    )
    cluster._core = SimpleNamespace(
        list_namespaced_pod=lambda *_args, **_kwargs: SimpleNamespace(
            items=[_owned_pod("owned-pod", job_uid)]
        ),
        read_namespaced_pod_log=_real_client_pod_log(raw),
    )

    observed = cluster.observe("curie-publication-22222222222242228222")

    assert observed.commit_sha == REVISION_HEAD
    assert observed.logs.endswith(f"CURIE_COMMIT_SHA={REVISION_HEAD}\n")


def test_observe_failed_job_error_is_not_a_bytes_repr_on_the_real_client_shape(
    publication_k8s: Any,
) -> None:
    cluster = object.__new__(publication_k8s.KubernetesPublicationCluster)
    cluster.namespace = "curie-publications"
    job_uid = "job-uid-failed"
    condition = {
        "status": "True",
        "reason": "BackoffLimitExceeded",
        "message": "Job has reached the specified backoff limit",
    }
    cluster._batch = SimpleNamespace(
        read_namespaced_job=lambda *_args: _v1_job(
            job_uid,
            failed=1,
            conditions=[
                V1JobCondition(type="FailureTarget", **condition),
                V1JobCondition(type="Failed", **condition),
            ],
        )
    )
    raw = (
        b"Cloning into 'repo'...\n"
        b"fatal: Authentication failed for 'https://gitlab.example.com/o/r.git/'\n"
    )
    cluster._core = SimpleNamespace(
        list_namespaced_pod=lambda *_args, **_kwargs: SimpleNamespace(
            items=[_owned_pod("owned-pod", job_uid)]
        ),
        read_namespaced_pod_log=_real_client_pod_log(raw),
    )

    observed = cluster.observe("curie-publication-22222222222242228222")

    assert observed.error is not None
    assert "fatal: Authentication failed" in observed.error
    assert 'b"' not in observed.error
    assert "b'" not in observed.error
    assert "\\n" not in observed.error
    assert observed.error.count("BackoffLimitExceeded") == 1


def test_resource_builder_binds_clone_url_to_publication_repository(
    publication_k8s: Any,
) -> None:
    payload = replace(
        _payload(publication_k8s),
        clean_clone_url="https://github.com/other-corp/other-repo.git",
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="clone URL"):
        _build(publication_k8s, payload)


def test_publication_cluster_has_no_legacy_combined_cleanup_shim(
    publication_k8s: Any,
) -> None:
    assert not hasattr(publication_k8s.KubernetesPublicationCluster, "cleanup")


def _omitempty(value: Any) -> Any:
    """Serialize like the apiserver: drop empty strings, lists and maps."""

    if isinstance(value, dict):
        result = {}
        for key, item in value.items():
            projected = _omitempty(item)
            if projected in ("", [], {}, None):
                continue
            result[key] = projected
        return result
    if isinstance(value, list):
        return [_omitempty(item) for item in value]
    return value


def _apiserver_minimal_resources(module: Any) -> Any:
    return _build(
        module,
        _payload(module),
        replace(_settings(module), priority_class_name="", image_pull_secrets=()),
    )


def test_apiserver_omitempty_serialized_own_job_is_adopted(
    publication_k8s: Any,
) -> None:
    resources = _apiserver_minimal_resources(publication_k8s)
    observed = _omitempty(deepcopy(resources.job))
    pod_spec = observed["spec"]["template"]["spec"]
    assert "priorityClassName" not in pod_spec
    assert "imagePullSecrets" not in pod_spec
    env = pod_spec["containers"][0]["env"]
    assert any("value" not in item for item in env)

    publication_k8s.validate_adopted_resource("Job", resources.job, observed)
    publication_k8s.validate_adopted_resource(
        "ConfigMap",
        resources.config_map,
        _omitempty(deepcopy(resources.config_map)),
    )


def test_publication_payload_requires_an_explicit_base_branch(publication_k8s: Any) -> None:
    fields = vars(_payload(publication_k8s)).copy()
    del fields["base_branch"]
    with pytest.raises(TypeError, match="base_branch"):
        publication_k8s.PublicationPayload(**fields)


@pytest.mark.parametrize("base_branch", ["main", "next", "release/example", "refs/heads/main"])
def test_base_branch_is_bound_to_every_immutable_resource_and_job_environment(
    publication_k8s: Any, base_branch: str
) -> None:
    payload = replace(_payload(publication_k8s), base_branch=base_branch)
    resources = _build(publication_k8s, payload)
    assert _job_env(resources)["BASE_BRANCH"] == base_branch
    annotation = "curietech.ai/publication-contract-sha256"
    expected_hash = resources.job["metadata"]["annotations"][annotation]
    for resource in (resources.config_map, resources.secret, resources.job):
        assert resource["metadata"]["annotations"][annotation] == expected_hash
    other = _build(publication_k8s, replace(payload, base_branch=f"{base_branch}-other"))
    assert other.job["metadata"]["annotations"][annotation] != expected_hash
    cluster, core, batch = _fake_cluster(publication_k8s)
    cluster.apply(resources)
    creates = (list(core.created), list(batch.created))
    batch.jobs[resources.names.job] = _omitempty(batch.jobs[resources.names.job])
    cluster.validate_existing(resources)
    assert (core.created, batch.created) == creates


@pytest.mark.parametrize("mutation", ["missing", "changed", "empty", "hash"])
def test_adopted_job_cannot_supply_or_change_the_api_authoritative_base_branch(
    publication_k8s: Any, mutation: str
) -> None:
    resources = _resources(publication_k8s)
    cluster, core, batch = _fake_cluster(publication_k8s)
    cluster.apply(resources)
    creates = (list(core.created), list(batch.created))
    job = batch.jobs[resources.names.job]
    env = job["spec"]["template"]["spec"]["containers"][0]["env"]
    branch_env = next(item for item in env if item["name"] == "BASE_BRANCH")
    if mutation == "missing":
        env.remove(branch_env)
    elif mutation == "changed":
        branch_env["value"] = "next"
    elif mutation == "empty":
        branch_env.pop("value")
    else:
        job["metadata"]["annotations"]["curietech.ai/publication-contract-sha256"] = "0" * 64
    with pytest.raises(publication_k8s.PublicationResourceError):
        cluster.validate_existing(resources)
    assert (core.created, batch.created) == creates


@pytest.mark.parametrize("base_branch", ["", "../main", "main\nnext", "-main", "a" * 1025])
def test_builder_refuses_an_invalid_base_branch(publication_k8s: Any, base_branch: str) -> None:
    with pytest.raises(publication_k8s.PublicationResourceError):
        _build(publication_k8s, replace(_payload(publication_k8s), base_branch=base_branch))


def test_omitempty_tolerance_still_refuses_non_empty_where_empty_expected(
    publication_k8s: Any,
) -> None:
    resources = _apiserver_minimal_resources(publication_k8s)

    planted_env = _omitempty(deepcopy(resources.job))
    planted = False
    for item in planted_env["spec"]["template"]["spec"]["containers"][0]["env"]:
        if item["name"] == "EXPECTED_REMOTE_HEAD":
            assert "value" not in item
            item["value"] = "e" * 40
            planted = True
    assert planted
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, planted_env)

    planted_priority = _omitempty(deepcopy(resources.job))
    planted_priority["spec"]["template"]["spec"]["priorityClassName"] = "system-node-critical"
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, planted_priority)

    planted_pull = _omitempty(deepcopy(resources.job))
    planted_pull["spec"]["template"]["spec"]["imagePullSecrets"] = [{"name": "x"}]
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, planted_pull)


def test_omitempty_tolerance_refuses_differing_or_emptied_non_empty_values(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)

    differing = deepcopy(resources.job)
    differing["spec"]["template"]["spec"]["priorityClassName"] = "other-class"
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, differing)

    emptied = deepcopy(resources.job)
    emptied["spec"]["template"]["spec"]["imagePullSecrets"] = []
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, emptied)

    absent = deepcopy(resources.job)
    del absent["spec"]["template"]["spec"]["imagePullSecrets"]
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, absent)

    backoff_absent = deepcopy(resources.job)
    del backoff_absent["spec"]["backoffLimit"]
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, backoff_absent)


def test_omitempty_tolerance_refuses_valueFrom_secretKeyRef_on_omitted_env(
    publication_k8s: Any,
) -> None:
    resources = _apiserver_minimal_resources(publication_k8s)
    secret_name = resources.secret["metadata"]["name"]

    planted = _omitempty(deepcopy(resources.job))
    container = planted["spec"]["template"]["spec"]["containers"][0]
    env = container["env"]
    empty_items = [item for item in env if "value" not in item]
    assert empty_items, "expected at least one omitted-value env entry to attack"
    empty_items[0]["valueFrom"] = {"secretKeyRef": {"name": secret_name, "key": "credential"}}

    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, planted)


def test_omitempty_tolerance_refuses_valueFrom_configMapKeyRef_on_omitted_env(
    publication_k8s: Any,
) -> None:
    resources = _apiserver_minimal_resources(publication_k8s)

    planted = _omitempty(deepcopy(resources.job))
    container = planted["spec"]["template"]["spec"]["containers"][0]
    env = container["env"]
    empty_items = [item for item in env if "value" not in item]
    assert empty_items, "expected at least one omitted-value env entry to attack"
    empty_items[0]["valueFrom"] = {
        "configMapKeyRef": {"name": "attacker-configmap", "key": "credential"}
    }

    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, planted)


def test_omitempty_tolerance_refuses_added_envFrom(
    publication_k8s: Any,
) -> None:
    resources = _apiserver_minimal_resources(publication_k8s)
    secret_name = resources.secret["metadata"]["name"]

    planted = _omitempty(deepcopy(resources.job))
    container = planted["spec"]["template"]["spec"]["containers"][0]
    container["envFrom"] = [{"secretRef": {"name": secret_name}}]

    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        publication_k8s.validate_adopted_resource("Job", resources.job, planted)


def _failed_job_cluster(
    module: Any, *, pods: list[Any], logs: str, reason: str = "BackoffLimitExceeded"
) -> Any:
    cluster = object.__new__(module.KubernetesPublicationCluster)
    cluster.namespace = "curie-publications"
    cluster._batch = SimpleNamespace(
        read_namespaced_job=lambda *_args: {
            "metadata": {"uid": "job-uid-123"},
            "status": {
                "succeeded": 0,
                "failed": 1,
                "conditions": [
                    {
                        "type": "Failed",
                        "status": "True",
                        "reason": reason,
                        "message": "Job has reached the specified backoff limit",
                    }
                ],
            },
        }
    )
    cluster._core = SimpleNamespace(
        list_namespaced_pod=lambda *_args, **_kwargs: {"items": pods},
        read_namespaced_pod_log=lambda *_args, **_kwargs: logs,
    )
    return cluster


def _failed_owned_pod(exit_code: int = 128) -> dict[str, Any]:
    return {
        "metadata": {
            "name": "owned-pod",
            "ownerReferences": [{"kind": "Job", "uid": "job-uid-123"}],
        },
        "status": {
            "containerStatuses": [
                {
                    "name": "publish",
                    "state": {"terminated": {"reason": "Error", "exitCode": exit_code}},
                }
            ]
        },
    }


@pytest.mark.parametrize(
    ("leak_lines", "kept"),
    [
        pytest.param(
            [
                "Authorization: Bearer SECRETTOKEN",
                "fatal: repository 'https://x-access-token:SECRETTOKEN@github.com/o/r.git/'"
                " not found",
            ],
            "github.com/o/r.git/' not found",
            id="github",
        ),
        pytest.param(
            [
                "PRIVATE-TOKEN: SECRETTOKEN",
                "fatal: repository "
                "'https://oauth2:SECRETTOKEN@gitlab.example.com/forge/o/r.git/' not found",
            ],
            "gitlab.example.com/forge/o/r.git/' not found",
            id="non-github",
        ),
    ],
)
def test_observe_failed_job_names_reason_exit_code_and_redacted_git_error(
    publication_k8s: Any, leak_lines: list[str], kept: str
) -> None:
    logs = "\n".join(
        [
            "CURIE_PUBLICATION_STAGE=clone",
            "Cloning into 'repo'...",
            *leak_lines,
            "CURIE_PUBLICATION_STAGE=failed",
        ]
    )
    cluster = _failed_job_cluster(publication_k8s, pods=[_failed_owned_pod(128)], logs=logs)

    observed = cluster.observe("curie-publication-22222222222242228222")

    assert observed.phase == "failed"
    error = observed.error or ""
    assert "BackoffLimitExceeded" in error
    assert "exit code 128" in error
    assert "fatal: repository 'https://" in error
    assert kept in error
    assert "CURIE_PUBLICATION_STAGE" not in error
    assert "SECRETTOKEN" not in error
    assert "SECRETTOKEN" not in observed.logs
    assert len(error) <= 1500


def test_observe_failed_job_error_is_bounded_for_huge_logs(
    publication_k8s: Any,
) -> None:
    logs = "\n".join(f"fatal: line {index} " + "x" * 200 for index in range(60))
    cluster = _failed_job_cluster(publication_k8s, pods=[_failed_owned_pod(1)], logs=logs)

    observed = cluster.observe("curie-publication-22222222222242228222")

    error = observed.error or ""
    assert "BackoffLimitExceeded" in error
    assert "fatal: line 59" in error
    assert len(error) <= 1500


def test_observe_failed_job_without_pod_says_logs_were_unavailable(
    publication_k8s: Any,
) -> None:
    cluster = _failed_job_cluster(publication_k8s, pods=[], logs="", reason="DeadlineExceeded")

    observed = cluster.observe("curie-publication-22222222222242228222")

    error = observed.error or ""
    assert "DeadlineExceeded" in error
    assert "pod logs were unavailable" in error


def test_a_job_without_the_base_branch_contract_is_refused_after_upgrade(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)
    annotation = "curietech.ai/publication-contract-sha256"
    contract = {
        "publication_id": str(PUBLICATION_ID),
        "revision_id": str(REVISION_ID),
        "revision_number": 1,
        "repo_full_name": "acme-corp/acme-bot",
        "clean_clone_url": CLEAN_URL,
        "origin": ORIGIN,
        "header_form": "authorization_basic",
        "ca_bundle_ref": None,
        "ca_bundle_config_map": None,
        "ca_bundle_key": None,
        "base_branch": "main",
        "base_sha": "a" * 40,
        "expected_prior_head": "a" * 40,
        "expected_remote_head": None,
        "patch_sha256": hashlib.sha256(b"diff --git a/a b/a\n").hexdigest(),
        "branch": LINEAGE_BRANCH,
        "title": "Update repository",
        "branch_prefix": None,
        "service_account_name": "curie-publication",
        "active_deadline_seconds": 300,
        "git_timeout_seconds": 60,
    }
    assert (
        resources.job["metadata"]["annotations"][annotation]
        == hashlib.sha256(
            json.dumps(contract, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
    )
    del contract["base_branch"]
    old_hash = hashlib.sha256(
        json.dumps(contract, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert resources.job["metadata"]["annotations"][annotation] != old_hash
    previous_job = deepcopy(resources.job)
    previous_job["metadata"]["annotations"][annotation] = old_hash
    env = previous_job["spec"]["template"]["spec"]["containers"][0]["env"]
    env[:] = [item for item in env if item["name"] != "BASE_BRANCH"]
    with pytest.raises(publication_k8s.PublicationResourceError, match="metadata contract"):
        publication_k8s.validate_adopted_resource("Job", resources.job, previous_job)
    publication_k8s.validate_adopted_resource(
        "Job", resources.job, _omitempty(deepcopy(resources.job))
    )


def test_a_job_with_the_pre_upgrade_image_bound_hash_requires_remote_proof(
    publication_k8s: Any,
) -> None:
    resources = _resources(publication_k8s)
    observed = deepcopy(resources.job)
    observed["metadata"]["annotations"]["curietech.ai/publication-contract-sha256"] = (
        "583ff66a400a55b143deff2f55935e6548680630568ace51c65280c11c00e22f"
    )

    with pytest.raises(publication_k8s.PublicationResourceError, match="metadata contract"):
        publication_k8s.validate_adopted_resource("Job", resources.job, observed)


def _quiescence_pod(
    *,
    job_name: str = "publication-job",
    job_uid: str = "rejected-job-uid",
    phase: str = "Succeeded",
) -> dict[str, Any]:
    # SDK 36.0.3 V1OwnerReference and V1ContainerStatus require these wire fields:
    # https://github.com/kubernetes-client/python/tree/v36.0.3/kubernetes/client/models
    state = {"running": {}} if phase == "Running" else {"terminated": {"exitCode": 0}}
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": f"{job_name}-pod",
            "ownerReferences": [
                {
                    "apiVersion": "batch/v1",
                    "kind": "Job",
                    "name": job_name,
                    "uid": job_uid,
                    "controller": True,
                }
            ],
        },
        "spec": {"containers": [{"name": "publish", "image": "registry.example.com/runner:A"}]},
        "status": {
            "phase": phase,
            "containerStatuses": [
                {
                    "name": "publish",
                    "image": "registry.example.com/runner:A",
                    "imageID": f"registry.example.com/runner@sha256:{'a' * 64}",
                    "ready": False,
                    "restartCount": 0,
                    "state": state,
                }
            ],
        },
    }


def _quiescence_cluster(
    module: Any, *, job: dict[str, Any] | None = None, pods: list[Any] | None = None
) -> Any:
    cluster = object.__new__(module.KubernetesPublicationCluster)
    cluster.namespace = "curie-publications"
    live_job = (
        job
        if job is not None
        else {
            "metadata": {"name": "publication-job", "uid": "rejected-job-uid"},
            "status": {
                "succeeded": 1,
                "conditions": [{"type": "Complete", "status": "True"}],
            },
        }
    )
    cluster._batch = SimpleNamespace(read_namespaced_job=lambda *_args: live_job)
    cluster._core = SimpleNamespace(
        list_namespaced_pod=lambda *_args, **_kwargs: {
            "items": [_quiescence_pod()] if pods is None else pods
        }
    )
    return cluster


@pytest.mark.parametrize("condition", ["Complete", "Failed"])
@pytest.mark.parametrize("as_model", [False, True])
def test_rejected_job_quiescence_uses_exact_uid_terminal_condition_and_stopped_pods(
    publication_k8s: Any, condition: str, as_model: bool
) -> None:
    job = {
        "metadata": {"uid": "rejected-job-uid"},
        "status": {"conditions": [{"type": condition, "status": "True"}]},
    }
    stopped = _quiescence_pod(phase="Failed" if condition == "Failed" else "Succeeded")
    foreign = _quiescence_pod(job_name="foreign-job", job_uid="foreign-job-uid", phase="Running")
    cluster = _quiescence_cluster(publication_k8s, job=job, pods=[stopped, foreign])
    if as_model:
        api = ApiClient()
        job_model = api.deserialize(json.dumps(job), "V1Job", "application/json")
        pod_models = api.deserialize(
            json.dumps({"items": [stopped, foreign]}), "V1PodList", "application/json"
        )
        cluster._batch = SimpleNamespace(read_namespaced_job=lambda *_args: job_model)
        cluster._core = SimpleNamespace(list_namespaced_pod=lambda *_args, **_kwargs: pod_models)

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is True


@pytest.mark.parametrize("phase", ["Running", "Succeeded"])
@pytest.mark.parametrize("as_model", [False, True])
def test_rejected_job_quiescence_refuses_same_name_foreign_uid_pod(
    publication_k8s: Any, phase: str, as_model: bool
) -> None:
    stopped = _quiescence_pod()
    replacement = _quiescence_pod(job_uid="replacement-job-uid", phase=phase)
    replacement["metadata"]["name"] = "replacement-publisher-pod"
    pods = [stopped, replacement]
    cluster = _quiescence_cluster(publication_k8s, pods=pods)
    if as_model:
        pod_models = ApiClient().deserialize(
            json.dumps({"items": pods}), "V1PodList", "application/json"
        )
        cluster._core = SimpleNamespace(list_namespaced_pod=lambda *_args, **_kwargs: pod_models)

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is False


@pytest.mark.parametrize(
    "case",
    [
        "replaced-uid",
        "missing-uid",
        "missing-status",
        "active-job",
        "success-counter-only",
        "failure-counter-only",
        "complete-false",
        "failure-target-only",
        "running-pod",
        "pending-pod",
        "unknown-pod",
        "running-container",
        "waiting-container",
        "missing-container-status",
        "running-init-container",
        "terminating-running-pod",
        "second-owned-pod-running",
    ],
)
def test_rejected_job_quiescence_fails_closed_without_complete_control_plane_proof(
    publication_k8s: Any, case: str
) -> None:
    job: dict[str, Any] = {
        "metadata": {"uid": "rejected-job-uid"},
        "status": {"conditions": [{"type": "Complete", "status": "True"}]},
    }
    pod = _quiescence_pod()
    pods = [pod]
    if case == "replaced-uid":
        job["metadata"]["uid"] = "replacement-job-uid"
    elif case == "missing-uid":
        job["metadata"].pop("uid")
    elif case == "missing-status":
        job.pop("status")
    elif case == "active-job":
        job["status"] = {"active": 1}
    elif case == "success-counter-only":
        job["status"] = {"succeeded": 1}
    elif case == "failure-counter-only":
        job["status"] = {"failed": 1}
    elif case == "complete-false":
        job["status"]["conditions"][0]["status"] = "False"
    elif case == "failure-target-only":
        job["status"]["conditions"][0]["type"] = "FailureTarget"
    elif case in {"running-pod", "pending-pod", "unknown-pod"}:
        pod["status"]["phase"] = case.removesuffix("-pod").capitalize()
    elif case in {"running-container", "waiting-container"}:
        pod["status"]["containerStatuses"][0]["state"] = {case.removesuffix("-container"): {}}
    elif case == "missing-container-status":
        pod["status"].pop("containerStatuses")
    elif case == "running-init-container":
        pod["spec"]["initContainers"] = [{"name": "publisher-init", "image": "runner:A"}]
        pod["status"]["initContainerStatuses"] = [
            {"name": "publisher-init", "state": {"running": {}}}
        ]
    elif case == "terminating-running-pod":
        pod["metadata"]["deletionTimestamp"] = "2026-10-22T00:00:00Z"
        pod["status"]["phase"] = "Running"
    else:
        pods.append(_quiescence_pod(phase="Running"))
    cluster = _quiescence_cluster(publication_k8s, job=job, pods=pods)

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is False


@pytest.mark.parametrize("read", ["job", "pods"])
@pytest.mark.parametrize("status", [404, 403, 503])
def test_rejected_job_quiescence_observation_errors_cannot_prove_absence(
    publication_k8s: Any, read: str, status: int
) -> None:
    cluster = _quiescence_cluster(publication_k8s)

    def unavailable(*_args: Any, **_kwargs: Any) -> Any:
        raise ApiException(status=status)

    if read == "job":
        cluster._batch.read_namespaced_job = unavailable
    else:
        cluster._core.list_namespaced_pod = unavailable

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is False


def test_rejected_job_quiescence_inventories_the_namespace_without_mutable_labels(
    publication_k8s: Any,
) -> None:
    pod = _quiescence_pod(phase="Running")
    pod["metadata"]["labels"] = {"job-name": "unrelated-job"}
    cluster = _quiescence_cluster(publication_k8s)
    requests: list[tuple[str, dict[str, Any]]] = []

    def inventory(namespace: str, **kwargs: Any) -> dict[str, Any]:
        requests.append((namespace, kwargs))
        return {"items": [] if kwargs.get("label_selector") else [pod]}

    cluster._core.list_namespaced_pod = inventory

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is False
    assert requests
    assert all(namespace == cluster.namespace for namespace, _ in requests)
    assert all(not kwargs.get("label_selector") for _, kwargs in requests)


def test_rejected_job_quiescence_rejects_an_incomplete_pod_inventory(
    publication_k8s: Any,
) -> None:
    cluster = _quiescence_cluster(publication_k8s)
    pages = iter(
        [
            {"metadata": {"continue": "more-pods"}, "items": [_quiescence_pod()]},
            ApiException(status=503),
        ]
    )

    def incomplete(*_args: Any, **_kwargs: Any) -> Any:
        page = next(pages)
        if isinstance(page, Exception):
            raise page
        return page

    cluster._core.list_namespaced_pod = incomplete

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is False


def test_rejected_job_quiescence_rereads_the_uid_after_the_pod_inventory(
    publication_k8s: Any,
) -> None:
    cluster = _quiescence_cluster(publication_k8s)
    reads: list[str] = []

    def read_job(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        uid = "rejected-job-uid" if not reads else "replacement-job-uid"
        reads.append(uid)
        return {
            "metadata": {"uid": uid},
            "status": {"conditions": [{"type": "Complete", "status": "True"}]},
        }

    cluster._batch.read_namespaced_job = read_job

    assert cluster.rejected_job_quiescent("publication-job", "rejected-job-uid") is False
    assert reads == ["rejected-job-uid", "replacement-job-uid"]


def _connect_failure_transport(
    tmp_path: Path, *, name: str, mode: str, failure: str = "rejected_push"
) -> tuple[Path, dict[str, str]]:
    """A fake git that records pushes and can fail connections after clone."""

    wrapper_dir = tmp_path / f"transport-{name}"
    wrapper_dir.mkdir()
    state = tmp_path / f"state-{name}"
    state.mkdir()
    wrapper = wrapper_dir / "git"
    wrapper.write_text(
        """#!/bin/bash
set -eu
subcommand=
skip_next=0
for arg in "$@"; do
  if (( skip_next )); then
    skip_next=0
    continue
  fi
  case "$arg" in
    -c|-C|--git-dir|--work-tree|--namespace|--exec-path|--config-env) skip_next=1 ;;
    -*) ;;
    *) subcommand=$arg; break ;;
  esac
done
if [[ "$subcommand" == push ]]; then
  printf '%s\\n' "${BRANCH:-branch}" >> "$TEST_STATE/pushes"
fi
case "$subcommand" in
  clone|fetch|ls-remote|push) ;;
  *) exec "$TEST_GIT" "$@" ;;
esac
if [[ "$subcommand" == clone ]]; then
  "$TEST_GIT" "$@"
  status=$?
  if [[ $status -eq 0 ]]; then
    : >"$TEST_STATE/cloned"
  fi
  exit $status
fi
if [[ ! -f "$TEST_STATE/cloned" ]]; then
  exec "$TEST_GIT" "$@"
fi
emit_connect_failure() {
  printf '== Info:   Trying 203.0.113.7:443...\\n' >"${GIT_TRACE_CURL:-/dev/null}"
  local abort="fatal: unable to access 'https://github.com/acme-corp/acme-bot.git/':"
  abort+=" Failed to connect to github.com port 443 after 5 ms: Couldn't connect to server"
  echo "$abort" >&2
  exit 1
}
case "$TEST_MODE" in
  recover-once)
    if [[ ! -f "$TEST_STATE/connect-failed" ]]; then
      : >"$TEST_STATE/connect-failed"
      emit_connect_failure
    fi
    ;;
  never-connect)
    printf '%s\\n' "$subcommand" >> "$TEST_STATE/connect-attempts"
    emit_connect_failure
    ;;
  stall-once)
    printf '%s\\n' "$subcommand" >> "$TEST_STATE/network-attempts"
    if [[ ! -f "$TEST_STATE/connect-failed" ]]; then
      : >"$TEST_STATE/connect-failed"
      printf '== Info:   Trying 203.0.113.7:443...\\n' >"${GIT_TRACE_CURL:-/dev/null}"
      exec sleep 30
    fi
    ;;
  post-connect-timeout)
    printf '%s\\n' "$subcommand" >> "$TEST_STATE/network-attempts"
    {
      printf '== Info:   Trying 203.0.113.7:443...\\n'
      printf '== Info: Connected to github.com (203.0.113.7) port 443\\n'
    } >"${GIT_TRACE_CURL:-/dev/null}"
    exec sleep 30
    ;;
  ambiguous-timeout)
    printf '%s\\n' "$subcommand" >> "$TEST_STATE/network-attempts"
    exec sleep 30
    ;;
  multi-address-stall)
    printf '%s\\n' "$subcommand" >> "$TEST_STATE/network-attempts"
    if [[ ! -f "$TEST_STATE/connect-failed" ]]; then
      : >"$TEST_STATE/connect-failed"
      {
        printf '== Info:   Trying [2606:50c0::1]:443...\\n'
        printf '== Info: connect to 2606:50c0::1 port 443 failed: Connection refused\\n'
        printf '== Info:   Trying 203.0.113.7:443...\\n'
      } >"${GIT_TRACE_CURL:-/dev/null}"
      exec sleep 30
    fi
    ;;
  terminal-after-recovery)
    if [[ ! -f "$TEST_STATE/connect-failed" ]]; then
      : >"$TEST_STATE/connect-failed"
      emit_connect_failure
    fi
    if [[ "$subcommand" == push ]]; then
      if [[ "$TEST_FAILURE" == rejected_push ]]; then
        echo " ! [remote rejected] HEAD -> ${BRANCH:-branch} (protected branch hook declined)" >&2
        echo "error: failed to push some refs to 'https://github.com/acme-corp/acme-bot.git'" >&2
      else
        echo "fatal: Authentication failed for 'https://github.com/acme-corp/acme-bot.git/'" >&2
      fi
      exit 1
    fi
    ;;
esac
exec "$TEST_GIT" "$@"
"""
    )
    wrapper.chmod(0o755)
    # A post-failure lookup would find this address, not the one Git tried.
    getent = wrapper_dir / "getent"
    getent.write_text('#!/bin/sh\nprintf "198.51.100.99 STREAM %s\\n" "$2"\n')
    getent.chmod(0o755)
    return wrapper_dir, {
        "TEST_GIT": _git(),
        "TEST_STATE": str(state),
        "TEST_MODE": mode,
        "TEST_FAILURE": failure,
    }


def _retry_resources(module: Any, tmp_path: Path) -> tuple[Path, Any]:
    remote, base_sha = _seed_remote(tmp_path)
    patch = _approved_patch(tmp_path / "seed")
    resources = _publication_resources_for_commit(
        module,
        publication_id=PUBLICATION_ID,
        revision_id=REVISION_ID,
        revision_number=1,
        base_sha=base_sha,
        expected_remote_head=None,
        patch=patch,
    )
    return remote, resources


def test_publish_retries_connect_failure_then_pushes_once(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, resources = _retry_resources(publication_k8s, tmp_path)
    wrapper_dir, extra_env = _connect_failure_transport(
        tmp_path, name="recover", mode="recover-once"
    )
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="recover",
        path_prefix=wrapper_dir,
        extra_env=extra_env,
    )

    assert result.returncode == 0, result.stderr
    pushes = (tmp_path / "state-recover" / "pushes").read_text().splitlines()
    assert pushes == [LINEAGE_BRANCH]
    assert len(updates.read_text().splitlines()) == 1
    assert f"CURIE_COMMIT_SHA={_branch_head(remote)}" in result.stdout


def test_publish_stops_after_connect_attempts_and_logs_host_and_attempted_address(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, resources = _retry_resources(publication_k8s, tmp_path)
    wrapper_dir, extra_env = _connect_failure_transport(
        tmp_path, name="never", mode="never-connect"
    )
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="never",
        path_prefix=wrapper_dir,
        extra_env=extra_env,
    )

    assert result.returncode != 0
    attempts = (tmp_path / "state-never" / "connect-attempts").read_text().splitlines()
    assert attempts == ["ls-remote", "ls-remote", "ls-remote"]
    assert not (tmp_path / "state-never" / "pushes").exists()
    assert updates.read_text() == ""
    assert "CURIE_COMMIT_SHA=" not in result.stdout
    assert "host=github.com" in result.stderr
    assert "address=203.0.113.7" in result.stderr
    assert "198.51.100.99" not in result.stderr


@pytest.mark.parametrize("failure", ["rejected_push", "authentication"])
def test_publish_does_not_retry_terminal_push_failures(
    publication_k8s: Any, tmp_path: Path, failure: str
) -> None:
    remote, resources = _retry_resources(publication_k8s, tmp_path)
    wrapper_dir, extra_env = _connect_failure_transport(
        tmp_path,
        name=f"terminal-{failure}",
        mode="terminal-after-recovery",
        failure=failure,
    )
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal=f"terminal-{failure}",
        path_prefix=wrapper_dir,
        extra_env=extra_env,
    )

    _assert_no_publication(remote, result)
    pushes = (
        tmp_path / f"state-terminal-{failure}" / "pushes"
    ).read_text().splitlines()
    assert pushes == [LINEAGE_BRANCH]
    assert updates.read_text() == ""


def test_publish_retries_confirmed_connect_stall_within_deadline(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, resources = _retry_resources(publication_k8s, tmp_path)
    wrapper_dir, extra_env = _connect_failure_transport(
        tmp_path, name="stall", mode="stall-once"
    )
    extra_env = {**extra_env, "GIT_TIMEOUT_SECONDS": "1"}
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="stall",
        path_prefix=wrapper_dir,
        extra_env=extra_env,
    )

    assert result.returncode == 0, result.stderr
    attempts = (tmp_path / "state-stall" / "network-attempts").read_text().splitlines()
    assert attempts.count("ls-remote") == 2
    pushes = (tmp_path / "state-stall" / "pushes").read_text().splitlines()
    assert pushes == [LINEAGE_BRANCH]
    assert len(updates.read_text().splitlines()) == 1
    assert "host=github.com" in result.stderr
    assert "address=203.0.113.7" in result.stderr
    assert "198.51.100.99" not in result.stderr


@pytest.mark.parametrize("mode", ["post-connect-timeout", "ambiguous-timeout"])
def test_publish_does_not_retry_post_connect_or_ambiguous_timeout(
    publication_k8s: Any, tmp_path: Path, mode: str
) -> None:
    remote, resources = _retry_resources(publication_k8s, tmp_path)
    wrapper_dir, extra_env = _connect_failure_transport(
        tmp_path, name=mode, mode=mode
    )
    extra_env = {**extra_env, "GIT_TIMEOUT_SECONDS": "1"}
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal=mode,
        path_prefix=wrapper_dir,
        extra_env=extra_env,
    )

    assert result.returncode != 0
    assert (tmp_path / f"state-{mode}" / "network-attempts").read_text().splitlines() == [
        "ls-remote"
    ]
    assert not (tmp_path / f"state-{mode}" / "pushes").exists()
    assert updates.read_text() == ""
    assert "CURIE_COMMIT_SHA=" not in result.stdout


def test_publish_logs_every_attempted_address_from_a_multi_address_stall(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, resources = _retry_resources(publication_k8s, tmp_path)
    wrapper_dir, extra_env = _connect_failure_transport(
        tmp_path, name="multi", mode="multi-address-stall"
    )
    extra_env = {**extra_env, "GIT_TIMEOUT_SECONDS": "1"}
    updates = _record_pushes(remote)
    result = _run_generated_publish_script(
        tmp_path,
        resources,
        remote=remote,
        ordinal="multi",
        path_prefix=wrapper_dir,
        extra_env=extra_env,
    )

    assert result.returncode == 0, result.stderr
    attempts = (tmp_path / "state-multi" / "network-attempts").read_text().splitlines()
    assert attempts.count("ls-remote") == 2
    assert (tmp_path / "state-multi" / "pushes").read_text().splitlines() == [LINEAGE_BRANCH]
    assert len(updates.read_text().splitlines()) == 1
    assert "host=github.com" in result.stderr
    assert "address=[2606:50c0::1]" in result.stderr
    assert "address=203.0.113.7" in result.stderr


def _register_previous_script(
    monkeypatch: pytest.MonkeyPatch,
    module: Any,
    expected_script: str,
    previous_script: str,
) -> None:
    expected_digest = hashlib.sha256(expected_script.encode()).hexdigest()
    previous_digest = hashlib.sha256(previous_script.encode()).hexdigest()
    monkeypatch.setitem(
        module._PUBLICATION_SCRIPT_PREDECESSORS, expected_digest, frozenset({previous_digest})
    )


def test_prepare_resources_tolerate_only_an_immutable_script_upgrade(
    publication_k8s: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload = replace(
        _payload(publication_k8s),
        publication_mode="base_conflict_merge",
        base_sha="c" * 40,
        expected_prior_head=PRIOR_HEAD,
        expected_remote_head=PRIOR_HEAD,
        lineage_base_sha="f" * 40,
    )
    resources = publication_k8s.build_publication_resources(
        payload,
        credential=WRITE_CREDENTIAL,
        settings=_settings(publication_k8s),
        prepare_merge=True,
    )
    cluster, core, batch = _fake_cluster(publication_k8s)
    cluster.apply(resources)
    observed = core.config_maps[resources.names.config_map]
    previous_script = "#!/bin/bash\n# previous Curie release\n"
    observed["data"]["publish.sh"] = previous_script

    with pytest.raises(publication_k8s.PublicationResourceError, match="payload mismatch") as exc:
        cluster.validate_existing_prepare(resources)
    assert not isinstance(exc.value, publication_k8s.PublicationScriptMismatch)

    _register_previous_script(
        monkeypatch,
        publication_k8s,
        publication_k8s._CONFLICT_PREPARE_SCRIPT,
        previous_script,
    )
    with pytest.raises(publication_k8s.PublicationScriptMismatch):
        cluster.validate_existing(resources)
    cluster.validate_existing_prepare(resources)

    batch.jobs[resources.names.job]["spec"]["backoffLimit"] = 1
    with pytest.raises(publication_k8s.PublicationResourceError, match="spec mismatch"):
        cluster.validate_existing_prepare(resources)
    batch.jobs[resources.names.job]["spec"]["backoffLimit"] = 0

    observed["binaryData"]["changes.patch"] = base64.b64encode(b"tampered").decode()
    with pytest.raises(publication_k8s.PublicationResourceError, match="payload mismatch") as exc:
        cluster.validate_existing_prepare(resources)
    assert not isinstance(exc.value, publication_k8s.PublicationScriptMismatch)


def test_apply_replaces_validated_predecessor_configmap_without_job_and_keeps_checks(
    publication_k8s: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    cluster, core, batch = _fake_cluster(publication_k8s)
    resources = _resources(publication_k8s)
    cluster.apply(resources)
    config_name = resources.names.config_map
    secret_name = resources.names.secret
    job_name = resources.names.job
    old_script = "#!/bin/bash\n# previous Curie release\n"
    old_config_map = core.config_maps[config_name]
    old_config_map["data"]["publish.sh"] = old_script
    old_config_map_uid = old_config_map["metadata"]["uid"]
    old_secret = core.secrets[secret_name]
    old_secret_uid = old_secret["metadata"]["uid"]
    old_secret["data"]["credential"] = base64.b64encode(b"old-credential").decode()
    del batch.jobs[job_name]
    created_before = (list(core.created), list(batch.created))

    with pytest.raises(publication_k8s.PublicationResourceError, match="payload mismatch") as exc:
        cluster.apply(resources)
    assert not isinstance(exc.value, publication_k8s.PublicationScriptMismatch)
    assert core.config_map_deletes == []
    assert core.secret_deletes == []
    assert (core.created, batch.created) == created_before

    _register_previous_script(
        monkeypatch,
        publication_k8s,
        publication_k8s._PUBLISH_SCRIPT,
        old_script,
    )
    original_owner_uid = old_config_map["metadata"]["ownerReferences"][0]["uid"]
    old_config_map["metadata"]["ownerReferences"][0]["uid"] = "foreign-owner-uid"
    with pytest.raises(publication_k8s.PublicationResourceError, match="metadata contract"):
        cluster.apply(resources)
    assert core.config_map_deletes == []
    assert core.secret_deletes == []
    assert (core.created, batch.created) == created_before
    old_config_map["metadata"]["ownerReferences"][0]["uid"] = original_owner_uid

    cluster.apply(resources)

    assert core.config_map_deletes == [
        (config_name, {"preconditions": {"uid": old_config_map_uid}})
    ]
    assert core.secret_deletes == [
        (secret_name, {"preconditions": {"uid": old_secret_uid}})
    ]
    assert (
        core.config_maps[config_name]["data"]["publish.sh"]
        == resources.config_map["data"]["publish.sh"]
    )
    assert (
        base64.b64decode(core.secrets[secret_name]["data"]["credential"]).decode()
        == WRITE_CREDENTIAL
    )
    assert batch.created == [job_name, job_name]


# Git warns about trailing whitespace and prints the line it found.
_PRIVATE_LINE = "private = 'source line'   "
_WHITESPACE_PATCH = (
    "diff --git a/private.py b/private.py\n"
    "new file mode 100644\n"
    "--- /dev/null\n"
    "+++ b/private.py\n"
    "@@ -0,0 +1 @@\n"
    f"+{_PRIVATE_LINE}\n"
).encode()


def _assert_pushed_without_printing_the_patch(
    remote: Path, result: subprocess.CompletedProcess[str]
) -> None:
    assert result.returncode == 0, result.stderr
    assert "CURIE_COMMIT_SHA=" in result.stdout
    assert _PRIVATE_LINE.strip() not in result.stdout + result.stderr
    # The approved bytes reach the branch unchanged.
    pushed = subprocess.run(
        [_git(), "-C", str(remote), "show", f"{_branch_head(remote)}:private.py"],
        check=True,
        capture_output=True,
        text=True,
    )
    assert pushed.stdout == f"{_PRIVATE_LINE}\n"


def test_publish_and_recovery_logs_never_show_patch_lines(
    publication_k8s: Any, tmp_path: Path
) -> None:
    remote, base_sha = _seed_remote(tmp_path)
    published = _run_recovery(
        publication_k8s,
        tmp_path,
        remote,
        base_sha,
        ordinal="publish",
        adoptable=(),
        patch=_WHITESPACE_PATCH,
    )
    _assert_pushed_without_printing_the_patch(remote, published)

    _repo_git(remote, "update-ref", "-d", f"refs/heads/{LINEAGE_BRANCH}")
    _push_predecessor(publication_k8s, tmp_path, remote, base_sha, patch=_WHITESPACE_PATCH)
    adopted = _run_recovery(
        publication_k8s, tmp_path, remote, base_sha, ordinal="adopt", patch=_WHITESPACE_PATCH
    )
    assert "CURIE_ADOPTED_REVISION=" in adopted.stdout
    _assert_pushed_without_printing_the_patch(remote, adopted)


def test_conflict_logs_never_show_patch_lines(publication_k8s: Any, tmp_path: Path) -> None:
    remote, payload = _conflict_payload(publication_k8s, tmp_path)
    payload = replace(payload, patch=_WHITESPACE_PATCH, expected_merge_sha=None)
    prepared = _run_generated_publish_script(
        tmp_path,
        publication_k8s.build_publication_resources(
            payload,
            credential=BASIC_TEST_CREDENTIAL,
            settings=_settings(publication_k8s),
            prepare_merge=True,
        ),
        remote=remote,
        ordinal="private-prepare",
    )
    assert prepared.returncode == 0, prepared.stderr
    assert _PRIVATE_LINE.strip() not in prepared.stdout + prepared.stderr

    merge_sha = prepared.stdout.strip().removeprefix("CURIE_PREPARED_MERGE_SHA=")
    pushed = _run_generated_publish_script(
        tmp_path,
        _build(publication_k8s, replace(payload, expected_merge_sha=merge_sha)),
        remote=remote,
        ordinal="private-push",
    )
    _assert_pushed_without_printing_the_patch(remote, pushed)


@pytest.mark.parametrize(
    ("script_name", "released_digest"),
    [
        (
            "_PUBLISH_SCRIPT",
            "95df53edda13805b9b8f4c5a55bdad965288441b695b1d06f808de2dab6a81f8",
        ),
        (
            "_CONFLICT_PREPARE_SCRIPT",
            "26fa42aeeefca355e6c617fb0fabaf40725e8c241b573f1e97320d69517e62c0",
        ),
        (
            "_CONFLICT_PUBLISH_SCRIPT",
            "b210ad99f62742b64402d1da0b8144b9067314e398a6aff84a15a0965ac9558a",
        ),
    ],
)
def test_scripts_of_releases_before_the_quiet_apply_stay_known(
    publication_k8s: Any, script_name: str, released_digest: str
) -> None:
    """An upgrade from 0.18.6 to 0.18.9 meets ConfigMaps that hold these scripts."""

    script = getattr(publication_k8s, script_name)
    released = script.replace(" --whitespace=nowarn", "")
    assert hashlib.sha256(released.encode()).hexdigest() == released_digest
    expected = {
        "metadata": {
            "name": "curie-publication-1",
            "namespace": "curie",
            "labels": {},
            "annotations": {},
            "ownerReferences": [],
        },
        "immutable": True,
        "binaryData": {"changes.patch": "cGF0Y2g="},
        "data": {"publish.sh": script},
    }
    observed = deepcopy(expected)
    observed["data"]["publish.sh"] = released

    with pytest.raises(publication_k8s.PublicationScriptMismatch):
        publication_k8s.validate_adopted_resource("ConfigMap", expected, observed)
