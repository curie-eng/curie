"""The scripted factory CI legs install the API image ci-images built.

The source-built fixtures rebuild apps/api/Dockerfile unless the caller names a
prebuilt candidate. That rebuild fetches uv from PyPI, which the Docker Hub
mirror does not cover, and a connection reset there failed a nightly on a SHA
whose other runs passed. Every leg that runs one of these fixtures must hand it
the image the job already loaded.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest
import yaml
from c4_candidate_artifacts import (
    containerd_image_references,
    require_supplied_cli_or_cargo,
    supplied_candidate_image,
    supplied_candidate_images,
)
from kind_install import (
    CANDIDATE_CLI_ENV,
    CANDIDATE_IMAGES_ENV,
    SUPPLIED_API_IMAGE_ENV,
    supplied_api_image,
    supplied_candidate_cli,
)

ROOT = Path(__file__).resolve().parents[3]
SOURCE_BUILT = (
    "test_c4_initial_binding.py",
    "test_c4_static_token_rotation.py",
    "test_c4_cluster_up.py",
)


def test_scripted_factory_legs_supply_the_loaded_api_image() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yaml").read_text())
    steps = workflow["jobs"]["e2e-scripted-factory"]["steps"]
    loaded = [step for step in steps if step.get("uses") == "./.github/actions/load-ci-images"]
    assert loaded and "api" in loaded[0]["with"]["images"]
    tagged = "\n".join(step.get("run", "") for step in steps)
    running = [
        step
        for step in steps
        if "pytest" in step.get("run", "") and any(name in step["run"] for name in SOURCE_BUILT)
    ]
    assert len(running) == 5
    for step in running:
        env = step.get("env", {})
        image = env.get(SUPPLIED_API_IMAGE_ENV)
        assert image == "curie-ci/api:candidate", step["name"]
        assert env.get(CANDIDATE_CLI_ENV) == "${{ github.workspace }}/cli/target/release/curie", (
            step["name"]
        )
        assert env.get(CANDIDATE_IMAGES_ENV) == "curie-ci/{component}:candidate", step["name"]
        # The image must be the one loaded, not a name a later rename orphans.
        assert f"docker tag {image} " in tagged, step["name"]


def test_supplied_candidate_cli_resolves_executable_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv(CANDIDATE_CLI_ENV, raising=False)
    assert supplied_candidate_cli() is None

    executable = tmp_path / "curie"
    executable.write_text("#!/bin/sh\nexit 0\n")
    executable.chmod(0o755)
    monkeypatch.setenv(CANDIDATE_CLI_ENV, str(executable))
    assert supplied_candidate_cli() == executable

    non_executable = tmp_path / "curie-noexec"
    non_executable.write_text("not executable\n")
    non_executable.chmod(0o644)
    monkeypatch.setenv(CANDIDATE_CLI_ENV, str(non_executable))
    with pytest.raises(RuntimeError, match=CANDIDATE_CLI_ENV):
        supplied_candidate_cli()

    monkeypatch.setenv(CANDIDATE_CLI_ENV, str(tmp_path / "missing"))
    with pytest.raises(RuntimeError, match=CANDIDATE_CLI_ENV):
        supplied_candidate_cli()


def test_supplied_api_image_supports_direct_template_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(SUPPLIED_API_IMAGE_ENV, raising=False)
    monkeypatch.delenv(CANDIDATE_IMAGES_ENV, raising=False)
    assert supplied_api_image() is None

    monkeypatch.setenv(CANDIDATE_IMAGES_ENV, "curie-ci/{component}:candidate")
    assert supplied_api_image() == "curie-ci/api:candidate"

    monkeypatch.setenv(SUPPLIED_API_IMAGE_ENV, "custom/api:tag")
    assert supplied_api_image() == "custom/api:tag"

    monkeypatch.delenv(SUPPLIED_API_IMAGE_ENV, raising=False)
    monkeypatch.setenv(CANDIDATE_IMAGES_ENV, "curie-ci/api:missing-placeholder")
    with pytest.raises(RuntimeError, match=CANDIDATE_IMAGES_ENV):
        supplied_api_image()


def test_supplied_candidate_images_resolves_components_and_fails_closed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv(CANDIDATE_IMAGES_ENV, raising=False)
    assert supplied_candidate_image("api") is None
    assert supplied_candidate_images(("api", "worker", "ui", "runner")) is None

    monkeypatch.setenv(CANDIDATE_IMAGES_ENV, "curie-ci/{component}:candidate")
    assert supplied_candidate_image("runner") == "curie-ci/runner:candidate"
    assert supplied_candidate_images(("api", "worker", "ui", "runner")) == {
        "api": "curie-ci/api:candidate",
        "worker": "curie-ci/worker:candidate",
        "ui": "curie-ci/ui:candidate",
        "runner": "curie-ci/runner:candidate",
    }

    for invalid in (
        "curie-ci/api:candidate",
        "curie-ci/{component}",
        "curie-ci/{component}:{unknown}",
    ):
        monkeypatch.setenv(CANDIDATE_IMAGES_ENV, invalid)
        with pytest.raises(RuntimeError, match=CANDIDATE_IMAGES_ENV):
            supplied_candidate_images(("api", "worker"))

    assert containerd_image_references("curie-c4-api:abc123") == {
        "curie-c4-api:abc123",
        "docker.io/library/curie-c4-api:abc123",
    }
    assert containerd_image_references("curie-ci/api:candidate") == {
        "curie-ci/api:candidate",
        "docker.io/curie-ci/api:candidate",
    }
    assert containerd_image_references("localhost:5000/curie-ci/api:candidate") == {
        "localhost:5000/curie-ci/api:candidate",
    }
    assert containerd_image_references("ghcr.io/curie-eng/curie-api:candidate") == {
        "ghcr.io/curie-eng/curie-api:candidate",
    }

    assert require_supplied_cli_or_cargo(None) == ("cargo",)
    assert require_supplied_cli_or_cargo(tmp_path / "curie") == ()


def test_sre_bot_observability_runtime_candidate_runner_image_helper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = ROOT / "examples/tests/test_sre_bot_observability_runtime.py"
    spec = importlib.util.spec_from_file_location("sre_obs_runtime_under_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)

    monkeypatch.delenv(module.CANDIDATE_RUNNER_IMAGE_ENV, raising=False)
    monkeypatch.delenv(module.CANDIDATE_IMAGES_ENV, raising=False)
    assert module._supplied_candidate_runner_image() is None

    monkeypatch.setenv(module.CANDIDATE_IMAGES_ENV, "curie-ci/{component}:candidate")
    assert module._supplied_candidate_runner_image() == "curie-ci/runner:candidate"

    monkeypatch.setenv(module.CANDIDATE_RUNNER_IMAGE_ENV, "custom/runner:tag")
    assert module._supplied_candidate_runner_image() == "custom/runner:tag"

    monkeypatch.delenv(module.CANDIDATE_RUNNER_IMAGE_ENV, raising=False)
    monkeypatch.setenv(module.CANDIDATE_IMAGES_ENV, "curie-ci/runner:missing-placeholder")
    with pytest.raises(RuntimeError, match=module.CANDIDATE_IMAGES_ENV):
        module._supplied_candidate_runner_image()


def test_released_upgrade_and_ci_speed_wiring() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yaml").read_text())
    jobs = workflow["jobs"]

    upgrade_steps = jobs["e2e-released-upgrade"]["steps"]
    assert not any("rustup toolchain install" in step.get("run", "") for step in upgrade_steps)
    migration_step = next(
        step
        for step in upgrade_steps
        if "test_c4_upgrade_migration.py" in step.get("run", "")
    )
    assert migration_step["env"][CANDIDATE_CLI_ENV] == (
        "${{ github.workspace }}/cli/target/release/curie"
    )
    assert migration_step["env"][CANDIDATE_IMAGES_ENV] == "curie-ci/{component}:candidate"

    for job_id in ("python-container-fixtures", "python-dry-run-fixture"):
        steps = jobs[job_id]["steps"]
        checkout = steps[0]
        assert checkout["uses"] == "actions/checkout@v7"
        assert "fetch-depth" not in (checkout.get("with") or {})
        rust_cache = [
            step for step in steps if str(step.get("uses", "")).startswith("Swatinem/rust-cache@")
        ]
        assert len(rust_cache) == 1, job_id
        assert rust_cache[0]["with"]["save-if"] is False

    forge_steps = jobs["forge-instance-regression"]["steps"]
    forge_cache = [
        step for step in forge_steps if str(step.get("uses", "")).startswith("Swatinem/rust-cache@")
    ]
    assert len(forge_cache) == 1
    assert forge_cache[0]["with"]["save-if"] is False

    static_steps = jobs["python-static"]["steps"]
    mypy_index = next(i for i, step in enumerate(static_steps) if step.get("name") == "Mypy")
    cache_step = static_steps[mypy_index - 1]
    assert cache_step["uses"].startswith("actions/cache@")
    assert cache_step["with"]["path"] == ".mypy_cache"
    assert "name" not in cache_step
