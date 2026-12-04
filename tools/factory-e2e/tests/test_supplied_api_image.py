"""The scripted factory CI legs install the API image ci-images built.

The source-built fixtures rebuild apps/api/Dockerfile unless the caller names a
prebuilt candidate. That rebuild fetches uv from PyPI, which the Docker Hub
mirror does not cover, and a connection reset there failed a nightly on a SHA
whose other runs passed. Every leg that runs one of these fixtures must hand it
the image the job already loaded.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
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
