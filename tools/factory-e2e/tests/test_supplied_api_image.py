"""The scripted factory CI legs install the API image ci-images built.

The source-built fixtures rebuild apps/api/Dockerfile unless the caller names a
prebuilt candidate. That rebuild fetches uv from PyPI, which the Docker Hub
mirror does not cover, and a connection reset there failed a nightly on a SHA
whose other runs passed. Every leg that runs one of these fixtures must hand it
the image the job already loaded.
"""

from __future__ import annotations

from pathlib import Path

import yaml
from kind_install import SUPPLIED_API_IMAGE_ENV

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
        image = step.get("env", {}).get(SUPPLIED_API_IMAGE_ENV)
        assert image == "curie-ci/api:candidate", step["name"]
        # The image must be the one loaded, not a name a later rename orphans.
        assert f"docker tag {image} " in tagged, step["name"]
