"""kubeconform must validate against vendored schemas, never a remote host.

On 2026-12-26 the main push run failed because every kubeconform schema
download from raw.githubusercontent.com gave up after 3 attempts. These
tests pin the fix: each validation invocation in helm-ci.yaml passes a
local -schema-location under the chart, the vendored files match their
SHA256SUMS manifest exactly, and the coverage exemptions name only kinds
that have no upstream v1.29.0 schema.
"""

from __future__ import annotations

import hashlib
import json
import re
import subprocess
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
HELM_CI = REPO_ROOT / ".github" / "workflows" / "helm-ci.yaml"
SCHEMA_ROOT = REPO_ROOT / "charts" / "curie" / "ci" / "kubeconform-schemas"
SCHEMA_DIR = SCHEMA_ROOT / "v1.29.0-standalone-strict"
MANIFEST = SCHEMA_ROOT / "SHA256SUMS"
EXEMPTIONS = SCHEMA_ROOT / "NO-UPSTREAM-SCHEMA.txt"

MODULE = Path(__file__).resolve().parents[1]
_YAML_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)


def _validation_bodies() -> list[tuple[str, str]]:
    doc = yaml.load(HELM_CI.read_text(), Loader=_YAML_LOADER)
    bodies: list[tuple[str, str]] = []
    for job_id, job in doc["jobs"].items():
        for step in job.get("steps", []):
            body = step.get("run", "") if isinstance(step, dict) else ""
            if "kubeconform" in body and "-kubernetes-version" in body:
                bodies.append((f"{job_id} :: {step.get('name')}", body))
    return bodies


def test_every_kubeconform_validation_uses_local_vendored_schemas() -> None:
    bodies = _validation_bodies()
    assert len(bodies) == 5, f"expected 5 kubeconform validation steps, got {bodies}"
    gaps = []
    for name, body in bodies:
        if "-strict" not in body:
            gaps.append(f"{name}: missing -strict")
        if '-kubernetes-version "$KUBE_VERSION"' not in body:
            gaps.append(f"{name}: kubernetes version is not pinned via $KUBE_VERSION")
        match = re.search(r"-schema-location\s+(\S+)", body)
        if match is None:
            gaps.append(f"{name}: no -schema-location, so kubeconform uses its remote default")
            continue
        location = match.group(1).strip("\"'")
        if "http://" in location or "https://" in location:
            gaps.append(f"{name}: remote schema location {location}")
        if "kubeconform-schemas/" not in location:
            gaps.append(f"{name}: schema location is not the vendored tree: {location}")
        if (
            not body.lstrip().startswith("set -euo pipefail")
            and "set -euo pipefail" not in body.split("kubeconform")[0]
        ):
            gaps.append(f"{name}: validation does not run under set -euo pipefail")
    assert not gaps, "\n".join(gaps)


def test_ignore_missing_schemas_placement_is_unchanged() -> None:
    bodies = _validation_bodies()
    with_ignore = [name for name, body in bodies if "-ignore-missing-schemas" in body]
    without = [name for name, body in bodies if "-ignore-missing-schemas" not in body]
    assert len(with_ignore) == 4, with_ignore
    assert len(without) == 1 and "api ingress" in without[0], without


def test_vendored_schemas_match_manifest_exactly() -> None:
    assert SCHEMA_DIR.is_dir(), f"missing vendored schema directory {SCHEMA_DIR}"
    expected: dict[str, str] = {}
    for line in MANIFEST.read_text().splitlines():
        if not line.strip():
            continue
        digest, name = line.split()
        expected[name.lstrip("*")] = digest
    prefix = SCHEMA_DIR.name + "/"
    assert all(name.startswith(prefix) for name in expected), sorted(expected)
    actual = {prefix + p.name for p in SCHEMA_DIR.glob("*.json")}
    assert actual == set(expected), (
        f"vendored files and SHA256SUMS disagree: "
        f"only on disk={sorted(actual - set(expected))}, "
        f"only in manifest={sorted(set(expected) - actual)}"
    )
    for name, digest in expected.items():
        path = SCHEMA_ROOT / name
        assert hashlib.sha256(path.read_bytes()).hexdigest() == digest, name
        parsed = json.loads(path.read_text())
        assert isinstance(parsed, dict) and parsed, name
    # The repo .gitignore drops *secret* paths, which silently dropped
    # secret-v1.json from the first commit of this set. Every manifest file
    # must actually be tracked, or CI verifies a file that is not there.
    tracked = subprocess.check_output(
        ["git", "ls-files", "--", str(SCHEMA_DIR.relative_to(REPO_ROOT))],
        cwd=REPO_ROOT,
        text=True,
    )
    tracked_names = {prefix + Path(line).name for line in tracked.splitlines() if line}
    assert tracked_names == actual, (
        f"vendored files not tracked by git: {sorted(actual - tracked_names)}"
    )


def test_coverage_exemptions_name_only_unpublished_kinds() -> None:
    assert EXEMPTIONS.is_file(), f"missing {EXEMPTIONS}"
    entries = [
        tuple(line.split())
        for line in EXEMPTIONS.read_text().splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    ]
    assert entries == sorted(set(entries)), "exemptions must be sorted and unique"
    for api_version, kind in entries:
        vendored = SCHEMA_DIR / _schema_filename(api_version, kind)
        assert not vendored.exists(), (
            f"{api_version} {kind} is exempted but {vendored.name} is vendored; "
            "remove the exemption or the file"
        )


def _schema_filename(api_version: str, kind: str) -> str:
    resource = kind.lower()
    if "/" in api_version:
        group, version = api_version.split("/", 1)
        return f"{resource}-{group.split('.')[0]}-{version}.json"
    return f"{resource}-{api_version}.json"


def test_fetch_script_pins_upstream_commit_and_version() -> None:
    script = (SCHEMA_ROOT / "fetch-schemas.sh").read_text()
    assert "yannh/kubernetes-json-schema" in script
    assert re.search(r"UPSTREAM_COMMIT=\"[0-9a-f]{40}\"", script), script[:400]
    assert "-standalone-strict" in script
    assert 'KUBE_VERSION="${1:-1.29.0}"' in script
    assert MODULE.is_dir()
