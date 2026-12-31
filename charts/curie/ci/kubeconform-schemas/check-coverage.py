#!/usr/bin/env python3
"""Fail if the vendored kubeconform schemas drift from what the chart renders.

CI validates rendered manifests with kubeconform -ignore-missing-schemas on
the six overlay steps, so a core kind whose schema file is missing from
v<version>-standalone-strict/ would be silently skipped. This check renders
every shipped overlay (plus the API ingress template shard 2 validates) and
asserts the three-way contract:

1. Every rendered kind has a vendored schema file, or is listed in
   NO-UPSTREAM-SCHEMA.txt (kinds with no upstream v1.29.0 schema).
2. Every exemption is actually rendered (no stale exemptions).
3. Every vendored schema file is actually rendered (no stale vendoring).

The filename mapping mirrors kubeconform's ResourceKind/KindSuffix
template: lowercased kind, then "-" + first group component + "-" +
version for grouped kinds, or "-" + version for the core group.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[3]
CHART = REPO_ROOT / "charts" / "curie"
KUBE_VERSION = os.environ.get("KUBE_VERSION", "1.29.0")
SCHEMA_DIR = HERE / f"v{KUBE_VERSION}-standalone-strict"

RENDERS: tuple[tuple[str, ...], ...] = (
    ("template", str(CHART)),
    ("template", str(CHART), "-f", str(CHART / "values-dev.yaml")),
    (
        "template",
        str(CHART),
        "-f",
        str(CHART / "values-dev.yaml"),
        "-f",
        str(CHART / "values-e2e-nogvisor.yaml"),
    ),
    ("template", str(CHART), "-f", str(CHART / "values-external.yaml")),
    (
        "template",
        str(CHART),
        "--set",
        "langfuse.deploy=false",
        "--set",
        "langfuse.disabled=true",
        "--set",
        "clickhouse.deploy=false",
        "--set",
        "otelCollector.deploy=false",
        "--set",
        "otelCollector.telemetryDisabled=true",
    ),
    ("template", str(CHART), "-f", str(CHART / "values-k3s-light.yaml")),
    (
        "template",
        "ingress-schema",
        str(CHART),
        "--set",
        "api.ingress.enabled=true",
        "--set",
        "api.ingress.host=api.example.com",
        "-s",
        "templates/api-ingress.yaml",
    ),
)


def schema_filename(api_version: str, kind: str) -> str:
    resource = kind.lower()
    if "/" in api_version:
        group, version = api_version.split("/", 1)
        return f"{resource}-{group.split('.')[0]}-{version}.json"
    return f"{resource}-{api_version}.json"


def load_exemptions() -> set[tuple[str, str]]:
    entries: set[tuple[str, str]] = set()
    for line in (HERE / "NO-UPSTREAM-SCHEMA.txt").read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            api_version, kind = line.split()
            entries.add((api_version, kind))
    return entries


def main() -> int:
    if not SCHEMA_DIR.is_dir():
        print(f"missing vendored schema directory: {SCHEMA_DIR}", file=sys.stderr)
        return 1
    vendored = {p.name for p in SCHEMA_DIR.glob("*.json")}
    exemptions = load_exemptions()

    rendered_kinds: set[tuple[str, str]] = set()
    for args in RENDERS:
        rendered = subprocess.run(
            ["helm", *args], capture_output=True, text=True, check=True
        ).stdout
        # Normalize like the CI steps do so duplicate keys collapse.
        for doc in yaml.safe_load_all(rendered):
            if doc:
                rendered_kinds.add((doc["apiVersion"], doc["kind"]))

    failures: list[str] = []
    used_exemptions: set[tuple[str, str]] = set()
    used_files: set[str] = set()
    for api_version, kind in sorted(rendered_kinds):
        filename = schema_filename(api_version, kind)
        if filename in vendored:
            used_files.add(filename)
        elif (api_version, kind) in exemptions:
            used_exemptions.add((api_version, kind))
        else:
            failures.append(
                f"{api_version} {kind}: no vendored schema ({filename}) and not "
                "listed in NO-UPSTREAM-SCHEMA.txt; -ignore-missing-schemas would "
                "silently skip it. Vendor the schema (see fetch-schemas.sh)."
            )
    for entry in sorted(exemptions - used_exemptions):
        failures.append(
            f"{entry[0]} {entry[1]}: exemption is stale, the chart no longer "
            "renders it. Remove it from NO-UPSTREAM-SCHEMA.txt."
        )
    for filename in sorted(vendored - used_files):
        failures.append(
            f"{filename}: vendored schema is not rendered by any overlay. "
            "Remove it or fix the coverage render list."
        )

    if failures:
        print("kubeconform schema coverage failed:", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        return 1
    print(
        f"kubeconform schema coverage ok: {len(rendered_kinds)} rendered kinds, "
        f"{len(used_files)} vendored schemas, {len(used_exemptions)} exemptions"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
