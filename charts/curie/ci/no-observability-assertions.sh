#!/usr/bin/env bash
set -euo pipefail

# Issue #6323: local Kubernetes installs can opt out of the observability stack
# (Langfuse, ClickHouse, and the OpenTelemetry Collector) via
# `curie cluster up --no-observability` or explicit Helm values:
#   langfuse.deploy=false
#   langfuse.disabled=true
#   clickhouse.deploy=false
#   otelCollector.deploy=false
#   otelCollector.telemetryDisabled=true
#
# This script verifies:
# 1. Rendering with observability disabled produces zero Langfuse, ClickHouse,
#    OTel Collector, or AVX preflight resources, and sets LANGFUSE_HOST to ""
#    on api and worker while omitting OTEL_EXPORTER_OTLP_ENDPOINT.
# 2. security.checkDefaultCredentials=true succeeds without Langfuse secrets or
#    OTel auth headers when observability is disabled.
# 3. Contradictory langfuse.disabled=true combinations fail closed.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHART="$(cd "$SCRIPT_DIR/.." && pwd)"
TMP="$(mktemp -d)"

cleanup() {
  [[ -n "${TMP:-}" && -d "$TMP" ]] && rm -rf -- "$TMP"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

NO_OBS_ARGS=(
  --set langfuse.deploy=false
  --set langfuse.disabled=true
  --set clickhouse.deploy=false
  --set otelCollector.deploy=false
  --set otelCollector.telemetryDisabled=true
)

assert_rendered_manifests() {
  local dir="$1"
  local mode="$2"
  python3 - "$dir" "$mode" <<'PY'
import pathlib
import sys

import yaml


def die(message: str) -> None:
    raise SystemExit(message)


root = pathlib.Path(sys.argv[1])
mode = sys.argv[2]
docs = []
for path in sorted(root.rglob("*.yaml")):
    for doc in yaml.safe_load_all(path.read_text()):
        if isinstance(doc, dict):
            docs.append((path, doc))

if not docs:
    die(f"{mode}: Helm wrote no YAML documents")

forbidden_tokens = ("langfuse", "clickhouse", "otel-collector", "avx")
unexpected = [
    f"{doc.get('kind', '')}/{(doc.get('metadata') or {}).get('name', '')} ({path.name})"
    for path, doc in docs
    if any(
        token in (doc.get("metadata") or {}).get("name", "").lower()
        for token in forbidden_tokens
    )
]
if unexpected:
    die(f"{mode}: unexpected observability resources rendered: {', '.join(unexpected)}")


def find_deployment(name: str) -> dict:
    matches = [
        doc
        for _, doc in docs
        if doc.get("kind") == "Deployment"
        and (doc.get("metadata") or {}).get("name") == name
    ]
    if len(matches) != 1:
        die(f"expected exactly one Deployment/{name}, found {len(matches)}")
    return matches[0]


def env_entries(deployment: dict, var_name: str) -> list[dict]:
    return [
        entry
        for container in deployment.get("spec", {})
        .get("template", {})
        .get("spec", {})
        .get("containers", [])
        for entry in container.get("env", [])
        if entry.get("name") == var_name
    ]


if mode == "no-obs":
    for deploy_name in ("curie-api", "curie-worker"):
        dep = find_deployment(deploy_name)
        lf_entries = env_entries(dep, "LANGFUSE_HOST")
        if len(lf_entries) != 1:
            die(
                f"Deployment/{deploy_name}: expected one LANGFUSE_HOST entry, found {len(lf_entries)}"
            )
        value = lf_entries[0].get("value")
        if value != "":
            die(f"Deployment/{deploy_name}: expected LANGFUSE_HOST='', got {value!r}")

        otel_entries = env_entries(dep, "OTEL_EXPORTER_OTLP_ENDPOINT")
        if otel_entries:
            die(
                f"Deployment/{deploy_name}: expected no OTEL_EXPORTER_OTLP_ENDPOINT when telemetryDisabled=true, "
                f"found {otel_entries!r}"
            )
    print(
        "Verified: zero observability resources rendered, LANGFUSE_HOST='' on api and worker, no OTLP endpoint"
    )
elif mode == "k3s-light":
    prewarm = [
        doc
        for _, doc in docs
        if doc.get("kind") == "DaemonSet"
        and "prewarm" in (doc.get("metadata") or {}).get("name", "")
    ]
    if prewarm:
        die("values-k3s-light.yaml must not render the runner-prewarm DaemonSet")

    warm_pools = [doc for _, doc in docs if doc.get("kind") == "SandboxWarmPool"]
    if len(warm_pools) != 1 or warm_pools[0].get("spec", {}).get("replicas") != 0:
        die(
            f"values-k3s-light.yaml must render one SandboxWarmPool with replicas=0, got {warm_pools!r}"
        )

    for deploy_name in ("curie-api", "curie-worker", "curie-ui"):
        dep = find_deployment(deploy_name)
        containers = dep.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
        policies = [c.get("imagePullPolicy") for c in containers]
        if not policies or any(p != "IfNotPresent" for p in policies):
            die(
                f"values-k3s-light.yaml: Deployment/{deploy_name} expected imagePullPolicy=IfNotPresent, got {policies!r}"
            )
    print(
        "Verified: values-k3s-light.yaml renders no observability resources, no runner-prewarm, warmPool.replicas=0, and IfNotPresent pullPolicy"
    )
else:
    die(f"unknown assertion mode: {mode}")
PY
}

echo "=== Render: observability disabled (default credentials) ==="
helm template curie "$CHART" --output-dir "$TMP/no-obs" "${NO_OBS_ARGS[@]}" >/dev/null
assert_rendered_manifests "$TMP/no-obs" no-obs

echo "=== Render: observability disabled with security.checkDefaultCredentials=true ==="
helm template curie "$CHART" \
  "${NO_OBS_ARGS[@]}" \
  --set security.checkDefaultCredentials=true \
  --set api.apiKey=non-default-api-key \
  --set postgres.password=non-default-pg-password \
  --set valkey.password=non-default-valkey-password \
  --set rustfs.secretKey=non-default-rustfs-secret >/dev/null
echo "Verified: checkDefaultCredentials=true passes without Langfuse or OTel credentials"

echo "=== Negative: langfuse.disabled=true with langfuse.deploy=true fails closed ==="
if out="$(helm template curie "$CHART" --set langfuse.deploy=true --set langfuse.disabled=true 2>&1)"; then
  fail "expected render failure when langfuse.disabled=true and langfuse.deploy=true"
fi
if [[ "$out" != *"langfuse.disabled"* ]]; then
  fail "unexpected error for langfuse.disabled=true + langfuse.deploy=true: $out"
fi

echo "=== Negative: langfuse.disabled=true with langfuse.host set fails closed ==="
if out="$(helm template curie "$CHART" --set langfuse.deploy=false --set langfuse.disabled=true --set langfuse.host=langfuse.example.com 2>&1)"; then
  fail "expected render failure when langfuse.disabled=true and langfuse.host is set"
fi
if [[ "$out" != *"langfuse.disabled"* ]]; then
  fail "unexpected error for langfuse.disabled=true + langfuse.host: $out"
fi

echo "=== Negative: langfuse.deploy=false without langfuse.disabled or langfuse.host still fails closed ==="
if out="$(helm template curie "$CHART" --set langfuse.deploy=false 2>&1)"; then
  fail "expected render failure when langfuse.deploy=false without host or disabled"
fi
if [[ "$out" != *"langfuse.host"* ]]; then
  fail "unexpected error for langfuse.deploy=false without host: $out"
fi

echo "=== Render: values-k3s-light.yaml overlay ==="
helm template curie "$CHART" -f "$CHART/values-k3s-light.yaml" --output-dir "$TMP/k3s-light" >/dev/null
assert_rendered_manifests "$TMP/k3s-light" k3s-light

echo "ALL NO-OBSERVABILITY ASSERTIONS PASSED"
