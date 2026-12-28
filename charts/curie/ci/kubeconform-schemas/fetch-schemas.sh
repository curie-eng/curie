#!/usr/bin/env bash
# Fetch the vendored kubeconform schemas from the pinned upstream commit.
#
# This script is a maintainer tool, not a CI step. CI never touches the
# network for schemas: it validates against the files committed here and
# verifies them against SHA256SUMS. Re-run this script only to refresh the
# vendored set, then commit the new files and manifest together.
#
# Upstream publishes one standalone-strict JSON schema per Kubernetes kind
# under yannh/kubernetes-json-schema. The full v1.29.0 set is 1078 files
# (49 MB); only the kinds this chart renders are vendored (20 files). The
# kind list below is derived by rendering every shipped values overlay and
# probing kubeconform -debug for the schema filename it resolves per kind
# (see README.md in this directory).
#
# Usage: fetch-schemas.sh [kubernetes-version]   (default 1.29.0)
# When bumping the version, also update KUBE_VERSION in
# .github/workflows/helm-ci.yaml, re-derive the file list and the
# NO-UPSTREAM-SCHEMA.txt exemptions, and re-run check-coverage.py.
set -euo pipefail

KUBE_VERSION="${1:-1.29.0}"
# Pinned upstream commit. raw.githubusercontent.com serves any commit by
# SHA, so the fetch is reproducible even as upstream master advances.
UPSTREAM_COMMIT="d1c4696e4196b30341bd6831f1eaead0585ce936"

SCHEMA_FILES=(
  clusterrole-rbac-v1.json
  clusterrolebinding-rbac-v1.json
  configmap-v1.json
  daemonset-apps-v1.json
  deployment-apps-v1.json
  ingress-networking-v1.json
  job-batch-v1.json
  limitrange-v1.json
  namespace-v1.json
  networkpolicy-networking-v1.json
  persistentvolumeclaim-v1.json
  pod-v1.json
  priorityclass-scheduling-v1.json
  resourcequota-v1.json
  role-rbac-v1.json
  rolebinding-rbac-v1.json
  secret-v1.json
  service-v1.json
  serviceaccount-v1.json
  statefulset-apps-v1.json
)

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
dest_dir="$script_dir/v${KUBE_VERSION}-standalone-strict"
base_url="https://raw.githubusercontent.com/yannh/kubernetes-json-schema/${UPSTREAM_COMMIT}/v${KUBE_VERSION}-standalone-strict"

mkdir -p "$dest_dir"
for file in "${SCHEMA_FILES[@]}"; do
  echo "fetching $file"
  curl -fsSL --retry 5 --retry-all-errors --retry-delay 5 \
    -o "$dest_dir/$file" "$base_url/$file"
done

# The manifest paths are relative to this directory so CI can verify them
# with: (cd <this dir> && sha256sum --check --strict SHA256SUMS)
(cd "$script_dir" && sha256sum "v${KUBE_VERSION}-standalone-strict"/*.json > SHA256SUMS)
echo "wrote $dest_dir (${#SCHEMA_FILES[@]} files) and SHA256SUMS"
