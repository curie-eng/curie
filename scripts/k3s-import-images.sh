#!/usr/bin/env bash
set -euo pipefail

# Import locally built Docker images into a single-node k3s cluster's
# containerd store so local development never needs to push to GHCR.
#
# Usage:
#   scripts/k3s-import-images.sh <image> [<image>...]
#
# Example:
#   scripts/k3s-import-images.sh \
#     ghcr.io/curie-eng/curie-api:dev \
#     ghcr.io/curie-eng/curie-worker:dev \
#     ghcr.io/curie-eng/curie-runner:dev
#
# Note: charts/curie/values-k3s-light.yaml sets image.pullPolicy=IfNotPresent
# on api, worker, dispatcher, and ui (matching agentSandbox.runner), so locally
# imported tags work with just --set <service>.image.tag=dev. If you deploy
# without values-k3s-light.yaml, also pass --set <service>.image.pullPolicy=Never
# (or IfNotPresent) because values.yaml defaults those services to Always.

if [[ $# -lt 1 || "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  echo "usage: $0 <image> [<image>...]" >&2
  exit 2
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "error: docker is required to export local images" >&2
  exit 1
fi
if ! command -v k3s >/dev/null 2>&1; then
  echo "error: k3s is not installed or not on PATH" >&2
  exit 1
fi

for image in "$@"; do
  if ! docker image inspect "$image" >/dev/null 2>&1; then
    echo "error: local Docker image not found: $image" >&2
    exit 1
  fi
done

if [[ "$(id -u)" -eq 0 ]]; then
  k3s_import=(k3s ctr images import -)
else
  if ! command -v sudo >/dev/null 2>&1; then
    echo "error: sudo is required to import images into k3s containerd" >&2
    exit 1
  fi
  k3s_import=(sudo k3s ctr images import -)
fi

echo "Importing $# image(s) into k3s containerd..."
docker save "$@" | "${k3s_import[@]}"
echo "Imported: $*"
echo "Tip: with -f charts/curie/values-k3s-light.yaml (IfNotPresent), pass --set <service>.image.tag=<tag>. Without that overlay, also pass --set <service>.image.pullPolicy=Never."
