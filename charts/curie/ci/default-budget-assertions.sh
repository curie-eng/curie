#!/usr/bin/env bash
#
# The default budget of a run: agentSandbox.runner.budget reaches the worker,
# which applies it, the API, which shows it, and the warm template. The former
# default of the old maxUsdPerDay key (5) never reached a run and --reuse-values
# hands it back, so it must not become a limit on upgrade.
set -euo pipefail

CHART="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fail() { echo "FAIL [$1] $2" >&2; exit 1; }

render() {
  helm template curie "$CHART" --set security.allowDevDefaults=true \
    -s templates/api.yaml -s templates/worker.yaml -s templates/agent-sandbox.yaml "$@" 2>&1
}

# assert_budget <case> <worker usd> <api usd> <tokens> [helm args...]; "-" means not rendered.
assert_budget() {
  local case_id="$1" worker="$2" api="$3" tokens="$4" out
  shift 4
  out="$(render "$@")" || fail "$case_id" "helm template failed: $(tail -2 <<<"$out")"
  python3 - "$case_id" "$worker" "$api" "$tokens" "$out" <<'PY' || exit 1
import json
import sys

import yaml

case_id, worker, api, tokens, rendered = sys.argv[1:]
documents = [doc for doc in yaml.safe_load_all(rendered) if doc]


def env_of(component):
    for doc in documents:
        labels = doc["metadata"].get("labels", {})
        if doc["kind"] == "Deployment" and labels.get("app.kubernetes.io/component") == component:
            containers = doc["spec"]["template"]["spec"]["containers"]
            return {e["name"]: e.get("value") for c in containers for e in c.get("env", [])}
    sys.exit(f"FAIL [{case_id}] no {component} Deployment")


def warm_budget():
    for doc in documents:
        if doc["kind"] == "SandboxTemplate":
            for container in doc["spec"]["podTemplate"]["spec"]["containers"]:
                for env in container.get("env", []):
                    if env["name"] == "CURIE_BUDGET":
                        return json.loads(env["value"])
    sys.exit(f"FAIL [{case_id}] no CURIE_BUDGET in the warm template")


def check(what, got, want):
    want = None if want == "-" else float(want)
    got = None if got is None else float(got)
    if got != want:
        sys.exit(f"FAIL [{case_id}] {what}: got {got}, want {want}")


for component, usd in (("worker", worker), ("api", api)):
    env = env_of(component)
    check(f"{component} USD", env.get("CURIE_DEFAULT_MAX_USD_PER_RUN"), usd)
    check(f"{component} tokens", env.get("CURIE_DEFAULT_MAX_OUTPUT_TOKENS_PER_RUN"), tokens)
check("warm template tokens", warm_budget()["max_output_tokens_per_run"], tokens)
if worker != "-":
    check("warm template USD", warm_budget()["max_usd_per_day"], worker)
PY
}

assert_refused() {
  local case_id="$1" want="$2" out
  shift 2
  if out="$(render "$@")"; then fail "$case_id" "rendered, want a refusal"; fi
  grep -qF "$want" <<<"$out" || fail "$case_id" "want '$want', got: $(tail -2 <<<"$out")"
}

B=agentSandbox.runner.budget
LEGACY='worker.extraEnv[0].name=DEFAULT_MAX_USD_PER_DAY'

assert_budget "nothing set" 10 10 100000
assert_budget "the new key" 25 25 100000 --set "$B.maxUsdPerRun=25"
assert_budget "a chosen five" 5 5 100000 --set "$B.maxUsdPerRun=5"
assert_budget "the old key" 20.5 20.5 100000 --set "$B.maxUsdPerDay=20.5"
assert_budget "the new key beside the old one" 7 7 100000 \
  --set "$B.maxUsdPerDay=20" --set "$B.maxUsdPerRun=7"
assert_budget "the old chart default" 10 10 100000 --set "$B.maxUsdPerDay=5.0"
assert_budget "tokens" 10 10 250000 --set "$B.maxOutputTokensPerRun=250000"
assert_budget "a large number" 1000000 1000000 2000000 \
  --set-json "$B={\"maxUsdPerRun\":1000000,\"maxOutputTokensPerRun\":2000000}"
# A worker variable set by hand before the chart rendered one keeps its value.
assert_budget "a worker variable set by hand" - 50 100000 \
  --set "$LEGACY" --set-string 'worker.extraEnv[0].value=50'
assert_budget "a worker variable from a Secret" - - 100000 \
  --set "$LEGACY" --set 'worker.extraEnv[0].valueFrom.secretKeyRef.name=acme' \
  --set 'worker.extraEnv[0].valueFrom.secretKeyRef.key=usd'
assert_budget "a worker variable that names another" - - 100000 \
  --set "$LEGACY" --set-string 'worker.extraEnv[0].value=$(BASE)'
assert_budget "a worker variable in lower case" - 50 100000 \
  --set 'worker.extraEnv[0].name=default_max_usd_per_day' --set-string 'worker.extraEnv[0].value=50'
# The same for the token limit. Zero or less means no limit to the worker. The API
# refuses such a value at start, so it must not get one.
for given in 64000:1 0:0 -1:0 0.0:0; do
  out="$(render --set 'worker.extraEnv[0].name=DEFAULT_MAX_OUTPUT_TOKENS_PER_RUN' \
    --set-string "worker.extraEnv[0].value=${given%:*}")" || fail "${given%:*} tokens by hand" "helm template failed"
  shown="$(grep -c 'name: CURIE_DEFAULT_MAX_OUTPUT_TOKENS_PER_RUN' <<<"$out" || true)"
  [[ "$shown" == "${given#*:}" ]] || fail "${given%:*} tokens by hand" "shown $shown times, want ${given#*:}"
done
assert_budget "a token limit as text" 10 10 100000 --set-string "$B.maxOutputTokensPerRun=0100000"
# --reuse-values renders with the previous chart's values: no new key, the old default.
REUSED="$(mktemp -d)"
trap 'rm -rf "$REUSED"' EXIT
cp -R "$CHART" "$REUSED/curie"
sed -i.bak 's/^      maxUsdPerRun: null$/      maxUsdPerDay: 5.0/' "$REUSED/curie/values.yaml"
grep -q '^      maxUsdPerDay: 5.0$' "$REUSED/curie/values.yaml" || fail reuse "could not restore the old default"
CHART="$REUSED/curie" assert_budget "reused values of the previous chart" 10 10 100000

# The API cannot know the default of a worker this chart does not run.
api_only="$(helm template curie "$CHART" --set security.allowDevDefaults=true \
  --set worker.deploy=false -s templates/api.yaml)" || fail "no worker" "helm template failed"
grep -q 'name: CURIE_DEFAULT_MODEL\|name: API_KEY' <<<"$api_only" || fail "no worker" "no api env rendered"
if grep -q CURIE_DEFAULT_MAX_ <<<"$api_only"; then
  fail "no worker" "the api shows a default that no worker of this release applies"
fi

assert_refused "zero" "$B.maxUsdPerRun must be greater than 0" --set "$B.maxUsdPerRun=0"
assert_refused "text" "$B.maxUsdPerRun must be a number" --set "$B.maxUsdPerRun=ten"
assert_refused "a leading zero, which is not JSON" "$B.maxUsdPerRun must be a number" \
  --set-string "$B.maxUsdPerRun=05"
assert_refused "a negative old key" "$B.maxUsdPerDay must be a number" --set "$B.maxUsdPerDay=-1"
for tokens in 0 1.9 2147483648 many; do
  assert_refused "$tokens tokens" "$B.maxOutputTokensPerRun must be a whole number" \
    --set-json "$B={\"maxOutputTokensPerRun\":\"$tokens\"}"
done
assert_refused "zero tokens as a number" "$B.maxOutputTokensPerRun must be a whole number" \
  --set "$B.maxOutputTokensPerRun=0"

echo "default-budget-assertions: all assertions passed"
