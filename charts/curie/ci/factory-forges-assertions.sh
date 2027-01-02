#!/usr/bin/env bash
#
# Render-assertion test for issue #4397 (AC 3). The factory is configured by
# one top-level `factory:` block. The api receives FACTORY_ENABLED,
# FACTORY_INTAKE, FACTORY_CI_WAIT_S and one CURIE_FORGES JSON document
# (snake_case, the shape of curie_api.forges.config.ForgesConfig) whose
# credentials are file paths into one read-only projected Secret volume, never
# key material. The removed api.* factory keys are named only by
# files/legacy-factory-keys.yaml: this script reads them from there and spells
# none of them, and a release that still sets one is refused with a message
# that names factory.* and `curie cluster upgrade`.
#
# Runnable locally (from anywhere) and from CI. Fails loudly.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CHART="$(cd "$SCRIPT_DIR/.." && pwd)"
GUARD="$CHART/files/legacy-factory-keys.yaml"
DAEMON_VECTOR="$CHART/../../tests/vectors/daemon-config.json"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

[ -f "$GUARD" ] || { echo "FAIL: $GUARD is missing" >&2; exit 1; }

cat >"$WORK/factory.yaml" <<'YAML'
api:
  githubAppId: "12345"
  githubRepoAllowlist: ["acme-corp/*"]
factory:
  enabled: true
  maintenanceRepairEnabled: true
  intake: poll
  cardBaseUrl: https://curie.example.com
  ciWaitSeconds: 1500
  codeHosts:
    - name: github
      kind: github
      host: github.com
      apiUrl: https://api.github.com
      credential:
        type: github_app
        appId: "12345"
        existingSecret: curie-factory-app
        existingSecretKey: privateKey
  trackers:
    - name: github
      kind: github
      host: github.com
      apiUrl: https://api.github.com
      label: factory
      mention: curie-bot
      pollIntervalSeconds: 30
      credential:
        type: github_app
        appId: "12345"
        existingSecret: curie-factory-app
        existingSecretKey: privateKey
  bindings:
    - name: acme-api
      tracker: github
      trackerScopeId: "812345678"
      repos:
        - alias: api
          codeHost: github
          projectId: "812345678"
          path: acme-corp/api
          bases: [main, next]
          defaultBase: next
          ci:
            required:
              key: python-ci
              paths: [apps/api, packages]
              pendingKeyPrefix: "python-ci / shard"
            metadataRerunKeys: [pr-body, "status:docs"]
            delegatedProof:
              deepLabel: ci-deep
              jobs: ["api tests", "worker tests"]
YAML

render() {
  helm template rel "$CHART" -f "$CHART/values-dev.yaml" "$@"
}

render_chart() {
  local chart="$1"
  shift
  helm template rel "$chart" -f "$CHART/values-dev.yaml" "$@"
}

check() {
  python3 -c '
import json, sys, yaml

mode, guard_path = sys.argv[1], sys.argv[2]
MOUNT = "/etc/curie/forges"
SECRET_FIELDS = {"private_key", "client_secret", "token"}
# The env prefix of the removed settings, built so this file names no removed env.
OLD_ENV_PREFIX = "GITHUB_" + "FACTORY_"

def fail(msg):
    sys.stderr.write(f"FAIL [{mode}]: {msg}\n")
    sys.exit(1)

raw = sys.stdin.read()
docs = [d for d in yaml.safe_load_all(raw) if d]
legacy_leaves = [key.split(".")[-1] for key in yaml.safe_load(open(guard_path))]

api = next(
    (d for d in docs if d.get("kind") == "Deployment" and d["metadata"]["name"].endswith("-curie-api")),
    None,
) or fail("no api Deployment rendered")
spec = api["spec"]["template"]["spec"]
container = next(c for c in spec["containers"] if c["name"] == "api")
env = {e["name"]: e for e in container.get("env", []) or []}

for doc in docs:
    for c in (doc.get("spec", {}).get("template", {}).get("spec", {}) or {}).get("containers", []) or []:
        if c.get("name") == "worker":
            repo_pools = [e for e in c.get("env", []) or [] if e["name"] == "CURIE_REPO_RUNNER_POOLS"]
            if mode == "tools" and (len(repo_pools) != 1 or not json.loads(repo_pools[0].get("value", "{}"))):
                fail("repository runner blocks must render CURIE_REPO_RUNNER_POOLS")
            if mode != "tools" and repo_pools:
                fail("repositories without runner blocks must not render CURIE_REPO_RUNNER_POOLS")
            if mode == "tools":
                pools = json.loads(repo_pools[0]["value"])
                expected_daemon = json.load(open(sys.argv[3]))["daemon"]
                expected_daemon["namespace"] = "default-rel-curie-docker"
                expected_daemon["selectorLabels"]["app.kubernetes.io/instance"] = "rel"
                if pools["acme-corp/api"].get("daemon") != expected_daemon:
                    fail("Docker repository runner must receive the complete daemon handoff")
                # #6236: the operator-declared probes reach the worker
                # observation input verbatim, and carrying them
                # changes nothing about the repository binding image identity.
                # #6236 decision 5: the operator-owned publicSafe flag rides
                # the probe ID into the worker input as public_safe (snake_case
                # binding metadata); name and argv stay verbatim.
                digest = lambda c: "sha256:" + c * 64
                if pools["acme-corp/api"].get("probes") != [
                    {
                        "name": "check",
                        "command": ["check", "", "--version"],
                        "public_safe": True,
                    }
                ]:
                    fail("repository runner probes must reach CURIE_REPO_RUNNER_POOLS verbatim")
                if (pools["acme-corp/api"]["digests"], pools["acme-corp/api"]["base"]) != (
                    [digest("a"), digest("b"), digest("c")], digest("d")
                ):
                    fail("carrying probes changed the repository binding image identity")
        stale = [e["name"] for e in c.get("env", []) or [] if e["name"].startswith(OLD_ENV_PREFIX)]
        if stale:
            fail("%s/%s still renders %s" % (doc["metadata"]["name"], c["name"], stale))
for leaf in legacy_leaves:
    if leaf in raw:
        fail(f"the render still names the removed key {leaf}")

def value(name):
    entry = env.get(name) or fail(f"api env {name} is not rendered")
    if "value" not in entry:
        fail(f"api env {name} must be a plain value, got {entry}")
    return entry["value"]

forges = json.loads(value("CURIE_FORGES") or "{}")
volumes = [v for v in spec.get("volumes", []) or [] if "projected" in v and any(
    "secret" in s for s in v["projected"].get("sources", []))]
mounts = [m for m in container.get("volumeMounts", []) or [] if m["mountPath"] == MOUNT]

if value("FACTORY_MAINTENANCE_REPAIR_ENABLED") != ("false" if mode == "default" else "true"):
    fail("factory.maintenanceRepairEnabled did not reach the API")

if mode == "default":
    if value("FACTORY_CI_WAIT_S") != "3600":
        fail("the chart default CI wait must render as 3600, got %s" % value("FACTORY_CI_WAIT_S"))
    if value("FACTORY_ENABLED") != "false":
        fail("the factory must default off")
    if forges.get("code_hosts") or forges.get("trackers") or forges.get("bindings"):
        fail(f"no factory config must render no forges, got {forges}")
    if mounts:
        fail(f"no credential must mount nothing at {MOUNT}, got {mounts}")
    print("  ok: default render has the factory off and no forge credentials")
    sys.exit(0)

if (value("FACTORY_ENABLED"), value("FACTORY_INTAKE"), value("FACTORY_CI_WAIT_S")) != ("true", "poll", "1500"):
    fail("FACTORY_ENABLED / FACTORY_INTAKE / FACTORY_CI_WAIT_S do not carry factory.*")

def walk(node, path="$"):
    if isinstance(node, dict):
        for key, child in node.items():
            yield path, key, child
            yield from walk(child, f"{path}.{key}")
    elif isinstance(node, list):
        for index, child in enumerate(node):
            yield from walk(child, f"{path}[{index}]")

for path, key, child in walk(forges):
    if key in SECRET_FIELDS:
        fail(f"CURIE_FORGES carries secret material at {path}.{key}")
    if key == "egress" or key != key.lower():
        fail(f"CURIE_FORGES must be explicit snake_case fields, got {path}.{key}")
if "BEGIN" in value("CURIE_FORGES"):
    fail("CURIE_FORGES carries key material")

(code_host,) = forges["code_hosts"]
(tracker,) = forges["trackers"]
(binding,) = forges["bindings"]
if (code_host["name"], code_host["kind"], code_host["host"], code_host["api_url"]) != (
    "github", "github", "github.com", "https://api.github.com"):
    fail(f"code host entry {code_host}")
if (tracker["label"], tracker["mention"], tracker["poll_interval_s"]) != ("factory", "curie-bot", 30):
    fail(f"tracker entry {tracker}")
if forges.get("card_base_url") != "https://curie.example.com":
    fail("card_base_url does not carry factory.cardBaseUrl")
(repo,) = binding["repos"]
if (binding["tracker_scope_id"], repo["project_id"], repo["code_host"]) != ("812345678", "812345678", "github"):
    fail(f"binding identity must stay strings, got {binding}")
if (repo["bases"], repo["default_base"]) != (["main", "next"], "next"):
    fail(f"bases {repo}")
if repo["ci"] != {
    "required": {"key": "python-ci", "paths": ["apps/api", "packages"], "pending_key_prefix": "python-ci / shard"},
    "metadata_rerun_keys": ["pr-body", "status:docs"],
    "delegated_proof": {"deep_label": "ci-deep", "jobs": ["api tests", "worker tests"]},
}:
    fail("ci policy %s" % (repo["ci"],))

if mode == "tools":
    digest = lambda c: "sha256:" + c * 64
    expected_runner = {
        "tools": ["uv", "rust", "pnpm", "build-essential", "docker-cli"],
        "image": "registry.example.com/acme/runner@" + digest("a"), "base": digest("d"),
        "platform_digests": {"linux/amd64": digest("b"), "linux/arm64": digest("c")},
        "dockerfile": "Dockerfile.runner",
        # #6236 decision 5: the api runner definition receives the operator
        # publication flag from CURIE_FORGES as snake_case public_safe.
        "probes": [{"name": "check", "command": ["check", "", "--version"], "public_safe": True}],
    }
    if repo.get("runner") != expected_runner:
        fail("runner fields, platform keys or probe argv changed in CURIE_FORGES")
    expected_docker = {"enabled": True, "egress_allowlist": [
        {"cidr": "203.0.113.0/24", "ports": [{"protocol": "TCP", "port": 443}]},
    ]}
    if repo.get("docker") != expected_docker:
        fail("Docker declaration changed in CURIE_FORGES")
elif "runner" in repo or "docker" in repo:
    fail("absent repository runner/Docker blocks must stay absent")

if len(volumes) != 1:
    fail(f"expected one projected Secret volume for forge credentials, got {volumes}")
volume = volumes[0]
if volume["projected"].get("defaultMode") != 0o440:
    fail("forge credential files must be 0440, got %s" % volume["projected"].get("defaultMode"))
if len(mounts) != 1 or mounts[0].get("readOnly") is not True or mounts[0]["name"] != volume["name"]:
    fail(f"the credential volume must mount once, read-only, at {MOUNT}: {mounts}")
projected = {}
for source in volume["projected"]["sources"]:
    secret = source.get("secret")
    if secret is None:
        continue
    for item in secret.get("items", []):
        projected[MOUNT + "/" + item["path"]] = (secret["name"], item["key"])
for entry in (code_host, tracker):
    credential = entry["credential"]
    if (credential["type"], credential["app_id"]) != ("github_app", "12345"):
        fail(f"credential {credential}")
    path = credential.get("private_key_file") or fail("%s names no private_key_file" % entry["name"])
    if projected.get(path) != ("curie-factory-app", "privateKey"):
        fail(f"{path} is not projected from curie-factory-app/privateKey: {projected}")
print("  ok: factory block renders FACTORY_* env, CURIE_FORGES and a read-only credential mount")
' "$1" "$GUARD" "$DAEMON_VECTOR"
}

refused() {
  # $1: label; $2: required text in the error; remaining: render args.
  local label="$1" needle="$2"
  shift 2
  local out
  if out=$("$@" 2>&1 >/dev/null); then
    echo "FAIL: $label rendered; it must be refused" >&2
    exit 1
  fi
  if ! grep -qF -- "$needle" <<<"$out"; then
    echo "FAIL: $label was refused without naming '$needle':" >&2
    echo "$out" >&2
    exit 1
  fi
}

# Liveness and shape ------------------------------------------------------------
render | check default
render -f "$WORK/factory.yaml" | check factory

# #4674: omitted ciWaitSeconds uses the template fallback; an explicit 1200 is kept.
ci_wait() {
  helm template rel "$CHART" -f "$CHART/values-dev.yaml" "$@" | python3 -c '
import sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin.read()) if d]
api = next(d for d in docs if d.get("kind") == "Deployment" and d["metadata"]["name"].endswith("-curie-api"))
container = next(c for c in api["spec"]["template"]["spec"]["containers"] if c["name"] == "api")
env = {e["name"]: e.get("value") for e in container.get("env") or []}
print(env["FACTORY_CI_WAIT_S"])
'
}
omitted=$(ci_wait --set-json 'factory.ciWaitSeconds=null')
explicit=$(ci_wait --set 'factory.ciWaitSeconds=1200')
if [[ "$omitted" != "3600" || "$explicit" != "1200" ]]; then
  echo "FAIL: omitted CI wait rendered ${omitted}, explicit 1200 rendered ${explicit}" >&2
  exit 1
fi
echo "  ok: omitted ciWaitSeconds renders 3600 and explicit 1200 is kept"

# Repository tool declarations select the sole factory agent's runner pools.
python3 - "$WORK/factory.yaml" "$WORK/tools.yaml" <<'PY'
import sys, yaml
doc = yaml.safe_load(open(sys.argv[1]))
doc["factory"]["sandboxEgress"] = {"factory": True}
doc["factory"]["docker"] = {"daemonImage": "registry.example.com/acme/curie-docker-daemon@sha256:" + "7" * 64}
doc["agentSandbox"] = {"deploy": True, "controller": {"deploy": False}}
repo = doc["factory"]["bindings"][0]["repos"][0]
digest = lambda c: "sha256:" + c * 64
repo["runner"] = {
    "tools": ["uv", "rust", "pnpm", "build-essential", "docker-cli"],
    "image": "registry.example.com/acme/runner@" + digest("a"), "base": digest("d"),
    "platformDigests": {"linux/amd64": digest("b"), "linux/arm64": digest("c")},
    "dockerfile": "Dockerfile.runner",
    "probes": [{"name": "check", "command": ["check", "", "--version"], "publicSafe": True}],
}
repo["docker"] = {"enabled": True, "egressAllowlist": [
    {"cidr": "203.0.113.0/24", "ports": [{"protocol": "TCP", "port": 443}]},
]}
yaml.safe_dump(doc, open(sys.argv[2], "w"), sort_keys=False)
PY
render -f "$WORK/tools.yaml" | check tools
PREFIX='factory.bindings[0].repos[0]'
DIGEST="$(python3 -c 'print("sha256:" + "a" * 64)')"
for image in "registry.example.com:5000/acme/runner@$DIGEST" "registry.example.com:5000/acme/runner:v1@$DIGEST"; do
  render -f "$WORK/tools.yaml" --set-string "$PREFIX.runner.image=$image" >/dev/null
done
render -f "$WORK/factory.yaml" --set-json "$PREFIX.docker={\"enabled\":false}" >/dev/null
render -f "$WORK/factory.yaml" --set-json "$PREFIX.docker={\"enabled\":false,\"egressAllowlist\":[{\"cidr\":\"203.0.113.0/24\",\"ports\":[{\"protocol\":\"TCP\",\"port\":443}]}]}" >/dev/null
refused "tag-only repository image" "runner" render -f "$WORK/tools.yaml" \
  --set-string "$PREFIX.runner.image=registry.example.com/acme/runner:latest"
refused "unknown catalog tool" "tools" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.tools=[\"unknown-tool\"]"
refused "empty probe argv" "command" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[]}]"
refused "blank probe executable" "command" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\" \t\"]}]"
# #6236: the chart enforces the worker's observation bounds, so the worker
# never receives an invalid or unbounded probe definition through the chart.
NINE_PROBES="$(python3 -c 'import json; print(json.dumps([{"name": f"probe-{i}", "command": ["true"]} for i in range(9)]))')"
SEVENTEEN_ARGUMENTS="$(python3 -c 'import json; print(json.dumps([{"name": "check", "command": ["x"] * 17}]))')"
LONG_ARGUMENT="$(python3 -c 'import json; print(json.dumps([{"name": "check", "command": ["x" * 257]}]))')"
LONG_NAME="$(python3 -c 'import json; print(json.dumps([{"name": "x" * 64, "command": ["true"]}]))')"
DOLLAR_ARGUMENT="$(python3 -c 'import json; print(json.dumps([{"name": "check", "command": ["echo", "$PATH"]}]))')"
refused "nine repository runner probes" "at most 8" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=$NINE_PROBES"
refused "seventeen probe arguments" "1 and 16" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=$SEVENTEEN_ARGUMENTS"
refused "overlong probe argument" "at most 256" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=$LONG_ARGUMENT"
refused "overlong probe name" "at most 63" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=$LONG_NAME"
refused "dollar sign in a probe argument" "dollar sign" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=$DOLLAR_ARGUMENT"
refused "dash-initial probe executable" "dash" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"--\",\"true\"]}]"
refused "duplicate probe names" "unique names" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"check\"]},{\"name\":\"check\",\"command\":[\"check\"]}]"
# #6236 decision 5: the operator-owned publicSafe flag validates as a boolean
# only; a ticket or facts request can never set or override it, and a
# malformed value never reaches the worker's binding input.
refused "a string publicSafe flag" "publicSafe" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"check\"],\"publicSafe\":\"yes\"}]"
refused "an integer publicSafe flag" "publicSafe" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"check\"],\"publicSafe\":1}]"
refused "a null publicSafe flag" "publicSafe" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"check\"],\"publicSafe\":null}]"
# An explicit false and an omitted flag are both carried by omission, so the
# worker's default false is the current value every reader of the binding
# metadata sees: a later change to false removes public_safe from the render.
pool_probes() {
  render "$@" | python3 -c '
import json, sys, yaml
docs = [d for d in yaml.safe_load_all(sys.stdin.read()) if d]
worker = next(d for d in docs if d.get("kind") == "Deployment" and d["metadata"]["name"].endswith("-curie-worker"))
env = {e["name"]: e.get("value") for c in worker["spec"]["template"]["spec"]["containers"] for e in c.get("env") or []}
print(json.dumps(json.loads(env["CURIE_REPO_RUNNER_POOLS"])["acme-corp/api"]["probes"], sort_keys=True))
'
}
rendered=$(pool_probes -f "$WORK/tools.yaml" --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"check\"],\"publicSafe\":false}]")
if [[ "$rendered" != '[{"command": ["check"], "name": "check"}]' ]]; then
  echo "FAIL: publicSafe false must stay omitted from the worker binding input, got $rendered" >&2
  exit 1
fi
omitted=$(pool_probes -f "$WORK/tools.yaml" --set-json "$PREFIX.runner.probes=[{\"name\":\"check\",\"command\":[\"check\"]}]")
if [[ "$omitted" != '[{"command": ["check"], "name": "check"}]' ]]; then
  echo "FAIL: an omitted publicSafe must stay omitted from the worker binding input, got $omitted" >&2
  exit 1
fi
echo "  ok: publicSafe validates as a boolean; false and omitted stay omitted from the binding input"
# The api's build-probe contract stays compatible: names may contain spaces
# and arguments may be blank beyond the executable.
render -f "$WORK/tools.yaml" --set-json "$PREFIX.runner.probes=[{\"name\":\"cargo clippy\",\"command\":[\"cargo\",\"\",\"--version\"]}]" >/dev/null
refused "Docker enabled without CLI" "runner" render -f "$WORK/tools.yaml" \
  --set-json "$PREFIX.runner.tools=[\"uv\"]"
refused "Docker enabled without runner" "runner" render -f "$WORK/factory.yaml" \
  --set-json "$PREFIX.docker={\"enabled\":true}"
echo "  ok: tool blocks preserve platform keys and argv; invalid declarations are refused"

# `--reuse-values` from a release that predates the block: no `factory` key.
render --set-json 'factory=null' >/dev/null
echo "  ok: a render with no factory key renders"

# The removed keys, read from the guard file -------------------------------------
mapfile -t LEGACY < <(python3 -c 'import sys, yaml; print("\n".join(yaml.safe_load(open(sys.argv[1]))))' "$GUARD")
[ "${#LEGACY[@]}" -ge 1 ] || { echo "FAIL: the guard file lists no key" >&2; exit 1; }

# A value no old chart default can equal, chosen by the leaf's shape.
nondefault() {
  case "$1" in
    *Enabled) echo 'true' ;;
    *Seconds) echo '7' ;;
    *Ci | *Bases) echo '{"acme-corp/api": {"probe": ["x"]}}' ;;
    *) echo '"probe-nondefault"' ;;
  esac
}

nulls=()
for key in "${LEGACY[@]}"; do
  refused "legacy key $key set" "factory." render -f "$WORK/factory.yaml" --set-json "$key=$(nondefault "${key##*.}")"
  refused "legacy key $key set" "curie cluster upgrade" render --set-json "$key=$(nondefault "${key##*.}")"
  nulls+=(--set-json "$key=null")
done
echo "  ok: each of ${#LEGACY[@]} legacy keys set to a non-default value is refused naming factory.* and curie cluster upgrade"

# What `curie cluster factory` writes: every legacy key null, beside the block.
render -f "$WORK/factory.yaml" "${nulls[@]}" | check factory
echo "  ok: legacy keys written as null pass the guard"

# Incomplete factory config ------------------------------------------------------
refused "factory.enabled with no tracker" "factory." \
  render -f "$WORK/factory.yaml" --set-json 'factory.trackers=[]'
refused "factory.enabled with no code host" "factory." \
  render -f "$WORK/factory.yaml" --set-json 'factory.codeHosts=[]'
refused "a credential with no existingSecret" "existingSecret" \
  render -f "$WORK/factory.yaml" --set 'factory.codeHosts[0].credential.existingSecret='
refused "a factory App id other than api.githubAppId" "appId" \
  render -f "$WORK/factory.yaml" --set-string 'api.githubAppId=99999'
refused "an intake outside poll and webhook" "intake" \
  render -f "$WORK/factory.yaml" --set 'factory.intake=push'
refused "ciWaitSeconds above 10800" "ciWaitSeconds" \
  render -f "$WORK/factory.yaml" --set 'factory.ciWaitSeconds=10801'
echo "  ok: incomplete or inconsistent factory config is refused"
render -f "$WORK/factory.yaml" --set 'factory.enabled=false' --set-json 'factory.trackers=[]' --set-json 'factory.bindings=[]' >/dev/null
echo "  ok: a disabled factory needs no tracker"

# Negative control: the refusal comes from the guard file, not a hard-coded key.
cp -R "$CHART" "$WORK/chart"
echo '[]' >"$WORK/chart/files/legacy-factory-keys.yaml"
probe="${LEGACY[0]}"
if ! render_chart "$WORK/chart" --set-json "$probe=$(nondefault "${probe##*.}")" >/dev/null 2>&1; then
  echo "FAIL: with an empty guard file $probe is still refused; the template must read the guard file" >&2
  exit 1
fi
echo "  ok: negative control (empty guard file) no longer refuses $probe"

# Egress (#4397 AC 6, decision 6) ----------------------------------------------
# One source: each factory.codeHosts[] / factory.trackers[] entry's `egress`
# feeds both the publication Job policy (code hosts) and the per-agent sandbox
# policy (code hosts plus trackers) of every factory.sandboxEgress.<agent>. A
# github entry with no egress gets the chart's built-in GitHub set, pinned in
# ci/fixtures/factory-github-builtin-egress.yaml. Forge entries may name RFC
# 1918 addresses and any concrete TCP port (self-managed GitLab, Bitbucket DC).
BUILTIN="$SCRIPT_DIR/fixtures/factory-github-builtin-egress.yaml"
[ -f "$BUILTIN" ] || { echo "FAIL: $BUILTIN is missing" >&2; exit 1; }
META="$SCRIPT_DIR/fixtures/github-meta.json"
[ -f "$META" ] || { echo "FAIL: $META is missing" >&2; exit 1; }
python3 "$SCRIPT_DIR/github-egress-check.py" "$BUILTIN" "$META"

# Negative control: remove the same range from the built-in helper and the
# pinned expected fixture (leaving the meta snapshot intact) and require the
# snapshot guard to fail naming that missing range.
NEG="$WORK/chart-github-meta-negative"
cp -R "$CHART" "$NEG"
removed_cidr=$(python3 - "$NEG" <<'PY'
import pathlib, re, sys, yaml

neg = pathlib.Path(sys.argv[1])
builtin_path = neg / "ci/fixtures/factory-github-builtin-egress.yaml"
helper_path = neg / "templates/_helpers.tpl"
builtin = yaml.safe_load(builtin_path.read_text(encoding="utf-8"))
helper = helper_path.read_text(encoding="utf-8")
match = re.search(r'\{\{- range splitList " " "([^"]+)" \}\}', helper)
if match is None:
    raise SystemExit("built-in GitHub egress helper not found")
words = match.group(1).split()
cidr = next((candidate for candidate in builtin["cidrs"] if candidate in words), None)
if cidr is None:
    raise SystemExit("built-in GitHub egress fixture and helper disagree")
builtin["cidrs"] = [candidate for candidate in builtin["cidrs"] if candidate != cidr]
builtin_path.write_text(yaml.safe_dump(builtin, sort_keys=False), encoding="utf-8")
words = [candidate for candidate in words if candidate != cidr]
helper_path.write_text(helper[:match.start(1)] + " ".join(words) + helper[match.end(1):],
                       encoding="utf-8")
print(cidr)
PY
)
if python3 "$SCRIPT_DIR/github-egress-check.py" \
    "$NEG/ci/fixtures/factory-github-builtin-egress.yaml" \
    "$NEG/ci/fixtures/github-meta.json" >/dev/null 2>"$WORK/github-meta-negative.err"; then
  echo "FAIL: the GitHub meta snapshot guard passed after removing $removed_cidr from the built-in set" >&2
  exit 1
fi
if ! grep -qF "missing" "$WORK/github-meta-negative.err" \
    || ! grep -qF "$removed_cidr" "$WORK/github-meta-negative.err"; then
  echo "FAIL: the GitHub meta snapshot guard did not name missing $removed_cidr" >&2
  cat "$WORK/github-meta-negative.err" >&2
  exit 1
fi
echo "  ok: negative control (one built-in range removed from helper and fixture) fails the snapshot guard"
SANDBOX=(--set agentSandbox.deploy=true --set agentSandbox.controller.deploy=false)

# The same factory block, with operator egress on both entries: a private
# self-managed host on 8443 for the code host (with the hostname it was
# resolved from), and a /8 for the tracker that strictly contains an RFC 1918
# range, so the sandbox policy must carry the private carve-out.
python3 - "$WORK/factory.yaml" "$WORK/egress.yaml" <<'PY'
import sys, yaml
src, dst = sys.argv[1:]
doc = yaml.safe_load(open(src))
doc["factory"]["codeHosts"][0]["egress"] = [
    {"cidr": "10.20.0.5/32", "ports": [{"protocol": "TCP", "port": 8443}], "host": "git.internal.example"},
]
doc["factory"]["trackers"][0]["egress"] = [
    {"cidr": "172.0.0.0/8", "ports": [{"protocol": "TCP", "port": 443}]},
]
yaml.safe_dump(doc, open(dst, "w"), sort_keys=False)
PY

EGRESS_CHECK="$WORK/egress_check.py"
cat >"$EGRESS_CHECK" <<'PY'
import ipaddress, json, sys, yaml

label, spec_text, builtin_path = sys.argv[1], sys.argv[2], sys.argv[3]
spec = json.loads(spec_text)
builtin_doc = yaml.safe_load(open(builtin_path))
BUILTIN = {(c, builtin_doc["port"]) for c in builtin_doc["cidrs"]}


def fail(msg):
    sys.stderr.write(f"FAIL [{label}]: {msg}\n")
    sys.exit(1)


def expand(pairs):
    if pairs == "builtin":
        return set(BUILTIN)
    return {(c, p) for c, p in pairs}


raw = sys.stdin.read()
docs = [d for d in yaml.safe_load_all(raw) if d]
if "githubHttpsCidrs" in raw:
    fail("the render still names githubHttpsCidrs")


def labels(doc):
    return (doc.get("metadata") or {}).get("labels") or {}


def is_dns_rule(ports):
    return len(ports) == 2 and {
        (port.get("protocol"), port.get("port")) for port in ports
    } == {("UDP", 53), ("TCP", 53)}


def strict_builtin_publication(policy):
    """The built-in GitHub default allows only DNS and TCP 443 to builtin CIDRs."""
    name = policy["metadata"]["name"]
    egress = policy["spec"].get("egress") or []
    if len(egress) != 2:
        fail(f"{name} built-in publication egress must have exactly DNS and GitHub TCP 443 rules")
    dns_rules, https_rules = [], []
    for rule in egress:
        ports = rule.get("ports") or []
        if is_dns_rule(ports):
            dns_rules.append(rule)
        else:
            https_rules.append((rule, ports))
    if len(dns_rules) != 1 or len(https_rules) != 1:
        fail(f"{name} built-in publication egress must have exactly one DNS rule and one GitHub HTTPS rule")
    dns_to = dns_rules[0].get("to") or []
    if len(dns_to) != 1 or set(dns_to[0]) != {"namespaceSelector"}:
        fail(f"{name} DNS rule must target only a namespaceSelector, got {dns_to}")
    https_rule, ports = https_rules[0]
    if (
        len(ports) != 1
        or set(ports[0]) != {"protocol", "port"}
        or ports[0].get("protocol") != "TCP"
        or ports[0].get("port") != 443
    ):
        fail(f"{name} GitHub rule must allow only TCP 443, got {ports}")
    https_to = https_rule.get("to") or []
    if not https_to:
        fail(f"{name} GitHub rule has an empty to:")
    cidrs = set()
    for peer in https_to:
        if set(peer) != {"ipBlock"}:
            fail(f"{name} GitHub rule peer must be an ipBlock: {peer}")
        block = peer["ipBlock"]
        if set(block) != {"cidr"}:
            fail(f"{name} built-in GitHub CIDR must not carry extra fields: {block}")
        cidrs.add(block["cidr"])
    expected = {cidr for cidr, _ in BUILTIN}
    if cidrs != expected:
        fail(
            f"{name} built-in GitHub egress: missing {sorted(expected - cidrs)}, "
            f"unexpected {sorted(cidrs - expected)}"
        )


def ip_rules(policy):
    """(cidr, port) pairs and per-cidr excepts of every non-DNS egress rule."""
    pairs, excepts = set(), {}
    for index, rule in enumerate(policy["spec"].get("egress") or []):
        ports = rule.get("ports") or []
        if not ports:
            fail(f"{policy['metadata']['name']} rule {index} names no port (every port allowed)")
        for port in ports:
            if "endPort" in port:
                fail(f"{policy['metadata']['name']} renders an endPort range")
            if "port" not in port:
                fail(f"{policy['metadata']['name']} rule {index} names a portless entry")
        if is_dns_rule(ports):
            continue
        peers = rule.get("to") or fail(f"{policy['metadata']['name']} rule {index} has an empty to:")
        for peer in peers:
            block = peer.get("ipBlock") or fail(f"{policy['metadata']['name']} rule {index} has a non-ipBlock peer {peer}")
            for port in ports:
                pairs.add((block["cidr"], port["port"]))
            excepts[block["cidr"]] = block.get("except") or []
    return pairs, excepts


publications = [
    d for d in docs
    if d.get("kind") == "NetworkPolicy" and labels(d).get("app.kubernetes.io/component") == "publication"
    and any((r.get("ports") or []) and {p.get("port") for p in r["ports"]} != {53} for r in d["spec"].get("egress") or [])
]
if "publication" in spec:
    if len(publications) != 1:
        fail(f"expected one publication egress NetworkPolicy, got {[p['metadata']['name'] for p in publications]}")
    got, excepts = ip_rules(publications[0])
    pub = spec["publication"]
    if not isinstance(pub, dict):
        pub = {"pairs": pub}
    want = expand(pub["pairs"])
    if got != want:
        fail(f"publication egress: missing {sorted(want - got)}, unexpected {sorted(got - want)}")
    if pub["pairs"] == "builtin":
        strict_builtin_publication(publications[0])
    # The publication Job carves exactly what the sandbox policy carves
    # (curie.egress.ipBlockExcept): an entry's own except plus private ranges.
    for cidr, needed in (pub.get("excepts") or {}).items():
        if set(excepts.get(cidr, [])) != set(needed):
            fail(f"publication {cidr} must except exactly {sorted(needed)}, got {excepts.get(cidr)}")
    for cidr, carved in excepts.items():
        if carved and cidr not in (pub.get("excepts") or {}):
            fail(f"publication {cidr} has unexpected excepts {carved}")
    print(f"  ok [{label}]: publication Job egress is exactly {len(want)} (cidr, port) pairs with their excepts")

forge_policies = {
    d["metadata"]["name"]: d for d in docs
    if d.get("kind") == "NetworkPolicy" and d["metadata"]["name"].endswith("-allow-forge-egress")
}
sandbox = spec.get("sandbox", {})
expected_names = {f"rel-curie-agent-{agent}-allow-forge-egress" for agent in sandbox}
if set(forge_policies) != expected_names:
    fail(f"forge sandbox policies {sorted(forge_policies)} != {sorted(expected_names)}")
pools_env = None
for d in docs:
    if d.get("kind") == "Deployment" and d["metadata"]["name"] == "rel-curie-worker":
        for c in d["spec"]["template"]["spec"]["containers"]:
            for e in c.get("env") or []:
                if e["name"] == "CURIE_AGENT_SANDBOX_POOLS":
                    pools_env = e.get("value", "")
templates = {d["metadata"]["name"]: d for d in docs if d.get("kind") == "SandboxTemplate"}
for agent, want_spec in sandbox.items():
    policy = forge_policies[f"rel-curie-agent-{agent}-allow-forge-egress"]
    selector = policy["spec"]["podSelector"].get("matchLabels") or {}
    if selector.get("curietech.ai/agent") != agent or selector.get("app.kubernetes.io/component") != "runner-sandbox":
        fail(f"{agent} forge policy selector {selector} does not select that agent's runner sandboxes")
    if policy["spec"].get("policyTypes") != ["Egress"]:
        fail(f"{agent} forge policy must be egress-only, got {policy['spec'].get('policyTypes')}")
    got, excepts = ip_rules(policy)
    want = expand(want_spec["pairs"])
    if got != want:
        fail(f"{agent} sandbox forge egress: missing {sorted(want - got)}, unexpected {sorted(got - want)}")
    for cidr, needed in (want_spec.get("excepts") or {}).items():
        if not set(needed) <= set(excepts.get(cidr, [])):
            fail(f"{agent} {cidr} must except {needed} (curie.egress.ipBlockRules), got {excepts.get(cidr)}")
    for cidr, carved in excepts.items():
        net = ipaddress.ip_network(cidr)
        for e in carved:
            if not ipaddress.ip_network(e).subnet_of(net):
                fail(f"{agent} {cidr} excepts {e}, which is outside it (Kubernetes rejects the policy)")
    template = templates.get(f"rel-curie-agent-{agent}-runner") or fail(
        f"{agent} has no per-agent SandboxTemplate, so no pod carries curietech.ai/agent: {agent}; templates {sorted(templates)}")
    pod_labels = template["spec"]["podTemplate"]["metadata"].get("labels") or {}
    if pod_labels.get("curietech.ai/agent") != agent:
        fail(f"{agent} SandboxTemplate pods do not carry curietech.ai/agent: {pod_labels}")
    if pools_env is None or agent not in pools_env.split(","):
        fail(f"{agent} is not in the worker's CURIE_AGENT_SANDBOX_POOLS ({pools_env!r}); its claims would use the shared pool")
    print(f"  ok [{label}]: {agent} is enrolled in the sandbox pool and its forge policy carries {len(want)} pairs")
PY

egress() {
  # $1: label; $2: JSON expectations; remaining: render args.
  local label="$1" spec="$2"
  shift 2
  render "$@" | python3 "$EGRESS_CHECK" "$label" "$spec" "$BUILTIN"
}

# Publication without the factory still targets the install's GitHub.
egress "no factory block" '{"publication": "builtin"}'
egress "factory key absent (--reuse-values)" '{"publication": "builtin"}' --set-json 'factory=null'
# A github code host with no egress gets the built-in set; the tracker too.
egress "github entries with no egress" '{"publication": "builtin"}' -f "$WORK/factory.yaml"
egress "sandboxEgress, github entries with no egress" \
  '{"publication": "builtin", "sandbox": {"dark-factory": {"pairs": "builtin"}}}' \
  -f "$WORK/factory.yaml" "${SANDBOX[@]}" --set 'factory.sandboxEgress.dark-factory=true'
# Operator egress replaces the built-in set; one source feeds both policies.
egress "operator egress on code host and tracker" \
  '{"publication": [["10.20.0.5/32", 8443]], "sandbox": {"dark-factory": {"pairs": [["10.20.0.5/32", 8443], ["172.0.0.0/8", 443]], "excepts": {"172.0.0.0/8": ["172.16.0.0/12"]}}}}' \
  -f "$WORK/egress.yaml" "${SANDBOX[@]}" --set 'factory.sandboxEgress.dark-factory=true'
# A broad code host route keeps its operator except and gains the private
# carve-out on the publication Job policy exactly as on the sandbox policy.
egress "code host egress with an operator except" \
  '{"publication": {"pairs": [["172.0.0.0/8", 443]], "excepts": {"172.0.0.0/8": ["172.99.0.0/16", "172.16.0.0/12"]}}, "sandbox": {"dark-factory": {"pairs": [["172.0.0.0/8", 443]], "excepts": {"172.0.0.0/8": ["172.99.0.0/16", "172.16.0.0/12"]}}}}' \
  -f "$WORK/egress.yaml" "${SANDBOX[@]}" --set 'factory.sandboxEgress.dark-factory=true' \
  --set-json 'factory.codeHosts[0].egress=[{"cidr":"172.0.0.0/8","ports":[{"protocol":"TCP","port":443}],"except":["172.99.0.0/16"]}]' \
  --set-json 'factory.trackers[0].egress=[{"cidr":"172.0.0.0/8","ports":[{"protocol":"TCP","port":443}],"except":["172.99.0.0/16"]}]'
# The egress fields are chart-only: CURIE_FORGES still carries no egress or host.
render -f "$WORK/egress.yaml" | check factory
# Two agents get one policy each; an agent set to false gets none.
egress "two agents, one false" \
  '{"publication": [["10.20.0.5/32", 8443]], "sandbox": {"dark-factory": {"pairs": [["10.20.0.5/32", 8443], ["172.0.0.0/8", 443]]}, "dark-factory-fast": {"pairs": [["10.20.0.5/32", 8443], ["172.0.0.0/8", 443]]}}}' \
  -f "$WORK/egress.yaml" "${SANDBOX[@]}" --set 'factory.sandboxEgress.dark-factory=true' \
  --set 'factory.sandboxEgress.dark-factory-fast=true' --set 'factory.sandboxEgress.dark-factory-off=false'
# A platform-runner agent (no runnerImages entry, nothing else naming it) is
# enrolled by sandboxEgress alone: the check above already requires its
# per-agent SandboxTemplate and pool env entry.
echo "  ok: one egress source feeds publication and per-agent sandbox policies"

# Refusals (each has a rendering liveness case above) ----------------------------
refused "a code host egress default route" "default or equivalently broad route" \
  render -f "$WORK/egress.yaml" --set-json 'factory.codeHosts[0].egress=[{"cidr":"0.0.0.0/0","ports":[{"port":443}]}]'
refused "a tracker egress default route" "default or equivalently broad route" \
  render -f "$WORK/egress.yaml" --set-json 'factory.trackers[0].egress=[{"cidr":"0.0.0.0/0","ports":[{"port":443}]}]'
refused "a code host egress covering cloud metadata" "metadata" \
  render -f "$WORK/egress.yaml" --set-json 'factory.codeHosts[0].egress=[{"cidr":"169.254.0.0/16","ports":[{"port":443}]}]'
refused "a code host egress IPv4 /7" "per-family floor" \
  render -f "$WORK/egress.yaml" --set-json 'factory.codeHosts[0].egress=[{"cidr":"2.0.0.0/7","ports":[{"port":443}]}]'
refused "an operator IPv6 egress shorter than /32" "per-family floor" \
  render -f "$WORK/egress.yaml" --set-json 'factory.codeHosts[0].egress=[{"cidr":"2001:db8::/31","ports":[{"port":443}]}]'
refused "a code host egress with endPort" "endPort" \
  render -f "$WORK/egress.yaml" --set-json 'factory.codeHosts[0].egress=[{"cidr":"10.20.0.5/32","ports":[{"port":8443,"endPort":8450}]}]'
refused "a code host egress with no port" "port" \
  render -f "$WORK/egress.yaml" --set-json 'factory.codeHosts[0].egress=[{"cidr":"10.20.0.5/32","ports":[{"protocol":"TCP"}]}]'
refused "an invalid sandboxEgress agent name" "sandboxEgress" \
  render -f "$WORK/factory.yaml" "${SANDBOX[@]}" --set 'factory.sandboxEgress.Dark_Factory=true'
refused "a sandboxEgress agent name over 40 characters" "sandboxEgress" \
  render -f "$WORK/factory.yaml" "${SANDBOX[@]}" --set "factory.sandboxEgress.$(printf 'a%.0s' {1..41})=true"
# A code host that is not github and names no egress leaves publication nothing
# to reach; the empty-list fail stays (networkpolicy-empty-to-assertions.sh
# holds its negative control).
refused "a non-github code host with no egress" "egress" \
  render --set-json 'factory.codeHosts=[{"name":"gl","kind":"gitlab","host":"gitlab.internal.example","apiUrl":"https://gitlab.internal.example/api/v4","credential":{"type":"static_token","existingSecret":"gl","existingSecretKey":"token","neverExpires":true}}]'
egress "a non-github code host with its own egress" '{"publication": [["10.30.0.9/32", 443]]}' \
  --set-json 'factory.codeHosts=[{"name":"gl","kind":"gitlab","host":"gitlab.internal.example","apiUrl":"https://gitlab.internal.example/api/v4","credential":{"type":"static_token","existingSecret":"gl","existingSecretKey":"token","neverExpires":true},"egress":[{"cidr":"10.30.0.9/32","ports":[{"port":443}]}]}]'
echo "  ok: route-shaped, metadata, endPort and portless forge egress and bad agent names are refused"

# The removed list is gone from every chart source, not only from the render.
for source in "$CHART/values.yaml" "$CHART/values.schema.json" "$CHART"/templates/*; do
  if grep -qF 'githubHttpsCidrs' "$source"; then
    echo "FAIL: $source still names githubHttpsCidrs" >&2
    exit 1
  fi
done
echo "  ok: worker.publication.githubHttpsCidrs is gone from values, schema and templates"

# Model credit minimum. Default, an override, the zero boundary, and a negative refusal.
credit_min() {
  python3 -c '
import sys, yaml
docs = list(yaml.safe_load_all(sys.stdin))
workers = [
    doc for doc in docs
    if isinstance(doc, dict)
    and doc.get("kind") == "Deployment"
    and doc.get("metadata", {}).get("labels", {}).get("app.kubernetes.io/component") == "worker"
]
if len(workers) != 1:
    sys.stderr.write("FAIL: expected one worker Deployment\n")
    sys.exit(1)
containers = workers[0]["spec"]["template"]["spec"]["containers"]
worker = [item for item in containers if item.get("name") == "worker"]
if len(worker) != 1:
    sys.stderr.write("FAIL: expected one worker container\n")
    sys.exit(1)
hits = [item for item in worker[0].get("env", []) if item.get("name") == "CURIE_FACTORY_MIN_MODEL_CREDIT_USD"]
if len(hits) != 1 or set(hits[0]) != {"name", "value"}:
    sys.stderr.write("FAIL: model credit env is %r\n" % (hits,))
    sys.exit(1)
sys.stdout.write(hits[0]["value"])
'
}

default_credit=$(render | credit_min)
if [ "$default_credit" != "10" ]; then
  echo "FAIL: default min model credit rendered $default_credit" >&2
  exit 1
fi
echo "  ok: CURIE_FACTORY_MIN_MODEL_CREDIT_USD defaults to 10"
override_credit=$(render --set factory.admission.minModelCreditUsd=25 | credit_min)
if [ "$override_credit" != "25" ]; then
  echo "FAIL: override min model credit rendered $override_credit" >&2
  exit 1
fi
echo "  ok: CURIE_FACTORY_MIN_MODEL_CREDIT_USD renders an override"
zero_credit=$(render --set factory.admission.minModelCreditUsd=0 | credit_min)
if [ "$zero_credit" != "0" ]; then
  echo "FAIL: zero min model credit rendered $zero_credit" >&2
  exit 1
fi
echo "  ok: a zero model credit minimum still renders"
refused "a negative model credit minimum" "minModelCreditUsd" \
  render --set-json 'factory.admission.minModelCreditUsd=-1'

# delegatedProof (#6416) must parse through the API loader, not only render
# as snake_case above. This needs the uv workspace, so helm-ci runs this
# script after `uv sync`; a missing uv is a failure, never a skip.
# `uv run` must start from the repo root: apps/api is a workspace member.
command -v uv >/dev/null 2>&1 || { echo "FAIL: uv is required to parse CURIE_FORGES through load_forges_json" >&2; exit 1; }
ROOT="$(cd "$CHART/../.." && pwd)"
(cd "$ROOT" && uv run --python 3.13 python - "$CHART" "$WORK/factory.yaml" <<'PY'
import json, pathlib, subprocess, sys, tempfile
import yaml
chart, factory_yaml = sys.argv[1], sys.argv[2]
rendered = subprocess.run(
    ["helm", "template", "rel", chart, "-f", f"{chart}/values-dev.yaml", "-f", factory_yaml],
    text=True, capture_output=True, check=True,
).stdout
docs = [d for d in yaml.safe_load_all(rendered) if d]
api = next(d for d in docs if d.get("kind") == "Deployment" and d["metadata"]["name"].endswith("-curie-api"))
container = next(c for c in api["spec"]["template"]["spec"]["containers"] if c["name"] == "api")
raw = next(e["value"] for e in container["env"] if e["name"] == "CURIE_FORGES")
document = json.loads(raw)
with tempfile.TemporaryDirectory() as tmp:
    key_file = pathlib.Path(tmp) / "private_key"
    key_file.write_text("acme-placeholder-key\n")
    for section in ("code_hosts", "trackers"):
        for entry in document[section]:
            for field in list(entry["credential"]):
                if field.endswith("_file"):
                    entry["credential"][field] = str(key_file)
    from curie_api.forges.loader import load_forges_json
    config = load_forges_json(json.dumps(document))
    proof = config.bindings[0].repos[0].ci.delegated_proof
    assert proof is not None, "delegated_proof did not survive load_forges_json"
    assert (proof.deep_label, list(proof.jobs)) == ("ci-deep", ["api tests", "worker tests"]), proof
print("  ok: delegatedProof in CURIE_FORGES parses through load_forges_json")
PY
)

echo "factory-forges-assertions: all assertions passed"
