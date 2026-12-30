#!/usr/bin/env bash
#
# Live proof for runner template admission (#3842, AC2) against a real
# Kubernetes API server (1.30 or newer).
#
#   CURIE_ADMISSION_CONTEXT=<kube context> bash \
#     charts/curie/ci/runtime/runner-template-admission-runtime.sh
#
# CI runs it through tools/runtime-assertion-gate/run.sh in the kind cluster
# job e2e-cluster-chart-regressions.
#
# It renders the chart under a unique release name and applies ONLY the
# admission policies and bindings from templates/runner-resources-admission.yaml
# and the worker ServiceAccount, Role and RoleBinding from templates/worker.yaml.
# The rendered runner SandboxTemplate from templates/agent-sandbox.yaml is the
# fixture source. Worker requests are impersonated and denials use server-side
# dry-run, so a refused fixture can never reach a controller.
#
# Must admit, as the worker:
#   - a copy of the chart's runner template named *-resources (liveness: the
#     chart's own images, ServiceAccount and token setting pass every rule);
#   - a per-claim copy carrying a token secretKeyRef and selected TLS files;
#   - an Opaque *-tokens Secret carrying the claim label;
#   - DELETE of a per-claim template (created by the admin first).
# Must deny, as the worker, each with the policy's own message (so a schema
# error or an RBAC Forbidden cannot pass as the refusal):
#   hostPath; hostNetwork; hostPID; hostIPC; automount true; automount absent;
#   projected ServiceAccount token; serviceAccountName default; runner image
#   unlisted; init container image unlisted; privileged; capabilities.add;
#   hostPort; unapproved Secret references and whole-Secret imports; changed
#   selector labels; Managed network policy; an unlabelled Secret; a
#   kubernetes.io/service-account-token Secret; DELETE of the chart's template.
# Negative control: the same hostPath template created by the cluster admin is
# admitted and keeps its hostPath, so the denial is the worker-scoped policy,
# not the CRD schema or the API server.
#
# Everything is named from RUN_ID. Cleanup deletes by exact name and then
# verifies each object is gone; a leak, or a lookup that fails for any reason
# other than NotFound, fails the script.
set -euo pipefail

CTX="${CURIE_ADMISSION_CONTEXT:?set CURIE_ADMISSION_CONTEXT to the test cluster context}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
CHART="$REPO_ROOT/charts/curie"
RUN_ID="${RUN_ID:-$(date +%s)}"
REL="rta${RUN_ID}"
NS="test-3842-rta-${RUN_ID}"
FULL="${REL}-curie"
WORKER_SA="${FULL}-worker"
CHART_TEMPLATE="${FULL}-runner"
CRD_TYPES=(sandboxtemplates.extensions.agents.x-k8s.io sandboxclaims.extensions.agents.x-k8s.io sandboxes.agents.x-k8s.io)
RESOURCES_POLICY="${FULL}-runner-resources"
CLEANUP_POLICY="${FULL}-runner-claim-cleanup"
SECRETS_POLICY="${FULL}-worker-secrets"
OWNED_TEMPLATE="rta-owned-resources"

HOSTPATH_MSG="runner templates must not mount a hostPath volume"
HOSTNS_MSG="runner templates must not share the host network, PID, or IPC namespace"
TOKEN_MSG="runner templates must not mount a ServiceAccount token"
SA_MSG="runner templates must run as the chart runner ServiceAccount"
IMAGES_MSG="runner templates may run only the images the chart renders or agentSandbox.runner.admission.extraImages lists"
HOSTFIELDS_MSG="runner templates must not run privileged, add capabilities, or bind a host port"
SECRET_ENV_MSG="runner templates must use approved Secret names and keys in env"
ENV_FROM_MSG="runner templates must not import whole Secrets with envFrom"
SECRET_VOLUME_MSG="runner templates must select approved Secret keys in Secret volumes"
PROJECTED_SECRET_MSG="runner templates must select approved Secret keys in projected volumes"
SELECTOR_LABELS_MSG="runner templates must keep the chart runner sandbox selector labels"
NETWORK_POLICY_MSG="runner templates must use Unmanaged network policy management when Rail 1 is enabled"
VOLUME_SOURCE_MSG="runner templates must use chart-rendered volume and projection sources or the claim TLS volume"
CLAIM_VOLUME_MSG="worker runner templates and claims must not define standalone volume claim templates"
CLAIM_LABEL_MSG="worker claims may add only their own admission claim label to runner pods"
SANDBOX_UPDATE_MSG="worker Sandbox updates may change only operatingMode"

k() { kubectl --context "$CTX" "$@"; }
as_worker() {
  kubectl --context "$CTX" --as "system:serviceaccount:${NS}:${WORKER_SA}" \
    --as-group system:serviceaccounts --as-group "system:serviceaccounts:${NS}" "$@"
}

OUT="$(mktemp -d)"
OWNED_VAP=()
OWNED_VAPB=()
CREATED_NS=0
OWNED_CRDS=()

# absent KIND NAME [NAMESPACE]: 0 only on a real NotFound. Any other lookup
# error is not proof the object is gone.
absent() {
  local kind="$1" name="$2" ns="${3:-}"
  local out
  local args=(get "$kind" "$name" -o name)
  [[ -n "$ns" ]] && args+=(-n "$ns")
  if out="$(k "${args[@]}" 2>&1)"; then
    return 1
  fi
  grep -q "NotFound" <<<"$out"
}

cleanup() {
  set +e
  local leaked=()
  if (( CREATED_NS )); then
    k delete sandboxtemplate -n "$NS" "$OWNED_TEMPLATE" "$CHART_TEMPLATE" \
      --ignore-not-found --wait=true --timeout=60s >/dev/null 2>&1
  fi
  local name
  for name in "${OWNED_VAPB[@]}"; do
    k delete validatingadmissionpolicybinding "$name" --ignore-not-found --wait=true --timeout=60s >/dev/null 2>&1
  done
  for name in "${OWNED_VAP[@]}"; do
    k delete validatingadmissionpolicy "$name" --ignore-not-found --wait=true --timeout=60s >/dev/null 2>&1
  done
  if (( CREATED_NS )); then
    k delete namespace "$NS" --ignore-not-found --wait=true --timeout=180s >/dev/null 2>&1
  fi
  for name in "${OWNED_CRDS[@]}"; do
    k delete crd "$name" --ignore-not-found --wait=true --timeout=120s >/dev/null 2>&1
  done
  for name in "${OWNED_VAPB[@]}"; do
    absent validatingadmissionpolicybinding "$name" || leaked+=("validatingadmissionpolicybinding/$name")
  done
  for name in "${OWNED_VAP[@]}"; do
    absent validatingadmissionpolicy "$name" || leaked+=("validatingadmissionpolicy/$name")
  done
  if (( CREATED_NS )); then
    absent namespace "$NS" || leaked+=("namespace/$NS")
  fi
  for name in "${OWNED_CRDS[@]}"; do
    absent crd "$name" || leaked+=("crd/$name")
  done
  rm -rf -- "$OUT"
  if (( ${#leaked[@]} )); then
    echo "FAIL cleanup left objects behind (or could not prove them gone): ${leaked[*]}" >&2
    return 1
  fi
  return 0
}
on_exit() {
  local rc=$?
  trap - EXIT
  if ! cleanup; then
    rc=1
  fi
  exit "$rc"
}
trap on_exit EXIT
trap 'exit 130' INT TERM

pass=0
ok() { echo "PASS $1"; pass=$((pass + 1)); }
fail() { echo "FAIL $1" >&2; exit 1; }

# expect_admitted NAME CMD...: the request must succeed.
expect_admitted() {
  local name="$1"; shift
  local out
  if ! out="$("$@" 2>&1)"; then
    fail "$name: was refused: $out"
  fi
  ok "$name admitted"
}

# expect_denied NAME POLICY MESSAGES CMD...: the request must fail, refused by
# POLICY with one of its own MESSAGES (newline separated). A schema error, an
# RBAC Forbidden, or a different policy's refusal is a failure.
expect_denied() {
  local name="$1" policy="$2" messages="$3"; shift 3
  local out
  if out="$("$@" 2>&1)"; then
    fail "$name: was admitted: $out"
  fi
  if ! grep -qF "ValidatingAdmissionPolicy '${policy}'" <<<"$out" || ! grep -qF "denied request" <<<"$out"; then
    fail "$name: refused, but not by ValidatingAdmissionPolicy '${policy}': $out"
  fi
  local message matched=0
  while IFS= read -r message; do
    [[ -z "$message" ]] && continue
    if grep -qF -- "$message" <<<"$out"; then
      matched=1
      break
    fi
  done <<<"$messages"
  (( matched )) || fail "$name: refused by ${policy} without its message (${messages//$'\n'/ | }): $out"
  echo "PASS $name refused: $(head -c 300 <<<"$out" | tr '\n' ' ')"
  pass=$((pass + 1))
}

worker_create() { as_worker create --dry-run=server -n "$NS" -f "$1"; }
admin_create() { k create -n "$NS" -f "$1"; }
fixture() { printf '%s/fixtures/%s.json\n' "$OUT" "$1"; }

# --- preflight ------------------------------------------------------------
command -v helm >/dev/null || fail "helm is required"
python3 -c 'import yaml' 2>/dev/null || fail "python3 with PyYAML is required"
k api-resources --api-group=admissionregistration.k8s.io -o name 2>/dev/null \
  | grep -x 'validatingadmissionpolicies.admissionregistration.k8s.io' >/dev/null \
  || fail "context $CTX serves no admissionregistration.k8s.io/v1 ValidatingAdmissionPolicy (Kubernetes 1.30 or newer is required)"
KUBE_VERSION="$(k version -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["serverVersion"]["gitVersion"].lstrip("v").split("+")[0])')"
[[ -n "$KUBE_VERSION" ]] || fail "could not read the server version of $CTX"
absent namespace "$NS" || fail "namespace $NS already exists or cannot be looked up; this script never adopts a namespace"

for crd in "${CRD_TYPES[@]}"; do
  if absent crd "$crd"; then
    OWNED_CRDS+=("$crd")
    k create -f "$CHART/crds/crd-${crd%%.*}.yaml" >/dev/null || fail "create $crd"
    established=""
    for _ in $(seq 1 60); do
      established="$(k get crd "$crd" \
        -o jsonpath='{.status.conditions[?(@.type=="Established")].status}' 2>/dev/null || true)"
      [[ "$established" == "True" ]] && break
      sleep 1
    done
    [[ "$established" == "True" ]] || fail "$crd did not become Established"
    echo "installed $crd for this run (deleted on exit)"
  else
    k get crd "$crd" -o name >/dev/null || fail "could not read $crd"
  fi
done

# --- render, never piped ----------------------------------------------------
mkdir -p "$OUT/render" "$OUT/fixtures" "$OUT/messages"
helm template "$REL" "$CHART" -n "$NS" \
  --kube-version "$KUBE_VERSION" \
  --set agentSandbox.runner.fakeModel=false \
  --set security.gvisor.mode=off \
  --set-string agentSandbox.runner.credentials=placeholder \
  --set-string agentSandbox.resourceProfiles.standard.scratchVolume.type=ephemeral \
  --set-string agentSandbox.connectorSecrets.acme.EXAMPLE_CONNECTOR_KEY=placeholder \
  --set-string 'placement.sandbox.podLabels.example\.com/placement=runner' \
  --api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicy \
  --api-versions admissionregistration.k8s.io/v1/ValidatingAdmissionPolicyBinding \
  --output-dir "$OUT/render" >/dev/null \
  || fail "helm template of $CHART failed"

python3 - "$OUT" "$NS" "$FULL" "$CHART_TEMPLATE" "$OWNED_TEMPLATE" <<'PY' || fail "could not select the rendered objects and build the fixtures"
import copy, json, pathlib, sys

import yaml

out, ns, full, chart_template, owned_template = sys.argv[1:]
out = pathlib.Path(out)
render = out / "render"


def docs(basename):
    paths = list(render.rglob(basename))
    if len(paths) != 1:
        sys.exit(f"expected one rendered {basename}, found {paths}")
    return [d for d in yaml.safe_load_all(paths[0].read_text()) if isinstance(d, dict)]


apply = []
vap, vapb = [], []
for doc in docs("runner-resources-admission.yaml"):
    kind = doc.get("kind")
    if kind == "ValidatingAdmissionPolicy":
        vap.append(doc["metadata"]["name"])
        messages = []
        for v in (doc.get("spec") or {}).get("validations") or []:
            messages.append(v.get("message") or f"failed expression: {v.get('expression', '').strip()}")
        (out / "messages" / f"{doc['metadata']['name']}.txt").write_text("\n".join(messages) + "\n")
        apply.append(doc)
    elif kind == "ValidatingAdmissionPolicyBinding":
        vapb.append(doc["metadata"]["name"])
        apply.append(doc)
if not vap:
    sys.exit("templates/runner-resources-admission.yaml rendered no ValidatingAdmissionPolicy")

worker = {
    (d.get("kind"), d["metadata"]["name"]): d
    for d in docs("worker.yaml")
    if d.get("kind") in ("ServiceAccount", "Role", "RoleBinding")
}
for kind in ("ServiceAccount", "Role", "RoleBinding"):
    doc = worker.get((kind, f"{full}-worker"))
    if doc is None:
        sys.exit(f"templates/worker.yaml rendered no {kind} {full}-worker")
    doc["metadata"]["namespace"] = ns
    apply.append(doc)

(out / "apply.yaml").write_text("---\n".join(yaml.safe_dump(d) for d in apply))
(out / "vap.txt").write_text("\n".join(vap) + "\n")
(out / "vapb.txt").write_text("\n".join(vapb) + "\n")

templates = {
    d["metadata"]["name"]: d
    for d in docs("agent-sandbox.yaml") if d.get("kind") == "SandboxTemplate"
}
source = templates[chart_template]


def base(name, labels=None, template=source):
    doc = copy.deepcopy(template)
    meta = {"name": name, "namespace": ns, "labels": dict(template["metadata"].get("labels") or {})}
    meta["labels"].update(labels or {})
    doc["metadata"] = meta
    doc.pop("status", None)
    return doc


def pod(doc):
    return doc["spec"]["podTemplate"]["spec"]


def runner(doc):
    found = [c for c in pod(doc)["containers"] if c.get("name") == "runner"]
    if len(found) != 1:
        sys.exit(f"{chart_template} has no single container named runner")
    return found[0]


def secret_env(container, name, key):
    container.setdefault("env", []).append({
        "name": key if key.isupper() else "RTA_SECRET",
        "valueFrom": {"secretKeyRef": {"name": name, "key": key, "optional": False}},
    })


def add_volume(volume):
    return lambda d: pod(d).setdefault("volumes", []).append(volume)


def write(case, doc):
    (out / "fixtures" / f"{case}.json").write_text(json.dumps(doc))


claim = "rta-claim"
claim_label = {"curietech.ai/sandbox-claim": claim}
claim_secret = f"{claim}-tokens"
write("chart-copy", base("rta-copy-resources"))
write("agent-copy", base("rta-agent-copy-resources", template=templates[f"{full}-agent-acme-runner"]))

doc = base(f"{claim}-resources", claim_label)
doc["spec"]["podTemplate"]["metadata"]["labels"].update(claim_label)
secret_env(runner(doc), claim_secret, "CURIE_HISTORY_TOKEN")
add_volume({"name": "curie-docker-tls", "secret": {
    "secretName": claim_secret,
    "items": [{"key": key, "path": key} for key in ("ca.pem", "cert.pem", "key.pem")],
}})(doc)
runner(doc).setdefault("volumeMounts", []).append({
    "name": "curie-docker-tls", "mountPath": "/var/run/curie/docker", "readOnly": True,
})
write("claim-copy", doc)
write("owned-template", base(owned_template, {"curietech.ai/sandbox-claim": "rta-owned"}))
write("chart-template", base(chart_template))

credentials = next(
    entry["valueFrom"]["secretKeyRef"] for entry in runner(source)["env"]
    if entry["name"] == "CURIE_CREDENTIALS"
)
attester = next(
    entry["valueFrom"]["secretKeyRef"]
    for deployment in docs("api.yaml") if deployment.get("kind") == "Deployment"
    for container in deployment["spec"]["template"]["spec"]["containers"]
    for entry in container.get("env", []) if entry["name"] == "CURIE_APPROVAL_CHAT_ATTESTER_SECRET"
)
if credentials["name"] != attester["name"]:
    sys.exit("the attester denial fixture must target a Secret whose credentials key the runner may read")
doc = base("rta-config-resources")
runner(doc)["envFrom"] = [{"configMapRef": {"name": "example-runner-config"}}]
write("config-copy", doc)

write("sandbox", {
    "apiVersion": "agents.x-k8s.io/v1beta1", "kind": "Sandbox",
    "metadata": {"name": "rta-sandbox", "namespace": ns},
    "spec": {"operatingMode": "Suspended", "podTemplate": source["spec"]["podTemplate"]},
})
write("sandbox-mode", {"spec": {"operatingMode": "Running"}})
write("sandbox-template-change", {
    "spec": {"podTemplate": {"metadata": {"labels": {"example.com/extra": "test"}}}},
})
write("sandbox-label-change", {"metadata": {"labels": {"example.com/extra": "test"}}})
write("sandbox-storage-change", {"spec": {"volumeClaimTemplates": [{"spec": {}}]}})


def claim_fixture(name, labels, **fields):
    return {
        "apiVersion": "extensions.agents.x-k8s.io/v1beta1", "kind": "SandboxClaim",
        "metadata": {"name": name, "namespace": ns},
        "spec": {"warmPoolRef": {"name": f"{chart_template}-pool"},
                 "additionalPodMetadata": {"labels": labels}, **fields},
    }


admission_label = "sandbox.users.io/curie-admission-claim"
write("claim", claim_fixture(claim, {admission_label: claim}))
write("deny-claim-label", claim_fixture(claim, {admission_label: claim, "example.com/extra": "test"}))
write("deny-claim-other", claim_fixture(claim, {admission_label: "rta-other"}))
write("deny-claim-storage", claim_fixture(claim, {admission_label: claim}, volumeClaimTemplates=[{"spec": {}}]))

if not pod(source).get("initContainers"):
    sys.exit(f"{chart_template} renders no init container; the init image case cannot run")
if pod(source).get("automountServiceAccountToken") is not False:
    sys.exit(f"{chart_template} does not render automountServiceAccountToken: false")


def mutate(case, fn, *, per_claim=False):
    name = f"rta-deny-{case}"
    labels = {"curietech.ai/sandbox-claim": name} if per_claim else None
    doc = base(f"{name}-resources", labels)
    if labels:
        doc["spec"]["podTemplate"]["metadata"]["labels"].update(labels)
    fn(doc)
    write(f"deny-{case}", doc)


def deployed_template(name):
    doc = base(name)
    doc["spec"]["podTemplate"]["metadata"]["labels"]["curietech.ai/agent"] = "deployed"
    return doc


write("unregistered-label", deployed_template("rta-unregistered-label-resources"))
doc = deployed_template("rta-deployed-resources")
secret_env(runner(doc), "example-runner-env", "EXAMPLE_LEGACY_KEY")
write("deployed-copy", doc)
doc = deployed_template("rta-deployed-other-key-resources")
secret_env(runner(doc), "example-runner-env", "EXAMPLE_OTHER_KEY")
write("deployed-other-key", doc)
doc = deployed_template("rta-deployed-protected-resources")
secret_env(runner(doc), attester["name"], attester["key"])
write("deployed-protected-key", doc)
doc = deployed_template("rta-deployed-claim-token-resources")
secret_env(runner(doc), claim_secret, "CURIE_HISTORY_TOKEN")
write("deployed-claim-token", doc)
doc = deployed_template("rta-deployed-envfrom-resources")
runner(doc)["envFrom"] = [{"secretRef": {"name": "example-runner-env"}}]
write("deployed-envfrom", doc)
registered_keys = f"example-runner-env/EXAMPLE_LEGACY_KEY\n{attester['name']}/{attester['key']}\n{claim_secret}/CURIE_HISTORY_TOKEN"
for case, owner in (("deployed-registration", full), ("foreign-registration", "another-" + full)):
    write(case, {"metadata": {"annotations": {f"{owner}.runner-admission.curietech.ai/deployed": registered_keys}}})


mutate("hostpath", add_volume({"name": "rta-host", "hostPath": {"path": "/", "type": "Directory"}}))
mutate("hostnetwork", lambda d: pod(d).update(hostNetwork=True))
mutate("hostpid", lambda d: pod(d).update(hostPID=True))
mutate("hostipc", lambda d: pod(d).update(hostIPC=True))
mutate("automount-true", lambda d: pod(d).update(automountServiceAccountToken=True))
mutate("automount-absent", lambda d: pod(d).pop("automountServiceAccountToken"))
mutate("projected-token", add_volume({
    "name": "rta-token",
    "projected": {"sources": [{"serviceAccountToken": {"path": "token", "expirationSeconds": 3600}}]},
}))
mutate("sa-default", lambda d: pod(d).update(serviceAccountName="default"))
mutate("image", lambda d: runner(d).update(image="registry.example.com/unlisted/runner:1"))
mutate("init-image", lambda d: pod(d)["initContainers"][0].update(image="registry.example.com/unlisted/init:1"))
mutate("privileged", lambda d: runner(d).setdefault("securityContext", {}).update(privileged=True))
mutate("cap-add", lambda d: runner(d).setdefault("securityContext", {}).setdefault("capabilities", {}).update(add=["NET_ADMIN"]))
mutate("hostport", lambda d: runner(d).setdefault("ports", []).append(
    {"name": "rta-host", "containerPort": 9999, "hostPort": 9999, "protocol": "TCP"}))
mutate("attester-env", lambda d: secret_env(runner(d), attester["name"], attester["key"]))
mutate("init-secret-env", lambda d: secret_env(
    pod(d)["initContainers"][0], "example-unlisted-secret", credentials["key"],
))
mutate("other-claim", lambda d: secret_env(
    runner(d), claim_secret, "CURIE_HISTORY_TOKEN",
), per_claim=True)
mutate("unknown-claim-key", lambda d: secret_env(
    runner(d), "rta-deny-unknown-claim-key-tokens", "EXAMPLE_UNKNOWN_KEY",
), per_claim=True)
mutate("secret-envfrom", lambda d: runner(d).update(envFrom=[{"secretRef": {"name": credentials["name"]}}]))
mutate("init-secret-envfrom", lambda d: pod(d)["initContainers"][0].update(
    envFrom=[{"secretRef": {"name": credentials["name"]}}],
))
mutate("secret-volume", add_volume({"name": "rta-secret", "secret": {
    "secretName": attester["name"], "items": [{"key": attester["key"], "path": "key"}],
}}))
mutate("whole-secret-volume", add_volume({"name": "rta-secret", "secret": {"secretName": credentials["name"]}}))
mutate("projected-secret", add_volume({"name": "rta-projected", "projected": {"sources": [{
    "secret": {"name": attester["name"], "items": [{"key": attester["key"], "path": "key"}]},
}]}}))
mutate("whole-projected-secret", add_volume({"name": "rta-projected", "projected": {"sources": [{
    "secret": {"name": credentials["name"]},
}]}}))
mutate("changed-label", lambda d: d["spec"]["podTemplate"]["metadata"]["labels"].update(
    {"app.kubernetes.io/instance": "example-other-release"},
))
mutate("missing-label", lambda d: d["spec"]["podTemplate"]["metadata"]["labels"].pop("app.kubernetes.io/component"))
mutate("managed", lambda d: d["spec"].update(networkPolicyManagement="Managed"))
mutate("default-managed", lambda d: d["spec"].pop("networkPolicyManagement"))
mutate("extra-label", lambda d: d["spec"]["podTemplate"]["metadata"]["labels"].update(
    {"example.com/extra": "test"},
))
mutate("unknown-agent", lambda d: d["spec"]["podTemplate"]["metadata"]["labels"].update(
    {"curietech.ai/agent": "unlisted"},
))
mutate("other-claim-label", lambda d: d["spec"]["podTemplate"]["metadata"]["labels"].update(
    {"curietech.ai/sandbox-claim": "rta-other"},
), per_claim=True)
mutate("missing-claim-label", lambda d: d["spec"]["podTemplate"]["metadata"]["labels"].pop(
    "curietech.ai/sandbox-claim",
), per_claim=True)
mutate("csi-volume", add_volume({"name": "rta-csi", "csi": {
    "driver": "example.com", "nodePublishSecretRef": {"name": "example-unlisted-secret"},
}}))
mutate("legacy-volume", add_volume({"name": "rta-legacy", "azureFile": {
    "secretName": "example-unlisted-secret", "shareName": "example-share",
}}))
mutate("pvc-volume", add_volume({"name": "rta-pvc", "persistentVolumeClaim": {"claimName": "example-claim"}}))
mutate("image-volume", add_volume({"name": "rta-image", "image": {"reference": "registry.example.com/test:1"}}))
mutate("certificate-projection", add_volume({"name": "rta-cert", "projected": {"sources": [{
    "podCertificate": {"signerName": "example.com/test", "keyType": "ED25519",
                       "credentialBundlePath": "bundle.pem"},
}]}}))
mutate("configmap-projection", add_volume({"name": "rta-projection", "projected": {"sources": [{
    "configMap": {"name": "example-config"},
}]}}))
mutate("ephemeral-data-source", lambda d: next(
    v["ephemeral"]["volumeClaimTemplate"]["spec"] for v in pod(d)["volumes"] if "ephemeral" in v
).update(dataSource={"kind": "PersistentVolumeClaim", "name": "example-claim"}))
mutate("claim-template-volume", lambda d: d["spec"].update(volumeClaimTemplates=[{"spec": {}}]))


def secret(name, labels, kind=None, annotations=None):
    doc = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {"name": name, "namespace": ns, "labels": labels},
        "stringData": {"CURIE_HISTORY_TOKEN": "placeholder"},
    }
    if kind:
        doc["type"] = kind
    if annotations:
        doc["metadata"]["annotations"] = annotations
    return doc


write("secret-claim", secret("rta-claim-tokens", claim_label, "Opaque"))
write("secret-unlabelled", secret("rta-unlabelled-tokens", {}, "Opaque"))
write("secret-satoken", secret(
    "rta-satoken-tokens", claim_label, "kubernetes.io/service-account-token",
    {"kubernetes.io/service-account.name": "default"},
))
PY

mapfile -t OWNED_VAP <"$OUT/vap.txt"
mapfile -t OWNED_VAPB <"$OUT/vapb.txt"
policy_messages() {
  local file="$OUT/messages/$1.txt"
  [[ -s "$file" ]] || fail "the chart rendered no ValidatingAdmissionPolicy $1 (or it has no validations)"
  cat "$file"
}

k create namespace "$NS" >/dev/null || fail "create namespace $NS"
CREATED_NS=1
k apply -f "$OUT/apply.yaml" >/dev/null || fail "apply the rendered policies, bindings, and worker RBAC"
echo "applied ${OWNED_VAP[*]} and the worker RBAC into $NS"

# A new policy takes a moment to reach the admission plugin. Wait until the
# worker's hostPath write is refused by the policy itself, never a stale admit.
activated=0
last=""
for _ in $(seq 1 15); do
  last="$(worker_create "$(fixture deny-hostpath)" 2>&1 || true)"
  if grep -qF "ValidatingAdmissionPolicy '${RESOURCES_POLICY}'" <<<"$last" && grep -qF "$HOSTPATH_MSG" <<<"$last"; then
    activated=1
    break
  fi
  sleep 2
done
(( activated )) || fail "activation: within 30s ${RESOURCES_POLICY} never refused a hostPath template from the worker with \"${HOSTPATH_MSG}\"; last response: $last"

# --- must admit -----------------------------------------------------------
expect_admitted "chart runner template copy (chart images, SA, automount off)" worker_create "$(fixture chart-copy)"
expect_admitted "chart per-agent template copy with exact placement and agent labels" worker_create "$(fixture agent-copy)"
expect_admitted "per-claim template copy with a token secretKeyRef and selected TLS files" \
  as_worker create -n "$NS" -f "$(fixture claim-copy)"
expect_admitted "ConfigMap envFrom" worker_create "$(fixture config-copy)"
expect_admitted "per-claim request with its admission claim label" worker_create "$(fixture claim)"
expect_admitted "labelled Opaque -tokens Secret" worker_create "$(fixture secret-claim)"
admin_create "$(fixture owned-template)" >/dev/null || fail "admin create of $OWNED_TEMPLATE"
expect_admitted "delete of a per-claim template" \
  as_worker delete sandboxtemplate "$OWNED_TEMPLATE" -n "$NS" --dry-run=server

# --- must deny: template shape ---------------------------------------------
deny_template() { expect_denied "$1" "$RESOURCES_POLICY" "$2" worker_create "$(fixture "deny-$3")"; }
deny_template "hostPath volume" "$HOSTPATH_MSG" hostpath
deny_template "hostNetwork" "$HOSTNS_MSG" hostnetwork
deny_template "hostPID" "$HOSTNS_MSG" hostpid
deny_template "hostIPC" "$HOSTNS_MSG" hostipc
deny_template "automountServiceAccountToken true" "$TOKEN_MSG" automount-true
deny_template "automountServiceAccountToken absent" "$TOKEN_MSG" automount-absent
deny_template "projected ServiceAccount token volume" "$TOKEN_MSG" projected-token
deny_template "serviceAccountName default" "$SA_MSG" sa-default
deny_template "runner image unlisted" "$IMAGES_MSG" image
deny_template "init container image unlisted" "$IMAGES_MSG" init-image
deny_template "privileged container" "$HOSTFIELDS_MSG" privileged
deny_template "capabilities.add" "$HOSTFIELDS_MSG" cap-add
deny_template "hostPort" "$HOSTFIELDS_MSG" hostport

# Exercise every new check even when verifying that an older policy lets these
# requests through. Each command is a dry-run and reports its own verdict.
new_check_failures=0
check_template_denied() {
  if (deny_template "$@"); then
    pass=$((pass + 1))
  else
    new_check_failures=$((new_check_failures + 1))
  fi
}
check_template_denied "attester key on a Secret the runner can otherwise read" "$SECRET_ENV_MSG" attester-env
check_template_denied "allowed key on an unlisted Secret in init env" "$SECRET_ENV_MSG" init-secret-env
check_template_denied "token from another claim" "$SECRET_ENV_MSG" other-claim
check_template_denied "unlisted key on the claim token Secret" "$SECRET_ENV_MSG" unknown-claim-key
check_template_denied "Secret envFrom" "$ENV_FROM_MSG" secret-envfrom
check_template_denied "init Secret envFrom" "$ENV_FROM_MSG" init-secret-envfrom
check_template_denied "attester Secret volume key" "$SECRET_VOLUME_MSG" secret-volume
check_template_denied "whole Secret volume" "$SECRET_VOLUME_MSG" whole-secret-volume
check_template_denied "attester projected Secret key" "$PROJECTED_SECRET_MSG" projected-secret
check_template_denied "whole projected Secret" "$PROJECTED_SECRET_MSG" whole-projected-secret
check_template_denied "changed runner selector label" "$SELECTOR_LABELS_MSG" changed-label
check_template_denied "missing runner selector label" "$SELECTOR_LABELS_MSG" missing-label
check_template_denied "Managed network policy" "$NETWORK_POLICY_MSG" managed
check_template_denied "omitted network policy management defaults to Managed" "$NETWORK_POLICY_MSG" default-managed
check_template_denied "extra pod label" "$SELECTOR_LABELS_MSG" extra-label
check_template_denied "unlisted agent label" "$SELECTOR_LABELS_MSG" unknown-agent
check_template_denied "different pod claim label" "$SELECTOR_LABELS_MSG" other-claim-label
check_template_denied "missing pod claim label" "$SELECTOR_LABELS_MSG" missing-claim-label
check_template_denied "CSI volume" "$VOLUME_SOURCE_MSG" csi-volume
check_template_denied "legacy volume" "$VOLUME_SOURCE_MSG" legacy-volume
check_template_denied "existing claim volume" "$VOLUME_SOURCE_MSG" pvc-volume
check_template_denied "OCI image volume" "$VOLUME_SOURCE_MSG" image-volume
check_template_denied "pod certificate projection" "$VOLUME_SOURCE_MSG" certificate-projection
check_template_denied "unlisted ConfigMap projection" "$VOLUME_SOURCE_MSG" configmap-projection
check_template_denied "ephemeral volume with a data source" "$VOLUME_SOURCE_MSG" ephemeral-data-source
check_template_denied "template with a standalone PVC template" "$CLAIM_VOLUME_MSG" claim-template-volume

check_worker_denied() {
  local name="$1" message="$2"; shift 2
  if (expect_denied "$name" "$RESOURCES_POLICY" "$message" "$@"); then
    pass=$((pass + 1))
  else
    new_check_failures=$((new_check_failures + 1))
  fi
}
check_worker_denied "claim with extra pod labels" "$CLAIM_LABEL_MSG" worker_create "$(fixture deny-claim-label)"
check_worker_denied "claim with another claim's admission label" "$CLAIM_LABEL_MSG" worker_create "$(fixture deny-claim-other)"
check_worker_denied "claim with a standalone PVC template" "$CLAIM_VOLUME_MSG" worker_create "$(fixture deny-claim-storage)"

admin_create "$(fixture sandbox)" >/dev/null || fail "admin create of the suspended Sandbox"
worker_patch_sandbox() {
  as_worker patch sandbox rta-sandbox -n "$NS" --type=merge --dry-run=server --patch-file "$1"
}
expect_admitted "Sandbox operating mode update" worker_patch_sandbox "$(fixture sandbox-mode)"
check_worker_denied "Sandbox pod template update" "$SANDBOX_UPDATE_MSG" worker_patch_sandbox "$(fixture sandbox-template-change)"
check_worker_denied "Sandbox metadata label update" "$SANDBOX_UPDATE_MSG" worker_patch_sandbox "$(fixture sandbox-label-change)"
check_worker_denied "Sandbox storage template update" "$SANDBOX_UPDATE_MSG" worker_patch_sandbox "$(fixture sandbox-storage-change)"
(( new_check_failures == 0 )) || fail "$new_check_failures runner admission checks failed"

expect_denied "unregistered deployed agent label" "$RESOURCES_POLICY" "$SELECTOR_LABELS_MSG" \
  worker_create "$(fixture unregistered-label)"
# The registration is an annotation on the release Namespace, which the
# worker cannot write. One recorded for another release approves nothing here.
if forged="$(as_worker patch namespace "$NS" --type=merge \
  --dry-run=server --patch-file "$(fixture deployed-registration)" 2>&1)" || [[ "$forged" != *Forbidden* ]]; then
  fail "worker must lack permission to register a deployed agent on the release Namespace"
fi
ok "worker cannot register a deployed agent on the release Namespace"
k patch namespace "$NS" --type=merge --patch-file "$(fixture foreign-registration)" >/dev/null
sleep 2
expect_denied "deployed agent registered for another release" "$RESOURCES_POLICY" "$SELECTOR_LABELS_MSG" \
  worker_create "$(fixture unregistered-label)"
k patch namespace "$NS" --type=merge --patch-file "$(fixture deployed-registration)" >/dev/null
registered=0
for _ in $(seq 1 15); do
  if worker_create "$(fixture deployed-copy)" >/dev/null 2>&1; then
    registered=1
    break
  fi
  sleep 1
done
(( registered )) || fail "registered deployed runner template did not become admissible"
ok "registered deployed runner copy admitted with migrated explicit Secret key"
expect_denied "unregistered key from the same Secret" "$RESOURCES_POLICY" "$SECRET_ENV_MSG" \
  worker_create "$(fixture deployed-other-key)"
expect_denied "registration cannot authorize a protected chart key" "$RESOURCES_POLICY" "$SECRET_ENV_MSG" \
  worker_create "$(fixture deployed-protected-key)"
expect_denied "registration cannot authorize another claim's token" "$RESOURCES_POLICY" "$SECRET_ENV_MSG" \
  worker_create "$(fixture deployed-claim-token)"
expect_denied "registration cannot authorize a whole-Secret import" "$RESOURCES_POLICY" "$ENV_FROM_MSG" \
  worker_create "$(fixture deployed-envfrom)"

# --- must deny: Secrets and deletes ----------------------------------------
SECRET_MESSAGES="$(policy_messages "$SECRETS_POLICY")"
expect_denied "unlabelled Secret" "$SECRETS_POLICY" "$SECRET_MESSAGES" \
  worker_create "$(fixture secret-unlabelled)"
expect_denied "service-account-token Secret" "$SECRETS_POLICY" "$SECRET_MESSAGES" \
  worker_create "$(fixture secret-satoken)"
CLEANUP_MESSAGES="$(policy_messages "$CLEANUP_POLICY")"
admin_create "$(fixture chart-template)" >/dev/null || fail "admin create of $CHART_TEMPLATE"
expect_denied "delete of the chart's own template" "$CLEANUP_POLICY" "$CLEANUP_MESSAGES" \
  as_worker delete sandboxtemplate "$CHART_TEMPLATE" -n "$NS" --dry-run=server

# --- negative control: the denial is the worker-scoped policy ---------------
control="$(k create --dry-run=server -n "$NS" -o json -f "$(fixture deny-hostpath)" 2>&1)" \
  || fail "negative control: the cluster admin's hostPath template was refused, so the worker denial may not be the worker-scoped policy: $control"
python3 -c '
import json, sys
doc = json.loads(sys.stdin.read())
vols = doc["spec"]["podTemplate"]["spec"].get("volumes") or []
sys.exit(0 if any("hostPath" in v for v in vols) else 1)
' <<<"$control" || fail "negative control: the admitted admin template lost its hostPath (schema pruning), so the worker denial proves nothing about the policy"
ok "negative control: the same hostPath template from the cluster admin is admitted with its hostPath intact"

echo "ALL PASS ($pass checks) context=$CTX run=$RUN_ID"
