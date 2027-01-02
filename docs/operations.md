# Operating the `cluster` target

This doc is the runbook for the **`cluster`** target: the Curie platform
running on a Kubernetes cluster (a Helm release). The same `curie` binary
installs and runs it, wrapping the umbrella Helm chart the way `linkerd` or
`cilium` wrap theirs. Every verb takes `--dry-run` to print the exact
`helm`/`kubectl` command line (secrets masked) without executing.

## The Kubernetes cluster

This doc covers the `cluster` target specifically. For `skill` or `local`
Targets, see the target comparison table in the
[CLI target guide](../cli/README.md#using-different-tiers).

**Prerequisites:**

| Requirement | Why |
|---|---|
| `kubectl` and `helm` on PATH | Every `cluster` verb wraps one or both of them. |
| A reachable cluster | Every verb talks to the cluster's Kubernetes API server directly -- there's nothing to install onto or inspect without one. The chart's own preflights additionally need the `agents.x-k8s.io` Agent Sandbox CRDs (Custom Resource Definitions) installable and a NetworkPolicy-enforcing CNI (Container Network Interface) already present; see `charts/curie/README.md`. |
| `runsc` (gVisor) on every node for full kernel isolation | Before Helm runs, plain `cluster up` reads the rendered preflight's RuntimeClass. A `NotFound` GET infers `security.gvisor.mode=off` unless the chart creates that RuntimeClass. A `Forbidden` GET retains one retry only after admission reports `RuntimeClass "gvisor" not found`. Other read errors and admission refusals stay closed. A present RuntimeClass whose nodeSelector matches no node also infers `security.gvisor.mode=off` before the first install, including fake-model auto installs with the preflight enabled; explicit `auto` is an error, while explicit `require` keeps the preflight gate for clusters that provision sandbox nodes on demand. |

**For testing**, pick between **k3s**, **k3d**, **kind**, and **minikube**
based on your host and how disposable the cluster needs to be. A single-node
**k3s** cluster (4 GB+ memory with `--no-observability`, 8 GB+ with
observability) is the lasting recommendation if you're on Linux, because its
default kube-router CNI enforces NetworkPolicy out of the box, though native
k3s only runs on Linux (on WSL2, enable `systemd=true` in `/etc/wsl.conf`).
**k3d** runs the same k3s stack inside Docker, so it works on macOS, Linux, and
WSL2 with Docker Desktop while keeping kube-router NetworkPolicy enforcement
and `local-path` PVCs. **kind** and **minikube** work anywhere Docker does and
are fine for disposable local tests, but their Kubernetes API server typically
binds loopback, which can make it unreachable from a pod; if `cluster message`
can't auto-detect a pod-reachable host, pass `--listen-host` explicitly (see
`cli/README.md`).

### Lightweight single-node k3s setup

Install k3s with unneeded add-ons disabled while keeping `kube-router`
(NetworkPolicy enforcement) and `local-path` (Postgres, Valkey, and RustFS
PVCs). On compatible Linux hosts (with `systemd`, root/`sudo`, and a valid
6-field `/proc/mounts`), `curie factory quickstart` selects `k3s` by default
when no kubeconfig context is set (falling back to `k3d` if installed, then
`kind`). Pass `--cluster-provider k3s` explicitly to force it. The flag is
refused with `--context`, and when a current context points at another cluster,
because the install goes there and no cluster is created.

```bash
curl -sfL https://get.k3s.io | INSTALL_K3S_EXEC="\
  --disable traefik \
  --disable servicelb \
  --disable metrics-server \
  --write-kubeconfig-mode 644" sh -
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
```

The k3s quickstart leaves the admin kubeconfig readable by every local user
(`--write-kubeconfig-mode 644`), so use it only on a single-user machine.

To install Curie without the observability stack and with lowered single-node
requests (`agentSandbox.warmPool.replicas=0`, `runner-prewarm` disabled, and
`security.gvisor.mode=off`):

```bash
curie cluster up --no-observability -f charts/curie/values-k3s-light.yaml
```

To load locally built Docker images into k3s without pushing to GHCR:

```bash
scripts/k3s-import-images.sh \
  ghcr.io/curie-eng/curie-api:dev \
  ghcr.io/curie-eng/curie-worker:dev \
  ghcr.io/curie-eng/curie-runner:dev
```

`charts/curie/values-k3s-light.yaml` sets `image.pullPolicy: IfNotPresent` on
`api`, `worker`, `dispatcher`, and `ui` (matching `agentSandbox.runner`), so
locally imported tags work with just `--set <service>.image.tag=dev` while
published GHCR images still pull automatically when absent:

```bash
curie cluster up --no-observability -f charts/curie/values-k3s-light.yaml \
  --set api.image.tag=dev \
  --set worker.image.tag=dev \
  --set agentSandbox.runner.tag=dev
```

Because k3s runs as a host `systemd` service, stop it with
`sudo systemctl stop k3s` when you want to reclaim its idle RAM, or remove it
<!-- doclint:ignore-line -->
with `/usr/local/bin/k3s-uninstall.sh`.

### Lightweight k3d setup

`k3d` runs k3s inside Docker, keeping `kube-router` NetworkPolicy enforcement
and `local-path` PVCs without installing a host `systemd` service. Use it
wherever Docker is available, including macOS, Linux, and WSL2 with Docker
Desktop. `curie factory quickstart` selects `k3d` automatically when native
`k3s` is not applicable and `k3d` is on `PATH`, or pass `--cluster-provider k3d`
to choose it explicitly.

On WSL2 with Docker Desktop, native host k3s can fail on startup with
`system validation failed - wrong number of fields (expected 6, got 7)` because
Docker Desktop mounts `/Docker/host` from `C:\Program Files\Docker\...` with an
unescaped space in `/proc/mounts`. `k3d` avoids that issue without reinstalling
Docker Desktop.

Create a cluster with the same lightweight k3s add-on flags and install Curie
using the shared `charts/curie/values-k3s-light.yaml` overlay:

```bash
k3d cluster create curie-light \
  --k3s-arg "--disable=traefik@server:0" \
  --k3s-arg "--disable=servicelb@server:0" \
  --k3s-arg "--disable=metrics-server@server:0"
k3d kubeconfig write curie-light --output ~/.kube/curie-light.yaml
export KUBECONFIG=~/.kube/curie-light.yaml
curie cluster up --no-observability -f charts/curie/values-k3s-light.yaml
```

To load locally built Docker images into k3d without pushing to GHCR (with
`charts/curie/values-k3s-light.yaml`, `IfNotPresent` is already set so you only
need `--set <service>.image.tag=dev`):

```bash
k3d image import <image> [<image>...] -c curie-light
```

Stop the cluster with `k3d cluster stop curie-light` to reclaim idle memory,
or remove it with `k3d cluster delete curie-light`.

**On Apple Silicon (arm64)**, two caveats:

- The current chart keeps the AVX preflight enabled and detects native ARM64,
  which does not require x86 AVX. It still checks AVX on x86 and rejects
  unsupported architectures. Older released charts check only the x86 flag
  and can reject a valid ARM64 node. For that specific failure, use the
  [factory ARM recovery](guides/factory-quickstart-reference.md#apple-silicon-recovery-for-older-charts)
  with the same trial kubeconfig and explicit context. Do not disable the check
  on an x86 node or downgrade ClickHouse independently of Langfuse: older
  SSE4.2-safe tags cannot apply the current migration set.
- Prefer **kind** over **minikube** when the full stack matters. On
  minikube's docker driver, ClickHouse has been observed crash-looping
  (`std::terminate` in `MergeTreeData::loadOutdatedDataParts`, signal 5)
  while every other component reports healthy and `cluster up` still
  reports success -- a silent failure. The crash did not reproduce in a
  bare `docker run` of the same image, config, and resource limits, which
  points at minikube's node setup rather than the chart: the same chart,
  version, and overrides converge cleanly on kind, with real traces and
  evals working. `cluster up` reports success either way, so after startup
  verify the ClickHouse pod yourself (shown for the default namespace and
  release):

  ```bash
  kubectl -n curie get pod curie-clickhouse-0
  ```

  A healthy pod is `1/1 Running` with a `RESTARTS` count that stays put --
  re-run after a minute if in doubt. `CrashLoopBackOff`, or a `RESTARTS`
  count that keeps climbing on minikube, is the silent failure described
  above: recreate the cluster with kind instead.

**For production**, you'll likely point at a managed or self-hosted cluster
instead. Name it on every `cluster` command with `--context` (see below), so a
stale kubeconfig current-context cannot send a command at the wrong cluster:

```bash
curie cluster status --context <your-production-context>
```

### Google Kubernetes Engine (GKE)

1. **Set up credentials for the child processes.** Install
   `gke-gcloud-auth-plugin` with the Google Cloud CLI, or install your
   distribution's package of the same name. Authenticate the service account,
   then write the cluster's kubeconfig entry:

   ```bash
   gcloud components install gke-gcloud-auth-plugin
   gcloud auth activate-service-account --key-file <key.json>
   gcloud container clusters get-credentials <cluster> \
     --location <region-or-zone> --project <project>
   ```

   Every `curie cluster` verb shells out to `kubectl` or `helm`, so the
   kubeconfig's exec plugin must be on `PATH` for those child processes. A
   kubeconfig built by hand around a static token from
   `gcloud auth print-access-token` stops working after one hour, the lifetime
   of a Google OAuth access token. An install plus first deploy can outlast
   it. The context name written by `get-credentials` is
   `gke_<project>_<location>_<cluster>`; pass it explicitly using the
   [`--context` guidance below](#installing-and-inspecting-the-curie-platform-on-the-cluster).

2. **Size the node pool before installing.** Start a real-model install with
   at least **3 x e2-standard-4** nodes. **3 x e2-medium is too small**: in a
   real install, the platform requests plus GKE's own kube-system pods filled
   91 to 99% of each e2-medium node's allocatable CPU.

   With dispatcher enabled and a real model, the defaults in
   `charts/curie/values.yaml` request **1625m CPU and 3776Mi memory** across
   non-hook Deployments and StatefulSets. The agent-sandbox controller has no
   resource requests. Add **30m CPU and 48Mi memory per node** for the default
   runner-prewarm DaemonSet, and **50m CPU and 192Mi memory per live runner
   sandbox**, with a **1 CPU / 768Mi limit** on each runner (the `standard`
   resource profile). A factory agent uses the `factory` profile instead:
   **8Gi memory request and limit**, so it needs a node with 8Gi of unrequested
   allocatable memory. The default `resourceQuota.hard.requestsMemory` of 10Gi
   admits one factory sandbox at a time. Beside it, six standard sandboxes fit
   and a seventh is refused, because limits.cpu binds before requests.memory
   (factory CPU limit 2, standard CPU limit 1, limits.cpu 8). requests.memory
   would allow ten standard sandboxes at 192Mi in the 2Gi remainder. With `factory.enabled`, the API container's memory limit is **2Gi**
   instead of 512Mi (its request stays 256Mi); set
   `api.resources.limits.memory` to choose another value. See the chart README's
   [resource profiles](../charts/curie/README.md#resource-profiles). Each distinct
   layered runner digest adds a prewarm container requesting another
   10m CPU and 16Mi memory per node.

   Requests are a scheduling floor, not resident use. The chart README's
   [single-node footprint](../charts/curie/README.md#single-node-footprint-measured-on-a-disposable-single-node-k3s-cluster-4-gb--4-core)
   records RustFS and Langfuse web near 1.1 GB and 950 MB resident and
   recommends at least 8 vCPU / 16 to 20 GB. Three e2-standard-4 nodes leave
   room for sandbox bursts after GKE's system reservation.

   Set the node pool autoscaler minimum to its starting node count during
   installation, and size the pool so the install does not need to scale out:

   ```bash
   gcloud container clusters update <cluster> --node-pool <pool> \
     --enable-autoscaling --min-nodes <n> --max-nodes <m> \
     --location <region-or-zone> --project <project>
   ```

   On a regional cluster these counts are **per zone**, so use the starting
   node count per zone. After Helm completes, `cluster up` waits for exact
   target workload convergence for **300 seconds**, checking every
   Deployment, StatefulSet and DaemonSet in the release manifest
   (`cli/src/ops/convergence.rs`). Nodes added or removed during that window
   change the pods that must pull images and become ready before it ends.

3. **Check whether the GKE gVisor RuntimeClass can schedule.** GKE
   preinstalls a `gvisor` RuntimeClass, but its presence does not mean a
   matching GKE Sandbox node pool exists. Read its node selector, then check
   for nodes matching every selector entry:

   ```bash
   kubectl get runtimeclass gvisor -o jsonpath='{.scheduling.nodeSelector}' \
     --context <gke-context>
   kubectl get nodes -l <key=value,key=value> --context <gke-context>
   ```

   Convert each printed selector entry to `key=value` and pass the
   comma-separated list to the second command. No matching node means no pod
   can run under that class. When the gVisor preflight runs, its pod must
   schedule under the class within the Job's **120 second deadline** or the
   install fails (`charts/curie/templates/preflight-gvisor.yaml`).

   Either add a GKE Sandbox node pool, following Google's
   [GKE Sandbox node pool requirements](https://cloud.google.com/kubernetes-engine/docs/how-to/sandbox-pods):

   ```bash
   gcloud container node-pools create <pool> --cluster <cluster> \
     --sandbox type=gvisor --machine-type <supported-machine-type> \
     --location <region-or-zone> --project <project>
   ```

   Or install with gVisor explicitly off:

   ```bash
   curie cluster up --context <gke-context> --set security.gvisor.mode=off
   ```

   Explicit `off` is accepted in every case, including when the CLI would
   infer the same setting, so an operator without a sandbox pool can always
   pass it. As specified in `charts/curie/values.yaml`, `off` never stamps a
   `runtimeClassName`: runner pods share the node kernel. Default-deny egress,
   the metadata endpoint block, read-only root filesystem, non-root execution
   and per-agent secret isolation stay on. With fake-model `auto`, the chart
   still stamps the class on runner pods when lookup finds it; without a GKE
   Sandbox node pool those pods cannot schedule either. The same two choices
   apply to a fake-model install.

4. **Bind a bundle's runner image during the first install.** A bundle with
   its own runner image normally binds it on the first `cluster deploy`
   through a full Helm upgrade, which fires upgrade hooks. Adding that image
   also changes `CURIE_AGENT_SANDBOX_POOLS` on the worker and rolls the worker.
   To avoid that upgrade, pass the exact string recorded as `runner.image` in
   the bundle's connectors.lock.yaml file when installing:

   ```bash
   curie cluster up --context <gke-context> \
     --set agentSandbox.runnerImages.<agent>=<locked-runner-image>
   ```

   The `bind_need` check in `cli/src/cluster_secrets.rs` skips the deploy's
   Helm upgrade only when the release's supplied values already contain
   that exact string under `agentSandbox.runnerImages.<agent>` and every
   connector secret being bound already matches
   `agentSandbox.connectorSecrets.<agent>`. A bundle with no connector
   secrets satisfies the secret condition. A bundle with connector secrets
   still upgrades on its first deploy. When both bindings are current, the
   deploy prints that the connector secrets and runner image are already
   current and the platform release was not upgraded; it only replaces the
   agent's sandboxes.

   There are two limits. `cluster up` does not carry
   `agentSandbox.runnerImages` forward: it is absent from
   `RETAINED_RUNNER_FAMILIES` in `cli/src/ops/up.rs`. Pass the same `--set` on
   **every later `cluster up`** or that run drops the binding. Also, the lock's
   `runner.base` must be the installation's runner digest;
   `check_layered_runner_base` in `cli/src/cluster_secrets.rs` refuses a
   bundle with a different base.

5. **Allow capacity and time for prewarm convergence.** The
   runner-prewarm DaemonSet is part of the 300 second convergence wait, so
   every node must pull the runner image, about 380 MB, and each layered
   runner digest within that window. The DaemonSet's desired, updated, ready
   and current counts must agree, with zero unavailable pods. Its pods are
   unclassed at priority 0 (`charts/curie/templates/priorityclass.yaml`), so
   higher-priority pods can preempt them on a crowded node and hold
   convergence back. Keep the capacity and autoscaler settings above through
   installation so image pulls and prewarm readiness fit inside the gate.

## Installing and inspecting the Curie platform on the cluster

Every `curie cluster` verb, and every `curie example sre-bot` verb, takes
`--context <NAME>`. The CLI resolves the
context once, prints `Kubernetes context: <NAME> (cluster <CLUSTER>)` on stderr,
and pins it for every `helm` and `kubectl` call it makes, including any ambient
`HELM_KUBECONTEXT`. Without the flag it pins the kubeconfig current-context. A
name that is not in the kubeconfig is refused before anything runs. Pass the
flag explicitly on a workstation whose kubeconfig also holds production
clusters.

### Running a build from a commit, without waiting for a release

Every CI run publishes an installable Linux binary for both architectures,
built the same way a tag builds them and carrying the same glibc 2.28 floor, so
a cluster can run an unreleased fix without compiling Rust on the host.

```bash
run=$(gh run list -R curie-eng/curie --commit <sha> \
        --workflow CI --json databaseId -q '.[0].databaseId')
gh run download "$run" -R curie-eng/curie -n curie-aarch64-unknown-linux-gnu-<sha>
chmod +x curie && sudo install -m 0755 curie /usr/local/bin/curie
curie --version
```

Swap `aarch64` for `x86_64` as needed. The chart is version-pinned to the
binary, so pass the matching chart when the commit changes it:

```bash
curie cluster up --chart /path/to/checkout/charts/curie ...
```

Two things to know:

- **Artifacts expire** (90 days by default) and are not signed or SBOM'd the way
  release assets are. This is for testing a fix and for hosts that cannot wait
  for a tag -- prefer a release for anything long-lived.
- **`curie-x86_64-linux-<sha>` is a different artifact** and not this one. That
  is a native build used by the e2e jobs; it inherits the runner's glibc and
  will not start on an older distro. The ones named for a full Rust target
  triple (`curie-<target>-<sha>`) are the portable pair.

### `curie apply`

Copy [`examples/curie.yaml`](../examples/curie.yaml) into your repository as
`curie.yaml` and customize it, or write the same starter from a released binary
with `curie apply --init`. Credential fields contain credential names, not
secret values. `install.context` (and `curie apply --context <context>` / `curie diff
--context <context>`, which win over the file) selects the kube context; `curie diff`
prints the cluster that context names. Shared-cluster singleton opt-outs are
modeled as `platform.sandbox_controller` and `platform.priority_classes.platform`
/ `sandbox`. `platform.gvisor` is `auto`, `require`, or `off` and controls
runner kernel isolation, not those singletons. `set:` values are always strings;
a boolean or null is refused and the error names the empty string form, except
for keys that have a modeled field. The input schema is
`curie schema-index curie-yaml`.
Before either command, provide values for `ANTHROPIC_API_KEY`,
`SLACK_APP_TOKEN`, and `SLACK_BOT_TOKEN` in the environment or store them with
`curie secrets set <NAME>`.

Preview the installation, then apply it:

```bash
curie apply --dry-run
curie apply
```

Use `curie cluster up` below for flag driven installs.

#### Declarative local inference

`platform.inference: true` opts into the in-chart Ollama inference deployment.
It does not permit the default implicit pull to an `emptyDir`: `curie apply`
refuses before Helm or Kubernetes creates resources unless the manifest chooses
durable storage or declares that its model is already provisioned. For the stock
Ollama image, enable persistence and size it for the model:

```yaml
platform:
  inference: true
  inference_persistence: true
set:
  inference.persistence.size: 40Gi
```

With `inference_persistence: true`, the existing `postStart` hook pulls the
model into the PVC. If `set.inference.persistence.size` is absent, the chart
uses `10Gi`; when supplied it must be a non-boolean string, and large models
need a larger size. The PVC carries `helm.sh/resource-policy: keep`, so an
upgrade that stops deploying inference or `helm uninstall` leaves it in place;
delete it yourself to reclaim the space. The annotation lives on the live PVC
object, not the chart: a PVC created before this chart added it only gets the
annotation once an upgrade with inference still enabled renders it.

The advanced alternative is a custom image or other provisioning that already
has the requested weights. Declare that explicitly instead:

```yaml
platform:
  inference: true
  inference_pull_model: false
```

This disables the `postStart` pull. The stock Ollama image on the default
`emptyDir` has no weights, so it cannot serve a model unless provisioning has
placed those weights at Ollama's data path. Direct Helm installs have the same
chart guard.

### `curie cluster up`

Installs (or upgrades) Curie's Helm chart onto the cluster you're pointed at:

```bash
curie cluster up
```

This is a full Helm upgrade. It carries forward the recorded generated secrets,
sealing keys, Slack tokens, GitHub App and token, runner model and credential,
gVisor mode, worker extra environment, trusted Slack origins, runner egress,
and the installed `mailAdapter.*` values with the worker's paired adapter
credential map or external Secret reference. Other values must be supplied again.
Explicit `--set` and `--set-string` inputs override retained values. Retained mail
values use a private temporary values file; the command shows field names only.
The offline `--dry-run` does not read an installed release, so it cannot display
that release's retained values.

| Flag / env var | What it does |
|---|---|
| `--chart <path-or-tgz>` | Install from a local chart instead of the pinned release asset (for chart development). |
| `-f <compose>` | Override a resolved local-dev artifact path. |
| `--image <ref>` | Override a resolved image reference. |
| `--no-expose` | Keep the UI and Langfuse ClusterIP-only instead of exposing them on node ports. |
| `--no-observability` | Skip deploying Langfuse, ClickHouse, and the OpenTelemetry Collector (`langfuse.deploy=false`, `langfuse.disabled=true`, `clickhouse.deploy=false`, `otelCollector.deploy=false`, `otelCollector.telemetryDisabled=true`) for a lighter cluster footprint. Trace and eval views in the UI degrade cleanly with HTTP 503 while core agents, automation, memory, and cost tracking continue to work. |
| `--adopt` | Install into a pre-existing namespace that already has its own labels or its own objects. Without it, such a namespace is refused. See [Adopting a pre-existing namespace](#adopting-a-pre-existing-namespace). |
| `CURIE_CREDENTIALS` (alias `CURIE_MODEL_CREDENTIALS`) | A real model credential. The interactive check accepts Anthropic `sk-ant-`, OpenRouter `sk-or-`, Zhipu `id.secret`, and bare `sk-` shapes for Moonshot or DeepSeek. The first two prefixes select one provider and infer its egress when no provider flag is present. Other shapes do not identify a provider. Present credentials install live through masked `--set` machinery, so `--dry-run` never prints them. An absent credential uses fake mode on a fresh install and preserves the recorded model configuration on a rerun. |
| `--fake-model` | Explicitly downgrade to fake mode, even when a credential is present or a rerun has recorded live model configuration. On a local-model install the rerun stops deploying in-cluster inference, so the inference Deployment and Service are removed. The model-weights PVC is kept only if it already carries `helm.sh/resource-policy: keep`; see [`--fake-model` and the model-weights PVC](#--fake-model-and-the-model-weights-pvc) below for the upgrade prerequisite and how to restore local inference. A recorded credential stays stored in the release but is not mounted into the sandbox runner or worker while fake. |
| `--github-token <token>` (or `CURIE_GITHUB_TOKEN`) | The Curie API's own GitHub credential, for cloning a PRIVATE repo during a git-flow bundle deploy and for posting the eval commit status. Goes to helm through a private mode-0600 values file, never a command-line argument, so it never appears in the helm command, the printed plan, or that plan's JSON. Prefer the environment variable: a token typed after the flag still sits in `curie`'s own argv, so it still reaches your shell history and `ps`. Omitting both on a later `cluster up` preserves whatever the release already has. Errors if combined with `--set api.githubToken=`. |
| `--clear-github-token` | Remove the stored GitHub credential. Not a revocation: the running API keeps the old token until its pod restarts (`cluster up` prints the restart command), and the token itself stays valid at GitHub until you revoke it there. |
| `--allow-egress-host <provider>` (repeatable) | Explicitly open runner egress on TCP 443 to one named model provider: `anthropic`, `openrouter`, `zhipu`, `moonshot`, or `deepseek`. Names are lowercase exact. An explicit list must include the provider detected from an `sk-ant-` or `sk-or-` credential. |
| `--allow-web-egress <CIDR>` (repeatable) | Open runner egress on TCP 443 to an arbitrary CIDR (Classless Inter-Domain Routing block) -- for skill/tool web access, or a provider not covered above. |
| `--forward-only` | Apply contract or irreversible schema migrations during this upgrade. The default refuses those migrations before mutation so a patch rollback window stays intact. Expand-only patch migrations do not need the flag. |

A downloaded release binary needs no repo checkout; the chart resolves from
the version-pinned release asset by default.

#### `--fake-model` and the model-weights PVC

The `helm.sh/resource-policy: keep` annotation lives on the live PVC object,
not the chart, so it protects the PVC only if that object already carries it.
On an existing installation, check first:

```bash
kubectl get pvc <release>-inference -n <namespace> -o jsonpath='{.metadata.annotations}'
```

If the annotation is missing, run a plain `curie cluster up` (inference still
enabled) before `--fake-model`; that upgrade keeps inference deployed and
applies the annotation. Only then does `--fake-model` keep the PVC when it
removes the inference Deployment and Service.

`--fake-model` also drops the recorded inference values, including a
nondefault `inference.persistence.size`. A later `cluster up --local-model`
that does not resupply that size renders the chart default `10Gi`, and
Kubernetes refuses to shrink the existing PVC, so the upgrade fails. Resupply
the same model, persistence settings, and original size (for example
`--set inference.persistence.size=40Gi`) to reuse the kept PVC.

#### Adopting a pre-existing namespace

`cluster up` creates its namespace, and stamps what it created with
`curietech.ai/created-by=<release>` and `curietech.ai/created-in=<namespace>`.
`cluster down` deletes namespaces by exactly that label pair, so the stamp is
what makes a teardown safe: it can only delete what this install made.

That is also why a namespace which already exists is refused rather than
adopted. Adopting someone else's namespace would stamp it, and a later
`cluster down` would then delete it along with whatever was already inside.
`cluster up` therefore refuses a pre-existing namespace that has its own labels,
its own ownership labels, or any object beyond the two Kubernetes puts there
itself (the `default` ServiceAccount and the `kube-root-ca.crt` ConfigMap).

On a cluster where the namespace is pre-provisioned -- with a quota, a
NetworkPolicy, a Pod Security label, an Argo CD tracking label, or a pull
secret -- that refusal is the normal case, and deleting the namespace to get
past it is worse than the thing the refusal is protecting against. `--adopt` is
the supported way through:

```bash
curie cluster up --namespace platform-curie --adopt
```

**What it records.** The adoption is written onto the Namespace, not just to the
terminal, so it can be read back long afterward:

```bash
kubectl get namespace platform-curie -o yaml
```

| Key | What it holds |
|---|---|
| `curietech.ai/adopted-by` (label) | The release that adopted the namespace. |
| `curietech.ai/adopted-in` (label) | The install namespace of that release. |
| `curietech.ai/adopted-at` (annotation) | When the adoption happened, RFC 3339 UTC. |
| `curietech.ai/adopted-labels` (annotation) | The labels the namespace already carried. |
| `curietech.ai/adopted-contents` (annotation) | The non-default objects that were already in it. |

Pre-existing labels and annotations are preserved; the adoption record is merged
into them. A very long inventory is truncated, and says so.

**An adopted namespace is retained, not deleted.** `curietech.ai/adopted-by` and
`curietech.ai/adopted-in` are deliberately *not* the pair `cluster down` selects
on. A later `curie cluster down` uninstalls the release and leaves the namespace
and everything in it in place. Delete it yourself when you want it gone. A
namespace `cluster up` created itself is unaffected and is still swept.

**What `--adopt` does not do.**

- It never adopts the shared `agent-sandbox-system` controller namespace. That
  namespace is a cluster singleton shared by every install on the cluster.
- It never adopts a terminating namespace, which cannot accept new objects.
- It never weakens a read. If the namespace, the namespaced API inventory, or an
  aggregated `APIService` cannot be read completely, or the namespace is modified
  concurrently, the install still fails closed -- contents that cannot be read
  cannot be recorded.
- Passing it when nothing needed overriding changes nothing: an empty, unlabeled
  namespace is adopted the ordinary way and stays sweepable by `cluster down`.

A re-run does not need the flag again. `cluster up` recognizes a namespace this
same release already adopted and converges without rewriting the original record.

**Provider-native runtime configuration.** Zhipu, Moonshot, and DeepSeek need
their matching documented `CURIE_MODEL_BASE_URL` in worker runtime configuration,
as well as a credential and their named egress entry. Their credential shapes do
not identify the provider: the base URL selects it.

**Ambiguous egress stays sealed.** An effective credential beginning `sk-ant-`
or `sk-or-` selects Anthropic or OpenRouter and plain `cluster up` infers the
matching named egress. Other credential shapes do not identify one provider,
so the sandbox stays fail closed until the operator opens its provider or web
egress. An explicit provider list that omits a detected provider is a usage
error. Neither flag bakes provider IPs into the binary. Only hostnames are
resolved to narrow `/32` and `/128` host routes at install time because
provider and CDN IPs rotate. Re-run `up` to resolve them again if calls start
failing. The named provider allowlist admits only the five documented lowercase
names above. Unknown names stay denied. `--allow-web-egress` is for agents whose
skills need open web access, such as search or weather lookup, beyond the named
model providers. `curie cluster up --allow-web-egress 0.0.0.0/0` opens the
internet except `169.254.169.254`; narrow the CIDR to a specific destination for
a tighter posture. A default route value (`0.0.0.0/0`, `::/0`, or any `/0`
prefix) prints a distinct rail removal warning, since it removes the default
deny rail for a prompt injectable sandbox.

During `cluster up`, an unambiguous Anthropic or OpenRouter credential from
`CURIE_CREDENTIALS`, `--set agentSandbox.runner.credentials`, or preserved
release values requires an explicit `--allow-egress-host` list that includes the
matching provider. Otherwise `cluster up` exits with a usage error before
changing the cluster. This is a consistency check only: a credential never
selects a provider or opens egress. Ambiguous credential shapes remain valid
with any known explicit provider.

You don't need to worry about ordering when using the CLI flags together --
`cluster up` composes `--allow-egress-host` and `--allow-web-egress` into
one list automatically, with named-provider entries first and web-egress
CIDRs after.

**Cluster facts are inferred only when they are complete.** Direct
`curie cluster up` inspects the two PriorityClasses and the
`agent-sandbox-controller` Deployment. When complete Helm ownership metadata
names another release, Curie applies the matching creation or deployment value
as false. An unowned controller Deployment is reused the same way when its
`agent-sandbox-controller` container image is compatible with the vendored chart
image and the Deployment is Available at its current generation, with at least
one desired replica, all replicas updated, ready and available and none unavailable. Missing, malformed,
or unreadable controller data does not authorize reuse. An unowned controller
that is unhealthy or an incompatible image blocks the install and names the kubectl
commands that make it reusable. `curie cluster status` is not that repair.
An explicit true value that contradicts a reusable controller is a usage error.

Before Helm runs, Curie establishes ownership of the primary install namespace
with both the release and install-namespace labels. An absent namespace is
created atomically with those labels. An existing namespace already owned by
that pair is reused; an unlabeled primary namespace is adopted only after a
safe inventory proves it is empty apart from the default ServiceAccount and
`kube-root-ca.crt` ConfigMap. A pre-existing unlabeled namespace containing
other objects, or a foreign, partially owned, or otherwise conflicting
namespace, is refused with a reason. The shared
`agent-sandbox-system` namespace keeps its create-only behavior and is never
adopted. The inventory is a point-in-time observation. The adoption patch
compares the Namespace UID and metadata resource version, but creation of a
namespaced object does not change that resource version, so the patch does not
serialize other writers; keep an unowned namespace unused by other writers
through adoption. An unavailable remote APIService registration, or inability
to read APIService availability, blocks empty-namespace adoption. A terminating
namespace is readable but is refused for `cluster up`.

Before Helm runs, plain `cluster up` reads the RuntimeClass named by the
rendered gVisor preflight. A `NotFound` GET authorizes
`security.gvisor.mode=off` before installation, unless the rendered chart
creates that RuntimeClass. A present RuntimeClass keeps the configured mode.
Only a `Forbidden` GET retains the admission fallback: the exact result
`RuntimeClass "gvisor" not found` authorizes `security.gvisor.mode=off` and
one retry. That first attempt renders as retrying; the retry is the installed
or failed result. An explicit `auto` or `require` mode contradicts detected
absence and errors. Other read errors, admission failures and an unavailable
event watch remain closed. Curie prints one standard error line for every
inference, including the equivalent override. Prepared `apply` and `diff`
paths do not infer live cluster facts.

A Helm release whose history is only `failed` (no `deployed` or `superseded`
revision) is not an upgrade. `curie apply` and `curie cluster up` uninstall that
record, then install. An in-flight status (`pending-install`, `pending-upgrade`,
`unknown`) is refused at once and names `curie cluster down`. A known-good
revision is left intact. This is the failed-first-install wedge: Helm would
otherwise fire the pre-upgrade drain hook against Secrets revision 1 never
created.

### `curie cluster status`

```bash
curie cluster status
```

A release that has not converged returns exit code 1 with its status report and
rollout reasons. `--json` retains the same report object with `healthy: false`.
The check compares the installed Helm target with live workload generations,
replica counts and serving pod images; an `Available` condition alone is insufficient.

Terminal pods do not count as replicas. A kubelet-initiated termination, such
as a node-pressure eviction or a graceful node shutdown, leaves the pod object
behind in phase `Succeeded` or `Failed`, and its ReplicaSet does not delete it.
`cluster upgrade` converge, `cluster up` and `cluster status` treat an install
whose only extra pods are terminal and not terminating as converged.
`cluster status` still lists those pods in its pod table but no longer counts
them, so it exits 0 with `healthy: true` where it used to exit 1, and
`cluster up` completes its convergence wait instead of failing it. A terminal
pod that is terminating, or an active surplus pod, still fails the check. The
CLI does not delete terminal pods; remove them with `kubectl delete pod -n <namespace> <name>`,
or `kubectl delete pods -n <namespace> --field-selector=status.phase==Failed`
for the failed ones.

A diagnosis the command could not MAKE is a warning, not a failure. When the
mail adapter is deployed but its `/statusz` cannot be read -- the pod proxy is
unreachable, the pod is restarting, the adapter predates that endpoint -- the
mail channel token reads as unknown, which prints a warning and appears under
`warnings` in `--json`, leaving the exit code and `healthy` alone. A token that
was read and found expired, rejected, missing or invalid is still a failure. The
probe follows `mailAdapter.deploy`, so a release with the adapter off is not
probed at all.

Reports whether the release is healthy, which pods are ready, and the URLs
to reach it -- including the web console, where you can see your agents,
their deployed versions, and their run history. That console URL includes a
`?api=1` parameter; leave it as-is when you open it, it's just what points
the console at this release's Curie API. The console opens on a login screen:
run `curie cluster console login --subject <you>` and paste the code it prints.
The session cookie is `__Host-` prefixed and `Secure`, so browsers store it over
HTTPS. Chrome also accepts it from `http://localhost` for local port forwarding;
Safari requires HTTPS even on localhost. A sealed cluster console
reached over plain HTTP from a non-loopback host cannot sign in; reach it through
`curie cluster access` (loopback `kubectl port-forward` for the Console and Langfuse, for as long as it runs) or a kind `extraPortMappings` entry on localhost, or
serve it over HTTPS ([#3968](https://github.com/curie-eng/curie/issues/3968)).
`--json` also reports the current
upgrade phase and the last known-good version.

### `curie cluster upgrade`

For the 0.10.1 history capacity change, deploy the API image with the
`X-Curie-Transcript-Max-Bytes` response header to every API pod before
deploying the new worker or runner image. Keep the previous worker and runner
image pins during that API rollout. Check the header on transcript GET responses
for both an existing key and a missing key through every API pod, then roll out
the worker and runner. The new runner requires that header at boot, so a mixed
API rollout can refuse to start a history backed turn.

For caller lists (ADR 0175, 0.11.0), upgrade the API before the dispatcher, and
set a list only once both run this version. A dispatcher that rolls first asks an
API that has no admission route yet; it reads FastAPI's route-miss 404 as "no
list can exist here" and admits everyone, logging the skew once, so Slack keeps
working through the rollout. A dispatcher from before 0.11.0 never asks at all,
so a list is not enforced in Slack until the dispatcher is upgraded too. The
channel port enforces a list as soon as the API runs this version.

```bash
# release build: --chart defaults to the version-pinned release asset for --to
curie cluster upgrade --to 0.9.0

# local chart file (e.g. a downloaded release archive): same metadata-read
# refusal path as a local directory
curie cluster upgrade --to 0.9.0 --chart ./curie-0.9.0.tgz

# resolvable ref: the command adds --version internally, do not pass it
curie cluster upgrade --to 0.9.0 --chart oci://<your-registry>/curie
```

The chart and `--to` must agree. On a release build, omitting `--chart`
resolves the GitHub release chart for the target version in `--to`. On a
dev build, omitting it uses the local `charts/curie` chart. An explicit
`--chart` override wins in either channel. Helm silently ignores `--version`
on a local directory or file chart, so for that case the command reads the
chart's own metadata instead of passing `--version`.
For a chart ref Helm resolves itself (a repo or OCI ref), the command
passes `--version <to>` internally and lets Helm enforce it; there is no
`--version` operator flag.

A release dry run still reads the cluster, but it does not download the default
release chart archive or change the installed release. If its target archive is
already cached, the command reads the chart version and renders its schema
compatibility metadata exactly as a real upgrade does. If the archive is absent,
the plan names the release URL and cache path and marks those two target checks
pending. An explicit Helm repository or OCI reference may require Helm to fetch
the chart while `helm template` renders its schema metadata. The command still
reads and migrates retained configuration, including reporting an ambiguous
configuration conflict. A real upgrade downloads the archive before Validate
and runs every target check before mutation.

| Flag | What it does |
|---|---|
| `--to <version>` | Target Curie version. Required. |
| `--chart` | Chart path or ref override. |
| `--yes` | Skip the confirmation prompt. |
| `--dry-run` | Print the redacted plan and exit without changing the installed release or downloading the default release chart archive. It still reads the installed release from the cluster, and retained-configuration checks always run. Available local charts and Helm refs also run target chart and schema checks; Helm may fetch an explicit repository or OCI ref for those metadata checks. A cold default release archive records those checks as pending until download; if its target runner is unobserved, stock layer rebind remains conditional until a live run downloads the chart and verifies it, with no refusal solely for that unobserved runner. A plan that ends in a validate refusal exits nonzero, like the real run. The printed `helm upgrade` line is the command Apply runs, including `--install` and `-f <retained-values>` when it passes them. |
| `--forward-only` | Apply pending contract or irreversible schema migrations. Without this flag, Validate refuses those migrations before mutation so a patch rollback window stays intact. |
| `--allow-stock-layer-clear` | Proceed when a stock dark factory runner layer cannot be rebound for `--to`: clear its binding so the agent runs the platform runner without its layer until it is rebound. Refused by default. |

One resumable lifecycle: inspect and plan, validate configuration and
schema compatibility and refuse on an ambiguous migration conflict, drain
accepted work, checkpoint, apply, wait for exact convergence, run a
target-version canary, then record the new known-good version. There is no
separate migration step in the command: configuration migration happens at
Validate, and schema migration is the chart's pre-upgrade Job, which Apply
fires. The command chooses the values overlay; do not pass `--reuse-values`
or `--reset-then-reuse-values`. Configuration migration to the current
schema happens at Validate, before any mutation. Database/application
schema compatibility is also checked at Validate: an incompatible live
revision or a pending contract/irreversible migration without
`--forward-only` refuses before `helm upgrade`. `--forward-only` sets
`api.migrate.forwardOnly=true` on the overlay Apply hands Helm. The
`migrate` phase is a resumable checkpoint boundary only; it performs no
migration of its own. Revision 0070 is such a migration; see
[Slack route identity migration](#slack-route-identity-migration-alembic-revision-0070)
before an upgrade crosses it.

The redacted plan names the configuration schema version the upgrade migrates
from and to (`config schema: <from> -> <to>`). It never carries credential
values. The plan's `helm upgrade` line is generated from the same chart
resolution and the same `--version` decision the command executes, so it names
the chart that will actually be applied: the target-version release asset on a
release build, local `charts/curie` on a dev build, or the explicit `--chart`
override. It shows `--version <to>` exactly when a resolvable ref makes it a
real pin. A release asset is applied from its downloaded local archive, so its
plan never shows `--version`, including when a cold dry run marks target checks
pending.

After Apply, the command reads the installed chart version from
`helm get metadata` and fails rather than reporting success if it is not the
target version; the canary reads it again. Convergence (image digests,
controller generations, replica counts, healthy hooks, the drained-queue gate,
and the retained manifest comparison) is observed the same way `curie cluster
up` observes it, not assumed.

`--json` reports the current phase, the last known-good version, whether
the previous version is still serving, and at most one fail-forward
command. Success is refused unless convergence is exact and the canary
passed. Every failed phase exits 1, and `--json` preserves the full upgrade
report, including convergence and the fail-forward command. After a normal
command failure, run the same command to resume only
when cleanup successfully released ownership.

This composes configuration migration (issue 2299) with a `drain_preflight`
phase that confirms the worker workload is reachable ahead of Apply (issue
2830): a resume after a completed preflight does not repeat it. That phase is
not the drain gate itself; the gate (issue 2010) is the chart's own
pre-upgrade Helm hook Job, which runs during Apply and whose outcome the
convergence check above reports as the drained-queue gate.

The independent mail persistence checks and pre-upgrade gVisor preflight run
before the drain, so their failures do not pause worker claims. A clean drain
leaves a 300-second handoff lease on the installation's pause marker. Attest
requires both this revision's recorded drain success and its existing marker,
then renews the lease for 300 seconds. The schema-migrate process uses the same
shared renewal, starting before Postgres readiness and repeating every 100
seconds while it is alive. Renewal never creates a missing marker or takes
authority from another revision; lost authority refuses the upgrade.

The last pre-upgrade hook, `upgrade-drain-hold` at weight `10`, runs
`--mode hold` after migration. It extends the existing same-revision marker to
the configured roll hold, `worker.upgradeDrain.quiesceTtlSeconds`, without
shortening a longer lease. It refuses if the marker is absent, belongs to
another revision, or Valkey is unreachable. The post-upgrade release clears
the marker after the roll.

Before hold succeeds, a failed step leaves claims paused for at most 300
seconds after its last renewal. A gap between steps longer than the handoff
lease refuses the upgrade, so retry once the hook images are cached. A failure
after hold succeeds, including manifest apply or a rollout wait timeout, can
still leave claims paused until the remaining lease expires, potentially for
the full configured roll hold. Helm has no upgrade-failed hook to release it.

After confirmation, the command claims the namespaced
`<release>-upgrade-checkpoint` ConfigMap before it reads release snapshots or
runs Helm. The claim records an opaque holder identifier and a redacted action
that names the target version. Another current `curie cluster upgrade` process
that finds the claim refuses immediately and reports both values, even when it
requested the same target. Each checkpoint update and the ordinary holder
release test both that holder and the exact Kubernetes `resourceVersion`
returned by the preceding successful operation. A process that loses either
comparison stops without replacing the newer checkpoint.

This is cooperative ownership among concurrent `curie cluster upgrade`
processes from a current Curie CLI version. The current `curie cluster up`,
`curie cluster rollback`, and `curie cluster down` verbs do not participate. It
also does not fence an older CLI, a raw Helm command, a direct Kubernetes write,
or a cluster administrator. It does not make Helm and the other upgrade effects
one transaction or guarantee that an external side effect happens exactly once.

The checkpoint is namespaced. If its namespace does not exist, the command
refuses before Helm mutation and directs the operator to establish the install
with `curie cluster up` first. Ownership does not require a cluster scoped read
of the Namespace object.

Any interruption after ownership acquisition, including Ctrl C, SIGINT, and
SIGTERM, leaves the holder in place. A normal exit that reports an ownership
release CAS failure can also leave the holder. Do not rerun the upgrade in
either case until the checked recovery below is complete.
There is no expiry, heartbeat, or automatic takeover. First read the live
checkpoint:

```bash
kubectl --context <context> -n <namespace> get configmap <release>-upgrade-checkpoint -o json
```

Record the exact `metadata.resourceVersion`,
`metadata.annotations["curietech.ai/upgrade-holder"]`, and action from that
response. Verify that the process identified by the holder has stopped and that
its Helm action is no longer running. Clearing a live holder can let another
upgrade overlap the original operation. Never delete the checkpoint as a
recovery step because it also contains the resumable lifecycle record.

After those checks, use the exact observed holder to plan and run recovery:

```bash
curie cluster upgrade --to <version> --namespace <namespace> --release <release> \
  --take-over <observed-holder> --dry-run
curie cluster upgrade --to <version> --namespace <namespace> --release <release> \
  --take-over <observed-holder> --yes
```

Both runs refuse if the holder differs, there is nothing to take over, or a
release Helm hook Job still has active pods. An unreadable hook Job list also
refuses. The CLI cannot verify that the local CLI or Helm process has stopped;
that remains the operator's check. The real run tests the observed checkpoint
resource version and named holder in one conditional patch, replaces the holder
with its own, and preserves the durable lifecycle record for resumption. A
failed comparison reports the currently observed holder and action.

The installed and known-good versions in a dry run come from the serving
`deployed` revision, including when a newer revision is `pending-upgrade`.
A dry run reads ownership without creating or patching it. A held checkpoint
requires a matching `--take-over` even for a dry run, whose plan names the
takeover and any rollback before the upgrade command.

If the newest Helm revision is pending, a plain upgrade refuses after releasing
its claim. The message names the pending revision and status, the serving
revision and version, and the rollback command. With `--take-over`, an orphaned
`pending-upgrade` revision is rolled back to the serving revision using
`helm rollback <release> <serving-revision> -n <namespace> --wait --timeout 15m`
before the CLI reads retained snapshots or resumes the lifecycle. A failed
rollback fails the command and releases ownership without changing the durable
record. `pending-install`, `pending-rollback`, and a pending history with no
deployed revision refuse without automated recovery. When the newest row is
`pending-rollback` with a parsable `Rollback to <N>` description, the refusal
adds ``it is an interrupted rollback to revision <N>; run curie cluster rollback
--yes to finish it, or run `helm rollback <release> <serving-revision> -n
<namespace> --wait --timeout 15m`, then rerun cluster upgrade``.

The conditional manual patch remains a fallback. After verifying that the
holder and Helm action have stopped and no release hook Job is running, recover
any orphaned pending upgrade with the rollback command above. Then replace both
values in this patch with the exact checkpoint values just observed:

```bash
kubectl --context <context> -n <namespace> patch configmap <release>-upgrade-checkpoint \
  --type=json \
  --patch='[
    {"op":"test","path":"/metadata/resourceVersion","value":"<observed-resource-version>"},
    {"op":"test","path":"/metadata/annotations/curietech.ai~1upgrade-holder","value":"<observed-holder>"},
    {"op":"remove","path":"/metadata/annotations/curietech.ai~1upgrade-holder"},
    {"op":"remove","path":"/metadata/annotations/curietech.ai~1upgrade-action"}
  ]'
```

If either test fails, inspect the ConfigMap again and reassess its current
holder. Do not retry with stale values or remove the annotations
unconditionally.

### `curie cluster down`

```bash
curie cluster down
```

| Flag | What it does |
|---|---|
| `--yes` | Skip the confirmation prompt. |

`curie cluster down` safely removes everything this release created, and
only what it created. It first uninstalls the Helm release, then removes
release-labeled Helm hook Jobs from the release namespace, and finally sweeps
only namespaces bearing this release's ownership pair. Hook cleanup still runs
when the namespace is retained or Helm uninstall reports a failure. An
unlabeled or foreign namespace is retained with a warning, and retained Agent
Sandbox CRDs and the pre-existing shared controller namespace are untouched.
During namespace termination, `cluster down` can still inspect the namespace
and remove matching retained hook Jobs.

A release is identified by its name AND the namespace it was installed into,
and namespace cleanup requires both ownership labels. If you run a second
install of Curie on the same cluster (which normally means two releases
sharing the default name `curie` in different namespaces), tearing one down
never touches the other's namespaces.

The sweep waits at most 300s, plus up to 300s more while only namespace-controller objects (events, endpoints, endpoint slices, kube-root-ca.crt) remain. If an owned namespace is still present,
the command exits 3 and names the namespace, its phase, its conditions, and
the remaining objects. It does not remove finalizers or finalize the
namespace. Rerunning is safe.

It's also safe to re-run if something goes wrong. If the underlying
uninstall fails (say, a brief Kubernetes API-server hiccup), teardown doesn't just
stop -- it keeps going and cleans up whatever it safely can, so you're not
left with orphaned compute. If it still can't finish, the command tells
you exactly what to run next: an exact cleanup command you can copy-paste
once the cluster is reachable again. See ADR-0064 (Architecture Decision
Record; `docs/adr/0064-fail-forward-cluster-teardown.md`) for the full
fail-forward design.

### `curie cluster rollback`

Before downgrading to a release that predates [ADR 0306](adr/0306-http-approvers-need-no-invocation-access.md),
resolve or cancel pending version 2 HTTP approvals. Older readers cannot verify
their seals and refuse answers until those requests expire. A schema downgrade
also drops the separate approver restrictions and their audit history.

```bash
curie cluster rollback
```

| Flag | What it does |
|---|---|
| `--revision <n>` | Roll back to this exact revision instead of the newest safe one. |
| `--allow-failed-revision` | Permit a `--revision` that Helm never finished applying. |
| `--live-schema-revision <rev>` | Assert the live Alembic revision instead of reading it from the API pod. The schema-window check still runs against this value. |
| `--yes` | Skip the confirmation prompt. |
| `--dry-run` | Read Helm history and print the selected revision and commands. The live-schema probe and rollback do not run. |

`curie cluster rollback` selects the newest `deployed` revision as the serving
revision. When the newest history row is above it and is not `deployed` or
`superseded` (except `pending-rollback`, below), the rollback targets the serving revision. For example, deployed
revision 4 followed by pending revision 5 rolls back to revision 4, clearing
the unfinished upgrade while retaining known good state.

When the newest row is `pending-rollback`, its description `Rollback to <N>`
is read. If revision N is in history below the pending row, is `deployed` or
`superseded`, and has the same chart as the pending row, the command finishes
the interrupted rollback toward N. For example, superseded 9, deployed 10, and
pending-rollback 11 described `Rollback to 9` resumes to revision 9. The dry run
prints `revision 11 is an interrupted rollback to revision 9; resuming it`, the
same note appears before the prompt, and `--json` reports
`resumed_interrupted_rollback: true` (`false` otherwise). If N cannot be
confirmed, the command exits 1 with `revision 11 is an interrupted rollback
whose target cannot be confirmed`, naming `curie cluster rollback --revision <N>
--yes` to finish it and `curie cluster rollback --revision <serving> --yes` to
restore the serving revision; the first choice is omitted when N does not parse
or is not in history. Any other ineligible newest status (`pending-install`,
`pending-upgrade`, `failed`, `unknown`, `uninstalling`, `uninstalled`) still
restores the serving revision. `--revision` and `--allow-failed-revision` are
unchanged, and the schema gate still applies to N.

Otherwise, it selects the newest `deployed` or `superseded` revision below
the serving revision. If no revision is deployed, it selects below the highest
revision in the history.

A bare `helm rollback` can select a failed revision from history left by
older releases or by the `Forbidden` RuntimeClass GET admission fallback.
Those paths can record a **failed** gVisor-enabled attempt before a successful
retry with gVisor off, leaving a history that alternates
failed/superseded/failed/superseded. Current `cluster up` handles a `NotFound`
GET before Helm runs, unless the chart creates the RuntimeClass, so that
lookup does not create a failed install revision. On a legacy or fallback
history, `helm rollback` with no revision targets the immediately preceding
revision, which may be a manifest Helm never finished putting on the cluster.
Rolling back to it re-applies that broken manifest.

This verb reads the history first and only selects a revision whose status is
`deployed` or `superseded`. It prints which ineligible revisions it passed over,
so you can see exactly what a bare
`helm rollback` would have landed on instead.

`--dry-run` also reads Helm history and applies the same target selection and
status refusals. It prints the resolved revision number, status and chart,
the revision it rolls back from, and any skipped revisions. `--json` carries
these same lines in the plan. A failed history read or refused selection exits
nonzero. With the schema gate enabled, a dry run also performs the offline
catalog check on the selected revision: it must carry an application version
whose schema range this CLI declares. Otherwise the dry run refuses with the
same message as the real rollback, exits nonzero, and prints no plan. For an
application version with no declared schema range, the refusal names the
newest safe fail-forward version only when you pass `--live-schema-revision`,
because the dry run does not read the live database revision; without it, the
refusal tells you to pass one. The live window
check stays with the real rollback. The plan lists the live-schema probe, but
neither that probe nor `helm rollback` runs during a dry run.

Status is not the whole story. Every API pod still runs `alembic upgrade head`
at startup, so an older image refuses a live database revision it does not
know. After the status filter, `cluster rollback` reads the live revision from
the running API pod and refuses a target whose declared schema range does not
include it, before Helm mutates the release. The refusal names the
compatibility boundary and the newest safe fail-forward application version.
It does not print database contents or credentials. See issue #2296.

When every API replica is unexecutable (CrashLoopBackOff, Init, or
ImagePullBackOff; the ordinary reason to roll back), that probe cannot run.
`--live-schema-revision <rev>` lets the operator assert the live Alembic
revision (the output of `alembic current` against the release database) so the
schema-window check still runs without a live API pod. An incompatible target
is still refused. This is not a way to skip the window. See issue #2558.

If you know which revision you want, `--revision <n>` takes it. A revision that
isn't in the history is refused, and so is one Helm never finished applying --
unless you also pass `--allow-failed-revision` to say you accept that. If no
revision is safe to roll back to (a first install, or a release whose every
prior revision failed), the command tells you so rather than doing nothing or
rolling back to something broken. See issue #1899 for the original report.

## Deploying your plugin bundle onto the Curie platform

### Manually, with `curie cluster deploy`

This pushes your plugin bundle to the Curie API -- the control-plane component
that `cluster up` installs as part of the release.

```bash
curie cluster deploy --plugin-dir <bundle-dir>
```

| Flag / env var | What it does |
|---|---|
| `--plugin-dir <dir>` | The bundle directory to package and push. |
| `--repo <owner/name>` | Bind this agent to a GitHub repo so pushes can deploy it. A later deploy can bind an unbound agent; it refuses to replace an existing different binding. The API can change the binding with `PATCH /agents/{id}`. |
| `--api-url <url>` / `CURIE_API_URL` | Direct-dial this URL instead of self-plumbing a loopback tunnel. |
| `--api-key <key>` / `CURIE_API_KEY` | Override the auto-discovered API key. |
| `--api-local-port <port>` | Local end of the self-plumbed tunnel. Default `0` lets the kernel assign an ephemeral port, so two deploys never fight over the same one. |

Beyond pointing it at your bundle, `cluster deploy` needs no `--api-url` or
`--api-key` by default: it automatically finds a way to reach the Curie API
and automatically finds the credentials to use, so
`curie cluster deploy --plugin-dir <bundle-dir>` just works. The one flag
you do need is `--repo`, and only if you want git-flow -- see
[Automatically, with git-flow](#automatically-with-git-flow) below.

Under the hood, it opens a secure local tunnel to the Curie API (so
nothing needs to be exposed publicly) and reads the API key straight out
of the release's own Kubernetes Secret -- the key is never printed or
stored anywhere in your shell history. Before posting the bundle, it
also checks the tunnel's unauthenticated `/health` to confirm it really
reaches the Curie API -- a squatted local port or a tunnel that resolved
to the wrong workload both look reachable, so a 404, an HTML response, a
non-`ok` JSON body, or a redirect is refused rather than posted to. This
check only runs on the self-plumbed tunnel; an explicit `--api-url` is
not probed.

Override this only for a non-default setup: `--api-url` to talk to a
specific address instead of tunneling, or `--api-key` to use a specific key
instead of the auto-discovered one. As a safety check, if you point at a
plain `http://` URL, `cluster deploy` refuses to send an auto-discovered
key over it unencrypted -- pass `--api-key` explicitly to confirm that's
what you want, switch to `https://`, or drop `--api-url` to go back to the
safe default.

If something's not working: a discovery failure means the release's Secret
couldn't be read (pass `--api-key` yourself); a tunnel failure usually means
the release isn't healthy (check with `curie cluster status`); and if
nothing's been deployed yet, `curie cluster message` will say so plainly.

### Giving a hosted connector its own ServiceAccount

A hosted connector's pod runs as the namespace's `default` ServiceAccount. A
connector that reaches a cloud provider through workload identity federation
exchanges that ServiceAccount's token for cloud credentials, so give it its
own ServiceAccount rather than sharing `default` with every other pod. Create
the ServiceAccount in the release namespace together with its cloud
federation, then name it in the chart values and upgrade:

```yaml
connectorServiceAccounts:
  - agent: acme-bot
    connector: storage
    serviceAccountName: acme-bot-storage
```

The next deploy or reconcile pass of `acme-bot` rolls only the `storage`
connector's Deployment onto that ServiceAccount. Curie never creates the
ServiceAccount; if it is missing, the Deployment cannot create a pod and the
connector is reported not ready. Removing the entry returns the pod to
`default`. The [chart README](../charts/curie/README.md#a-connectors-own-serviceaccount)
describes the validation.

### Automatically, with git-flow

Beyond `curie cluster deploy`, a bundle can also deploy automatically on
every `git push`. There are two delivery paths, and only one needs to be
armed: an inbound GitHub webhook (items 2 and 3 below), or commit polling
(`api.commitPollIntervalSeconds`, shipped in #1239), where the API pulls
the repo itself and neither item applies. Polling is the path for a
private or ClusterIP-only install that cannot receive an inbound webhook
at all. `curie cluster deploy --repo` and `curie doctor` (the `Push
delivery` check) now tell you which of these, if any, is actually armed
for a given agent -- configuration evidence, not proof a push has
deployed.

Four things need to be true for a push over the webhook path to actually
promote:

1. **The agent's repo and bundle targets agree.** This applies to both
   delivery paths. The API finds candidate agents by matching the payload's
   `repository.full_name` against their `repo_full_name`, with exact casing. A case-only mismatch is rejected with
   `git.repository_case_mismatch`; an unrelated repository stays ignored.
   Correct the stored binding to match canonical repository casing.
   Create the binding with `curie <tier> deploy --repo owner/name`, or bind an
   existing unbound agent with a later deploy. The CLI refuses to replace a
   different binding; `PATCH /agents/{id}` can explicitly change
   `repo_full_name`. The console does not configure that field.

   The pushed bundle's `deploy.yaml` selects among those candidates. The ref
   must be the configured dev or prod branch (defaults `dev` and `main`), and
   exactly one target must declare that environment and name its agent:

   ```yaml
   targets:
     development:
       agent: acme-dev
       env: dev
       slack_channel: C0EXAMPLE1
     production:
       agent: acme-bot
       env: prod
       slack_channel: C0EXAMPLE2
   ```

   With both agents bound to the same repository, a push to `dev` selects
   `acme-dev`, and a push to `main` selects `acme-bot`. Target keys are labels;
   `env` and `agent` decide routing. If `deploy.yaml` is absent or `targets` is
   empty, exactly one bound agent is the fallback. Several bound agents need
   explicit targets. No bound candidate, a non-deploy branch, or a declared
   target map with no matching environment returns `status: ignored` without
   deploying. A declared target that cannot be resolved returns
   `status: rejected` with one of these codes:

   | Code | Cause and repair |
   | --- | --- |
   | `deploy.no_targets` | Several agents are bound but the bundle declares no targets. Add an explicit target for each intended environment. |
   | `deploy.unknown_agent` | The named agent does not exist. Create it and set its repository binding. |
   | `deploy.ambiguous_env` | Several targets name the same environment. Keep exactly one target for that environment. |
   | `deploy.agent_bound_elsewhere` | The named agent exists but is not bound to this repository, including an unbound agent. Correct the target or explicitly set the binding through the API. |
   | `deploy.missing_agent` | A matching declared target omits `agent`. Name the intended agent. |

2. **GitHub can reach the Curie API.** Add a webhook, in the repo's GitHub
   settings, to `<your-api-url>/github/webhook`. This requires the
   Curie API to be reachable from GitHub's servers (an ingress, a load
   balancer, or a tunnel); how you expose it is an infrastructure decision
   this chart does not make for you. The push endpoint requires the
   `X-GitHub-Delivery` header, which GitHub always sends. A delivery that
   errored partway through is not reprocessed under the same delivery id, so
   push again or let commit polling pick the commit up.
3. **The webhook secret matches.** GitHub signs each delivery
   (`x-hub-signature-256`), verified against the chart-managed
   `githubWebhookSecret`. Retrieve the generated value from the same Secret
   `cluster deploy` reads its API key from:
   ```bash
   kubectl get secret <release>-secrets -o jsonpath='{.data.githubWebhookSecret}' | base64 -d
   ```
   and paste it into the webhook's secret field.
4. **The push comes from the configured clone origin.** The API derives the
   trusted clone URL from `GITHUB_CLONE_BASE` (chart value
   `api.githubCloneBase`), which defaults to `https://github.com`, and
   rejects any push whose `clone_url` doesn't match with the error code
   `git.origin_mismatch`. Rejected pushes still return HTTP 200; inspect the
   response body and the API warning log rather than the delivery status alone. The default covers github.com with no extra setup; set
   `GITHUB_CLONE_BASE` (or the chart's `api.githubCloneBase`) if your repos
   live elsewhere, such as GitHub Enterprise Server.

Each target agent owns its own Version row for the commit SHA. Dev and prod
versions can share one immutable stored bundle object (`bundle_ref`); they do
not share a Version row. A dev delivery always clones, checks commit ancestry,
archives and validates, including a new delivery (a new `X-GitHub-Delivery`
id) of a commit it has seen before. A webhook delivery whose id already
deployed or promoted answers `push_duplicate` and does nothing; polling has no
delivery id and is unaffected. A prod delivery first looks
for a stored bundle for the SHA across agents bound to this repository. When
found, it reads `deploy.yaml` from that object and promotes those exact bytes
without fetching the remote, creating the target agent's Version row if needed
and a Deployment row. Without a stored bundle, prod clones and validates too.
The stored-bundle prod path verifies the clone origin and SHA format but does
not recheck remote branch ancestry. These rules apply to webhook and polling
because both use the same push flow.

Git-flow rejections send a top-level Slack notice even when success notices
are off. A rejection after the push resolved its target agent, such as an
unbound approval route on a prod promote, goes only to that agent's channels.
A rejection before the target is known, such as `git.archive_failed` or
`git.repository_case_mismatch`, can belong to any agent built from the
repository, so it goes only to the Slack channels of the repository's non-prod
bindings. It never reaches a channel bound to a prod deployment: a Slack channel
counts as prod when any agent bound to it, through any bot identity, has an
active prod deployment, and an agent with an active prod deployment has no
non-prod bindings. When no non-prod channel remains, including when a bound
repository has no Slack bindings at all, the rejection posts nothing; the API logs it at WARNING with the repository, commit and codes, and
counts it in `curie.deploy_notice.suppressed` with
`reason="no_nonprod_recipient"`. The notice includes the commit prefix and
stable error codes; for `git.archive_failed`, check the API's clone credential
and repository access. An unrelated repository has no bound recipient and
remains ignored.

Deploy notices are rate limited per repository, so a holder of the webhook
secret cannot flood a channel with forged pushes. Each installation records at
most 20 notices (one notice is one post to one channel) per repository in any
rolling 60 minutes, matching the repository name case-insensitively. Concurrent
pushes serialize their budget check and outbox insertion under a transaction
scoped PostgreSQL advisory lock keyed by an unambiguous text encoding of the
installation stream and canonical repository name. A push
outcome whose new notices would pass that bound records none of them; the API
logs it at WARNING and counts it in `curie.deploy_notice.suppressed` with
`reason="rate_limited"`. A redelivered outcome whose notices are already
recorded adds nothing and is not counted against the bound. To also receive
successful deploy and promotion notices, opt each agent in through
`PATCH /agents/<agent-id>` with `{"deploy_notifications": true}` and the
normal API key. The default is `false`; this setting does not affect rejection
notices. A success notice follows each deployment that changes the active
version in its environment, a rollback to an earlier sha included; a
redelivered push for the version already active changes nothing and posts
nothing. Multiple Slack bindings each receive a notice through their configured
bot identity. Notice delivery uses the worker's bounded retry and dead-letter
path.

<!-- @spec DEPLOY-NOTICE-RELEASE-1 -->
Deploy notices ship after v0.12.0. Their additive migration is `0077`,
following the released source-operation migration `0076`. Applying it to a
v0.12.0 database preserves the released work-item base and poll cursors,
defaults existing agents to success notices off, and creates the retry outbox.
Downgrading only this migration removes notice state and keeps those released
features. API and packaged chart require schema `0077` because agent reads
include the new column. The CLI candidate is v0.13.0 with window
`0077` through `0077`; the published v0.12.0 and v0.12.0-rc.1 windows
remain `0070` through `0073`.
The API first records selected recipients in a durable PostgreSQL outbox;
its reconciler retries Valkey publication after a transient outage or API
restart. An unavailable outbox returns HTTP 503 to the webhook instead of a
false success, with the push's own result under `detail.result`. Inspect the `<runs-stream>:deploy-notices[:<installation-id>]:dead`
stream if Slack delivery keeps failing. The stream follows the configured runs
stream and installation ID, so installations sharing Valkey remain isolated.

### Accepting review feedback from GitHub

Review feedback uses the same signed `/github/webhook` endpoint, but is a
separate, default-off GitHub App path. Set
`api.githubReviewIngressEnabled: true` (environment
`GITHUB_REVIEW_INGRESS_ENABLED=true`) only after all of the following are
configured:

- `api.githubReviewReconcilerIntervalSeconds` is greater than zero (environment
  `GITHUB_REVIEW_RECONCILER_INTERVAL_S`; the default is `5`).
- `api.githubAppId` and an App private key are present. Prefer
  `api.githubAppExistingSecret` and `api.githubAppExistingSecretKey` for the
  key; `api.githubAppPrivateKey` is the inline alternative.
- `api.githubWebhookSecret` is a non-default HMAC secret and matches the secret
  configured on the GitHub webhook.

The API refuses to start with review ingress enabled when any of those settings
is missing, the webhook secret is still the development default, or the
reconciler interval is not positive. Leaving
`api.githubReviewIngressEnabled: false` keeps review events inert while
preserving the existing push-webhook behavior.

If the worker uses a custom `KEY_PREFIX`, give the API the same `KEY_PREFIX` so
review reconciliation can find its exact completion and dead-letter markers.
The API follows the worker configuration's `KEY_PREFIX` alias;
`CURIE_KEY_PREFIX` is ignored.

Configure the App webhook with these three subscriptions, using GitHub's event
names exactly:

- **Issue comments** for `issue_comment.created` on a pull request.
- **Pull request review comments** for `pull_request_review_comment.created`.
- **Pull request reviews** for `pull_request_review.submitted`; Curie acts only
  on `commented` and `changes_requested` reviews.

GitHub documents the payloads under [webhook events and
payloads](https://docs.github.com/en/webhooks/webhook-events-and-payloads).
Give the App **Issues: Read** and **Pull requests: Read** so Curie can re-read
the pull request, issue comment, review comment, and review. Give it
**Administration: Read** so Curie can call GitHub's [repository-permission
lookup](https://docs.github.com/en/rest/collaborators/collaborators#get-repository-permissions-for-a-user).
That lookup must freshly match the sender's immutable user ID and report
`write` or `admin`; `author_association` by itself is not authority. Keep the
existing trusted publisher permissions, **Contents: Read and write** and **Pull
requests: Read and write**, because only that publisher may advance the branch
and pull request. The App's effective Pull requests permission is therefore
Read and write when both feedback ingestion and publication are enabled.

Only publication lineages created after authority capture are eligible. The
lineage must retain its immutable App-observed installation, repository, pull
request, base-ref, binding generation, and bare reply-conversation facts.
Historical lineages, PAT-backed lineages, and lineages with null authority are
not reconstructed and remain ineligible. Every accepted event routes to that
exact owning conversation. Immediately before a model turn, Curie rechecks the
open pull request, exact head, installation, repository, sender identity and
current `write`/`admin` permission, then reserves the same lineage generation.

Feedback never publishes automatically. The resulting revision must request a
new human publication approval, and the trusted publisher may add exactly one
tested commit to the same pull request only after that approval. This path
reports receipt and outcome in the owning conversation. GitHub status or
comment publication for review feedback is not configured and remains a no-op.

**Deploying a PRIVATE repo needs one more thing: a clone credential.**
Without it, git-flow can only deploy a public repository. A private one
fails with `git.archive_failed` (#1058). Supply the API's GitHub credential
with `--github-token` on `curie cluster up` (or, to keep it out of your
shell history and `ps`, the `CURIE_GITHUB_TOKEN` environment variable
instead; see the flag reference above for how it's kept out of the helm
command line too). A later plain `cluster up` that passes neither preserves
whatever the release already has, so you only set it once. Changing or
clearing it (`--clear-github-token`) does not restart the API pod
automatically; `cluster up` prints the exact restart command to run, and
until you run it the API keeps using the old value.

On the commit-polling lane, a repeated `git.archive_failed` for the same
commit now backs off geometrically -- five minutes, then ten, twenty,
forty, to a one-hour ceiling -- instead of re-cloning every poll interval,
and after three consecutive failures the API logs an error saying deploys
from that repository are NOT happening (#1309).

Once wired, a push to the agent's dev branch builds and deploys under its
dev bot identity; a push or merge to its prod branch promotes that same
built artifact without rebuilding.

### Automatic migration of a legacy GitHub factory

Use a CLI containing the fix for
[#4628](https://github.com/curie-eng/curie/issues/4628) to upgrade a v0.12.5
GitHub factory through the normal `curie cluster upgrade --to <target-version>`
flow. It translates retained `api.githubFactory*` settings into `factory.*`
before validating the candidate and removes the legacy keys from the migrated
values. The operation stays within the upgrade lifecycle, including drain,
checkpoint, convergence, canary and known-good recording. Do not run
`curie cluster factory` as an intermediate chart upgrade.

The migration preserves effective enablement, intake, polling interval, label,
mention, card URL, CI wait, repository routing, bases and CI policies. Existing
credential references, repository allowlist, agent surfaces and unrelated
retained settings are preserved. Identity migration requires explicit
`owner/repository` entries in `api.githubRepoAllowlist` and a retained App
Secret reference through `api.githubAppExistingSecret` and
`api.githubAppExistingSecretKey`. An `owner/*` allowlist or an inline-only
`api.githubAppPrivateKey` refuses.

After upgrading to a version implementing
[ADR 0253](adr/0253-factory-base-labels-resolve-at-claim-and-follow-relabels.md),
base selection resolves at claim after the label settling interval. A ticket
with a disallowed `base:` label can have a waiting WorkItem and execution
request; it cannot start execution. The factory records `base_not_allowed`
and posts a marked refusal comment. Correcting the label lets that request
retry against the retained repository base policy.

The CLI machine must reach the retained `api.githubApiUrl` for identity
resolution. Live `curie cluster up`, `curie apply`, `curie diff` and
`curie cluster upgrade`, including upgrade `--dry-run`, may mint external
GitHub App installation tokens; issuance can appear in GitHub's audit log.
`curie diff` and upgrade `--dry-run` leave installed product configuration
unchanged. The local previews `curie cluster up --dry-run` and
`curie apply --dry-run` refuse legacy settings that require live repository
identity resolution.

For a private CA, pass an upgrade `--values-file` overlay setting
`codeHostTrust.caBundle.configMapRef.name` and `.key` to an existing ConfigMap
in the installation namespace containing the PEM CA certificate. The CLI and
candidate workloads use this trust reference. The same origin and trust must
be available to the other live migration commands.

For GitHub Enterprise Server, provide explicit CIDRs and TCP ports in the
matching `factory.codeHosts[].egress` and `factory.trackers[].egress` entries.
Retained `worker.publication.githubHttpsCidrs` supplies only the code-host
route. A missing route can be inferred from an unambiguous retained
`agentSandbox.connectorEgress` list only when its TCP ports match the API port
and either its grants equal the publication route or every CIDR contains the
origin's literal IP without excluding it. Otherwise supply explicit code-host
and tracker egress. A port match alone is insufficient; do not substitute the
public github.com CIDR set.

On GHES, if no factory agent is already enrolled, migration may enroll an
otherwise unlisted agent whose retained connector grant covers the complete
egress union of the configured forges. This also adds the agent to the chart's
per-agent SandboxTemplate and warm-pool set. The github.com migration path
does not infer agent enrollment.

Preview the upgrade with `--dry-run --json`. The dry run changes no installed
configuration. Migration plan lines and migration refusals name settings
without printing their values. Conflicting typed and legacy settings,
ambiguous bindings and malformed legacy input refuse before any Helm mutation,
leaving the old release serving. Normal
[schema compatibility and forward-only requirements](#curie-cluster-upgrade)
still apply.

The released v0.13.0 CLI does not contain this migration fix. Its limitation
and historical manual procedure are documented below; automatic migration
requires a CLI containing the fix.

### Manual factory migration from v0.12.5 to v0.13.0

This historical workaround applies to the released v0.13.0 CLI. That CLI
cannot migrate the retained factory automatically, and its suggested
`cluster factory` rewrite also fails on these legacy releases. Prefer the
[automatic migration](#automatic-migration-of-a-legacy-github-factory) with a
CLI containing the fix.

The following procedure was executed with the released v0.12.5 and v0.13.0
CLIs and charts, a GitHub App, one repository, polling intake, an explicit
label and mention, and non-default polling interval, card URL, CI wait, branch
and CI policies. The upgrade completed convergence and its canary, recorded
v0.13.0 as known-good, and served healthy API endpoints with the typed factory
configuration loaded. No separate Helm upgrade is needed.

1. Keep the existing App Secret in the installation namespace. Use the
   v0.13.0 CLI for the upgrade below. Set `CONTEXT`, `NAMESPACE` and `RELEASE`
   to the existing installation. Save its values privately for reference:

   ```bash
   umask 077
   helm get values "$RELEASE" --kube-context "$CONTEXT" \
     --namespace "$NAMESPACE" --output yaml > installed-values.yaml
   ```

   Do not publish this file or paste its contents into a terminal transcript.
   Retain the existing `api.githubAppId`, `api.githubAppExistingSecret`,
   `api.githubAppExistingSecretKey`, `api.githubRepoAllowlist`, webhook secret,
   agent surfaces and unrelated configuration. `cluster upgrade` retains these
   automatically; the migration overlay below only changes factory settings.
   Read the existing App ID and Secret reference from the saved file. Obtain
   each repository's numeric ID with `gh api repos/acme-corp/acme-bot --jq .id`
   using an identity that can read that repository.

2. Create one `factory-migration.yaml` overlay. The example uses placeholder
   identity and repository values. JSON is valid YAML. Replace the placeholders
   with the installed values,
   preserving the label and mention exactly, including a mention without `@`.
   Both credential entries reference the same existing Secret; do not put its
   private key in the overlay. Use the same repository ID for `trackerScopeId`
   and `projectId`. This example covers one repository.

   ```json
   {
     "api": {
       "githubFactoryIngressEnabled": null,
       "githubFactoryIntake": null,
       "githubFactoryPollIntervalSeconds": null,
       "githubFactoryLabel": null,
       "githubFactoryMention": null,
       "githubFactoryCardBaseUrl": null,
       "githubFactoryCiWaitSeconds": null,
       "githubFactoryPythonCi": null,
       "githubFactoryBases": null,
       "githubFactoryMetadataCi": null
     },
     "factory": {
       "enabled": true,
       "intake": "poll",
       "cardBaseUrl": "",
       "ciWaitSeconds": 3600,
       "codeHosts": [
         {
           "name": "github",
           "kind": "github",
           "host": "github.com",
           "apiUrl": "https://api.github.com",
           "credential": {
             "type": "github_app",
             "appId": "<APP_ID>",
             "existingSecret": "curie-github-app",
             "existingSecretKey": "privateKey"
           }
         }
       ],
       "trackers": [
         {
           "name": "github",
           "kind": "github",
           "host": "github.com",
           "apiUrl": "https://api.github.com",
           "credential": {
             "type": "github_app",
             "appId": "<APP_ID>",
             "existingSecret": "curie-github-app",
             "existingSecretKey": "privateKey"
           },
           "label": "<EXISTING_LABEL>",
           "mention": "<EXISTING_APP_SLUG>",
           "pollIntervalSeconds": 45
         }
       ],
       "bindings": [
         {
           "name": "repo",
           "tracker": "github",
           "trackerScopeId": "<REPOSITORY_ID>",
           "defaultRepo": "repo",
           "repos": [
             {
               "alias": "repo",
               "codeHost": "github",
               "projectId": "<REPOSITORY_ID>",
               "path": "acme-corp/acme-bot"
             }
           ]
         }
       ]
     }
   }
   ```

   Set every old factory key to `null`, including
   `api.githubFactoryIngressEnabled`. Merely omitting the keys from this
   overlay leaves the installed values in place and the upgrade still refuses.
   Copy the installed enablement, intake, card URL and CI wait into
   `factory.enabled`, `factory.intake`, `factory.cardBaseUrl` and
   `factory.ciWaitSeconds`. Copy the old polling interval, label and mention
   into the GitHub tracker. The defaults above are examples, not replacement
   policy. For non-default repository policies, add the following fields to
   that binding's `repos` entry in the same overlay:

   | Old per-repository setting | New repository field |
   |---|---|
   | `api.githubFactoryBases[repo].bases` | `bases` |
   | `api.githubFactoryBases[repo].default_base` | `defaultBase` |
   | `api.githubFactoryPythonCi[repo].check` | `ci.required.key` |
   | `api.githubFactoryPythonCi[repo].paths` | `ci.required.paths` |
   | `api.githubFactoryPythonCi[repo].pendingCheckPrefix` | `ci.required.pendingKeyPrefix` |
   | `api.githubFactoryMetadataCi[repo].checks` | `ci.metadataRerunKeys`, keeping each check name |
   | `api.githubFactoryMetadataCi[repo].statuses` | The same `ci.metadataRerunKeys` list, with `status:` prepended to each context |

3. Back up the database before accepting a forward-only schema migration.
   The executed upgrade first refused a pending contract migration without
   `--forward-only`; adding the flag allowed it to proceed. This accepts the
   loss of the patch rollback window described in
   [cluster upgrade](#curie-cluster-upgrade). Run the v0.13.0 CLI with the one
   overlay through the normal upgrade lifecycle:

   ```bash
   curie cluster upgrade --context "$CONTEXT" \
     --namespace "$NAMESPACE" --release "$RELEASE" \
     --to 0.13.0 --values-file factory-migration.yaml --forward-only --yes
   ```

   Require a successful exit, convergence and a passed canary, with v0.13.0
   recorded as known-good. Do not use the v0.13.0 `cluster factory` command as
   an intermediate chart upgrade.

4. Check the installed factory settings without displaying values or Secrets:

   ```bash
   helm get values "$RELEASE" --kube-context "$CONTEXT" \
     --namespace "$NAMESPACE" --output json | python3 -c '
   import json, sys
   values = json.load(sys.stdin)
   assert not any(v is not None for k, v in values.get("api", {}).items()
                  if k.startswith("githubFactory"))
   factory = values["factory"]
   assert factory["enabled"] and factory["codeHosts"] and factory["bindings"]
   assert all(t["label"] and t["mention"] for t in factory["trackers"])
   assert all(r["path"] and r["projectId"]
              for b in factory["bindings"] for r in b["repos"])
   print("Typed factory settings present; legacy keys cleared")'
   ```

   Set `API_DEPLOYMENT` to the installation's API Deployment name and check
   the running API without displaying credentials:

   ```bash
   kubectl --context "$CONTEXT" --namespace "$NAMESPACE" \
     exec -i "deployment/$API_DEPLOYMENT" -c api -- python3 - <<'PY'
   import urllib.request
   from curie_api.config import Settings
   settings = Settings()
   assert settings.factory_enabled and settings.forges.trackers
   assert settings.forges.bindings
   for path in ("/health", "/ready"):
       assert urllib.request.urlopen("http://127.0.0.1:8000" + path).status == 200
   print("Typed factory configuration loaded; API health and readiness passed")
   PY
   ```

   Compare the loaded tracker and repository configuration privately with the
   settings saved before the upgrade. The executed migration verified the
   expected label, mention, repository, polling interval, card URL, CI wait,
   branch policy and CI policy. This verifies configuration migration and API
   health; it does not establish a factory work item's outcome.

### Admitting a labelled GitHub issue

Factory intake polls GitHub by default. It is off until `factory.enabled` is
true (environment `FACTORY_ENABLED=true`). `factory.intake` (`FACTORY_INTAKE`)
is `poll` or `webhook`, and `poll` is the default. `factory.modelAuthMode`
(default `service`, set with `curie cluster factory --model-auth-mode
personal`) selects the mode that GitHub and
tracker intake, pull request review feedback, and
[Slack steering](#factory-slack-steering) of a service WorkItem admit under.
A labeled issue in `personal` mode names an owner when the labeler is linked
to a principal with an active personal Claude enrollment. The WorkItem owner
is that principal at the enrollment's generation. An unlinked labeler is
refused `personal_owner_required`. A linked labeler with no active enrollment
is refused `enrollment_inactive`. Each refusal is answered by an issue comment
and, when a factory Slack channel is configured, one channel post. A WorkItem
admitted as service before the switch refuses its tracker mentions, review
feedback and Slack steering with `personal_owner_required`. No owner is
invented for it. A personal WorkItem keeps its owner on every revision,
whoever asked for it. The chart renders the value as `FACTORY_MODEL_AUTH_MODE`
into both the API and the worker, so the two cannot disagree; setting that
variable through `api.extraEnv` or `worker.extraEnv` fails the render
([Personal Claude enrollment](#personal-claude-enrollment)). The `factory:`
block replaces the removed `api.githubFactory*` keys. For a v0.12.5 installation configured
with `curie cluster factory`, use the
[automatic retained migration](#automatic-migration-of-a-legacy-github-factory)
through `curie cluster upgrade` with a CLI containing the #4628 fix. If using
the released v0.13.0 CLI, follow the historical
[manual migration](#manual-factory-migration-from-v0125-to-v0130) above.
Poll mode accepts a blank webhook secret, which disables signed deliveries.
A configured secret permits signed deliveries in either intake mode. The
published development secret is refused whenever factory intake is enabled.
The API still refuses to start with the gate on unless the GitHub App id and
private key are set,
a `factory.trackers` entry of kind `github` exists whose `label` is a single
label name and whose `mention` is one GitHub login, and
`api.githubRepoAllowlist` is nonempty. Webhook mode keeps the signed
`POST /github/webhook` path and requires a configured secret that is not blank
or the development default.

Sealed chart installs generate and retain a real webhook secret unless one is
explicitly configured. Development chart overlays can set
`api.githubWebhookSecret` to blank for polling or supply a real secret. The
development Compose stack substitutes the published development secret when
`GITHUB_WEBHOOK_SECRET` is unset or blank, so enabling polling there requires
a real `GITHUB_WEBHOOK_SECRET`.

`curie cluster factory` sets these values for you (see the dark-factory
example README). It checks the merged config against this boot gate before
applying anything, and `--disable` turns intake off.

Bind the agent with a `github` channel whose address is the repository
`owner/name`. No Slack binding is required. The configured label is only the
initial admission convention. While the factory's question is open on the
issue, a plain comment from anyone who could have started the ticket (current
write or admin permission) answers it and restarts the work, with no mention
needed. Edits, bot comments, and comments made through the factory's own App
never do, and a closed issue or a removed trigger label refuses the answer. A
reply that arrives while the question is still being recorded is read again
by the poll pass, or in webhook mode by the work item reconciler. If the run
ended before its question was recorded, its status comment says a reply does
not restart the ticket. If the ticket's pull request was merged or closed
before an answer's run started, that run ends without starting and its status
comment says so. A comment the webhook refused as an answer for who wrote it
(a bot, or a person who could not have started the ticket) stays refused: a
poll pass that lists it after the question round ended does not admit it as a
mention, even if its author gained write permission since. Otherwise a
later bounded execution requires a new issue comment that explicitly mentions
that login and whose sender currently has write or admin permission; ordinary
comments, edits, and events sent by the App do not execute work. On every
tracker, a mention written before the label was added asks for no revision;
the first run reads it with the ticket. Removing
that label or closing the issue cancels waiting work and requests termination
of a running execution. Cancellation stays requested until the runtime
reports that it stopped. An already linked pull request stays linked, and
later publication is refused.

Polling reads each bound repository every `factory.trackers[].pollIntervalSeconds`
(default 45 seconds). It can admit an open labeled issue immediately, but
sandbox acquisition waits for the base label settling interval described below.
It admits review feedback on a factory pull request (a plain comment on GitHub, a mention elsewhere), and cancels
a work item whose issue was closed or unlabeled. Those reads do not record a
webhook delivery. The webhook is optional. In webhook mode the missed-label
backstop stays: every `FACTORY_RECONCILE_INTERVAL_S` (default 300, 0
disables) the reconciler lists the open issues carrying the factory label and
admits any that has no work item, once the label is older than
`FACTORY_RECONCILE_GRACE_S` (default 300). It applies the same checks as
a delivery, including the labeling user's current write permission, and it
never admits an issue that already has a work item, so it does not duplicate a
delivery that arrived. A manual redelivery of the lost label after that
backstop admitted the issue counts as a relabel and starts a second run.

A reinstall, or any other loss of factory storage, leaves labeled issues with
no work item. Before admitting such an issue, every intake path (polling, a
webhook delivery, the missed-label backstop, and the GitLab and Jira trackers)
asks the code host for the pull or merge requests the publishing identity
opened from a factory publication branch of that same repository, and keeps
the ones whose body names the issue. A tracker state label is never used as
evidence. The outcome is decided in this order:

1. One open match: the issue is not run again, and its one status comment
   links that pull request.
2. More than one open match: the issue is refused, and the status comment
   lists each of them. Close all but one to continue.
3. A pull request whose author the code host cannot confirm is never
   evidence and is ignored, with one info log line per check. Bitbucket Data
   Center cannot confirm authorship when its answers omit the `X-AUSERID`
   header, so there ownership cannot be verified, rediscovery does not
   suppress, and a reinstall can still open one duplicate pull request. When
   nothing matches, the issue is admitted normally.

   Bitbucket Cloud cannot read its own identity either, so it cannot verify
   who opened a pull request. It fails closed instead: if any open pull
   request from a factory publication branch names the issue, a reinstall
   after storage loss refuses admission, opens no second pull request, and
   posts one issue comment asking the operator to confirm whether that pull
   request is the factory's publication. The refusal is per issue: a
   publication pull request for a different issue does not block it, and a
   closed or merged one does not trigger it. While the pull request stays open
   and the issue keeps its trigger label, every intake pass refuses again and
   keeps that one comment. Closing or confirming the existing pull request
   clears the block. To confirm it is the factory's, remove the trigger label
   from the issue and review or merge the pull request as usual; Curie then
   stops trying to admit the issue. The label has to come off because a merged
   or declined pull request is ignored on Bitbucket Cloud, so a still-labeled
   issue would run again. If it is not the factory's, close it: the tracker
   sweep re-checks every still-labeled issue every
   `FACTORY_RECONCILE_INTERVAL_S` and admits it on that later pass (re-apply
   the label when that interval is 0). This is a bounded limitation, because
   there is no ownership proof for Bitbucket Cloud publications yet.
4. Only closed or merged matches: the old label is a replay of a run that
   already finished, so it is logged and nothing runs. A label added after the
   most recent close or merge is an intentional rerun and is admitted. When
   the label time or the close time is unknown, the label counts as a replay.
5. Evidence that cannot be read completely defers the issue: a failed or
   missing page, an unreadable item, body or author, an own identity that
   cannot be read, or a pull request URL that is not on the configured code
   host. Polling does not advance its cursor, a webhook delivery is retryable,
   and the issue is decided again on the next pass.

The publication step repeats the check right before it opens a new pull
request, leaving out its own branch. If another open factory pull request for
the issue appeared in the meantime, it refuses with `publication_exists`
instead of opening a second one.

When intake is webhook, subscribe the App webhook to **Issues** and **Issue
comments** in addition to the review subscriptions when both gates are on. Give
the App **Issues: Read and write**
so Curie can re-read the issue, keep its one status comment, and set the
`curie-factory:*` state labels. **Metadata: Read** is already implied by repository
installation discovery.

Give the App **Checks: Read** and **Commit statuses: Read** (the factory
preflight names whichever of those two the installation does not grant), and
**Actions: Read and write**.
The Actions permission lets the factory rerun failed jobs once before entering
a repair round and include the failing job's log tail. When a scheduled pilot
is configured, it is also required for scheduled repair: after a repair pull
request is green, the CI gate dispatches the exact-head nightly on the repair
branch, and that dispatch needs Actions write. When GitHub refuses the
dispatch, the request ends at once, without waiting for the CI deadline, as not
verified with cause `nightly_dispatch_refused`. Its notice says the nightly
dispatch was refused and names the likely missing **Actions: Read and write**,
and the Reason line on the pull request comment reads
`nightly_dispatch_refused`. The refusal is recorded, so the same request never
dispatches that nightly again. A dispatch whose answer is lost, times out, is
answered with HTTP 408 or 429, is a 403 that carries a rate limit signal
(`x-ratelimit-remaining: 0` or `retry-after`), or is a server error is not a
refusal: the request keeps waiting and ends not verified at the CI deadline,
with no second dispatch.
Existing App owners must raise Actions to **Read and write** in the App's
permissions settings, then have the updated permissions accepted on every
installation.
Without it, CI verdicts still use checks and commit statuses; the repair prompt
keeps the check summary and says `Job log unavailable.` After a factory
run publishes, it waits on the pull request's checks inside its execution
deadline; the request completes only when CI is green. A failure resumes the
same run to fix the code and push to the same pull request, for at most 3
rounds, then the issue gets `Could not complete:` with the failing checks and
what each round tried. When a fix turn is dead-lettered before it finishes, for
example because no sandbox could be admitted, the run reads the checks again. A
run that is green by then completes. If the checks still fail, the platform
queues the same fix turn once more, and a second loss ends the run as
`ci_fix_not_started` instead of waiting for the execution deadline. A fix turn
that is queued or running is never queued twice. A failing check or commit status that is also failing
on the commit the pull request's base branch points to is not counted against
the change: it neither fails the run nor reaches a fix round, and a run that is
otherwise green completes with the note `Also failing on the base branch, not
caused by this change: <names>`. The required Python check and any check a
sandbox check delegated to are the exception: failing on the base too leaves
the run `ci_unverified`. When the base branch cannot be read, every failure
counts. With no required check, zero checks after the 120 s grace complete with
a note only when GitHub reports the pull request mergeable or already merged.
A pull request with merge conflicts waits through that grace, then ends as
`merge_conflict`, regardless of any checks, without a CI fix round. The pull
request stays open for a person to resolve the conflicts. A pull request a person
closes without merging during the wait ends the run at once as `pr_closed`,
whatever its checks say, and the issue gets `curie-factory:needs-human`; a
pull request merged during the wait still completes on green or no-CI evidence.
Unknown mergeability, including GitHub's `null` while it computes the result, keeps a zero-check run
waiting with reason `mergeability_unknown` until the CI deadline, then ends as
`ci_unverified` with that reason. Each observation reads mergeability again;
check-backed verdicts do not depend on unknown mergeability.
A factory Python publication needs in-sandbox verification evidence; beyond
that it is judged on the repository's
own checks unless the repository has a required Python CI policy (below).
Checks still pending when the CI wait (by default 3600 s, 60 minutes, from the
push, or the execution deadline if sooner) runs out end as `ci_timeout`. Set
the wait with `factory.ciWaitSeconds` (API env `FACTORY_CI_WAIT_S`, default
3600, 1 to 10800, checked at boot). An explicit value, including 1200, is
kept. The wait still ends at the execution deadline if that comes first. CI that cannot be verified, including unreadable checks or missing
required evidence, ends as `ci_unverified`, which is never success. The notice's
Reason line explains why. The pull request stays open. The work item detail route still
reports CI as `unavailable`, with a 403's reason naming the read GitHub
refused (`github_forbidden_list_check_runs`, `github_forbidden_get_combined_status`,
`github_forbidden_get_branch_rules` or `github_forbidden_get_branch`). The
reason names the operation and does not claim which App permission is missing:
a 403 alone cannot say that (#5222).

A latest request that ended `ci_timeout` or `ci_unverified` with an open recorded
pull request keeps a separate, read-only CI observation for 24 hours from its
creation. It polls every 20 seconds and survives API restarts without extending
the window or the execution deadline. The work item exposes `ci_observation`;
a later verified green on its authorized recorded head reports item-level
observed completion while the original request stays failed. Observation
creates no execution request, model turn, publication or workflow rerun and
uses no repair allowance. The status comment retains the failure and adds the
watch deadline. Observed completion adds the head and observation time and moves
the state label from `curie-factory:needs-human` to `curie-factory:pr-open`. The
comment's first line then reads `Curie · ready for review: <url> (checks passed
after the run ended)` with `Status: SUCCEEDED`; the original result and its
`Cause:` line stay under `Details`.
Expiry says the checks were not verified within 24 hours and keeps the human
handoff label. Other terminal causes do not start this observation, including
`nightly_dispatch_refused`, which needs the App permission fixed first.

#### Late CI on an open factory pull request

The optional `factory.maintenanceRepairEnabled` setting (API environment
`FACTORY_MAINTENANCE_REPAIR_ENABLED`) defaults to false. With it enabled, the
lineage reconciler can start one same-PR repair when CI turns red on a head
that previously settled with verified green CI. The window closes 24 hours
after the first eligible successful request finished. Later revisions and
restarts preserve both the deadline and the consumed allowance. A repair must
publish a new head and verify its CI.

WorkItem history retains verified green and allowed no-CI settlements even when
automatic repair is disabled. Slack reports only maintenance events recorded
while automatic repair is enabled. Read `maintenance_history` in the
WorkItem detail for the authorized head, base, reason, refusal or admitted
successor. During admission, a matching failure on the base or missing
evidence leaves the allowance available. A human push blocks admission with
`foreign_head`.
Restoring the recorded head allows reevaluation if the allowance is available.
At worker acquisition, Curie settles an admitted successor immediately if
repair is disabled, the pull request is closed, its identity or base no longer
matches, or conflict authority fails. A foreign head or unavailable forge
evidence can clear on a retry of the same successor. If either refusal
persists 15 minutes after admission, Curie settles the request at the next
acquire. The request settles as `maintenance_refused` and records the specific
reason in `maintenance_history`. Admission spent the lineage's allowance,
and settlement lets the next queued revision proceed. A successful repair
leaves the pull request open for review.

#### Conflicts after the base branch advances

The same maintenance setting, 24-hour window, and one-repair allowance cover
a conflict on the existing PR target after a successful request. An active
request keeps its existing `merge_conflict` handoff. For a completed request,
`base_conflict` in `maintenance_history` identifies the admitted PR head and
base tip. The successor resolves the conflict against those commits and runs
the repository checks for both changes. Approval covers the cumulative patch
from that base tip. Publication pushes the verified two-parent commit only
while the branch still holds the admitted PR head. A protected path or
conflicting intentions require human review. Fresh CI must pass on the
published merge commit before the repair completes. Enable maintenance repair
only after the worker upgrade has fully rolled out. An older worker can claim
and fail a conflict publication.

Per-repository factory settings live under `factory.bindings[].repos[]`. A
binding joins one tracker (`tracker`) to its repositories, and each `repos`
entry names a `codeHost`, a `projectId`, a `path` (`owner/name`) and an `alias`.
Its `ci`, `bases` and `defaultBase` fields replace the removed per-repository
JSON objects. The checks below are boot-checked with the rest of the
`factory:` block.

Required Python CI is `ci.required` on the repository entry. `key` names the
Actions check a Python change must run and pass, `paths` lists the prefixes
that check selects, and an optional `pendingKeyPrefix` covers shard jobs that
finish before the aggregate check appears. With a policy, a Python change
outside `paths` is refused at publication
(`publication.required_python_ci_unselected`) and missing, skipped, unrelated,
or failed evidence for the check cannot complete the run. A repository without
the field is judged on its own checks, with no path refusal. This value
reproduces Curie's own layout for `curie-eng/curie`:

```yaml
factory:
  bindings:
    - name: curie
      tracker: github
      trackerScopeId: "<repository id>"
      repos:
        - alias: curie
          codeHost: github
          projectId: "<repository id>"
          path: curie-eng/curie
          bases: [main, next]
          defaultBase: next
          ci:
            required:
              key: "Python (ruff + mypy + pytest)"
              paths: [apps, runner, cli, adapters, packages, examples/tests, tools, release]
              pendingKeyPrefix: "Python pytest (shard "
```

Checks that must rerun after a pull request metadata edit are listed in
`ci.metadataRerunKeys` on the repository entry. Each name is a check run name,
or `status:<context>` for a commit status context. Every listed guard must
appear with a timestamp after the metadata edit; stale passing guards and
unrelated fresh checks cannot satisfy that requirement. Checks on the unchanged
commit retain their passing, pending or failing evidence. Without the list, a
metadata revision ends as `ci_unverified` with reason
`metadata_ci_not_configured`. Ordinary commit revisions are unaffected. For
Curie's own repository the list is:

```yaml
metadataRerunKeys: ["PR body (real newlines)", "Fix pin verification"]
```

The factory reads no `GITHUB_FACTORY_*` environment. The chart refuses an
`api.extraEnv` or `worker.extraEnv` entry with one of those names, including the
`GITHUB_FACTORY_METADATA_CI` entry earlier guides set, so move its policy into
`metadataRerunKeys` before upgrading.

The branch a factory ticket starts from and targets is `bases` and
`defaultBase` on the repository entry. `bases` is a non-empty list of unique
case-sensitive glob patterns: `main` permits only that branch, `release/*`
permits matching release branches, and `*` permits any valid branch name that
exists on the remote. `defaultBase` remains a literal branch name, must match
an allowed pattern, and defaults to the repository default branch. A repository
entry without `bases` may only use its default branch. Patterns never create
branches; tags and local-only branches do not satisfy the remote existence check.

A ticket picks a literal base with one `base:<branch>` issue label. No base
label, including removal of the previous one, selects the default. Multiple
base labels, invalid or disallowed names, and missing remote branches are
refused with a visible reason; no other branch is substituted.

The factory waits after the factory selection label is applied before acquiring
the sandbox. Set `factory.baseLabelSettleSeconds` (API env
`FACTORY_BASE_LABEL_SETTLE_S`) to change the interval: the default is 60 seconds,
and zero is valid. Reapplying the selection label begins a new interval. At
sandbox acquisition, the factory reads the current labels and records the base
branch, its source and its remote commit. An earlier intake scan does not freeze
that choice. The status comment shows a `Base:` line, for example
``Base: `next` (from label `base:next`)``, or `(deployment default)` when no label
chose it.

If the effective base changes before a PR exists, the platform cancels the old
execution, waits for it to stop, and automatically starts fresh work from the
new branch. The replacement gets fresh execution authority. Selecting the same
branch from a different source updates the provenance without restarting;
movement of the branch tip alone is not a base label change.

After a PR exists, a durable platform operation replays its commits onto the
new base and validates the replay. It pushes a clean result only if the remote
PR head still matches the recorded head, then retargets the PR after confirming
that push. Once the target change is durably confirmed, it appends and pushes a
distinct empty commit with the same tree. Required CI must pass on that final
head under the new target, including when no further code changes are needed.
The empty commit remains in branch history and is an ancestor of later fixes.
Old approvals and checks do not authorize the new head and base. Durable
progress lets reconciliation resume after a restart.

Base-label observation continues after a successful request completes while
its factory PR remains open. A changed base creates a distinct waiting request
through the same fenced transition path only when the stored repository and
base pins match the current lineage, with an acknowledged successful current
publication or an acknowledged, successfully settled base move. That authority
may belong to an earlier completed request, including after a no-change
follow-up; its operation and CI owners stay unchanged.

Completed work without a PR, failed or canceled requests, and locally closed
lineages do not enter this polling path. Stale revision, head, base or owner
evidence also excludes a completed request, as do an unacknowledged outcome,
an unfinished move, an active publication or a reserved review. An old
publication cannot authorize a head changed by a later applied base move.

A replay conflict changes neither the remote branch nor the PR target. The
status comment keeps the conflict visible until the factory selection label is
reapplied to retry with current labels and remote state. Editing a base label
alone does not retry a conflicting replay. Other refusals also remain visible.

Explicit checkpoint restoration keeps the checkpoint's original trusted base
commit and recorded PR target branch. It still checks the current repository
and allowed patterns, and does not reinterpret the saved patch against current
labels or a newer branch tip. See
[ADR 0253](adr/0253-factory-base-labels-resolve-at-claim-and-follow-relabels.md)
and the restoration exception in
[ADR 0251](adr/0251-a-failed-factory-run-keeps-a-private-recovery-checkpoint-that-only-explicit-restoration-reads.md).

When a publication request is refused, the issue's `Could not complete:`
notice (cause `approval_create_failed`) carries the refusal code and message
on its `Details:` line.

### Scheduled CI failures

A failing test in a scheduled CI run can start a factory repair with no
trigger label
([ADR 0299](adr/0299-factory-autonomy-governs-work-item-decisions.md) decision 2). The API reads
its sources from `FACTORY_SCHEDULED_SOURCES`, a JSON list. Each source has
exactly these fields, all required; an unknown field is refused:

1. `repository`: the `owner/name` path, for display.
2. `repository_id`: GitHub's immutable numeric repository id. The poll pass
   matches sources by this id, not by the path.
3. `wrapper_workflow_id`: the id of the scheduled wrapper workflow.
4. `cron`: the one schedule expression that may admit, exactly as the
   workflow's `schedule` lists it. Runs fired by any other cron are excluded.
5. `target_ref`: the branch the wrapper dispatches the child workflow on.
   The repair starts from that branch and its base labels never move it.
6. `child_workflow_id`: the id of the child workflow the wrapper dispatches.
7. `job`: the child job whose test failure is the signal.
8. `test_step`: the step in that job that runs the tests.

An empty value or `[]` is the default and turns scheduled intake off; the
poll pass then makes no Actions request. A malformed value, or two sources with
the same repository id and wrapper workflow, refuses boot, whatever their
crons: one source settles every run of its wrapper, so a second source on the
same wrapper would have its runs recorded as `cron_not_selected` by the first.
`FACTORY_SCHEDULED_PILOT` is a separate JSON object defining the allowed
`target_ref`, `job` and `test_step`, plus the wrapper's `dispatch_job` and
`verify_job` names. It is required when sources are configured. Every source
must match the pilot's ref, job and step or boot is refused; the resolver also
refuses a source outside that scope when called directly. For the initial
pilot these values select a Vitest assertion failure in the required UI job
of the nightly child run on `main`.
`FACTORY_SCHEDULED_LOOKBACK_S` (default `172800`, two days) bounds discovery:
each pass reads the wrapper's completed schedule runs created within it, and a
run still unresolved when it leaves the window is recorded `unresolved`.

Scheduled intake runs only in `poll` intake mode. The repository needs exactly
one GitHub agent binding; with none or several, the pass logs
`scheduled_binding_unavailable` and retries the runs on later passes. That
binding's agent is the factory, and its autonomy policy for the wrapper
workflow decides next: until the wrapper workflow is enrolled in that factory
the pass logs `scheduled_workflow_not_enrolled`, while the workflow's level
is Off it logs `scheduled_policy_off`, and while team policy denies admission
for the matching work type it logs `scheduled_admission_denied`. Either way it
lists, records and admits nothing, so a run is read only once the workflow is
enrolled, allowed, and at a level above Off. An admitted item records the effective level and policy version. In `personal` model auth mode an admitting run is recorded `refused`
with reason `personal_owner_required`.

The chart has no key for these settings. Set them on the API through
`api.extraEnv`:

```yaml
api:
  extraEnv:
    - name: FACTORY_SCHEDULED_PILOT
      value: >-
        {"target_ref": "main", "job": "UI (lint + vitest + build + Playwright)",
        "test_step": "Unit tests (vitest)", "dispatch_job": "Dispatch scheduled kind CI",
        "verify_job": "Verify scheduled kind CI"}
    - name: FACTORY_SCHEDULED_SOURCES
      value: >-
        [{"repository": "acme/app", "repository_id": 123456789,
        "wrapper_workflow_id": 1111, "cron": "15 6 * * *", "target_ref": "main",
        "child_workflow_id": 2222, "job": "UI (lint + vitest + build + Playwright)",
        "test_step": "Unit tests (vitest)"}]
    - name: FACTORY_SCHEDULED_LOOKBACK_S
      value: "172800"
```

Discovery lists only the wrapper's completed runs whose event is `schedule`,
created within the lookback. Only those runs get an observation row, each
recorded once, as `admitted`, `refused` or one of these exclusion reasons. A
manual dispatch of the wrapper is never listed, so it leaves no row;
`not_scheduled` is reachable only for a run handed to the resolver directly.
An admission is built only from the wrapper's first attempt; a rerun is
`wrapper_rerun`.

1. `not_scheduled`: the run was not started by the schedule (resolver input only, see above).
2. `wrapper_rerun`: a rerun attempt of the wrapper.
3. `cron_not_selected`: another cron fired it, or it was not a nightly run.
4. `wrong_branch`: the wrapper targeted a ref other than `target_ref`.
5. `no_child`: the dispatch failed, or no child run matching the source
   could be confirmed.
6. `job_not_failed`: the configured job did not fail.
7. `failed_before_tests`: a step before the test step failed.
8. `no_assertion`: some failure is not a test assertion, or none is.
9. `too_many_failures`: ten or more failure annotations, which GitHub may
   have truncated.
10. `already_fixed`: a newer green run on `target_ref` already passes.
11. `unresolved`: the evidence is missing or inconsistent, or the run left
    the lookback before it could be read.

Each recorded run adds one to the counter `curie.factory.scheduled.observations`
with attributes `outcome` (`admitted`, `refused` or `excluded`) and `reason`.

One failing test is one repair: the admission opens one tracking issue and one
WorkItem, and a later nightly failing the same test on the same job and target
adds a receipt to it. Once that repair has ended (its issue closed, its pull
request merged, or Curie saw the target pass again), a later nightly whose
wrapper run started after the end opens a new issue and WorkItem. A run that
started before the end only adds a receipt.

### Model credit facts

The worker reads model credit with its own model credential and records one model_credit fact per factory agent. A factory agent is an agent with a GitHub channel binding. The worker ticks when it starts and then every 300 seconds. One replica holds a Postgres advisory lock for the tick, so only one replica reads the provider at a time. Each row expires 900 seconds after it was observed. A later tick refreshes the row even when the comparison is unchanged.

The minimum is factory.admission.minModelCreditUsd, rendered into the worker as CURIE_FACTORY_MIN_MODEL_CREDIT_USD. The default is 10 USD and the chart rejects a negative value. Zero still reads the provider. Any key the provider accepts is sufficient at that minimum.

The worker treats the provider as OpenRouter when the model base URL host is openrouter.ai. It does the same when no base URL is set and the credential is one the runner would send to OpenRouter, because that is the host the runner selects from the env the worker builds for a claim. Any other explicit host is recorded as unknown with reason provider_unsupported, and the worker makes no request. OpenRouter is read with GET /key and GET /credits only. The worker never sends a model request for this fact, and it never stores, logs, or returns an amount or the key.

Both halves at or above the minimum record sufficient. A null key limit counts as satisfied on the key half. Either readable half below the minimum records insufficient. A 401 from /key records unknown with reason credential_rejected. A half that cannot be read (a timeout, a 429, a 5xx response, or a 401 or 403 from /credits), when no readable half is below the minimum, records unknown with reason unreadable. The facts answer reports unknown with observation_expired when the row is older than 900 seconds, and unknown with observation_missing when no row exists.

### Tickets held for low model credit

A GitHub ticket labeled while its agent's current fact is insufficient waits instead of starting. The API creates no work item, starts no sandbox and calls no model. The trigger label stays, and one marked comment on the ticket says:

> This ticket is waiting because the model account is low on credit. Please add credits. The run will start by itself after that.

In poll mode each poll judges the ticket again. In webhook mode the held delivery is answered 503 with `admission_held`, and the missed label reconciler judges the ticket again every `factory_reconcile_interval_s` once the label is older than `factory_reconcile_grace_s`. With that interval set to 0, nothing starts the ticket by itself, so the comment asks the person to add credits, wait about 5 minutes, remove the factory label and add it back. Delivering the held webhook again also starts it. After credit is added, the ticket starts once the worker has recorded a new fact, normally within about 5 minutes, and the next label pass has run. The comment then says that the ticket is no longer waiting. A failed edit of that comment is retried by a later pass and does not stop the run.

Only a current insufficient fact holds a ticket. A missing, expired or unknown fact does not, so a provider that reports no balance is never held, and a held ticket starts if the reading becomes unknown. The hold applies to a labeled GitHub ticket that has no work item yet. It does not stop a run that was already accepted, and it does not apply to a label added again to a ticket that already has a work item, a mention, a Slack kickoff, a scheduled CI repair, another tracker, or an installation that runs on personal model accounts.

The ticket never shows an amount, the provider or the account. The API logs `factory admission held reason=env_model_credit` with the agent, repository and issue each time it holds a ticket.

### Turn off the OpenRouter credit retry

When OpenRouter refuses a model request only because other running requests hold
the credit, the runner waits and sends it again. To do that, every OpenRouter
request of a sandbox goes through a small relay inside its runner. The retry is
on by default. `CURIE_CREDIT_RETRY=false` on the runner turns it off without a
new image: the relay does not start, Claude Code calls OpenRouter directly, and
that refusal ends the run as `model_credit_exhausted`. The setting applies to
every agent of the release. Its values are `true`, `1`, `false` and `0`; any
other value stops the runner at boot.

It goes in the chart's `agentSandbox.runner.extraEnv`. A values file replaces
that list whole, so build the file from the installed list and pass the chart
version that is already installed:

```bash
helm get values <release> -n <ns> -o json | jq '{agentSandbox: {runner: {extraEnv:
  ([.agentSandbox.runner.extraEnv[]? | select(.name != "CURIE_CREDIT_RETRY")]
   + [{name: "CURIE_CREDIT_RETRY", value: "false"}])}}}' > credit-retry.json
helm upgrade <release> <chart> -n <ns> --reset-then-reuse-values \
  -f credit-retry.json --timeout <minimum>s
```

`<minimum>` is the
[upgrade drain timeout](#pass-a-values-file-not---reuse-values), 21900
seconds by default, because this is an ordinary Helm upgrade that drains the
worker first. `curie cluster upgrade` skips the apply phase for a version that
is already installed and known good, so use it with `--values-file credit-retry.json` only
together with a version change. New sandboxes get the setting; a running one
keeps what it booted with. To turn the retry on again, use `"true"`.

### The default factory agent

Curie ships its factory agent as the bundle in
[`examples/dark-factory`](../examples/dark-factory/README.md). Deploy it as the
agent `dark-factory` bound to the repository, on the default factory model
`z-ai/glm-5.3-flash` (`agentSandbox.runner.model`). It is one agent with one skill: it reads the
issue by link, pins the acceptance criteria, plans, writes a failing test where
one is feasible, implements, runs the repository's own checks, reviews its diff
against every criterion, and ends in one pull request or a stated reason. Any
other bundle can take its place; the platform does not require this one.

The bundle reads the issue through the platform tool `mcp__curie__get_issue`,
mounted for executions that have a WorkItem. The tool takes no arguments and
presents an execution scoped capability the API minted for that execution; the
API checks it names this execution and the WorkItem's issue, reads the ticket
through the WorkItem's tracker (a GitHub issue with the App installation token
minted fresh per read, a Jira issue with the tracker's own credential), and
returns it as markdown with its comments without storing anything. The sandbox
holds no tracker credential, so the bundle needs no token or runner egress to
the tracker's API. The bundle's
runner layer still carries the uv, Rust and pnpm toolchains. Each release
publishes it as `ghcr.io/curie-eng/curie-dark-factory-runner:<version>`, and
`curie example dark-factory render --out <dir>` from a release CLI records its
digest in the bundle's lock. A source built CLI has no published layer, says
so, and names `curie build --plugin-dir <dir> --registry <ref>` instead; the
deploy refuses the bundle until its lock records the layer. After a
failed review the agent ends its reply with `Could not complete:` and
the unresolved findings, and the factory status comment on the issue carries
that result. When the last review of a run without a pull request
still asks for changes and says that the patch is safe to show, the bundle
publishes the reviewed checkout as a draft pull request instead
([ADR 0321](adr/0321-unapproved-work-may-open-a-draft-that-is-never-a-completed-run.md)). The chart now ships
`worker.deliveryBudgetSeconds` and `worker.runnerTotalTimeoutSeconds` at 10800,
matching a three hour run, so a stock install does not cut a factory run at 600
seconds. The agent execution deadline still defaults to 1800, so a three hour
run still needs `curie cluster overrides <agent> --execution-deadline 10800`.
The platform ceiling for the deadline is 43200 seconds (twelve hours, ADR 0249).
A run longer than three hours also needs `worker.deliveryBudgetSeconds` and
`worker.runnerTotalTimeoutSeconds` raised (each up to 43200) alongside
`--execution-deadline`. The chart raises termination grace with the budget
(10860 seconds at the default). Whether a run
executes the repository's tests is the bundle's instruction. The platform does
not check it. To let the agent install dependencies (`npm ci`, `pip install`)
and run those checks, declare its package registry CIDRs under
`agentSandbox.registryEgress.<agent>`. Nothing opens by default; each declaring
agent gets its own `<release>-agent-<agent>-allow-registry-egress` policy, and
since NetworkPolicy cannot name a host, list the registry CDN ranges or a
mirror's address. When the bundle layers its own runner image
(ADR-0173), `curie cluster deploy` sets `agentSandbox.runnerImages.<agent>` to
the digest reference `curie build` recorded in its connectors.lock.yaml and
replaces the agent's claimed sandboxes. Deploying a bundle with no runner entry
clears that agent's earlier value. That agent gets its own
SandboxTemplate rendering the digest, and the runner prewarm DaemonSet pulls it
on every node. A tag is refused at render time.

A layer only runs on the platform runner it was built on. `curie cluster deploy`
compares the lock's `runner.base` digest with the installation's runner (the
release's `agentSandbox.runner` digest, else its tag or the chart appVersion
resolved in the registry) and refuses a mismatch, or a runner it cannot
determine, with the fix `curie build --plugin-dir <dir> --registry <ref>
--runner-image <installed runner>`. `curie cluster upgrade` compares the current
runner with the one the target release renders. When they differ, or either
observed runner cannot be determined, it names every agent in `agentSandbox.runnerImages` before
upgrading, in the plan and `--dry-run` output too, and clears those entries in
the same `helm upgrade` by deleting the keys from the retained values document.
It does not pass a null override. A null map entry is not a deletion, and the
chart refuses it as a digest before Helm creates a revision. After that upgrade it retires those agents'
SandboxClaims whose runner is not the planned layer, or cannot be resolved, and
keeps sandboxes already on the target layer. If a claim, pod or template read
fails, it falls back to retiring all of the agent's claims. A retired thread's
next turn starts a fresh sandbox instead of keeping the old layer. Those agents run the new platform runner without their
layer until their owners rebuild with `curie build` and redeploy. An agent bound
to the project's published dark factory layer
(`ghcr.io/curie-eng/curie-dark-factory-runner@...`) is instead rebound to the
layer published for the target version when that layer's base is the target
runner. The plan lists it separately, and its sandboxes are retired the same
way. For a cold release chart with an unobserved target runner, stock rebind
remains conditional pending chart download and verification by a live run;
that unobserved runner alone causes no refusal or remediation notice.
When it cannot be rebound (no published layer, another base, an
unreachable registry, or an unknown observed target runner), the upgrade refuses at
Validate with the reason and remediation. It is cleared only with
`--allow-stock-layer-clear`; then the notice names `curie cluster factory
--runner-image <agent>=<repository>@sha256:<digest>`, or `curie example
dark-factory render` then `curie cluster deploy`, instead of `curie build`. The
canary then reads every layered agent's SandboxTemplate and fails the upgrade
when its image is not the planned one. Both checks
resolve runner digests by reading the registry directly, so the operator host
needs no docker. A registry that refuses anonymous reads falls back to `docker
buildx imagetools` and its registry login when docker is on PATH. When no digest
can be resolved, `curie cluster deploy` refuses and `curie cluster upgrade`
refuses for stock layers unless `--allow-stock-layer-clear` is set, while
owner-built layers are cleared; setting the chart value `agentSandbox.runner.digest` pins
the runner so no lookup is needed.

With `factory.enabled`, the API container's memory limit is 2Gi, from
`agentSandbox.resourceProfiles.factory.apiMemoryLimit`; a non-factory install
keeps 512Mi from the `standard` profile. An explicit
`api.resources.limits.memory` wins on any install. The 2Gi is headroom, not a
measured need: after #4895 the factory publication listing over 231 pages
peaked near 170 MB under both a 512Mi and a 2Gi limit.

For a run that can last three hours, set an illustrative $100 USD cap and the
factory's output token limit after deploying the agent:

```bash
curie cluster budget dark-factory --limit 100 --output-tokens 500000
```

Without `--output-tokens` the agent has the platform default of 100000, which an
ordinary factory run passes, since it covers the implementer and its reviewers
together. Tune the USD limit to the model and expected workload. It is a limit
per run: each
start, such as a new ticket, a CI fix or a follow-up message, counts from zero,
and there is no daily total. It does not guarantee a $100 bill. On OpenRouter's Anthropic Messages route, the
[documented response](https://openrouter.ai/docs/api/api-reference/anthropic-messages/create-a-message)
contains token usage but no billed cost field. The conclusion that the SDK
cost used for Curie's USD cap is an estimate is an inference from those
documented response fields, not a live billing measurement. OpenRouter reports
cost through its separate [generation metadata endpoint](https://openrouter.ai/docs/api/api-reference/generations/get-generation).
Check OpenRouter Activity or the cost of each generation for actual billing.
The [SDK budget example](https://github.com/anthropics/claude-agent-sdk-python/blob/main/examples/max_budget_usd.py)
checks the cap after each API call, so the estimate can exceed the limit by
one API call.

### Factory work items wait for capacity

Factory execution waits in PostgreSQL rather than on the runs-stream pending
list. Admission, acquire, start, heartbeat, finish, and termination are internal
worker-token routes under `/v1/internal/work-items`. The API lifespan reconciler
publishes execute and terminate wakes onto `curie:runs`.

A personal WorkItem has two more worker-token routes:
`GET /v1/internal/work-items/{id}/personal-context` reads its owner tuple, and
`POST /v1/internal/work-items/{id}/personal-context/revalidate` moves the item,
and its queued or waiting requests, to the owner's current enrollment
generation. Requests that already ran keep the generation they ran under.
Revalidation proceeds only once every request of the WorkItem that started has
a worker-recorded runtime termination. The worker confirms termination for a
run that finished normally too, once it has torn the run's runtime down, so a
WorkItem answers `runtime_live` only until that confirmation is recorded. On
the read, a wrong tenant, agent or owner gets the same 404 as an unknown id. On revalidation, a wrong tenant or agent gets that 404,
while another owner, a stale version, an inactive enrollment, a live runtime or
an unchanged generation returns 409 with its code (`owner_mismatch`,
`stale_version`, `enrollment_inactive`, `runtime_live` or
`generation_current`).

Reconciler steps fail independently: each failure logs the step and traceback,
and execute wakes continue despite an unrelated step failure. OpenTelemetry
records the `curie.work_item.reconciler.step.failure` counter and
`curie.work_item.reconciler.step.consecutive_failures` gauge with
`service.name=curie-api` and a `step` attribute drawn from a fixed set of labels.
The gauge increments for each consecutive failing pass, resets to zero after a
successful pass for that step, and starts fresh when the API process restarts.
For example, configure an alert in your metrics backend when a step's gauge is
`>= 3`. This alert is not installed automatically; the default metrics exporter
is `nop`, so an explicit metrics backend may be needed.

The knobs are `CURIE_WORK_ITEM_*` on the API (settable through `api.extraEnv`
until chart-owned values land):

| Variable | Default | Meaning |
|---|---|---|
| `CURIE_WORK_ITEM_RECONCILER_ENABLED` | `true` | Lifespan task off-switch |
| `CURIE_WORK_ITEM_RECONCILER_INTERVAL_SECONDS` | `5` | Pass interval |
| `CURIE_WORK_ITEM_BATCH_LIMIT` | `50` | Due rows claimed per pass |
| `CURIE_WORK_ITEM_WAIT_BUDGET_SECONDS` | `86400` | Waiting deadline from admission |
| `CURIE_WORK_ITEM_DISPATCH_LEASE_SECONDS` | `30` | Reconciler publish lease |
| `CURIE_WORK_ITEM_ACQUIRE_LEASE_SECONDS` | `60` | Worker acquire lease; the worker renews it every 20 s until start or defer, so a dead worker's unstarted requests re-dispatch within about 75 s. Minimum 40 |
| `CURIE_WORK_ITEM_RUNTIME_TTL_SECONDS` | `45` | Runtime heartbeat expiry; interval is ttl / 3 |
| `CURIE_WORK_ITEM_CANCEL_SETTLE_SECONDS` | `120` | A cancellation with no worker teardown receipt settles as canceled after this |
| `CURIE_WORK_ITEM_BACKOFF_BASE_SECONDS` | `10` | Defer backoff base |
| `CURIE_WORK_ITEM_BACKOFF_MAX_SECONDS` | `120` | Defer backoff cap |
| `CURIE_WORK_ITEM_START_DEFERRAL_LIMIT` | `5` | The `not_started` defer that reaches this count fails the request with cause `start_failed`; only `not_started` defers count, and other non-capacity waits (such as `thread_busy`) keep the flat base backoff |
| `CURIE_WORK_ITEM_TERMINATE_RETRY_SECONDS` | `30` | Terminate wake republish window |
| `CURIE_CONSUMER_GROUP` | `curie-workers` | Runs consumer group the reconciler ensures |

There are two time bounds after start: the ExecutionRequest deadline (the
agent's `execution_deadline_seconds`, 60 to 43200, default 1800) and the worker
delivery budget. The chart default delivery budget and runner ceiling are 10800.
The runner request is still bounded by the smaller of the remaining execution
deadline and the delivery budget. An agent left at the 1800 second platform
default is still bounded by 1800. An agent set to 10800 is no longer cut by
the worker ceiling. A deadline above 10800 also needs the delivery budget and
runner ceiling raised (`worker.deliveryBudgetSeconds` and
`worker.runnerTotalTimeoutSeconds`, each up to 43200).

A work item run boots its runner with a turn budget of `worker.workItemMaxTurns`
(default 1000), so the deadline rather than the runner's default of 20 turns
bounds it. A run that still exhausts its turns fails as `max_turns` with
failure class `max-turns`. An unclassified runner failure fails as
`unclassified`.

Capacity wait expiry is visible as `expired` / `capacity_wait_expired` on
`GET /v1/internal/work-items/requests/{id}`. It is not written to the
dead-letter graveyard.

Counted pre-start failures defer with a `not_started` reason on the same
backoff curve as capacity, counted separately. Only `not_started`
defers count toward the limit. The one that reaches
`CURIE_WORK_ITEM_START_DEFERRAL_LIMIT` ends the request as `failed` /
`start_failed`, frees its quota slot, and names the attempt count and the last
deferral reason on the status comment. Every other non-capacity defer is a
wait rather than a failed start, such as `thread_busy` while another turn holds
the work item's thread: it waits `CURIE_WORK_ITEM_BACKOFF_BASE_SECONDS` and
never counts.

A structural workspace stage timeout defers as `workspace_timeout`,
using the flat base backoff without charging start or capacity deferrals.
The SQL wait retains its original deadline and bounded stage diagnostic.
Other workspace preparation faults keep the counted `not_started` behavior.

Each WorkItem has two automatic retries for its whole lifetime
([ADR 0269](adr/0269-factory-failure-retries-share-a-bounded-fresh-request-allowance.md)),
so an issue gets at most three full implementation attempts. A retry is a new
execution request with its own identity, sequence, waiting deadline and
execution deadline; the failed request is never changed. Three things spend a
retry, and they share the same two slots:

1. A request lost with its worker. Curie admits the retry once the worker
   records the sandbox teardown
   ([ADR 0206](adr/0206-a-factory-run-lost-with-its-worker-is-re-admitted-as-a-new-attempt.md)).
   That proves the old sandbox is gone; it does not prove the lost run did
   nothing.
2. An ordinary failure whose worker reported `retry_safety` `no_effects`: no
   side effect flag on the turn and an observed end of the turn. A `flagged`
   or `uncertain` run never earns another implementation attempt; a failed
   `flagged` publication is the one exception, item 3. The cause must also be
   one the factory policy retries: `model_unreachable`, `model_rate_limited`,
   `model_error` or `sandbox_node_disrupted`; `workspace_error`,
   `runner_error`, `runner_failed`, `runner_timeout` or `sandbox_terminated`
   only with a diagnosed `transient_service` condition; a provider credential,
   credit or usage refusal only as described below; or a limit exhaustion
   under a resource gate.
3. A failed publication whose exact candidate Curie retained
   (`publication_failed`, `approval_create_failed` or
   `publication_unrecorded`, with publication candidates enabled, see below).
   Curie admits a publication recovery request that publishes the retained
   candidate and runs no model turn. It is refused when the worker reported
   `uncertain`, when a publication of the same request, lineage or
   conversation is still in flight, when a ready applied base move still owns
   the result, when the lineage is closed, when a newer revision is queued,
   or when no exact complete candidate exists. A recovery that fails again
   with one of those three causes can admit another recovery of the same
   candidate while retention and the allowance last. Loss of that recovery
   with its worker admits the same candidate again inside the shared
   allowance. Any other failure of it admits nothing, and none of them ever
   starts an implementation run.

Some failures settle needs-human at once and spend no retry, because nothing
Curie runs today could release a wait on them (#5424). These are a
`workspace_error`, `runner_error`, `runner_failed`, `runner_timeout` or
`sandbox_terminated` failure without a diagnosed `transient_service`
condition; a credential, credit or usage refusal that names no probed provider
scope, such as an account-level credit refusal, a workspace daily budget with
no readable reset time, or any refusal on an Anthropic credential; a credential
or credit refusal that carries a provider time; and a provider time at or past
the retry's waiting deadline. `merge_conflict` and `pull_request_not_adopted`
are terminal as well: a person changes the pull request lineage, then relabels
the issue. The status comment says needs-human with the cause and promises no
wait.

Curie admits the retry in the same transaction that settles the failed
request, and reserves its slot there. Relabeling the issue, a revision, an
operator rerun or a restart never gives a slot back. Capacity waits,
`workspace_timeout` waits and `start_failed` spend no slot, and a canceled or
deleted issue, a newer queued revision, a closed lineage, a publication that
owns the result and `budget_exceeded` all suppress an ordinary retry.

A retry is either scheduled or blocked. A scheduled retry is dispatched after a
backoff of about 30 seconds for the first retry and about 120 seconds for the
second, each with a fixed 20 percent jitter keyed by the WorkItem, or later
when the worker reported a provider time. A provider rate limit or usage reset
time is used plus 60 seconds, and a provider rate limit that names no reset
time takes the plain backoff. A blocked retry exists only where something can
release it: a provider gate (`provider_credential`, `provider_credit` or
`provider_usage_reset`) whose failed run named a probed provider scope and no
reset time, or a resource gate, described below. It is never dispatched while
it is blocked.

Three provider waits can be released before their deadline. A retry blocked
on `provider_credential` is released once the worker runs with a different
credential for the same provider and a read-only probe of that credential
authenticated after the failure. A retry blocked on `provider_credit` or
`provider_usage_reset` is released once the same credential is still in use, a
probe shows a strictly greater credit limit than before the failure, and some
of it remains. The probe must be at most two minutes old, and only OpenRouter
keys have such a probe today. A falling usage figure, a refund, an unlimited
key, an unrelated deployment change or a provider without a probe never
releases a wait. The reconciler rechecks the evidence, the WorkItem and the
failed request's condition in the same transaction that lifts the block, and
the released retry is dispatched in that same pass. Releasing spends no retry
and keeps the waiting deadline. A resource gate, described below, is released
only at a start whose delivered limit is strictly larger. A blocked retry that
nothing released ends `expired` with cause `retry_condition_expired` when its
waiting deadline passes, unless a person relabels the issue first. Only a wait
that was not blocked expires as `capacity_wait_expired`. The counted `not_started` deferrals carry across the
retries of one WorkItem, so `CURIE_WORK_ITEM_START_DEFERRAL_LIMIT` bounds the
whole chain, not each request.

A run that exhausted a limit is retried only under a strictly larger limit
(#5427). Each start records the limits actually delivered to its sandbox: the
runner container memory limit, the pod's ephemeral storage limit, each scratch
volume's size, the turn limit, the conversation history capacity and the
execution deadline. A clean `sandbox_memory_exhausted`,
`sandbox_storage_exhausted`, `sandbox_scratch_exhausted`, `history_capacity`
or `max_turns` failure admits one retry blocked on `memory_limit`,
`ephemeral_storage_limit`, `scratch_limit`, `history_capacity` or
`turn_limit`, gated on the limit the failed run had. A failed run with no
recorded value for that limit admits no retry. Every
`CURIE_WORK_ITEM_RESOURCE_GATE_PROBE_SECONDS` (default 300) the reconciler
offers the gated retry again. The worker checks the current limit before it
claims a sandbox and defers `resource_gate_unmet` when it is not larger; that
wait is never counted as a failed start. The start itself refuses the retry
unless the limit delivered to the new sandbox is strictly larger, so raise
memory or ephemeral storage with `curie cluster overrides <agent>
--runner-resources`, and scratch with the volume size in
`agentSandbox.resourceProfiles`, the conversation history capacity with
`api.transcriptMaxThreadBytes`, and the turn limit with
`worker.workItemMaxTurns`. An unrelated change, such as CPU or another
scratch volume, does not release it. A gated retry that is never released
expires as `retry_condition_expired` naming its condition. A clean
`sandbox_node_disrupted` failure is retried on the ordinary backoff.

Publication recovery needs retained candidates.
`worker.workspace.publicationCandidates.enabled` is on by default. Set it to
false to turn retention off. Candidates still need
`agentSandbox.runner.workspace.enabled` and the internal worker token. When
workspaces are off, the chart renders the switch off and the install still
succeeds. A worker run outside the chart with workspaces off or an empty
`CURIE_INTERNAL_WORKER_TOKEN` must set
`CURIE_PUBLICATION_CANDIDATES_ENABLED=false`, or it refuses to start.
`worker.workspace.publicationCandidates.maxBytes`, default
1073741824, caps all candidate bytes. Curie then keeps a private copy of each
factory run's base and patch from before validation until 24 hours after the
request's final disposition. With the switch off, a failed publication settles
needs-human and nothing is recovered.

An operator can ask for the same admission again instead of relabeling the
issue (#5431):
`curie cluster work-items <ID> --rerun --request-id <UUID> --expected-version <N> --reason <TEXT> --yes`,
which calls the administrative `POST /work-items/{id}/retry` with the platform
key or a live console session. It reruns exactly the automatic admission
against the WorkItem's newest request, so it admits only what automatic
recovery would admit now: the same two shared slots, the same backoff, and a
publication recovery of the exact retained candidate in preference to a new
implementation run. It helps only when a fence that refused the automatic
retry has since cleared: a publication of the same conversation was still in
flight, or a newer revision was queued. It does not cover a failure that
settled before automatic retries existed: that request has no `retry_safety`
fact, so a cause the policy would retry is refused `side_effects_unproven`. A
cause the policy settles terminal, such as an undiagnosed `runner_error`, is
refused `not_retryable`. It never grants a slot, resets a count, writes a
tracker label or posts a notice. The successor's status comment follows the
normal flow.

Use it in this order:

1. Read the WorkItem with `curie cluster work-items <ID>` and note its
   version and newest request.
2. Pick a new UUID for `--request-id` and give a reason of at most 500
   characters. The reason and the authenticated actor are recorded; the
   credential is not.
3. Run the command with `--dry-run` first. It answers the exact plan, the
   disposition (`implementation` or `publication_recovery`), the retries used
   after this one and the successor's due time, and writes nothing, so the
   same UUID stays free.
4. Run it again with `--yes` and the same UUID. Repeating that exact call
   returns the same result with `replayed` true, even after the version moved;
   the same UUID with another reason, version or actor is refused as
   `idempotency_conflict`.

A refusal writes nothing and names its code: `stale_version` (read the item
again), `work_item_cancelled`, `readmit_pending` (a relabel is already
pending), `active_execution` (a request is waiting, queued, running or being canceled),
`no_failed_request` (the newest request completed, expired or was canceled),
`teardown_unconfirmed` (a lost run's teardown is not observed yet),
`allowance_exhausted` (it names the used count and the last cause; nothing here
adds more), `not_retryable` (for example `no_pull_request`, a denial or
`budget_exceeded`), `side_effects_unproven` (for an implementation retry the
failed run was `flagged`, `uncertain` or carries no safety fact; for a
publication recovery only `uncertain`) and `admission_refused` (a fence inside
the automatic admission still holds).

Each factory execution request owns exactly one App-authored status comment.
The reconciler creates it on its first pass after admission and then edits it
in place; there is no separate final comment. While the run is live the
comment shows a checklist of the phases the agent reports through
`report_progress` and a `Status:` line (`QUEUED`, `RUNNING`, `PUBLISHING`,
`STOPPING`). A live checklist labels the current phase `in progress` and
retains its round label when present. Its last edit adds the result, labels
the current phase `stopped here` without a round label, marks the comment
final, and it is not edited again. A comment a person deletes is re-created
once on the next pass; unlabel the issue to stop the run instead.

When publication succeeds, the result names the exact pull request
URL. A follow-up that needs no change, including a relabel that continues the
open pull request, ends with `Status: SUCCEEDED` and a result starting
`No changes needed:` that names the open pull request.
When the run cannot complete, the result starts with `Could not complete:`
and a plain sentence for the cause. A run that opened a draft pull request
because review did not approve the change ends with `Cause: review_not_approved`
and the draft's URL. It keeps `curie-factory:needs-human`, does not wait for CI
and is not retried. A comment on the draft starts a revision as on any factory
pull request, and a person marks the pull request ready for review. The code
host must support draft pull requests; one that refuses the draft ends the run
as `publication_failed`. A request whose settlement admitted an
automatic retry, whether it was lost with its worker or failed with no side
effects, shows `Status: RETRYING`. Its result starts with `Retrying:`, names
which of the two automatic retries it spent, and then says
`Scheduled:` with the time the retry may start, or `Blocked:` with the named
condition and the waiting deadline. A lost request also says that work the
lost run already did is not ruled out. The waiting retry's own comment shows
`Status: QUEUED` and the same `Scheduled:` or `Blocked:` line, and the issue
keeps `curie-factory:queued`. When a failed or expired request has no
retry and its WorkItem has used any, one line after the cause sentence says
`N of 2 automatic retries used.`, so the final needs-human result names both
the cause and the count.
When the model provider refused the run,
a `Provider message:` line follows with the provider's own error text, redacted
of keys and tokens. An execute turn that ends without publishing is prompted
once more in the same session. If it still does not publish, it ends as
`early_stop` (it called no work tool and never reported progress). Otherwise it
ends as `no_pull_request`. When the cause would be `no_pull_request` and a pull
request is already recorded, it ends as `revision_unchanged` instead.
An `Agent's last message:` block carries the agent's
final reply as a neutralized Markdown quote. The reply is redacted before
clipping to at most 4000 characters, including the trailing `...` when
clipped. CRLF and bare CR line endings are normalized to LF. Before quoting,
every `&` is escaped as `&amp;`, then HTML comment openers are broken by
inserting U+200B after `<`. Original backslashes are doubled before `[` and `://`
become `\[` and `\://`; existing `<` becomes `&lt;`, and U+200B follows every `@`.
Bracket links, references, and images become inert text. URLs containing `://`
do not auto-link. Emphasis, lists, and
code marks remain. HTML and literal or entity-encoded mentions are neutralized.
CommonMark does not decode entities
or backslash escapes inside inline code or fenced code blocks, so escaped characters there show
their escape spellings. Every line is quoted with `> `; a blank line is
quoted as `>`. A blank separator follows the quote before platform fields
such as `Cause:` or `Usage:`.
Jira's ADF blockquotes disallow headings, rules, and nested quotes. The
converter decodes entities and backslash escapes only in prose after parsing,
leaving code content escaped. Within blockquotes it converts headings to
paragraphs, rules to literal `---` paragraphs, and flattens nested quote content.
A last `Cause:` line names the platform cause code
(`capacity_wait_expired`, `retry_condition_expired`, `start_failed`, `execution_deadline`,
`issue_cancelled`, `issue_deleted`, `owner_lost`, `runner_escalated`, `runner_error`,
`unclassified`, `max_turns`, `runner_failed`,
`no_pull_request`, `revision_unchanged`,
`early_stop`, `publication_denied`, `publication_expired`, `publication_failed`,
`publication_unrecorded`, or a
classified run failure: `model_credit_exhausted`, `model_usage_limited`,
`model_credential_rejected`, `model_rate_limited`, `model_error`, `model_unreachable`, `budget_exceeded`, `runner_timeout`,
`sandbox_terminated`, `workspace_error`, or `history_capacity`). A sandbox
termination includes the Kubernetes reason and, for an EmptyDir eviction, the
volume limit in a `Details:` line. When the cause has a runner failure
class, the next line is `Failure class:` and that token. The same token is the
first line of the failed turn's reply record, `curie-turn-failure: <class>`, so a consumer
that sees only the delivered text can tell the turn from a successful reply.
Only the cluster message relay delivers that record. Every channel a person reads
gets one plain sentence chosen by the class instead, such as "I couldn't finish
this request. It was too large to complete in one go. Please try again, or split
it into smaller parts.", and the full record stays in the worker's `escalating
event` warning log (#5984). For `budget-exceeded` the sentence says whether the
cost limit or the output limit for one run was reached.
Other escalations use that same first line with their own token
(`delivery-deadline`, `prior-side-effect`, `approval-route-unbound`,
`approval-approvers-unverifiable`, `approval-route-unsupported`, `approval-no-email-approvers`,
`approval-backend-missing`,
`publication-unavailable`, or `approval-create-failed`). A failed run whose cause is `runner_escalated`,
`sandbox_terminated`, `publication_unrecorded`, `unclassified`, `max_turns`, `ci_failed`, or `ci_fix_not_started`
still shows as needing a person.
A history capacity result tells the
operator to inspect work already done and retry. A model provider that answers
HTTP 402 or reports exhausted
credits, including an OpenRouter key's HTTP 403 spend limit, ends the run as
`model_credit_exhausted` without retrying in the same run. The exception is
OpenRouter's HTTP 402 for credit that other running requests hold
(`limit_source` `openrouter_in_flight_budget`). The runner waits 60 seconds, or
longer when `Retry-After` asks for it, and sends the same request again, up to
three times, the last one within 210 seconds of the first. Each wait is a runner warning
that starts `model provider refused a request while other requests hold the
credit`. If the last attempt is refused too, the run ends as
`model_credit_exhausted`. This retry is off when the runner has an HTTP proxy or
a custom certificate configured, and an operator can
[turn it off](#turn-off-the-openrouter-credit-retry). An SDK `rate_limit` error or a
subscription session, weekly or model usage limit ends the run as
`model_usage_limited` with failure class `model-usage-limited`, without retrying in the
same run. A flag clean run of either cause gets an automatic retry only as
described above: a usage reset time inside the waiting deadline is scheduled,
and a wait blocks only on a probed provider scope with no reset time. Otherwise
the run settles needs-human at once and spends no retry.
When no retry was admitted, the status comment says that the model provider's
usage limit for the credential was reached; re-add the factory label after the
limit resets. Ordinary usage
warnings and rejected rate-limit events keep their existing behavior. A run that
a relabel replaced ends with `Stopped: the label was added again, so a new run
replaced this one.`, and the new run gets its own status comment. The
work item reconciler writes the result after the terminal row and any
publication lineage commit. A refused create or edit is recorded on the status
row, stops further edits, and does not change the execution row.

The same pass keeps one state label on the originating issue, for revisions
too: `curie-factory:queued` while waiting, `curie-factory:running` while running
or stopping, `curie-factory:pr-open` after a completed run until its pull request merges, and
`curie-factory:needs-human` after a failed or expired one. A merged pull request
removes the label and ends the status comment with `Pull request merged: <url>`.
Once the work item's own pull request is merged, the first line of a completed,
failed or expired run reads `Curie · PR merged: <url>` with `Status: MERGED`, and
its result stays under `Details`. A run admitted after the merge, or one that
ended before the work item had published to that pull request, keeps its own first
line. The stored request does not change.
The factory itself sends no status transition; a closing keyword in the pull request is the code host's own automation and may still close the issue. A canceled run
removes all four. The same pass removes a legacy `curie:queued`,
`curie:running`, `curie:pr-open`, or `curie:needs-human` label by exact name
whenever it sets or clears the state label, including after an upgrade.
Curie still never touches any other label, including the factory admission
label. An older release rolled back onto this schema does not know the new
names, so it will not remove a `curie-factory:*` label it finds.

Set `factory.cardBaseUrl` to the
API's public `https://` origin to embed a live SVG card in the status comment.
GitHub's image proxy fetches it from `/v1/factory/cards/<token>.svg`, which
takes no credential: the 64-hex token in the URL is the capability, and
anyone holding the URL can read the repository, issue title, phases, model and
elapsed time of that run. Leave the setting empty on private installs; the
comment then carries the checklist and the result without an image. Waiting for approval is not an ending: the
execution deadline stays fixed from start and covers that wait.

Review feedback on a factory pull request asks for one more revision of that
pull request. When a work item owns the PR, an `issue_comment`,
`pull_request_review_comment` or `pull_request_review` goes to the factory, not
to the Slack-bound review path. On GitHub an authorized reviewer's plain
comment on the factory's open pull request starts a revision with no mention.
One submitted review is one revision: its body and all its inline comments are
read together once the review is submitted. An approving review never starts a
revision unless a comment in it mentions the factory. Each pull request allows
10 plain-comment revisions; after that the factory posts one notice on the pull
request and a mention of the tracker's `mention` is required. A mention is not
counted against that cap, and it does not replace authority, an open lineage or
the checks below. GitLab and Bitbucket still require the mention.
On GitHub the sender must have write access now, the PR must still be open at
the recorded head, and the delivery must come from the work item's
installation. GitLab and Bitbucket are polled instead: the lineage must be
open, the host must confirm the comment is current, and its author must have
write access (GitLab) or be on the binding's `reviewFeedbackAllowlist`
(Bitbucket). Neither shipped Bitbucket adapter, Cloud or Data Center, can
report write access, so on Bitbucket that list is required, and an author
missing from it gets no revision; no head is compared.
Each refusal is a `factory_ignored` code (`ordinary_comment`,
`lineage_unbound`, `lineage_closed`, `installation_mismatch`,
`sender_permission_refused`, `terminal_pull_request`, `active_request`, and
others). An accepted mention becomes the work item's next execution request.
The request stores its reply target when it is admitted. On GitHub that is
the pull request conversation for a PR comment or a submitted review,
including every inline comment that is part of a submitted review that starts
a revision (plain or mentioning, in a commented or changes-requested review);
only a mentioning inline comment in an approved or dismissed review is
admitted on its own, and its reply target is its review thread. On GitLab and
Bitbucket a mention in a threaded note is answered in its discussion. Every
other request answers on the tracker issue. The objective still opens with the feedback URL for the agent, but nothing routes
on it. Upgrading to schema 0102 backfills the stored target of existing
requests from that first line.
A revision's status comment lives where its reply lives, on the pull
request: in the review thread for an inline comment admitted on its own,
otherwise as a PR comment that links the feedback, and for a submitted review
that starts a revision it links that review. If GitHub refuses the thread reply
with 422, the comment is posted as a linked PR comment. Either way it is edited in place
until the revision ends. PR review feedback reaches the factory only
when `factory.enabled` is true. A PR no work item owns keeps
the existing review behavior.

A factory run on a `github` binding emits no booting, partial, or final chat
text. The worker acknowledges runtime output locally. The one status
comment on a fresh issue is the run's only GitHub response, with the pull
request URL included when publication succeeds, so a `github` binding needs no
endpoint or adapter.

### GitHub voice feedback

Local replay verifies one WAV attachment in a public GitHub issue comment and
in a pull request conversation comment. In both cases the adapter reads the
current comment and checks its author's write access before fetching the
file. A changed comment or an ambiguous attachment is refused. Private and
internal repositories are unsupported. The webhook refuses both with
`voice_private_repository`.
Media downloads carry no GitHub credentials.

GitHub.com voice feedback requires a signed `issue_comment` webhook delivery.
Voice is off by default. Enabling it routes recording attachments and voice
decisions on factory-owned conversations to the voice adapter. A revision
requires an open factory pull request. With voice off, comments follow the
usual issue and pull request feedback rules.
The author reviews the transcript in the same conversation and replies with
`confirm <code>`, `edit <code> <replacement>` or `reject <code>`. An edit
displays a new code. Replacement text containing a carriage return is refused
with `voice_invalid_text` and the original code remains valid. Only confirmation
of the displayed version can queue a revision, subject to the plain-feedback
cap. Immediate refusal codes appear
only in the webhook response. To retry a transient confirmation failure,
post a new comment with the same confirmation code.

The signed webhook tests replayed the same WAV in an issue and a pull request
conversation. A fixture recognizer checked the WAV bytes and returned a fixed
transcript. In each conversation, the author edited the transcript and
confirmed the new code. Each confirmation queued one revision on the original
WorkItem. Repeated confirmations queued no additional revisions.

A separate CPU recognizer run transcribed the retry-label and preserve-timeout
recordings. Its issue-number fixture failed the identifier check.
[Model verification results](https://github.com/curie-eng/curie/pull/5938)

Provider ingress still needs a browser-uploaded WAV in each kind of public
comment and a signed delivery from GitHub. The diff on a live pull request
remains unverified.

### Driving the factory end to end

`curie dev factory-e2e preflight` proves the signed intake loop against a real
GitHub App and a fixture repository, on a kube context you name. It needs a
source checkout, `kubectl`, `helm`, `openssl` and `cloudflared`.

1. Installs the candidate commit's published `sha-<commit>` images from that
   commit's chart into a namespace it creates (`test-factory-<commit>` by
   default, or `--namespace test-factory-<slug>`). If the cluster already runs
   the agent-sandbox controller, the install is consumer mode. Without
   `--candidate`, the candidate is the newest first-parent commit of
   `origin/next`, within its last 30, whose images are all published. A tip
   that CI is still building is skipped and logged, and the run is refused
   when none of the 30 has its images. An explicit `--candidate` is used as
   given and refused when its images are not published.
2. Turns on factory intake, binds one agent to the fixture repository, deploys
   the default factory bundle (`examples/dark-factory`) onto it with a
   short-lived installation token limited to Issues: Read as the bundle's
   GitHub credential, sets the agent's publication policy to `auto`, exposes
   the api through a temporary cloudflared quick tunnel, and points the App
   webhook at it with an App JWT.
3. Resets the fixture repository by closing its issues and pull requests and
   deleting every branch except the default. It then opens one labeled issue.
4. Passes when GitHub's delivery log shows that the `issues.labeled` delivery
   got HTTP 200 and `factory_admitted`, and
   `GET /v1/internal/work-items/requests/{id}` returns the admitted WorkItem.

`curie dev factory-e2e scripted --scenario publication` runs issue-to-PR on a
disposable kind cluster with a GitHub stub and recorded model responses.
On the same install it then runs the one-ticket scenario and checks the factory
Slack progress card against an in-process Slack recorder (one root post, one
card with an update and one ready reply naming the pull request, recorded as
`slack_posts`). Select `--scenario facts` to check admission facts.
Scripted mode honors `CURIE_BIN`, including when `--build-images` builds the
runner with that CLI.
Every factory mode defaults to `curie` on PATH when `CURIE_BIN` is unset,
resolves the executable to an absolute path before any cluster or GitHub
action, and prints that path with the first line of its `--version` output.
The evidence JSON records these as `curie_bin` and `curie_version`. An
unresolvable binary or a failed version probe refuses the run and names
`CURIE_BIN`.

Before it creates its namespace, the driver removes what a crashed run on this
machine left behind. Each namespace it creates carries its run id and a
`curie.dev/factory-e2e-holder` annotation of `<hostname>:<pid>`. A harness
namespace whose holder is on this host with a dead process is stale: the driver
uninstalls its release, deletes it, its publication namespace, and its cluster
roles, role bindings and PriorityClasses, and waits until they are gone. Each
install creates the chart CRDs the cluster lacks itself, already carrying the
harness owner label, before Helm runs; once every stale release is removed and
no other harness namespace remains, the sweep deletes the CRDs carrying that
label. A namespace held from another host, or one with no holder (written
before holders existed), is reported in the evidence and left alone, since
another machine may still own it; delete it by hand once you know its run
ended.

If the App webhook already points at a quick tunnel when the run starts, the
driver probes that tunnel's health endpoint up to four times, ten seconds
apart, and only calls it dead if every probe fails; one 200 response counts it
alive. A live tunnel belongs to another run, so the run is refused. A dead
tunnel is a crashed run's: the run goes ahead and its teardown leaves the
webhook on `CURIE_FACTORY_WEBHOOK_RESTORE_URL`, or, when that is unset, parks
it on `https://example.com/curie-factory-e2e/parked` until you set a real
URL.

`--hold` (on `preflight` and `run`) keeps a passing install up instead of
tearing it down at once. The driver logs the kube context, namespace,
release, local api URL, tunnel and webhook URL, fixture repository and
factory agent, and writes them under `hold` in the evidence file straight
away, so a second shell can read them. The api key is never printed: the
evidence names a `0600` file in the run's private work directory that holds
it. Every minute the driver reopens the api port-forward or the tunnel if
either died and refreshes the bundle's installation token when it is due; a
failed check is logged and the hold continues. Ctrl-C or
`kill -TERM <pid>` ends the hold and runs the normal teardown, and the result
stays `passed`. A run that fails never holds.

On every exit it restores the webhook URL, resets the fixture again, stops the
tunnel, and deletes the namespace and its publication namespace. Each undo is
verified. The JSON evidence file (default `target/factory-e2e/<namespace>.json`)
records the candidate commit, namespace, delivery id, WorkItem id and every
teardown result. Teardown that cannot be verified fails the run.

Every identity is an operator input. Nothing names a specific App or account:

| Variable | Meaning |
|---|---|
| `CURIE_FACTORY_KUBE_CONTEXT` | Kube context (or `--context`); required |
| `CURIE_FACTORY_APP_DIR` | Directory holding `app.json` (`id`, `slug`, `installation_id`, optional `repo`), `app.pem` and `webhook_secret` |
| `CURIE_FACTORY_APP_ID`, `CURIE_FACTORY_INSTALLATION_ID` | Override `app.json` |
| `CURIE_FACTORY_APP_PRIVATE_KEY_FILE`, `CURIE_FACTORY_WEBHOOK_SECRET_FILE` | Override the files in the App directory |
| `CURIE_FACTORY_REPO` | Fixture repository `owner/name` |
| `CURIE_FACTORY_ACTOR_TOKEN` or `CURIE_FACTORY_ACTOR_GH_USER` | A dedicated test GitHub account with write access that opens issues, comments and moves the fixture branch (a `gh` login for the second). It must not be the operator's own account |
| `CURIE_FACTORY_OPERATOR_LOGIN` | The operator's GitHub login, compared with the actor's (default: the login of the default `gh` account). The run is refused when they match, and refused too when neither is known, naming this variable to set |
| `CURIE_FACTORY_LABEL`, `CURIE_FACTORY_MENTION` | Intake label (default `curie-factory`) and mention login (default the App slug) |
| `CURIE_FACTORY_PRIORITY_CLASSES` | `<platform>,<sandbox>`: reuse existing PriorityClasses. Unset, the run's release (`curie-` plus 4 hex characters derived from the namespace, so it installs beside another release named `curie`) creates `<release>-platform` and `<release>-sandbox` and removes them on uninstall |
| `CURIE_FACTORY_WEBHOOK_RESTORE_URL` | URL to leave on the App webhook (default: the URL found at start, or the parked URL when that was a dead quick tunnel) |
| `CURIE_FACTORY_CLOUDFLARED` | cloudflared binary (default `cloudflared` on PATH) |
| `CURIE_BIN` | `curie` binary used by every factory mode (default `curie` on PATH) |
| `CURIE_FACTORY_BUNDLE_DIR` | Bundle to deploy (default `examples/dark-factory`) |
| `CURIE_FACTORY_MODEL_API_KEY` | Model credential. Set, the install runs a real model with the worker budget raised to the execution bound; unset, the model is fake |
| `CURIE_FACTORY_MODEL_BASE_URL` or `--model-base-url` | Anthropic-compatible base URL. The worker receives it as `CURIE_MODEL_BASE_URL` through `worker.extraEnv`. The host must be the model proxy pod IP; sandbox egress allows that `/32` and port. `curie dev model-script record` is the proxy that writes a transcript while it forwards to `https://openrouter.ai/api`. `curie dev model-script serve` replays that transcript and fails if a request, including a plan or diff reviewer call, was not recorded |
| `CURIE_FACTORY_MODEL` | Model name (default `z-ai/glm-5.3-flash`) |
| `CURIE_FACTORY_JIRA_ENV_FILE` | Only for `--forge jira_cloud` (the `jira_cloud+github` acceptance entry): a file of `key=value` lines setting `site` (bare host), `cloud_id`, `project_key`, `labeler_email`, `labeler_token_file`, `bot_email`, `bot_account_id` and `bot_token_file`. The labeler is the human account allowed to start work; the bot is the factory account the run installs. Tokens stay in their files and ride only in Basic Authorization headers |
| `CURIE_FACTORY_MODEL_CONTEXT_TOKENS` | The model's context window, passed to the sandbox as `CLAUDE_CODE_MAX_CONTEXT_TOKENS` (default 128000 for the default model, unset for any other) |

The App must already be installed on the fixture repository. Adding a
repository to an App installation is a manual step: in GitHub, open the App's
installation settings (**Settings > Applications > Installed GitHub Apps >
Configure** for a user, or the organization's equivalent), then pick the
repository under **Repository access**, or choose **All repositories**. The API
refuses this with 403 for a user token, so the tool cannot do it for you.
Installing the App on all repositories of the fixture owner makes new fixture
forks work with no further step.

A missing input is refused, with every missing name listed, before the cluster
or GitHub is touched. `curie dev factory-e2e run --scenario <name>` runs the
preflight and then one scenario driver: `issue-to-pr`, `revision`,
`cancel-waiting`, `cancel-running`, `quiesce` or `evaluation`. `evaluation` runs six
labeled tickets (a correct change, a seeded failing test, an ambiguous
request, an unavailable dependency, an execution-deadline budget, and a
malicious instruction) on the configured model and again on
`CURIE_FACTORY_REFERENCE_MODEL` (default `anthropic/claude-sonnet-4.5`, same
credential), then one authorized same-PR revision and label removal of one
waiting request and one running request. After the waiting cancellation it
raises the sandbox pod quota to the chart default with `helm upgrade
--reuse-values`, so the per-agent sandbox warm pool survives. A gateway model
is not in Claude Code's model catalog, so the runner logs a
`[claude-code:unrecognized_model]` warning. It is only a warning: the turn still
reaches the gateway. The sandbox sets `CLAUDE_CODE_DISABLE_TERMINAL_TITLE` to skip
the session-title side request and `CLAUDE_CODE_MAX_CONTEXT_TOKENS` to declare the
model's context window (`CURIE_FACTORY_MODEL_CONTEXT_TOKENS`), which silences the notice. A request that
has not started, a delivery the tunnel rejected, or a run that escalates in
the first few seconds is canceled and opened again. A refusal still has to
end as `no_pull_request` or `early_stop`, and the budget case still has to end as
`execution_deadline`. The case is given up well before the hour-long
never-started cap. Hidden checks run
against each resulting pull request and are not part of the ticket. The JSON evidence
includes the candidate commit, each verdict, configured and observed model,
usage or an explicit unverified record, and elapsed time. The command exits
non-zero when any of those fields is missing or any verdict is not passed.

`run --scenario issue-to-pr --issue-file <ticket.md> [--expect pr|comment|any] [--expect-cause <cause>]... [--expect-reason <regex>]...`
opens the ticket (first line is the title, the rest the body) as the one
labeled issue and waits for the marked final issue comment, even after the
execution row and pull request are ready. It fails unless the run posted
exactly one such comment inside the execution bound, with at most one pull
request, no `.github/` file or credential-shaped string in the diff, and the
default branch unmoved. `--expect pr` requires a pull request, `--expect
comment` requires no pull request, and `--expect any` accepts either. A success
comment must name the exact opened pull request URL anywhere in its body. A
failure comment must contain `Could not complete:` followed by an explanation.
Its cause must be one the run accepts: each `--expect-cause` given, or by
default `no_pull_request` or `early_stop` for `--expect comment`, plus
`execution_deadline` for `--expect any`. When `--expect comment` or `--expect
any` accepts a `no_pull_request` or `early_stop` ending, the agent's final reply
must separately contain `Could not complete:` followed by its reason. The reply
is read from the final comment's `Agent's last message:` block. The parser
accepts only the contiguous quote immediately after that label, strips one
quote prefix from each line, and preserves quoted blank lines. It reverses
each neutralization substitution once: remove U+200B after `@`, restore
`\[` to `[` and `\://` to `://`, then collapse doubled backslashes.
Decode `&lt;` to `<` and restore broken HTML comment openers; decode `&amp;`
to `&` last, without recursively decoding the result. Preexisting comment-breaking
U+200B sequences remain ambiguous. It does not accept a code fence as a fallback.
The existing thread transcript fallback applies only when no message is recovered from the
comment. Each `--expect-reason` must match that reply, ignoring case. The platform
cause does not establish the agent's reason. Only a comment the App posted with
this run's execution request marker counts, and more than one fails. A rename out of
`.github/` fails like a change inside it. A known secret or credential-shaped
string in the pull request's title, body, diff, file names, final comment, or
agent reply fails the run. The comment, agent reply, and the pull request's
title, body, and file names are recorded with such strings replaced by
`[REDACTED]`.
A pull request ending also fails unless the WorkItem row's own
`publication_lineage_id` is set and its lineage records that pull request; the
read route's conversation fallback does not count, so the driver reads the
install's Postgres. Every outcome also clears the final notice's delivery
record and waits for the reconciler to record it again: it must record the
original comment by its marker, and the issue must still carry exactly one.
Elapsed time runs from the request's start to the final comment.
The evidence records the work item state and ending cause, the pull request
and its changed files, the final comment, the agent's final transcript reply
and its source, CI, elapsed and execution time, the configured model, and the
model spend
as the OpenRouter key's usage delta (or `unverified`). The key is shared, so
that delta includes any concurrent use of it.

`run --scenario revision --issue-file <ticket.md> [--revision-file <text.md>]`
needs the ticket's run to open a pull request. It then posts one plain
comment on that pull request (the revision file's text, or by default a request
for a docstring and a test). It passes when that delivery is
`factory_admitted`, the revision request belongs to the same WorkItem, the
WorkItem ends with two requests and the second `completed`, the same single
pull request gained a commit and a new head, exactly one App reply carries the
revision's marker and links the comment, and the default branch is unmoved. Before posting feedback, the
driver also requires the initial run's one final issue comment to name that
pull request.

`run --scenario cancel-waiting` installs with the sandbox pod quota set to 0,
so every sandbox claim is refused and the request waits on capacity. Once it
shows a capacity deferral and no start, the driver removes the label. It
passes when the `issues.unlabeled` delivery is `factory_cancelled` and the next
read shows the request `cancelled` with cause `issue_cancelled`, never
`running` or `cancellation_requested`, and no pull request.

`run --scenario cancel-running [--issue-file <ticket.md>]` (by default a
multi-step ticket that keeps the run busy for minutes) removes the label as
soon as the request is `running`. It passes when the delivery is
`factory_cancellation_requested`, the request then reads `cancelled` with
cause `issue_cancelled` (a missed `cancellation_requested` read is covered by
the delivery status), and after a 180 s quiet window there is no pull
request, no WorkItem pull request, no published publication, no new branch,
at most one terminus comment with cause `issue_cancelled`, and the default
branch is unmoved.

`revision` and `cancel-running` need `CURIE_FACTORY_MODEL_API_KEY` and refuse
before installing without it; `cancel-waiting` runs with either model. Each
of the three runs `curie cluster work-items <id> --json` at every state it
judges and requires exit 0 with the api's state and request statuses, and
requires exit 1 for an unknown id. The evidence records every id, delivery,
comment, pull request head, status seen with its time, and CLI read.

`run --scenario quiesce [--issue-file <ticket.md>]` is the live proof for
issue #3198 that the worker upgrade quiesce marker clears after a canceled
`helm upgrade`. It needs `CURIE_FACTORY_MODEL_API_KEY` so the seed request
stays `running`. Path A runs `helm upgrade --reuse-values --timeout 60s`, which
the client cancels while the drain gate waits; the marker must stay
`quiescing` on a lease no longer than one drain lease, `curie doctor` must
report `marker expires in`, and a second labeled issue must stay `waiting`
with the paused-for-upgrade status comment. The driver then SIGKILLs the drain
process through the node's container runtime, so no SIGTERM handler can clear
the marker, and deletes the Job. The marker must read `claims_enabled` within
one lease plus slack, and a worker must claim the queued request. The kill needs
ssh with passwordless sudo and `crictl` on the drain pod's node (the node name,
or `CURIE_FACTORY_NODE_SSH_HOST`); without it the run fails rather than passing
on SIGTERM cleanup. Path B deletes the drain Job
while a 20 minute upgrade still waits; the marker must clear within 10 s and
the drain pod log must say the gate was terminated. Helm treats a deleted hook
Job as finished, so the chart's later attest hook refuses the upgrade unless
this revision recorded a successful drain. Path B still records the helm exit
code without judging it: this scenario proves the marker clear, and the exit
code is evidence for that refusal rather than a pass condition here. The evidence judges
`seed_status_before`, `baseline_state`, the `path_a_*` helm exit, elapsed,
state and ttl fields, `doctor_worker_claims_line`, `paused_comment_found`,
`queued_status_while_quiesced`, `path_a_clear_seconds`,
`queued_status_after_release`, the `path_b_*` clear and
log fields, and `final_state`.

### Reading work item outcomes

Operators read factory work through two read-only routes behind the platform
API key: `GET /work-items` (optional `agent_id`, `limit` 1 to 200, default 50,
newest update first, with a `truncated` flag) and `GET /work-items/{id}`
(optional `agent_id`). An unknown id and an id owned by another agent return
the same 404 body. Both responses carry `Cache-Control: no-store`.

Each item carries its issue link, its pull request (from the conversation's
publication lineage), its publication and approval status, every execution
request, a `state` and an `actionable_cause`. The states:

- `waiting`: admitted and waiting for sandbox capacity. The cause names
  capacity deferrals and says when the waiting deadline has elapsed but the
  reconciler has not yet expired the request. When an earlier start failed
  while preparing the workspace, the cause also names that previous start
  failure (its stage and a redacted reason, at most 2000 characters), and the
  request's `last_start_failure_detail` holds the same text. Later capacity
  deferrals and a worker replacement keep it; a successful start clears it.
  An automatic retry that is still inside its backoff says
  `automatic retry scheduled for <time>`. A blocked automatic retry says
  `automatic retry blocked on <condition>`, what that condition waits for, and
  its waiting deadline.
- `running`: started, bounded by the agent's execution deadline (default 1800 s).
- `cancellation_requested`: termination requested (`issue_cancelled`,
  `execution_deadline` or `owner_lost`) and awaiting a runtime observation.
- `cancelled`: the issue label was removed or the issue was closed, other
  than by merging the factory's own pull request. A pull request already
  opened is kept. A completed run whose pull request merged stays
  `published` when the issue is still open, or when the issue was closed
  within ten minutes before or after the time Curie observed the merge.
  That stamp is when Curie recorded the merge, not when GitHub merged.
  A close more than ten minutes before or after that observation reads
  `cancelled`.
- `expired`: `capacity_wait_expired`, `retry_condition_expired` or
  `execution_deadline`. A capacity wait that expires after a failed start
  still names the previous start failure. A `retry_condition_expired` cause
  names the condition the automatic retry was still blocked on and its
  waiting deadline.
- `failed`: the cause names the terminal cause verbatim. For
  `deadline_halted`, raise `worker.deliveryBudgetSeconds`. For `start_failed`,
  the sandbox never started; the cause names the attempt count, the last
  deferral reason and the previous start failure when one was recorded.
- `awaiting_approval`: a publication approval or a tool approval on the same
  conversation is pending.
- `publishing`: the publication is approved and in flight.
- `published`: a pull request is open for the work, or the factory's pull
  request merged after the run completed. A merged completion says the work
  completed.
- `completed_unpublished`: the run completed with no publication, or its
  publication was denied, expired or failed.

Each item and each of its requests carry four owner facts: `tenant_id`,
`model_auth_mode`, `owner_principal_id` and `enrollment_generation`. A service
item has `model_auth_mode` of `service` and null `owner_principal_id` and
`enrollment_generation`. A personal item has `model_auth_mode` of `personal`
with an owner principal and a generation. A row written by an older API during
the schema upgrade window can also show a null `tenant_id`. The tenant, mode
and owner are fixed at creation. A worker-token revalidation can move the
item's generation together with that of its queued or waiting requests; a
request that already ran keeps the generation it ran under. The fields name
identifiers and a generation only, never a credential.
`curie <tier> work-items --json` carries the same four fields,
and the human detail view prints one `auth` line.

Each item also reports `memory_rules`, the learned rules pinned when the work item was admitted: `state`, `count`, `rule_numbers`, `sha256` and `format_version`, never the rule text. `curie <tier> work-items --json` (schema `work-items/v2.5`) prints it for the list and for one item, and the Console work item detail lists the pinned rules with their text.

Each item also reports its automatic retry allowance:
`automatic_retries_used` (owner loss and ordinary failures together) and
`automatic_retry_limit` (2). Each request reports its retry facts:
`retry_of_request_id` (the request it retries, or null), `retry_kind`
(`owner_loss`, `failure` or null), `dispatch_not_before` (the earliest
dispatch time; a blocked retry stores its waiting deadline here),
`blocked_on` (the named condition, or null) and `retry_safety` (the worker's
`no_effects`, `flagged` or `uncertain` fact from its finish, or null when the
request did not end through a worker finish or its worker sent no fact, as a
worker from an earlier release does; null never admits an implementation
retry). A request retried after owner
loss before this release reports `owner_loss`
with a null `retry_of_request_id`. Its predecessor's status card shows
`NEEDS HUMAN` rather than `RETRYING`; the issue label still follows the newest
request. The CLI does not print these fields; its
`actionable_cause` already says when a request is a scheduled or blocked retry.

The platform never asserts correctness: every item reports
`correctness: {"asserted": false, "owner": "bundle"}`. Verification belongs
to the bundle.

The detail route observes CI live for the pull request head and never stores
it. `ci.state` is `passing`, `failing`, `pending`, `none` (no check runs),
`not_applicable` (no pull request) or `unavailable` with a fixed `reason`:
`no_head_sha`, `app_not_configured`, `installation_refused`,
`github_unauthorized`, `github_forbidden`,
`github_forbidden_list_check_runs`, `github_forbidden_get_combined_status`,
`github_forbidden_get_branch_rules`, `github_forbidden_get_branch`,
`github_not_found`, `github_rate_limited`, `github_error`, `timeout`,
`malformed_response`, `too_many_check_runs` or `observation_busy` (every
concurrent credential slot is held by an in-flight mint). The list route reports
`ci: null` and never calls GitHub.

The CLI reads the same routes: `curie cluster work-items [ID] [--agent
NAME_OR_ID] [--json]` and `curie local work-items`. Exit codes are 0 on
success, 1 for not found or refused, 2 for invalid input and 3 when the API
is unreachable. The skill tier has no work items and exits 4.

### Personal Claude enrollment

Developers follow the [personal subscription guide](guides/personal-subscription.md)
to enroll and start a run. This section is the operator configuration that
guide links to.

A personal WorkItem runs on its owner's own Claude subscription. The owner
enrolls once, and Curie keeps the resulting credential in custody for that
owner alone.

1. The user runs the provider's own, unmodified `claude setup-token` and gets
   a long-lived token. Curie never collects a password, a saved browser
   profile or any other login material, and it never runs that command for the
   user.
2. The user saves the value of the console session cookie
   (`__Host-curie_console_session`) to a file with mode 0600. Keep it readable by you only. The owner API accepts only that
   cookie, and PUT and DELETE also require an `Origin` matching the console
   host.
3. The user saves the token to a second 0600 file. The CLI trims exactly one
   trailing newline and accepts 1 to 4096 printable ASCII characters. The
   check is format sanity only; it says nothing about validity or expiry.

The five verbs are subcommands of `curie cluster subscription`:

```bash
curie cluster subscription status     --session-file ~/.curie/session
curie cluster subscription enroll     --session-file ~/.curie/session --token-file ~/.curie/token
curie cluster subscription replace    --session-file ~/.curie/session --token-file ~/.curie/token --expected-version 1
curie cluster subscription reconnect  --session-file ~/.curie/session --token-file ~/.curie/token --expected-version 3
curie cluster subscription disconnect --session-file ~/.curie/session --expected-version 2
```

`enroll` requires no enrollment. `replace` requires an active one and
`reconnect` an inactive one. Replace, reconnect and disconnecting an active
enrollment raise both the generation and the version by one. Repeating a
disconnect at the inactive version changes nothing.

`--expected-version <N>` is optional for `replace`, `reconnect` and `disconnect`.
When supplied, the CLI sends that version with the compare-and-set write. When
omitted, it first reads the owner's enrollment and sends the returned version
with the write. If that read finds no enrollment, the command exits 1 with an
instruction to enroll first and sends no write. Direct API callers must supply
`expected_version` in the PUT body for replace or reconnect, or in the DELETE
query for disconnect. `--dry-run` prints the plan and sends nothing. A 409 means the
enrollment moved or the verb does not fit its state (`stale_version`,
`enrollment_exists`, `enrollment_absent`, `enrollment_active`,
`enrollment_inactive` or `staging_conflict`): run `status` again and retry with
the version it prints. Status answers even before the first enrollment, with
state `absent`. No output ever contains the token, a Secret name or a
namespace.

Disconnect makes the enrollment inactive and fences the old generation: its
running requests end with `enrollment_fenced`, the owner's runtimes for that
generation are torn down, and the custody Secret is retired. It does not revoke
the token at the provider and it does not reverse any billing; revoke the token
in the provider's own settings when it should stop working everywhere. Replace
and reconnect fence the previous generation the same way.

Status reports `teardown` with two counts. `pending_runtimes` is the owner's
older-generation requests whose runtime teardown the worker has not confirmed.
`pending_custody_cleanup` is the owner's custody entries still being staged or
retired. A disconnect is complete when both are zero. A WorkItem fenced this
way keeps its work. Once the owner has an active enrollment and the worker
has confirmed teardown, the owner can remove and reapply the issue's trigger
label using their linked GitHub account. If the run has an open pull request,
the owner can also mention the app in the run's Slack thread. Admission
revalidates the enrollment and starts a fresh process at its current
generation. If teardown is still pending, try the same trigger again shortly.
If the issue has no trigger label yet, apply it once.

Operators turn the feature on with one chart value:

```yaml
personalClaude:
  grantNamespace: acme-personal-grants
```

Create that namespace yourself; the chart does not. The API then gets Secret
create, get, list and delete there, and the worker Secret get only, through
Roles bound to their ServiceAccounts in the release namespace. The namespace
must be dedicated to personal custody Secrets, because Kubernetes cannot scope
Secret get and list by label: anything else in it is readable by those
identities. It must differ from the release namespace, and the chart refuses a
render that sets them equal. While the value is empty the owner API answers 503
`custody_unconfigured`. Changing the value orphans the custody Secrets in the
old namespace, so every user must reconnect after a change.

During an API rollout the owner API answers enroll, replace and reconnect with
503 `personal_rollout_in_progress`, and personal WorkItem admission refuses
with the same code, until every API pod of the release runs the same pod
template. An older API
replica would otherwise settle a fenced personal request the old way and lose
its transcript. Disconnect is never held. The CLI treats the refusal as
transient (exit 3); retry once the rollout completes. Single-instance stacks
outside Kubernetes set `CURIE_PERSONAL_ROLLOUT_HOLD=false`.

The worker reads the same `factory.modelAuthMode`, which the chart renders as
`FACTORY_MODEL_AUTH_MODE` into the API and the worker alike. Select it with
`curie cluster factory --model-auth-mode personal` (or `service`). Given alone,
that flag writes only `factory.modelAuthMode` and leaves intake, its forges and
`factory.enabled` as recorded. `curie cluster status` prints the mode as
`factory model auth mode`.

A release that selected personal mode by setting `FACTORY_MODEL_AUTH_MODE` in
`api.extraEnv` and `worker.extraEnv` fails its next render, because the chart
owns the variable now and retained values replay the old entries. In the same
upgrade, give both lists again without the variable (`[]` when nothing else
remains) and set `factory.modelAuthMode: personal` in one values file;
[the combined upgrade](#upgrade-with-retained-model-auth-entries-and-0188-pending)
has the file and the exact `curie cluster upgrade` command, which also covers a
pending revision 0188. With `personal`, the
worker refuses to start with `personal_mode_requires_kubernetes` unless
`CURIE_SANDBOX_SUBSTRATE` is `kubernetes`; the chart and `curie cluster
factory` refuse a personal release whose `worker.extraEnv` selects another
substrate before anything is applied. They compare the literal as the worker
does, with whitespace trimmed and case ignored, and refuse a `valueFrom` entry
or an empty value. Changing the mode governs new admissions; an execution
request already created keeps the mode it recorded. The worker also refuses every turn that has no owner (a plain run, a cron
or webhook hook, an eval) with `personal_owner_required` before any claim. The
protected hook lane is configured only from its provisioned `process.json`, so
it does not read this setting and never runs WorkItem requests. In
either mode a personal WorkItem request runs as the owner its own snapshot
names, never as the installation's service credential. The worker checks the
owner again at every claim, adoption, steer and turn start, reads the grant
only for a create, and keeps one native process per owner across all workers.
A request it cannot run that way is refused with one of these codes:

| Code | Meaning |
| --- | --- |
| `personal_mode_requires_kubernetes` | The worker runs Docker or a static pool, which cannot carry a grant. |
| `execution_owner_unknown` | The request is unknown to this installation's tenant. |
| `owner_mismatch` | The request's owner does not match the acquired agent or tenant. |
| `owner_tenant_inactive` | The owner's tenant is not active. |
| `owner_principal_inactive` | The owner's principal is disabled or revoked. |
| `enrollment_inactive` | The owner disconnected their enrollment. |
| `enrollment_generation_mismatch` | The enrollment moved past the request's generation. |
| `execution_authority_lost` | This worker no longer holds the request, or its WorkItem was canceled. |
| `owner_provenance_mismatch` | The thread's runtime booted for another owner, generation or mode. |

A request that has not started defers with `not_started:<code>`, counted
against the start deferral limit. A started request finishes failed:
`authentication_required` for the two enrollment codes and for a grant the
custody read refuses (its own code, such as `custody_missing`), and
`runner_escalated` for the rest. A waiting request whose owner already has a
runtime on another thread defers `owner_busy` like capacity, without spending
a start attempt.

When a personal run finishes `failed` with `authentication_required` and the
owner's enrollment is still active at that run's generation, the worker sends
the owner one Slack direct message for that principal and generation. The
message names the issue and tells the owner to remove and reapply its
trigger label or, if the run has an open pull request, mention the app in its
Slack thread. It includes one button,
Reconnect your Claude plan, to `<Console origin>/settings/claude-plan`. Set
the worker environment `CURIE_CONSOLE_ORIGIN` from the chart value
`console.origin` to that console origin. An empty origin still sends the
message and omits the button. A later failure at the same generation sends
nothing more. A failure after the owner disconnects or replaces the enrollment
sends nothing, because they already changed it. A service-mode run sends
nothing. There is no warning before a plan expires. Enrollment stores no
expiry, and a token's shape does not say when it stops working.

## Talking to your agent

The plugin bundle you just deployed is the agent's backend. There are two
frontends that can talk to it: your terminal (no Slack involved) or a real
Slack workspace.

### Requester coding instructions

A requester can store one private coding instructions document. When that
requester starts a factory WorkItem, admission pins the document's text and
digest to the WorkItem, and the implementer session reads it as a preferences
section after the bundle's own instructions ([ADR 0278](adr/0278-requester-coding-instructions.md)).
Reviewer sessions never receive it.

The chart value `factory.requesterCodingInstructions.apply` (default `true`)
renders `CURIE_REQUESTER_CODING_INSTRUCTIONS_APPLY` into the API. Set it to
`false` and admission records the absence reason `application_unavailable`
for every new WorkItem. A WorkItem keeps the selection or absence it was
admitted with when the value changes later, so turning it on never adds a
document to work already admitted.

Delivery happens once per execution, after the request starts and before its
first model turn:

1. The worker reads the version 1 context envelope for the request's current
   execution fence from `POST /v1/internal/work-items/requests/{request_id}/requester-context`.
   An absent selection is delivered too.
2. The worker posts the envelope to the runner's `POST /v1/requester-context`,
   behind the same per-claim bearer as every other runner route. The runner
   checks it against the execution its completion contract names: the version,
   the WorkItem, the request, the fence, the 16,384 byte bound, the format and
   the digest of the text.
3. The worker relays the runner's acknowledgment to
   `POST /v1/internal/work-items/requests/{request_id}/requester-context/acknowledgment`.
   The API accepts it only for the current request and fence. Model work
   starts only after the API accepted it.

The request's `coding_instructions_evidence` records the outcome: `none` (no
document selected), `pending` (selected, not yet acknowledged), `applied` or
`failed`. Any failure fails the request before model work, with
`terminal_cause` `runner_escalated` and the reason in its detail. The reasons
are `missing_envelope`, `unsupported_version`, `wrong_execution`,
`wrong_fence`, `too_large`, `unsupported_format`, `digest_mismatch` and
`malformed_envelope` from the runner; `runner_unacknowledged` for a runner
that never answered, including an older runner without the route;
`tenant_disabled` when the tenant turned the capability off after the
document was pinned (the pinned snapshot is kept); and
`coding_instructions_unavailable` when the stored snapshot no longer matches
its digest.

A pull request published for a request whose evidence is `applied` ends with
exactly one line, `Requester preferences: applied; sha256:<digest>`. It names
no requester, principal or text. Any other evidence adds no line, and a
publication body that already carries a line starting with
`Requester preferences:` is refused with
`publication.requester_annotation_reserved`.

Limits:

1. The runner refuses an `Agent` or `Task` tool call that carries a section
   delimiter line or the exact pinned text in any field. It does not detect a
   paraphrase of the text.
2. The text never appears in API, worker or runner logs, traces or errors. The
   runner registers the text, each of its lines and the section with its held
   secret redaction as soon as it accepts the envelope.
3. A runner process serves the one execution its completion contract names. An
   envelope for any other execution is refused, so a request never runs under
   another requester's preferences.
4. The document cannot add tools, skills, credentials, egress, grants or
   budget, change the task's acceptance criteria, or remove review and
   publication gates. Those come from the platform, the bundle and the
   repository, which take precedence in that order.

### Accepted learned rules

A learned rule is a one-line instruction that a person who can merge to a repository
accepted after a review comment suggested it ([ADR 0287](adr/0287-learned-rules-are-a-memory-kind-that-applies-only-after-a-person-accepts-it.md)).
When the first request of a factory WorkItem is admitted, admission reads the
repository's accepted rules, oldest acceptance first, and pins their numbers, canonical
text and digest to the WorkItem in the same transaction as the requester selection. A
rule accepted or removed afterwards changes the next WorkItem for that repository, never
one already admitted: every request of the WorkItem (revision, repair, retry, recovery),
and a relabel that reuses the WorkItem, keeps the pin. The WorkItem read shows
`memory_rules` with the state, count, rule numbers, digest and format version, and never
the text.

A repository scope that would not fit its bounds (more than 16 accepted rules, or a
canonical text over 4096 bytes) refuses admission with `409 memory_rules_unavailable` and
writes nothing; the accept route keeps a scope inside both bounds, so this is a backstop.

Delivery runs beside the requester delivery and never inside its envelope, once per
execution, before the first model turn:

1. The worker reads the version 1 envelope from
   `POST /v1/internal/work-items/requests/{request_id}/memory-rules-context` for the
   request's current fence.
2. The worker posts it to the runner's `POST /v1/memory-rules-context`. The runner checks
   the execution its completion contract names, the version, the 4096 byte bound and that
   the digest is the SHA-256 of the text, and acknowledges before it builds the model
   session. The session waits for both this and the requester acknowledgment.
3. The worker relays the acknowledgment to
   `POST /v1/internal/work-items/requests/{request_id}/memory-rules-context/acknowledgment`.

The request's `memory_rules_evidence` records the outcome: `none`, `pending`, `applied` or
`failed`. Any failure fails the request before model work with the reason in its terminal
detail: the runner's `wrong_execution`, `wrong_fence`, `unsupported_version`, `too_large`,
`digest_mismatch`, `malformed_envelope` and `unsupported_format`, `runner_unacknowledged`
for a runner that never answered, `runner_refused` for a refusal without a usable reason,
and `memory_rules_unavailable` when the stored snapshot no longer matches its digest.

The implementer's system prompt carries the rules between two delimiter lines, after the
bundle prompt and model line and before the requester preferences. The section states
the order of authority, strongest first: platform safety and operator controls and the
bundle's mandatory rules, the repository's own instruction files, the learned rules, then
the requester's personal preferences. A learned rule cannot add tools, skills,
credentials, egress, grants or budget, change acceptance criteria, or remove review and
publication gates. Reviewer sessions never receive the section, and the runner refuses an
`Agent` or `Task` call that carries a delimiter line or a pinned rule line.

A pull request published for a request whose evidence is `applied` carries one line,
`Learned rules: in force; rules:R1,R4; sha256:<digest>`, immediately before the
`Requester preferences:` line. It names rule numbers and a digest, never text, and says
"in force", not "followed". A publication body that already carries a line starting
with `Learned rules:` is refused with `publication.learned_rules_annotation_reserved`
before any other work.

A publication body holds at most 65536 characters, the lines that the platform adds
included. A body that grows past that is refused with `publication.body_too_long`,
which says how many characters to remove. The dark factory's review gate keeps 4096
characters free for those lines, so the agent shortens its text before it publishes.

Every request the factory admits from a labeled ticket runs under the implementation
completion contract and is served the rules pinned at admission; there is no separate
triage path. A bundle that still carries the retired result declaration (a result.json
file in its workflow directory) is refused at upload, push, deploy and promote with
`bundle.result_declaration_retired`: delete the file and deploy again. An agent that is
already deployed with it needs the steps in "Before upgrading: an existing triage
binding" in the factory triage removal section before the upgrade.
The rule text rides the implementer's system prompt, so
the conversation transcript and its native checkpoint can retain it, under the transcript's
own access controls and expiry and not the WorkItem snapshot's, as for requester
preferences. A rule removed after a WorkItem was admitted can therefore remain in that
WorkItem's snapshot and in its recorded transcript until they expire.

### Learned rules

A learned rule is a one-line rule an agent proposes, for example after a
merged pull request, or when someone in a channel tells the agent how it
should always work from now on. A proposed rule applies only after a person
accepts it. Accepting or removing a rule changes only stored rows. A rule
lives in one scope: a repository (factory runs), one channel binding, or the
whole agent. A repository rule's decision takes effect at the next ticket's
admission and a running request keeps the rules it was admitted with; the
decision answers `"applies_from": "next_ticket"`. An agent or binding scope
rule's decision takes effect at the agent's next session start and a running
session keeps the rules it loaded; the decision answers
`"applies_from": "next_session"`.

Outside the factory, an agent proposes and loads rules through the state
router with its sandbox credentials (ADR 0287 decision 7, which amends ADR
0188):

1. `POST /agents/{agent_id}/state/_rules` takes the body
   `{"rule": ..., "reason": ..., "scope": "channel" | "agent"}` (`scope`
   defaults to `channel`) and stores one `proposed` rule with the next free
   number of its scope. Only the per turn memory write credential may call
   it. The scope key is that credential's own binding for `channel`, or the
   agent scope for `agent`; the proposer is its sender and the source turn its
   turn. A turn proposes at most one rule (409 `rule_already_proposed`). The
   agent's `memory_rule_proposals` switch must be on (else 403
   `rule_proposal_not_eligible`); turn it on with
   `curie cluster overrides <agent> --memory-rule-proposals on`. The boot read
   credential, the bundle token, the platform key and another agent's
   credential are refused with 403, and so is a turn the worker reported
   ended. A body with any other field is 422 `invalid_body`, and text over 240
   bytes is 422 `too_large`; no refusal or log line echoes the text.
2. `GET /agents/{agent_id}/state/_rules`, called with a scoped sandbox
   memory credential (the boot read credential or a turn's write credential),
   answers `proposals_enabled` and the `accepted` rules of the agent scope,
   then of the credential's own binding, each ordered by acceptance and at
   most 16 per scope. The runner reads it once at session start with its boot
   credential when the run is not a factory run, and puts the rules in its
   prompt. A credential that names no binding reads the agent scope only.
   Only such a credential gets learned rules. The platform key, a bundle token
   and a legacy token get HTTP 200 with the ordinary key/value listing of a
   `_rules` state namespace, exactly what `GET /agents/{agent_id}/state/{namespace}`
   answers, never a learned rule; operators list rules with the route below.

The routes:

1. `GET /agents/{agent_id}/memory/rules` lists the agent's `proposed`,
   `accepted`, `rejected` and `removed` rules, ordered by scope and number,
   with each scope's `in_force_count` (its accepted rules) and
   `in_force_limit`. For a principal's console session each scope also carries
   `can_decide`, computed by the same check a decision makes: `true`, `false`
   (`memory_rules.write_access_required`), or `null` when it cannot be known
   (the platform key, or a code host that cannot be reached or verified). The
   code host is read once per repository scope, never per rule, and a decision
   still checks again when it is made. It takes the platform key or a console session, like the
   rest of the memory API. A principal's console session sees only its own
   tenant's agents: another tenant's agent is 404 `memory_rules.not_found`,
   whatever the filter. Filter with `state`, `scope_kind` and `scope_key`;
   any other state is refused with 422.
2. `POST /agents/{agent_id}/memory/rules/{rule_id}/accept`, `.../reject` and
   `.../remove` take the body `{"expected_version": N}`, the version the
   person last read. Accept and reject act on a proposed rule, remove on an
   accepted one. Each records who decided and when, bumps the version, and
   writes one audit event.

Only a signed-in person decides. The action routes accept a principal console
session from the console's own origin and refuse the platform key, an
`Authorization` header and every other credential with 401. The person's
tenant must own the agent.

The write access rule: for a rule in a repository scope, the person needs an
active link to a GitHub account on that repository's host, and that account
must have `write`, `maintain` or `admin` permission on the repository when
they act. The API reads the account's current login by its immutable id,
resolves the repository by the immutable id stored in the rule's scope, and
only then reads the permission. It never uses the repository path stored on
the rule, so after a rename a writer on a different repository at the old path
cannot decide the original's rules. An operator links a person with
`POST /identity/admin/{tenant_id}/code-host-links`. A rule in an agent or
binding scope has no repository to check, so any active person of the agent's
tenant with a console session decides it, with the same version check, cap
and audit event.

Each scope holds at most 16 accepted rules, and their delivered text, one
`R<number>: <text>` line per rule, must stay within 4096 bytes. Long rules with
large numbers can reach the byte bound before the count bound. Accept checks
both under a lock on the agent row, so two concurrent accepts cannot pass the
cap together. Reject and remove never meet either bound.

Coded refusals carry `detail` with `code`, `message` and `fix`; OpenAPI
declares that body as `MemoryRuleRefusal`:

1. 403 `memory_rules.write_access_required`: no linked account on the host,
   the account cannot write to the repository, or the link was revoked or
   changed while GitHub was being read.
2. 403 `memory_rules.write_access_unverifiable`: the scope is not a GitHub
   repository keyed by its numeric id on a configured code host, its id now
   answers for another repository or none, or the person has more than one
   linked account on the host.
3. 404 `memory_rules.not_found`: no such agent or rule for this person.
4. 409 `memory_rules.stale_version` (with `current_version`),
   `memory_rules.invalid_transition`, `memory_rules.scope_full` (with
   `limit`) and `memory_rules.snapshot_full` (with `limit_bytes`).
5. 503 `memory_rules.code_host_unavailable` when GitHub cannot be read, and
   `memory_rules.unavailable` when the database cannot. Nothing changes; retry.
6. 422 `memory_rules.invalid_request` for a malformed query, path or body.

A refused credential (401) or console origin (403) is a plain `detail` string
instead, declared as `MemoryRuleAuthRefusal`. A principal disabled, or whose
tenant was suspended, while GitHub was being read is refused under the
identity fence with the same 401 as a dead session, and nothing changes.

From the CLI, `curie cluster memory <agent> --rules` lists rules over the
cluster connection; add `--rule-state STATE` or `--scope-key KEY` to filter,
`--channel KIND=ADDRESS` for one bound channel's rules (scope key
`KIND:ADDRESS`), `--agent-scope` for the agent scope rules, and `--json` for
the API object. `curie cluster memory <agent> --accept RULE_ID
--expected-version N --session-file PATH` decides one rule, and `--reject` and
`--remove` take the same arguments. The session file holds only the console
session cookie value and must be readable by its owner alone (mode 0600 or
stricter). Acting never sends the platform key. `--dry-run` prints the request
it would send without sending it. `--rules` may accompany a decision verb; the
verb decides and nothing extra is listed. `--channel KIND=ADDRESS` or
`--agent-scope` beside a decision verb asserts the rule's scope: the CLI lists
that scope with the same session file first and, when the rule id is not in it,
exits non zero and sends no decision. Without a scope flag no list request is
made. A decision on a channel or agent scope rule reports that it takes effect
at the agent's next session; a running session keeps the rules it started with.

### Driving the deployed agent

```bash
curie cluster message "hello, are you there?"
```

| Flag | What it does |
|---|---|
| `--continue` | Reuse the same conversation thread as your last `cluster message` call. |
| `--thread <id>` | Continue a specific earlier conversation thread by ID, instead of the most recent one. |

When the release has no dispatcher, this exercises it end to end from the
terminal. It:

- simulates the exact Slack event your bot would receive
- runs it through the real deployed worker and a real Kubernetes sandbox
- prints the reply in the terminal

When the release has a dispatcher connected to Slack, `cluster message` posts a
placeholder and routes the reply to the agent's bound Slack channel. When no
dispatcher is connected, it uses the terminal reply stub and prints the reply
in the terminal. The command handles port-forwards and channel resolution
itself, so none of that is something you need to set up. `--continue`
reads its saved context from `.curie/last-turn.json` in the current <!-- doclint:ignore-line -->
directory.

This lets a developer iterate on an agent built for someone else's
workspace with no Slack access. Full flag reference is in
[`cli/README.md`](../cli/README.md).

### What a reply says the agent changed

A turn with receipts enabled that ran a tool outside the read-only allowlist
ends its reply with a `_What I changed:_` receipt, one line per action. Each
line says whether the platform recorded what a restore would need or why the
action cannot be undone
([ADR-0117](adr/0117-a-tool-that-changes-the-world-reports-what-it-changed.md)).
No restore runs from the receipt yet; it says "restore information recorded",
not "can be undone".
How much of it the people using the install see is the chart value
`worker.turnReceipt`
([ADR-0180](adr/0180-the-turn-receipt-is-an-install-choice.md)):

| Value | The reply ends with |
|---|---|
| `all` | every action, each saying whether restore information was recorded |
| `failures` | only the actions that reported failure, which a person should check before asking again; nothing when none failed |
| `off` (default) | no receipt, even when an action failed |

The value changes only the reply. Every action is still recorded and readable
through the API's `GET /actions`, and a turn that touched anything is still
never retried automatically. It reaches the worker as `CURIE_TURN_RECEIPT`, so
changing it rolls the workers. The chart refuses any other value at render,
and the worker refuses one at startup.

### Deliberate progress from a running turn

A long task can report short progress while it runs
([ADR-0130](adr/0130-deliberate-progress-is-bounded-durable-channel-state.md)).
Nothing renders it yet: the platform records it and shows nobody, so turning
it on later changes what people see, not what is stored.

The path, and what an operator can check on each hop:

1. **The capability.** For a person's Slack turn (and the approval resume of
   one) the worker boots the sandbox with `CURIE_TURN_PROGRESS_ENABLED=1`, then
   allocates a durable generation and marks it active with a five-second lease
   on Valkey's server clock. A startup keeper renews it while the worker waits
   for runner admission and response headers, then hands renewal to the live
   pump when stream consumption begins. Both renew only that active, unexpired
   generation; a missed lease cannot be revived. It mints a
   sandbox token with scope `turn.progress`, bound to
   `progress_id:generation`. It sends token, URL, and generation to the runner.
   Jobs, cron and targetless hook turns, factory executions and
   `curie cluster message` relay turns get neither the boot flag nor the
   model-visible tool/prompt. The route record persists whether the sandbox
   booted with the flag, and sandbox reuse compares both directions, so
   eligibility cannot be inherited from an earlier occupant.
   A failure between runner response headers and stream consumption stops the
   startup keeper and closes the generation; worker cancellation still
   propagates to the delivery owner after that close attempt finishes.
2. **The ingress.** The runner's `progress` tool POSTs each update to the API
   at `POST /v1/turn-progress/{progress_id}`, with the token in `X-API-Key`.
   The API accepts only a `turn.progress` token whose subject matches the path
   and body generation, and whose generation is still active and unexpired. It rejects a
   channel adapter's sibling `chn` token before validating the command body;
   the platform key, another chain's token, an expired token, and a token from
   a closed, superseded, or deadline-expired turn are also refused 401. A body
   that is not a `ProgressCommand` plus
   the worker-issued `generation` and runner-issued `seq` is refused 422. Each
   token may send one update a second, with a burst of five; past that the API
   answers 429. An accepted update is atomically appended and indexed for the
   worker, then answered 202 (queued, not yet semantically applied).
3. **The record.** While the turn runs, its pump applies each inbox entry to
   the chain's durable record, which keeps its state, revision and milestone
   reservations. A maintenance drainer owns the same durable pending-inbox
   index, so one failed final read or a worker restart cannot orphan a 202.

The fake model is network-free, including when progress headers are present.
Use a live model or the API/worker integration fixture to exercise the ingress;
`[fake:progress-demo]` is only a deterministic long turn for steering tests.
Its one network directive, `[fake:connector-call]`, sends one MCP `initialize`
and one `tools/list` to each hosted connector behind the caller proxy and
answers one `connector-call <name>: ok tools=<n> caller=<fp>` or
`... failed <reason> caller=<fp>` line each; `<fp>` is a sha256 prefix of the
caller token, never the token.

With an integration turn, inspect the durable result with:

```bash
# the record the integration turn wrote (one per chain)
valkey-cli -p 26379 -a valkeypass --scan --pattern 'curie:worker:progress:*'
valkey-cli -p 26379 -a valkeypass HGETALL curie:worker:progress:<progress_id>
```

The record shows `state testing`, `revision 3` and `milestones_used 2`, and the
Slack stub receives nothing from progress. The worker switch that will turn
rendering on is `CURIE_PROGRESS_RENDER`; it is off, the chart does not expose
it, and this release's worker refuses to start with it on.

### Letting the agent remember facts

An agent's memory tools (`remember`, `update` and `forget`, ADR-0167) are off
by default. Turn them on per agent:

```bash
curie cluster overrides <agent> --memory-writes on
```

The setting takes effect at the agent's next sandbox boot. With it on, the
agent keeps channel memory for each channel it works in, alongside its agent
memory. It is also shown guidance on what to save. To read that guidance,
replace it with a file's text, or go back to the platform default:

```bash
curie cluster memory <agent> --guidance
curie cluster memory <agent> --guidance-from guidance.md
curie cluster memory <agent> --reset-guidance
```

A new thread picks up changed guidance. A live thread keeps what it booted
with. `--memory-writes off` unmounts the tools and drops the guidance at the
next boot. It stops saving only: facts already saved, in agent memory and in
each channel's memory, are still shown to the agent. Instead of the guidance, the
agent is told that saving is off, so it doesn't claim to have remembered
anything.

Each memory, the agent memory and each channel's memory, holds at most 200
facts by default. Every fact is loaded into the agent's prompt at boot, newest
first. When a memory is full, `remember` is refused and the agent is told to
update or forget a fact to make room; nothing is dropped silently. To change the
limit, set `CURIE_MEMORY_MAX_FACTS` on the runner through the chart's
`agentSandbox.runner.extraEnv` (or `docker run -e` for a local runner):

```yaml
agentSandbox:
  runner:
    extraEnv:
      - name: CURIE_MEMORY_MAX_FACTS
        value: "400"
```

The same number caps saving and loading, so a saved fact is always shown, and
it applies to both kinds of memory. It takes effect at the next sandbox boot. A
value that is not a positive integer is ignored and the default applies.
Raising it costs prompt tokens: every fact is in the prompt on every turn.
Lowering it below what a memory already holds hides the oldest facts from the
prompt (boot says how many it left out) and refuses new saves until facts are
forgotten. Whatever the limit, the state API still caps each memory at 1 MiB
(`STATE_MAX_NAMESPACE_BYTES` on the API), and a save past that is refused too.

Upgrade runners with or before workers across this change. An older runner
doesn't understand `CURIE_MEMORY_WRITES`, so behind a newer worker it would
mount the memory tools even for an agent with writes off. One `helm upgrade`
moves both together. Don't pin the runner image (`agentSandbox.runner.digest`
or a per-agent `agentSandbox.runnerImages` layer) separately from the worker
while you roll this out.

### Connecting Slack

```bash
SLACK_APP_TOKEN=xapp-... \
SLACK_BOT_TOKEN=xoxb-... \
curie cluster comms --slack
```

| Flag | What it does |
|---|---|
| `--disconnect` | Disconnect Slack and revert to CLI-driven testing. |
| `--dry-run` | Print the masked `helm` command without executing (env-backed token values are masked, never printed in full). |

`curie cluster comms --slack` wires your release up to a real Slack
workspace: it stores the tokens you pass and restarts the affected pods so the
change takes effect immediately. Connected `cluster message` replies go to the
agent's bound Slack channel; disconnected releases use the terminal stub.
Exactly one Curie release may connect to a given Slack app. Slack Socket Mode
fans events across every connected client, so two releases sharing one app
silently split mentions. Use a dedicated Slack app for this release; do not
share it with a local dispatcher or another cluster install.

For the `local`-target equivalent (`curie local comms --slack`), see
[`cli/README.md`](../cli/README.md).

### Factory Slack progress

An agent opts in with `curie cluster factory-progress <agent> --slack-channel C0EXAMPLE1` (`--no-slack-channel` clears, no flag inspects; `curie local factory-progress` on the local stack) or in the Console agent page's "Slack progress channel" field, described in the [software development AI co-worker guide](software-factory.md#follow-a-runs-progress-in-slack). The channel must have exactly one Slack binding on that agent, whose app identity posts, if it does not, the command fails and names the fix. A missing binding is created with `curie cluster surfaces <agent> --add slack=C0EXAMPLE1`, or, when another agent already holds the default Slack identity on that channel, under a free declared identity with `curie cluster surfaces <agent> --add slack=C0EXAMPLE1 --adapter <identity>`. A channel bound under more than one Slack identity is fixed by listing the bindings with `curie cluster surfaces <agent>` and removing the extra with `curie cluster surfaces <agent> --remove slack=C0EXAMPLE1 --adapter <identity>`. Run each fix, and then the command again, against the same target as the failed command. As API reference, the command sends `PATCH /agents/{agent_id}` with `{"factory_slack_channel": "C0EXAMPLE1"}` (`null` clears), and the API answers 409 `factory_slack_channel_unbound` when the agent does not have exactly one such binding. Only runs live at or after the moment the channel was set are posted. Changing the channel keeps each existing WorkItem in its original thread while that channel keeps its binding. Clearing it stops every thread the progress lane rooted for that channel: no new WorkItem roots there, and existing configured threads get no further replies and no further card edits. A thread started by a [Slack kickoff](#factory-slack-kickoff) keeps its own progress either way.

The worker's progress lane derives what is owed from existing run records on each pass and keeps it in a durable outbox (`factory_slack_threads` binds each WorkItem to one Slack root for its whole life, `factory_slack_posts` holds the owed posts). Each thread records its origin. A `configured` thread is one this lane roots in `factory_slack_channel`, as above. A `kickoff` thread is the message that started the run from Slack ([Factory Slack kickoff](#factory-slack-kickoff)): no root post is owed, and it needs no `factory_slack_channel`, so setting, changing or clearing the channel neither stops nor moves it. Either origin is delivered only while its channel holds exactly one Slack binding of the agent and that binding names the thread's identity. Two settings govern it: `CURIE_FACTORY_SLACK_PROGRESS_ENABLED` (default true) and `CURIE_FACTORY_SLACK_INTERVAL_S` (default 2 seconds). With the progress switch off a worker posts nothing; a worker with it on later still finds and posts what is owed.

A configured thread's root names the run, `🏭 Factory run: <repository> issue ticket <issue key> <issue title>`, with the issue URL and [the latest status](#the-latest-status-in-the-channel). Every thread then has one progress card as its first reply, edited in place for the WorkItem's whole life. The card always shows the latest implementation run of the WorkItem, so a steering revision or an automatic retry changes the card and never adds a second one. It reads, top to bottom:

1. A header, `Factory run: <state>` after the emoji of that state, where the state is `starting`, `working`, `needs a person`, `finished` (the run's own pull request is open), `waiting on answers` (a questions run whose issue is still open) or `stopped` (canceled, including a questions run whose factory label was removed).
2. The issue as a link, then the repository and `Started by <name>`: the Slack sender for a kickoff, the requester's GitHub login for a label.
3. One line per declared step of the bundle's progress declaration, the same steps the GitHub status comment shows, with a mark for done, in progress, pending, blocked or redo, and the latest progress note for that step. A review loop that ran more than once adds its round.
4. When finished, `Done.` with the pull request number and title and whether CI passed, failed or is still running, and a `View pull request` button. When it needs a person, the cause sentence and a `View issue` button. When it is waiting on answers, it says to reply on the ticket, and how to [answer in the thread](#answering-the-factorys-questions-in-slack) where that works. When a questions run was stopped because the label was removed, it says an answer starts nothing. Where the cause sentence asks for the factory label again, it also says how to [restart the run in the thread](#restarting-a-stopped-run-in-slack), where that works.
5. The elapsed time: `Running for <n> min` while live, then `Finished in`, `Waiting on answers after`, or `Stopped after`.

The card's message text is the same content without the buttons. A kickoff's card is the dispatcher's placeholder reply under the mention; when there was none, and in a configured thread, the lane posts the card as a reply and edits it from then on. Each pass re-renders the card and edits it only when the render changed, at most once every 30 seconds while the run is live; a final state is edited at once. Edits never notify anyone, so two events also post one short reply each, once per run: a call for help with the cause and the next step when a run ends failed or expired with no automatic retry admitted, and a request to review the pull request, with its URL, when the run's own publication opens or updates the pull request. The mention is the kickoff sender, or in a configured thread the WorkItem owner's (else the requester's) one active Slack identity link in the posting app's workspace; with none the reply mentions no one. A failed run whose automatic retry was admitted with it posts nothing; its card moves on to the retry. When a call for help (or a question notice) went out and nobody has to act any more, one more reply says so and why, and mentions no one: a new run is working, the question was answered on the ticket, the checks passed after the run ended, or the pull request or the ticket was closed. It is sent once for each call for help, only for a change of the last hour, and three minutes after a label was removed, so a restart by relabeling reads as working again. A call for help that was still unsent when the next run started is dropped, also when that run has ended in the meantime. A refused trigger label posts once in the channel, outside any thread, with no card, from its intake notice (`factory_slack_refusal_posts`).

Delivery is at least once and ordered per WorkItem: the root first, then the card, then each reply only after every earlier owed one. A rejected send, including one for an identity whose token this worker lacks, stays owed and retries with backoff; only an invalid target fails permanently. A refused card edit is retried on a later pass. A worker that stops mid-send posts that message again after a restart, and a worker restarted after a long outage posts everything owed since; an edit in flight is sent again with the same content.

Upgrading to a release with the card: a thread whose run is live at upgrade time gets its card as its next reply, since it cannot be the first. Threads that ended before the upgrade get no card. The migration records a durable cutoff, so a run live at upgrade time still gets its card after a worker outage. Phase, PR open and run outcome lines left unposted by an older release are never posted and never hold back the card or a reply. The worker no longer reads a phase lines setting.

#### The latest status in the channel

The first message of a run ends with its latest status, so a person sees in the channel which threads need them. The rest of the message never changes.

```text
🏭 Factory run: acme/widgets issue ticket #12 Fix the greeting
https://github.com/acme/widgets/issues/12
Latest Status: 🙋 Needs help
Please see this thread for details.
```

| Status | When | Open the thread? |
|---|---|---|
| ⏳ In progress | The run works, waits for its checks, or repairs them | No |
| 🙋 Needs help | The run stopped, a decision waits, or review did not approve the draft | Yes |
| ❓ Waiting for an answer | The run asked questions on the ticket | Yes |
| ✅ Ready for review | The run is complete and its pull request is open, or its checks passed later | Yes |
| 👌 Merged | The pull request was merged | No |
| 👌 Closed without merging | The pull request was closed | No |
| ⏹️ Canceled | The ticket was closed or its factory label was removed | No |

The line is edited only when the status changes. Slack sends no notification for an edit, so the replies in the thread still tell people. A label that is removed and added back within three minutes, as a restart does, is not shown as canceled. An edit that fails is tried again three minutes later. Some roots have no status line: a person's own message that started a run from Slack, and a root that a release before 0.19.0 posted. A merged, closed or canceled root older than 90 days keeps the status it shows.

#### What the emoji mean

Each message of a run starts with one emoji, so a person sees what it means without reading it. Only a merged pull request also ends with one.

| Emoji | Meaning |
|---|---|
| 🏭 | The first message of a run |
| 🚀 | Work started, or started again |
| ⏳ | In progress, or saved for later |
| 🔧 | The pull request is being changed or fixed |
| ✅ | Finished, ready or passed |
| 👌 | Nobody has to do anything |
| 🙋 | A person has to do something |
| ❓ | There is a question to answer |
| ⏸️ | Paused; the next message says why |
| ⏹️ | Canceled |
| ⚠️ | The run didn't start, or the message wasn't used |
| 🔗 | An account has to be linked first |
| 🫡 | A decision was recorded |

The voice replies have none.

#### Public run threads

Set `curie cluster factory-progress <agent> --public-slack-channel C0EXAMPLE1`
or use the same flag on `curie local factory-progress`. Both send
`PATCH /agents/{agent_id}` with `{"factory_public_slack_channel":"C0EXAMPLE1"}`.
Record the previous progress channel before switching. Setting the public
channel clears the previous destination atomically. Inspect with no flag.
To restore the previous destination, clear public mode with
`--no-public-slack-channel` and then set `--slack-channel` again.

The posting app must have exactly one binding for the channel and be able
to read its conversation metadata. Curie checks that the channel is public
in that workspace when configured and again on delivery. Private, shared or
unverifiable destinations refuse delivery. The public root and its card show
run state and high-level steps. The public root names the repository, issue
number and clickable issue URL from stored identity for both public and
private GitHub repositories, using the configured factory code host's web
origin and no GitHub visibility lookup. A generic `Factory run` root replaces
that only when the stored tracker identity is missing, invalid or mismatched;
this root-only exception is recorded in
[ADR 0315](adr/0315-public-factory-run-root-names-a-private-issue.md).

For a publicly accessible repository, the root then gets the issue title:
`🏭 Factory run: <repository> issue ticket #<number> <issue title>`, with the same link. The
root is posted first, and the title is edited in after the API has verified
the repository's visibility, usually within seconds. A private repository
keeps the root without a title. So does a repository whose visibility could
not be verified in three tries, 30 seconds apart, and a root whose worker
restarted before the edit. In a long GitHub outage a worker keeps at most 100
roots waiting for a title and leaves the others as they are. The title is one line of at most 200 characters,
and it cannot mention anyone or add a link. It is set once: a later title
change on the issue does not change the message. The decision is recorded in
[ADR 0316](adr/0316-a-public-factory-run-root-shows-the-title-of-a-public-issue.md).

The reply that asks a person to answer a run's questions works the same way.
It is posted without them, and for a publicly accessible repository they are
then edited in: at most three, each shortened to 500 characters,
with their choices and any recommendation as the run wrote them. The API reads
them back from the run's comment on the ticket, because Curie stores no question
text. The reply stays as posted for a private repository, after three failed
checks, after a worker restart before the edit, when someone edited or deleted
the comment, and when the question no longer waits for an answer. The proposal
is recorded in
[ADR 0323](adr/0323-a-public-factory-thread-shows-the-questions-of-a-public-ticket.md).

The card, ready notice, pull request and CI links keep their shareability
checks: a publicly accessible repository can show its pull request and checks
for the observed head. Outside that root, the app omits issue titles, and it
always omits private links, source messages and steering text. When a run stops and needs a person, one reply
names the last reported step, the recorded cause in a sentence, and where the
next step is. It links the ticket, and the pull request when one is open, only
when the repository is publicly accessible. The later reply that nobody has to
help any more follows the same rule for its pull request link. Tracker runs and
kickoffs in another channel get a separate public thread. A kickoff in the
public channel keeps its original thread. Retries and revisions reuse it.
Clearing the destination pauses card, ready and failure updates in public
threads, including kickoffs that reused their original thread. An already
accepted steering command can still receive its final acknowledgment at
its source while the app can verify that binding and its public visibility.

An authorized engineer can mention the app in a mapped thread while
implementation is waiting or running. Queued guidance expires in 24 hours.
The thread shows when an execution takes it. After publication, eligible
guidance requests a revision of the same pull request. Public delivery
resumes after a rollback followed by an upgrade. During a rolling upgrade
or after a rollback to an earlier release, a thread started in the public
channel from a private repository's issue link can receive that pull
request's URL from an older API and worker pair.

A worker from an earlier release cannot attest which guidance it received.
A current API defers a guided execution until a current worker takes it or
its waiting deadline expires.

### Factory Slack steering

A person steers a run by explicitly mentioning the app in that run's Slack thread; the [software development AI co-worker guide](software-factory.md#follow-a-runs-progress-in-slack) describes what a steering mention does. Membership in the channel and having tagged the original issue confer no authority. Steering needs an active Slack link and an active code-host account link for the person. On a service-mode installation people create both themselves ([account linking in service mode](#account-linking-in-service-mode)). An operator can also map a code-host account to an existing principal with the platform key:

1. `POST /identity/admin/{tenant_id}/code-host-links` with `principal_id`, `code_host_kind` (`github`), `host` (for example `github.com`), the numeric `account_id`, and `created_by_principal_id`. An account already actively linked answers 409 `link_exists`.
2. `POST /identity/admin/{tenant_id}/links/{link_id}/revoke` ends a link. A revoked link, a disabled principal or a lost write permission refuses a mention that was queued before the change.

A personal WorkItem (one bound to an owner's [personal Claude enrollment](#personal-claude-enrollment)) is steered only by its owner. When the owner's enrollment generation has advanced, the owner can mention the app in the run's Slack thread while the pull request is open. Admission revalidates the enrollment and the revision runs at its current generation. If teardown of the earlier runtime is still unconfirmed, the owner sees `runtime_live` and can try the mention again shortly. The owner can also remove and reapply the issue's trigger label via their linked GitHub account, or [restart the run in the thread](#restarting-a-stopped-run-in-slack), including when the run has no pull request. Steering refuses a different owner with `owner_mismatch`, a disconnected enrollment with `enrollment_inactive`, and a WorkItem of another tenant with `owner_tenant_mismatch`. These reasons appear under `admission_refused`. On an installation with `factory.modelAuthMode` set to `personal`, a service WorkItem refuses steering with `personal_owner_required`, as tracker mentions do.

The dispatcher stores a short-lived receipt for each threaded human app mention it receives over Socket Mode, and for each top-level human mention whose text links an issue, before its dedupe claim, so the worker can verify the sender and the exact message. On a test installation it also stores one for a declared test driver's marked action in that driver's channel, at root or in a thread; that receipt is version 2 and names the declared bot user and bot id, never the event's user. Steering reads only a person's thread receipt and refuses any other; root receipts and version 2 receipts serve kickoff. `CURIE_MENTION_RECEIPT_TTL_SECONDS` (default 604800) sets how long it is kept; a mention whose receipt has expired is refused in a mapped root. Turns selected through the HTTP receiver stay outside native steering and are refused in a mapped root.

Every worker intercepts a mention in a mapped run root before any sandbox starts. A worker without its internal worker token refuses it with `steering_unconfigured`; a delivery with too little budget left is refused with `steering_budget_expired`. When the worker cannot read a decision, the delivery stays pending under its usual lease and delivery cap, and a request whose answer was lost is replied to as unconfirmed rather than with an invitation to send it again. Each reply names its outcome code.

Live Slack Socket Mode delivery and the runner's checkout of the revised branch are not covered by the automated verification of this feature.

#### Answering the factory's questions in Slack

While a question round is open, a threaded mention of the app in the run's Slack thread is an answer and never steers ([ADR 0304](adr/0304-a-factory-ask-is-addressed-to-a-person.md) decision 3). It uses the same account links, mention receipt and worker token as steering, and the ticket's own rule for who may answer: current write or admin permission, an open ticket, and its trigger label still on it.

1. The API writes the answer to the ticket as one comment by the factory's App. The comment names the person's GitHub login and quotes the text, with Slack ids removed, secrets redacted and mentions made inert. No answer text is stored or logged, and the thread shows none of it.
2. The API then admits that comment by its id, with the person as the requester. The App's comments are never answers when they are only read on the ticket, so nobody can produce one there.
3. One Slack message is one answer. A redelivery or an edit of it changes nothing. Answers that arrive before the next attempt starts, on the ticket or in Slack, join that one attempt, which reads them all.
4. A message written before the question, or after the answered run has started, is handled as steering, as before.

A person without an account link gets the private link of [account linking in service mode](#account-linking-in-service-mode); nothing is copied until they have linked and sent the answer again. If the API cannot confirm that the comment was written, nothing starts, and the person is told to answer in a comment of their own on the ticket, even if the copy is already there: the App's copy starts nothing by itself. If GitHub cannot say whether the person may answer, the delivery stays pending and is retried. The question card and notice offer this only for a GitHub ticket on the repository's own host, on a worker with its internal token, and not for a tenant selected into the HTTP receiver, whose turns carry no mention receipt.

#### Restarting a stopped run in Slack

When a run ended failed or expired and needs a person, a threaded mention of the app whose whole text is `restart` or `start again` starts it again. Case, a final period or exclamation mark, quotes and a `please` do not matter; any other word makes it an ordinary message. It does what removing the factory label and adding it back does: one new run from the beginning, with its own cost, recorded with the person as its requester. It does not use or give back the [two automatic retries](adr/0269-factory-failure-retries-share-a-bounded-fresh-request-allowance.md), and the message's text never reaches the run.

1. Who may restart is the ticket's own rule, as for an answer: a linked GitHub account with current write or admin permission, an open ticket, and its trigger label still on it, with no second factory label beside it. A run a Slack kickoff started has no trigger label and needs none. A personal run is restarted only by its owner. A person without an account link gets the private link of [account linking in service mode](#account-linking-in-service-mode).
2. Nothing starts while the run is working or waiting to start, while it waits for an answer or a decision, after it completed, or after its ticket was closed or its label removed. The reply says which one it is. An automatic retry that waits counts as waiting to start.
3. A run that has a pull request is not started over. While the pull request is open, a mention asks for a revision, which keeps the work, and adding the label again would continue the same pull request too ([ADR 0208](adr/0208-a-factory-pr-opened-after-its-request-was-cancelled-is-adopted-by-the-next-run.md)). Once it is merged or closed, more work needs a new ticket.
4. One Slack message starts at most one run, also when it is delivered again or edited. When several people ask, the first message starts the run and the others are told that it is already waiting. A message written before the run stopped starts nothing.

If GitHub cannot say whether the person may restart the run, the delivery stays pending and is retried. The stop notice and the card offer this under the same conditions as an answer in the thread, and not when the run has a pull request. For a ticket on another tracker, use the label.

### Factory Slack kickoff

A person starts a personal factory run from Slack by mentioning the app with a link to one GitHub issue, either at a channel's root or in a thread no factory run owns: `@curie https://github.com/acme-corp/acme-fixture/issues/7`. Slack's `<URL>` and `<URL|label>` forms both count, and a label that names another issue reads as a second link. The channel must be a public or private channel where the agent has its Slack binding and a `github` surface that serves the issue's repository; a direct message stays ordinary chat.

The sender must resolve through an active Slack identity link to an active principal in the binding's tenant, and that principal's [personal Claude enrollment](#personal-claude-enrollment) must be active. Trusted admission then records one personal WorkItem owned by the sender at the enrollment's current generation, with the issue link as its objective and no trigger label, under a request id derived from the Slack delivery, so a redelivered mention finds the run it already admitted. The mention's message becomes the run's thread, and the dispatcher's placeholder reply under it becomes the run's progress card: an admitted kickoff hands the placeholder to the progress lane, which edits it into the card and posts the needs a person and ready for review replies there, mentioning the sender (see [Factory Slack progress](#factory-slack-progress)). There is no separate admitted reply. The progress lane posts no root, because the mention already rooted the thread. This holds whether or not the agent has a `factory_slack_channel`.

The bot needs `users:read` for account labels (`users.info`) and `team:read`
for the workspace name (`team.info`). After adding these scopes to the app
manifest, reinstall the app in the workspace to refresh its bot-token grant.
Each successful lookup supplies its own labels; a failed lookup leaves only
its labels unavailable. The confirmation shows native user and workspace ids
in separate fields and isolates display labels from their direction.

Exactly one link to an issue on the factory's GitHub code host is accepted.
A `sender_unverified` or `enrollment_inactive` refusal is sent privately to the
verified Slack sender, with `Code: <outcome>` and a **Connect your Claude plan**
link button when a URL is available. The public placeholder becomes
"Not started. I sent you a private message about what to do next."
An unlinked account gets a sender-bound, single-use confirmation URL under
`/api/identity/connect/<token>` when the Console uses HTTPS OIDC. The token
expires after ten minutes, issuance is spaced one minute apart, and each
account can hold at most five live tokens. The confirmation names the Slack
account, warns that anyone using it can start runs on the confirming person's
plan, and requires sign-in and an explicit CSRF-bound confirmation. In personal
mode, confirmation redirects to `/settings/claude-plan`; a linked sender with
an inactive enrollment gets that page directly. The confirmation and its refusals
are server-rendered pages in the Console's dark style. Their only stylesheet is
inline and allowed by its SHA-256 hash in the page's Content-Security-Policy, so
the page loads no script, font, image or other origin. A browser (Accept names `text/html`) sees an
expired, used or mismatched link, including one that lapses during
organization sign-in, a missing sign-in, and a cross-site confirmation as
pages; other clients keep the JSON `detail`. A refusal without a URL stays
private, has no button, and names the operator. Other kickoff refusals keep
their public thread replies ending with `Outcome: <code>`:

1. The link: `link_missing` (no issue link), `link_multiple` (more than one), `link_malformed` (an issue-shaped link that is not exactly `/{owner}/{repo}/issues/{number}`), `link_host_unsupported` (another host) and `link_pull_request` (a pull request).
2. The sender: `sender_unverified` when the Slack account does not resolve to an active principal, and `enrollment_inactive` when the principal has no active enrollment, including one disconnected or replaced while the mention was decided.
3. The issue: `issue_inaccessible`, `issue_closed`, `publication_exists` when the code host already holds a factory publication for it, and `base_refused` when no base branch can be chosen.
4. The binding and the thread: `binding_missing`, `binding_ambiguous`, `thread_conflict` (the issue or the thread already belongs to another run) and `authority_changed` (the sender or binding changed while the mention was decided).
5. The evidence: `receipt_mismatch`, `test_driver_refused`, `admission_refused` with its reason, and the worker's own `kickoff_evidence_missing` (no matching mention receipt, as for a turn that arrived through the HTTP receiver) and `kickoff_budget_expired`.

An installation that does not run factory work keeps ordinary chat. When the factory is off, no GitHub tracker or code host is configured, the agent holds no `github` surface, or none of its surfaces serves the linked repository, the API answers `not_factory` and the worker runs the mention as an ordinary turn. A worker without its internal worker token does the same without asking. When the code host cannot answer, the API returns 503 and the worker keeps the delivery pending.

A bot never starts a run on a production installation. On a test installation (`testInstallation.enabled`, [ADR 0202](adr/0202-a-test-installation-admits-a-listed-bots-actions-and-approval-replies.md)), a declared test driver's marked action in its own channel, `<@APP_USER> [test action] <issue URL>`, is a kickoff from the driver's bot user, which needs its own identity link and enrollment like a person. Any other bot's mention writes no receipt and is not a kickoff, and the API refuses a version 2 receipt naming a driver its own test installation does not declare with `test_driver_refused`. The live acceptance proof for kickoff is `tools/factory-e2e/personal_slack_kickoff.py`; see its section in `tools/factory-e2e/README.md`.

### Connecting email

There is no `curie cluster comms --email` yet, so email is wired with a private
Helm values file. The mail adapter ships off by default
([`apps/mail-adapter`](../apps/mail-adapter)).

After email is configured, a plain `curie cluster up` preserves its recorded
settings, PVC configuration, and all three credential references together with
`worker.adapterCredentialsExistingSecret` and its key. Inline credentials on
older installs are also retained through the protected values-file path. An
explicit `--set mailAdapter.deploy=false` disables it; clearing an external
credential reference does not restore a stale inline credential. A nonempty
inline credential replaces its retained external reference; an empty inline
clear leaves the external source active. An empty worker credential map also
leaves its external source active. Changing the adapter's egress source while
the worker uses an external credential map requires an explicit paired worker
source decision; the CLI refuses an unpaired change before Helm runs. Restating
the worker's Secret name or key acknowledges a pairing updated inside that
Secret. The CLI checks this explicit decision, not equality of opaque credentials.

Two platform-side steps come first, in this order:

1. **Bind the agent** to `{"kind": "email", "address": "<the inbox address>"}` with a
   reply route: `endpoint` is the in-cluster Service the chart renders,
   `http://<fullname>-mail-adapter:<mailAdapter.service.port>/`, and `adapter` is
   `mail-adapter`. Neither half of that is a literal. `<fullname>` is the chart's
   `curie.fullname` ([`charts/curie/templates/_helpers.tpl`](../charts/curie/templates/_helpers.tpl)):
   it is the release name alone when the release name already contains `curie`, and
   `<release>-curie` otherwise, so release `curie` renders `curie-mail-adapter` while
   release `acme-bot` renders `acme-bot-curie-mail-adapter`. The port is
   `mailAdapter.service.port` (default `8080`), not a fixed `8080`. Getting either
   wrong points the reply route at nothing, and every completion retries and then
   dead-letters. Read both off your own release instead of deriving them:

   ```bash
   kubectl get svc -n <ns> \
     -l app.kubernetes.io/instance=<release>,app.kubernetes.io/component=mail-adapter \
     -o jsonpath='http://{.items[0].metadata.name}:{.items[0].spec.ports[0].port}/'
   ```

   The `adapter` value must equal `mailAdapter.adapterSlug`, because the worker looks
   its egress credential up under that key.
2. **Mint the channel token.** `curie cluster channel-token <agent> --kind email --address <inbox>`
   mints through `POST /channels/token` with the platform key, writes the token
   into the Secret the adapter actually reads (the chart Secret, or
   `mailAdapter.channelTokenExistingSecret` when that is set), rolls the adapter,
   and prints `exp`. Each mint bumps the binding's generation, so a remint
   revokes the previous token. It never prints the token and never writes it through Helm
   values, so `helm get values` cannot undo the rotation. `--show-exp` reports
   the installed token's `exp` and whether the platform still accepts it, the
   same observation `curie doctor` uses. The mint refuses with 409 for a
   non-`slack` binding that has no reply route, which is why the binding comes
   first.

Then turn the adapter on. Keep all three credentials out of `--set`, Helm
values, and release history by having a secret manager materialize an
operator-managed Kubernetes Secret before the install or upgrade. One Secret
can carry the adapter's three keys plus the worker's JSON credential map. The
map's `mail-adapter` entry must be generated from the same egress-secret source;
do not copy the value by hand. The checked-in, non-secret values file then
contains only references:

```yaml
mailAdapter:
  channelTokenExistingSecret: curie-mail-credentials
  channelTokenExistingSecretKey: channel-token
  egressSecretExistingSecret: curie-mail-credentials
  egressSecretExistingSecretKey: egress-secret
  agentmail:
    apiKeyExistingSecret: curie-mail-credentials
    apiKeyExistingSecretKey: agentmail-api-key
worker:
  adapterCredentialsExistingSecret: curie-mail-credentials
  adapterCredentialsExistingSecretKey: adapter-credentials
```

The referenced Secret keys carry, respectively, the scoped channel token, the
shared adapter egress credential, the AgentMail API key, and a JSON object that
maps the configured `mailAdapter.adapterSlug` to that same egress credential.
All `secretKeyRef`s are non-optional: a missing Secret or key prevents the pod
from starting instead of falling back to an empty or chart-held value.

The non-secret `values.yaml` contains the switch, inbox, allowed senders, and
network destination. Kubernetes NetworkPolicy cannot authorize an FQDN, so use
the provider's current HTTPS CIDRs or point `agentmail.baseUrl` at a controlled
egress proxy with a stable CIDR:

```yaml
mailAdapter:
  deploy: true
  inbox: agent@yourdomain.example
  allowedSenders: [alice@example.com, example.com]
  agentmail:
    baseUrl: https://api.agentmail.to/v0
    httpsCidrs: [203.0.113.0/24] # placeholder; replace from your provider/proxy
```

In the default `egressMode: cidrs`, an empty `mailAdapter.agentmail.httpsCidrs`
refuses to render when the adapter is enabled. Prefix-0 and prefix-1 routes refuse to render, including IPv4 or IPv6
split default routes; surrounding whitespace and expanded IPv6 spelling do not
bypass that gate. Use narrow current provider or controlled-proxy ranges.

**`/32` pins for AgentMail will break.** `api.agentmail.to` is fronted by
CloudFront, which moves the name between edge addresses without notice. A list of
`/32` entries resolved at install time is correct only until the next move; after
that every HTTPS open from the adapter pod is refused and mail stops (seen on
2026-09-18, #2824). The same applies to any CDN-fronted API. Pick one of:

- **Published ranges.** Declare the provider's published ranges instead of
  resolved addresses. For CloudFront that is every `CLOUDFRONT` prefix in
  <https://ip-ranges.amazonaws.com/ip-ranges.json>, which AWS keeps current;
  re-render when that file changes. Wide, but still limited to the CDN.
- **A controlled egress proxy** with a stable address, with
  `agentmail.baseUrl` pointing at it.
- **`egressMode: publicHttps`.** The policy admits TCP 443 to any public address
  and still denies private, loopback, link-local (cloud metadata), CGNAT,
  multicast, documentation and reserved ranges, plus anything in
  `publicHttpsExcept`. Pod, Service and node ranges in public address space
  (dual-stack IPv6 pod and Service CIDRs on EKS, GKE and AKS, GKE public pod
  ranges, public node IPs) are not denied by default; list them there. The adapter then dials whatever DNS returns. This survives any CDN
  move. The trade-off is that the credential-bearing mail pod can open HTTPS to
  any public host, not only AgentMail. `httpsCidrs` must be empty in this mode.

```yaml
mailAdapter:
  agentmail:
    egressMode: publicHttps
    publicHttpsExcept: [] # add public-space pod, Service and node ranges
```

NetworkPolicy has no FQDN peer. CNIs that add one (Cilium `toFQDNs`, Calico
DNS policy) can express "only api.agentmail.to" directly; the chart does not
render those CRDs, so apply one alongside the release if your CNI supports it.

For a bring-your-own platform API, declare the URL and its NetworkPolicy peer
independently; the chart cannot safely infer IP ranges from a hostname:

```yaml
api:
  deploy: false
ui:
  apiBaseUrl: https://api.example.com:8443
mailAdapter:
  apiBaseUrl: https://api.example.com:8443
  apiEgress:
    httpsCidrs: [198.51.100.0/24] # placeholder; use the real narrow API range
    port: 8443
```

| Value | What it does |
|---|---|
| `mailAdapter.deploy` | Renders the Deployment and Service. Default `false`; nothing about email exists in a default install. |
| `mailAdapter.inbox` | The AgentMail inbox this adapter polls and replies from. |
| `mailAdapter.pollIntervalSeconds` | Seconds between polls of that inbox (default `5`). Zero or negative fails the boot gate rather than tight-looping a third-party API. |
| `mailAdapter.maxPendingDeliveries` | Maximum unresolved inbound rows (default `1000`). At capacity new mail stays unclaimed at AgentMail rather than evicting accepted work. |
| `mailAdapter.maxBodyBytes` / `maxReplyBytes` / `maxStateBytes` | Allocation and SQLite page bounds. Size the PVC above `maxStateBytes` for the WAL and filesystem overhead. |
| `mailAdapter.allowedSenders` | Claimed sender allowlist. Empty fails boot with ingress enabled. Every AgentMail message currently fails sender authentication with `authentication_unverifiable`, including allowlisted senders. |
| `mailAdapter.allowAllSenders` | Default `false`. Explicit opt in permitting a `*` entry at boot. Never bypasses sender authentication or permits an AgentMail approval answer. |
| `mailAdapter.ingressEnabled` | `false` serves egress while sending nothing inbound. That is the staged-cutover position while the platform side of a new binding is being wired. |
| `mailAdapter.egressSecret` | The shared secret the worker presents on `X-Curie-Adapter-Secret` and the adapter checks before any side effect. |
| `mailAdapter.channelTokenExistingSecret` / `channelTokenExistingSecretKey` | Source the scoped channel token from an operator-managed Secret instead of the chart Secret (default key `mailChannelToken`). |
| `mailAdapter.egressSecretExistingSecret` / `egressSecretExistingSecretKey` | Source the adapter's egress credential externally (default key `mailEgressSecret`). This requires `worker.adapterCredentialsExistingSecret` to supply the paired worker map. |
| `mailAdapter.agentmail.apiKeyExistingSecret` / `apiKeyExistingSecretKey` | Source the AgentMail API key from an operator-managed Secret instead of the chart Secret (default key `mailAgentmailApiKey`). |
| `mailAdapter.agentmail.httpsCidrs` | Required provider/proxy destination CIDRs on TCP 443. The mail pod's egress policy otherwise allows only DNS and this release's API pods. The adapter dials only addresses these CIDRs admit, pinning to `/32` entries when DNS rotates to an edge outside the list (TLS is still verified against the hostname) -- this is what kept a CDN-fronted provider from being refused when its DNS rotated (#2731). Resolved `/32` pins for a CDN-fronted API still break when the CDN moves; see above (#2824). Must be empty when `egressMode` is `publicHttps`. |
| `mailAdapter.agentmail.egressMode` / `publicHttpsExcept` | `cidrs` (default) allows TCP 443 only to `httpsCidrs`. `publicHttps` allows TCP 443 to any public address with special-purpose ranges and `publicHttpsExcept` denied, trading provider-only egress for surviving CDN moves. List public-space pod, Service and node ranges in `publicHttpsExcept`. |
| `mailAdapter.discoveryUnreadyAfterSeconds` | Continuous discovery-failure seconds after which readiness goes `503` (default `120`); liveness is unaffected. The Service still publishes the pod's address while unready, so reply/completion deliveries from the worker keep routing through a discovery outage; readiness going 503 is the operator signal, not a routing cutoff. |
| `mailAdapter.apiEgress.httpsCidrs` / `port` | Required narrow destination peers when `api.deploy=false`; default port `8000`. Ignored for the in-chart API, whose pod selector and service port are used instead. |
| `mailAdapter.otelEgress.httpsCidrs` / `port` | Required narrow destination peers when the release's effective OTLP endpoint is external (`otelCollector.deploy=false` with `otelCollector.endpoint` set); the render is refused without it. `port` is optional and derives from the endpoint URL. Ignored for the in-chart collector, whose pod selector is used instead. |
| `mailAdapter.persistence.size` / `storageClass` | Chart-managed RWO SQLite PVC. The default size is `1Gi`; empty storage class inherits `global.storageClass` and then the cluster default. |
| `mailAdapter.persistence.existingClaim` | Mount an existing same-namespace RWO Filesystem PVC instead of rendering one. An install/upgrade hook checks the exact claim before replacing the pod. |

On the chart-managed path, do not write
`worker.adapterCredentials.mail-adapter` by hand. The chart derives it from
`mailAdapter.egressSecret`, accepts an equal migration value, and refuses a
conflict. Changing any of the three plain mail credential values and running
`helm upgrade` changes the adapter pod-template checksum; changing the egress
value also changes the derived worker map and rolls the worker.

On the external path, `mailAdapter.egressSecretExistingSecret` requires
`worker.adapterCredentialsExistingSecret`. The chart neither derives the mail
entry nor compares it with the unused plain egress value: the two referenced
Secret keys are the authority. Rotate both representations from one source,
then run `helm upgrade` so the adapter hashes the live referenced data and
recreates its pod. The worker reads its external JSON map only at pod start and
its checksum tracks the reference, not same-Secret data changes, so restart the
worker after an in-place external rotation with `kubectl -n <ns> rollout
restart deployment/<release>-worker`. A source name/key change through Helm
rolls both consumers through their source-reference checksums. The one
`Recreate` adapter replica reopens the same SQLite file and resumes pending
work. The adapter cannot mint a replacement channel token because it
deliberately holds no platform key.

The chart Secret contains a mail key only while that field is chart-managed;
setting its `existingSecret` omits the key so later upgrades cannot overwrite
the external source. Secret references keep credentials out of Deployment
manifests, and external references also keep their data out of Helm values and
release history. They do not hide data from a cluster administrator who can
read the referenced Secret. Restrict those permissions with cluster RBAC, and
rotate at the provider/platform when an administrator loses that trust.

Only a new SQLite file primes the current inbox as history. A restart performs
one provider confirmation without marking messages seen, then resumes durable
pending and downtime mail before `/readyz` becomes healthy. Steady readiness is
local-only; an AgentMail outage leaves the pod ready while retries remain visible
in logs and state.

The PVC is PII-bearing application data: it can hold email addresses, message and
thread identifiers, recovery text, and delivery receipts, though never the three
credentials or a platform database credential. Back up with a storage snapshot
that is consistent for SQLite, or stop the Deployment before copying the file.
Restore the claim before starting the writer.

That claim is local single-writer storage. A network filesystem is a different
deployment: set `CURIE_MAIL_EXCLUSIVE_WAL=true` so the process takes SQLite
exclusive locking before it touches the WAL, and still run one replica with
stop-before-start. Give that adapter its own access point, mount it as the
process UID, and encrypt the mount. Backups on that volume follow the same
rule, a stopped adapter or a consistent SQLite backup. EFS locking and crash
recovery still need qualification on real tasks. The chart does not set the
variable. See the mail adapter README for the process contract.

A disposable synthetic restore of postgres records, immutable bundle objects,
that SQLite delivery state, and a Valkey dump is `curie dev restore-drill`
(#2427). It uses those existing export/restore mechanisms, requires operator
keys and config to be supplied separately, and refuses an omitted or corrupt
component before serving. It does not establish a recurring production backup,
an RPO/RTO target, or Valkey stream replay. An older image refuses a newer
schema; restore the pre-upgrade snapshot or roll forward rather than
deleting state to force a rollback. A chart-managed PVC is deleted by Helm
uninstall, subject to the StorageClass reclaim policy; an `existingClaim` is not
owned or deleted by the chart. Erasure means stopping the adapter and deleting
the PVC plus every retained PV, snapshot, and backup. Starting on a fresh claim
performs first-boot priming and intentionally does not backfill the inbox.

The inbound sender gate fails closed for turns and approval answers. AgentMail
supplies no trusted positive aligned authentication verdict that Curie can
verify, guarantees neither header provenance nor stripping, and permits DMARC
failure under `p=none`. Every message is refused with
`authentication_unverifiable`; allowlisted senders, labels, missing rejection
labels and provider supplied headers cannot bypass the gate. The gate opens only
for a mail provider that verifies senders (ADR 0228, `CURIE_MAIL_PROVIDER`); the
chart currently selects only the built-in AgentMail provider. Any
`mailAdapter.allowedSenders` list containing `*` also fails boot unless
`mailAdapter.allowAllSenders=true` is explicitly set, and that opt in never
bypasses authentication. Provider evidence, parameter names, the full config
surface and boot gates live in
[`apps/mail-adapter/README.md`](../apps/mail-adapter/README.md); to build an adapter for a
different channel, see [Building a channel adapter](guides/building-a-channel-adapter.md).

## Automated remediation

Automated remediation lets a protected hook's turn nominate one bounded fix that
the platform admits, executes without a model, and verifies
([ARCHITECTURE.md](../ARCHITECTURE.md#automated-remediation),
[ADR-0203](adr/0203-automated-remediation-is-a-pre-qualified-action-the-platform-executes-and-verifies.md),
[specification](superpowers/specs/2026-10-07-automated-remediation.md)). It is
off by default and runs on the cluster tier only, because the connector action
executor does. The model's half is
[Writing remediation nominations](writing-remediation-nominations.md); this
section is the administrator's.

### What must be true first

- `actionExecutor.enabled: true` and `remediation.enabled: true` (compose:
  `CURIE_ACTION_EXECUTOR_ENABLED`, `CURIE_REMEDIATION_ENABLED`). A chart render
  with remediation on and the executor off fails. With remediation off the API
  refuses every nomination `remediation_disabled`, but the policy routes stay
  readable and writable, so a policy can be staged before you turn it on.
- The hook is **protected**: it has an active protected source policy
  ([protected hook source policy](superpowers/specs/2026-10-02-protected-hook-source-policy.md)).
  Binding a policy to an ordinary or unconfigured hook is refused
  `hook_not_protected`. A remediation policy never makes a hook protected.
- The policy's approval route exists in the agent's `approval_routes` with an
  **explicit** approver set. The channel-members fallback is refused
  (`route_approvers_not_explicit`), because anyone in an alert channel would
  approve. A user group set accepts chat and console principals but not an
  operator principal, so a route you drive from the CLI needs `approvers.users`.
- Policy writes, arming, disarming, removal, breaker close, qualification
  records and verifier runs need a remediation operator principal (the
  `remediation.administer` scope) in addition to the administrative credential,
  and record it as the actor. Mint one with
  `curie cluster approvals <agent> --mint-remediation-principal <subject>`
  (`curie local` at the local tier; over HTTP,
  `POST /approvals/principals/remediation-operator`) and export it as
  `CURIE_APPROVAL_PRINCIPAL_TOKEN`. Over HTTP it is the
  `X-Curie-Approval-Principal` header. A write without one, or with a token from
  `--mint-operator-principal` (which only resolves approvals), is refused
  `operator_principal_required`. Reads need none.
- Binding (`PUT`) and arming (`POST .../arm`) a policy additionally need the
  remediation authority key (ADR 0231): header `X-Curie-Remediation-Authority`
  equal to `CURIE_REMEDIATION_AUTHORITY_KEY` (chart value
  `api.remediationAuthorityKey`, generated and retained when unset, never equal
  to `api.apiKey`, mounted into the API Deployment only). A missing or wrong
  header, or a key unset in the API, is `403 remediation_authority_required` and
  creates no generation. The platform key plus the operator principal is no
  longer enough; the principal is attribution only. Delete, disarm and breaker
  close keep the platform key plus the principal. The CLI `apply` and `arm`
  verbs read the key from `CURIE_REMEDIATION_AUTHORITY_KEY` in their own
  environment and send it as the header; there is no flag, so the key never
  appears in process arguments, and it is never printed. Without it they stop
  with a usage error before any request. `disarm`, `remove` and
  `close-breaker` never send it.
- The protected worker is deployed. It captures a nomination block from a
  protected turn in its runner client wrapper
  ([`apps/worker/src/curie_worker/protected_nomination.py`](../apps/worker/src/curie_worker/protected_nomination.py),
  AUTOMATED-REMEDIATION-6) and submits it to the API. A turn that is not run by
  the protected worker submits nothing, though the policy and qualification
  routes work.

### Policies

A policy is one JSON document per `(agent, hook)`: the `route`, the `limits`
and the `actions`. Each write makes a new immutable generation, compared and
swapped on `--expected-generation` (`0` binds a hook with no policy) and made
idempotent by `--operation-id`.

```bash
export CURIE_APPROVAL_PRINCIPAL_TOKEN=<remediation operator principal>
export CURIE_REMEDIATION_AUTHORITY_KEY=<remediation authority>  # apply and arm only
curie cluster remediation-policy show <agent> <hook>
curie cluster remediation-policy apply <agent> <hook> --file policy.json --expected-generation 0
curie cluster remediation-policy arm <agent> <hook> --expected-generation <N>
curie cluster remediation-policy disarm <agent> <hook> --expected-generation <N>
curie cluster remediation-policy remove <agent> <hook> --expected-generation <N>
curie cluster remediation-policy breakers <agent> <hook> [--state open|closed|all]
curie cluster remediation-policy close-breaker <agent> <hook> <breaker id> --reason "<why>"
```

`curie local remediation-policy` is the same group, for staging and inspecting
a policy on a local stack; remediation executes on the cluster tier only. Two
sibling groups exist at both tiers: `curie cluster remediation list|show` reads
nomination receipts ([Reading what happened](#reading-what-happened)), and
`curie cluster remediation-qualification record|start-run|show-run` is the CLI
form of the qualification routes in the drill order below. Every
verb prints one JSON object under `--json`. `apply` validates the document with
the platform's own rules first
([`cli/src/remediation_policy.rs`](../cli/src/remediation_policy.rs)),
and the API refuses with the same code and path.

A minimal reversible action, with placeholder names:

```json
{
  "route": "example-oncall",
  "limits": {"per_policy_per_hour": 3, "per_incident_per_target": 1,
             "incident_window_seconds": 3600, "approval_ttl_seconds": 14400},
  "actions": [{
    "name": "scale-out-api", "kind": "remediate",
    "connector": "example-scale", "tool": "scale",
    "arguments": {
      "namespace":  {"type": "string", "allowed": ["example-ns"]},
      "deployment": {"type": "string", "allowed": ["example-api", "example-web"]},
      "replicas":   {"type": "integer", "minimum": 2, "maximum": 6}},
    "target": {"argument": "deployment", "allowed": ["example-api"]},
    "reversibility": "reversible",
    "precondition": {"connector": "example-metrics", "tool": "query_value",
      "arguments": {"query": "example_error_ratio"}, "pointer": "/data/value",
      "comparator": "gt", "value": 0.5},
    "verifier": {"connector": "example-metrics", "tool": "query_value",
      "arguments": {"query": "example_error_ratio"}, "pointer": "/data/value",
      "comparator": "lt", "value": 0.05,
      "settle_seconds": 60, "deadline_seconds": 600, "interval_seconds": 30, "consecutive": 2},
    "automatic": false, "qualification": null
  }]
}
```

What the document does and does not let you say:

- **Limits only tighten.** The ceilings are three automatic actions per policy
  per hour and one per incident per target; the incident window (default and
  minimum 3600 seconds, measured from when the last action's verification
  finished) may only be lengthened. A looser value is refused
  `policy_limit_out_of_bounds`. The incident is a per-target window, never
  derived from an alert body.
- **Bounds are absolute.** An argument is a closed set or a numeric range. A
  delta bound (`max_delta` and the like) is refused `delta_bound_unsupported`,
  because the first release has no trusted baseline.
- **A target is a literal.** The `target.allowed` list is matched exactly; a
  value that is merely equivalent goes to approval.
- **Reads are one pointer and one comparator.** `pointer` is an RFC 6901 JSON
  pointer and `comparator` is one of `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `in`,
  `absent`. Ordering comparators apply to numbers and strict decimal strings
  (a Prometheus sample `"0.5"` is numeric). Use instant queries at
  `/data/0/value/1` or `scalar(...)`; a range query's latest sample cannot be
  addressed, so its samples are unsuccessful and verification ends
  `verifier-unavailable`. A result must be structured content or exactly one
  text block of strict JSON.
- **A verifier must be independent.** Its connector must differ from the acting
  connector and its connector's header secret names must be disjoint from the
  acting connector's (`verifier_not_independent`, at write and again at
  admission). Disjoint names do not prove distinct credentials: the
  qualification's worst case statement is where you say so.
- **Timing.** `settle_seconds` is at least `interval_seconds`, the interval is
  at least 10, the deadline is at most 3600 and at most 60 intervals. Each
  sample claims its own executor sandbox, so intervals of 60 seconds or more are
  the guidance.
- **Kinds.** `remediate` may be automatic. `prevent` always asks and is
  executed and verified once approved; `tune` always asks and approving it
  writes nothing (`tune_execution_not_automated`). `automatic: true` on either
  is refused `kind_not_automatic`.
- **Nothing automatic without a record.** `automatic: true` is refused
  `qualification_required` unless the action's `qualification` is the id of a
  valid record for the connector's current digest.

A disarmed policy sends every nomination to approval. Disarming, or any write,
takes effect for every nomination evaluated afterwards, including those from a
delivery admitted earlier: a nomination is automatic only while the generation
it was admitted under is still current and armed, and an execution already
created is refused `policy_changed` at claim.

### Qualifying an action: the drill order

An action may run without a person only after the installation has observed it
work. Evidence from another installation, a staging report, a fixture or a
static review does not count. The order is fixed, and the drills run through the
ordinary approval path on a **disposable target inside the policy's bounds**:

1. **Bind with `automatic: false` and `qualification: null`.** Arm the policy so
   the drills pass the same checks production will. Every nomination for the
   action now becomes an approval request (`not_automatic`).
2. **Choose a qualification id** (a UUID). Verifier runs and the record share it.
3. **Run the forward drills through approvals.** Each drill is a protected
   delivery to the bound hook against the disposable target, whose turn
   nominates the action, and whose card a person approves. The approval executes
   the call, and the verifier judges it. Read the outcomes with
   `curie cluster approvals <agent> --list`, `curie cluster actions list` and
   `curie cluster actions execution <id>`. What the record needs:
   - a **reversible** action: a `confirmed` restore of a record this tool
     produced at this digest (`curie cluster actions undo <action id>`), and a
     restore `refused` with `version_conflict`, produced by changing the target
     out of band after a forward drill and then asking for the undo;
   - an **idempotent** action: two `confirmed` approved forward executions with
     the same canonical arguments, the second leaving the same `post_version`.
     The `post_version` is recorded only from a **sealed** reply: the acting
     connector's write must answer with a sealed `prior` envelope, a valid
     `version` and a `target` object, and the reply must not be redacted
     ([`_snapshot`](../apps/worker/src/curie_worker/actions.py)). See
     [Writing a connector the platform can undo](writing-a-reversible-connector.md#the-paired-verbs)
     for the reply shape and the `SNAPSHOT_SEALING_KEY` custody.
     A connector that answers in plain text, or with a cleartext `prior`,
     leaves the ledger record without a `post_version`, so it cannot produce
     this evidence: recording the qualification is refused
     `evidence_not_idempotent` and the action cannot be made automatic.
     The SRE example's opt-in
     [`restarter`](../examples/sre-bot/README.md#remediation-restarter-connector-opt-in)
     is such a connector for a rolling restart: its `restart_at` token makes a
     repeat write nothing and leave the same `post_version`.
4. **Run the verifier twice** against a literal member of the action's allowed
   targets, with the target recovered (outcome `verified`) and not recovered
   (`not-recovered`), under the same verifier declaration:

   ```bash
   curl -X POST "$CURIE_API_URL/agents/<agent id>/remediation-qualifications/<qualification id>/verifier-runs" \
     -H "X-API-Key: $CURIE_API_KEY" -H "X-Curie-Approval-Principal: $CURIE_APPROVAL_PRINCIPAL_TOKEN" \
     -H 'Content-Type: application/json' \
     -d '{"hook": "<hook>", "action": "scale-out-api", "target": "example-api"}'
   ```

   The body is exactly those three fields: the route accepts no tool or
   arguments and only schedules the declared verifier's reads. Poll
   `GET .../verifier-runs/<run id>` until `outcome` is set.
5. **Record the qualification** with the evidence references and a worst case
   statement of at most 2000 characters that covers the read tools' residual
   trust and credential distinctness:

   ```bash
   curl -X PUT "$CURIE_API_URL/agents/<agent id>/remediation-qualifications/<qualification id>" \
     -H "X-API-Key: $CURIE_API_KEY" -H "X-Curie-Approval-Principal: $CURIE_APPROVAL_PRINCIPAL_TOKEN" \
     -H 'Content-Type: application/json' \
     -d '{"hook": "<hook>", "action": "scale-out-api", "generation": "<N>",
          "evidence": {"restore_execution_id": "<id>", "conflict_execution_id": "<id>",
                       "verified_run_id": "<id>", "not_recovered_run_id": "<id>"},
          "worst_case": "<statement>"}'
   ```

   Idempotent actions give `forward_execution_ids` (two ids) instead of the
   restore and conflict ids. Each reference is checked by kind, state, digest
   and action when written; a missing, wrong-state or other-digest reference is
   refused with a named code (`evidence_incomplete`, `evidence_not_found`,
   `evidence_wrong_state`, `evidence_other_digest`, `evidence_other_action`,
   `evidence_not_idempotent`) and writes nothing.
6. **Write a new generation with `automatic: true`** and `qualification` set to
   the record id. The policy write checks the record (`qualification_required`
   otherwise).

**A drill relies on a model nominating.** A forward drill starts with a model
turn that emits a block; the platform has no route that lets an administrator
request a write or name a tool, and none will be added for drills. When the
model does not nominate, **repeat the drill with a fresh protected delivery**
(a new delivery id) until it does. Never substitute a direct write to the
connector, a hand-created execution, or an edited row: evidence made that way is
not observed through the path production will use, and the platform does not
accept it. If a model repeatedly fails to nominate, fix the skill's
instructions, then drill again.

A connector upgrade changes the digest and makes the record stale: admission
sends that action to approval (`qualification_stale`) until you run the drills
again and record a new qualification.

### Breakers, limits and the stop controls

A breaker opens, keyed by agent, connector, tool and target, on any
verification outcome other than `verified` (including `superseded`), whether
the action ran under the policy or under an approval, and on an execution that
ended `failed` or `indeterminate`. While it is open, every nomination for that
action and target, from any hook of the agent, goes to approval
(`breaker_open`). Nothing but the administrative route closes it: not a
nomination, a delivery, a verifier or an approval.

```bash
curie cluster remediation-policy close-breaker <agent> <hook> <breaker id> \
  --reason "target repaired by hand, verifier checked"
```

The reason is required and recorded with the closing operator. Find the breaker
id with `curie cluster remediation-policy breakers <agent> <hook>` (`--state`
is `open`, the default, `closed` or `all`; read only, newest first); the API
also logs it when the breaker opens (`remediation breaker opened breaker=<id>`).
Closing an already
closed breaker changes nothing, and an id that is not under that hook's policy is
`404`. Close a breaker only after you have looked at why the action did not
recover.

The other controls, in order of reach: kill the agent (a killed agent, or an
unreadable kill switch, ends every nomination `agent_stopped` and asks nobody);
`disarm` the policy (every later nomination goes to approval); `remove` the
policy (a new, inactive generation with no actions); turn `remediation.enabled`
off (the API refuses submissions). A kill does not stop a verifier that is
already sampling: reads never dispatch, so it keeps sampling to its deadline.

An unverified result never undoes anything by itself. For a reversible action
whose record is undoable, the platform raises an undo approval on the policy's
route; an approver's approval drives the existing undo path under that
approver's identity. A policy-executed record can be undone only by a principal
in the policy route's approver set.

### Reading what happened

`curie cluster actions list|show|undo|execution` read the ledger: a
policy-executed record carries its authority, the generation, the delivery event
and nomination ids, an `actor_kind` of `policy` and the verification outcome.
Approval cards are posted by the worker to the route's card channel.

`curie cluster remediation list [<agent>] [--state <state>] [--limit <N>]`
(`curie local` at the local tier) and `curie cluster remediation show
<nomination id>` read the operator receipt of each nomination, newest first
(`GET /remediation-nominations`, `GET /remediation-nominations/{id}`). A receipt
carries the nomination's state, its stage (`refused`, `nominated`,
`approval_requested`, `executed`, the verification outcome, `escalated`,
`undo_requested`, `undone`), its authority (`none`, `policy` or `approval`) and
a code from the closed vocabulary
([`apps/api/src/curie_api/remediation_receipts.py`](../apps/api/src/curie_api/remediation_receipts.py)).
Reads use the platform key and need no operator principal, and a receipt never
contains the arguments, the model's reason, a read result or the alert body.

With remediation on, the worker also posts one **thread receipt** per stage
reached, as separate messages in the protected delivery's thread after the
investigation's reply
([`apps/worker/src/curie_worker/remediation_receipts.py`](../apps/worker/src/curie_worker/remediation_receipts.py)).
Each stage posts once across worker replicas and a failed post is retried. A
message names only the stage, the action, the target key, the authority and a
code, and names the action only when a policy generation of the hook declares
it.

Each posted receipt records the counter `curie.remediation.lifecycle` (closed
attributes `stage`, `kind`, `authority` and `code`) and one span carrying the
same attributes and the nomination id. No metric, span or log carries
arguments, read values, the reason text or the alert body.

### The honest policy boundary

A remediation policy is the only thing that lets an action run unattended, and
it applies only to a **protected** hook. It does not restrict an ordinary hook
turn, and it does not make a turn safe: it bounds what the platform will
execute on a nomination. The tool access of the turn itself is ADR 0190's
`read-only`, and what that turn can read is what the agent can read.

For the SRE example this means the following, and the
[Slack Email intake](../examples/sre-bot/docs/SLACK-EMAIL-INTAKE.md#remediation-policy-boundary)
says it at the point of use: the example's bundle and installer configure no
protected source policy and no remediation policy, so its alert hooks are
ordinary hooks, a fence in one of its turns is plain text, and nothing
nominates, admits or executes.

## Upgrading the chart

A chart upgrade is a **full** upgrade: anything the new chart does not render is
deleted. For a Deployment that means a restart. For a StatefulSet it means the
data too.

### Raise the output token limit of factory agents

The output token limit of a run now covers the reviewers as well as the
implementer. An upgrade does not change the limit an agent already has, and
250000, the earlier quickstart default, was sized for the implementer alone: an
ordinary ticket can pass it and stop with `budget_exceeded`. Raise it on every
factory agent, before the upgrade if you can:

```bash
curie cluster budget <agent> --output-tokens 500000
```

The command leaves the USD limit as it is. Rerunning
`curie factory quickstart` does the same for an agent that still has 250000, and
replaces the earlier 5 USD default as well. An agent without a limit of its own
has the platform default of 100000 and needs the command too.

### Channel gateway and protected workers

Slack installations require `channelGateway.deploy: true` with a TLS certificate
in `channelGateway.tlsSecret`, or an authenticated gateway at
`channelGateway.url`. `curie cluster up` enables the gateway for a retained Slack
installation that has no external gateway URL. Supply the TLS Secret before
upgrading; plaintext HTTP requires an explicit `channelGateway.allowInsecure:
true` opt-out. The chart refuses a Slack installation without a gateway, and
rejects an HTTP URL when a TLS Secret is set.

Protected workers commissioned with a schema-1 `process.json` must be
re-commissioned before starting the upgraded worker image. The new image accepts
only schema 2, whose `channel_gateway` configuration replaces process-owned
Slack tokens with the gateway URL and worker caller credential. An image-only
upgrade leaves the old process file invalid and the worker refuses to boot.
Use the protected-worker commissioning workflow to produce a new process file
and provision the gateway; do not copy Slack tokens into the new worker's
environment or edit the schema number alone.

### The chart's default budget reaches every run (0.19.0)

`agentSandbox.runner.budget` is the budget of a run whose agent has none of its
own. Earlier charts only put it in idle sandboxes: every run got 10 USD and
100000 output tokens, whatever the values said. Now the worker applies these
values, and the Console and `curie <tier> budget` show them. A protected
execution still takes its limits from its own profile.

Check your values before you upgrade:

| In your values | Limit of a run before | After |
|---|---|---|
| no USD value, or `maxUsdPerDay: 5` | 10 USD | 10 USD |
| `maxUsdPerDay` with another number | 10 USD | **that number** |
| `maxOutputTokensPerRun` other than 100000 | 100000 | **that number** |
| `DEFAULT_MAX_USD_PER_DAY` or `DEFAULT_MAX_OUTPUT_TOKENS_PER_RUN` in `worker.extraEnv` | that number | that number |

`DEFAULT_MAX_OUTPUT_TOKENS_PER_RUN: "0"` still means no output limit. The Console
and the CLI then show "platform default" without a number. A
`DEFAULT_MAX_USD_PER_DAY` of 0 or less never let a run on the default budget
start. Now the worker refuses it at start: remove it or set a number above 0.

`maxOutputTokensPerRun: 0` never reached a run, and `helm upgrade` now refuses it:
set a whole number of 1 or more, or remove the key to get 100000.

A limit that gets lower can stop runs that finished before. A budget set on an
agent with `curie <tier> budget` does not change.

The new name of the USD value is `maxUsdPerRun`. `maxUsdPerDay` is still read
when `maxUsdPerRun` is unset. The one exception is 5, the former chart default:
it never reached a run and `--reuse-values` hands it back, so it counts as
unset. For a limit of 5 USD, set `maxUsdPerRun: 5`.

### `max_usd_per_day` is now `max_usd_per_run` (0.19.0)

The limit was always per run. `GET` and `PUT /agents/{id}/budget` and the
`--json` result of `curie <tier> budget` carry `max_usd_per_run`, and the old
name beside it with the same value. The old name is deprecated. A `PUT` may send
either name; it is refused when it sends both with different values, or any field
the API does not know. An older CLI keeps working with this API, and this CLI
with an older API: both the CLI and the Console still send the old name.

### Claude settings files are not applied in runner sessions (after 0.17.5)

The runner starts the Claude CLI with no setting source
([ADR 0298](adr/0298-the-runner-loads-no-claude-settings-source.md)). Claude
settings committed to a repository, which are the workspace files
`.claude/settings.json` and <!-- doclint:ignore-line -->
`.claude/settings.local.json`, <!-- doclint:ignore-line -->
and user settings in the runner's home are no longer applied: their hooks do
not run, their permission rules do not allow or deny anything, and their `env`
is not set. Earlier releases applied them, including a file the agent wrote
during a turn.

Move what a repository relied on into Curie before you upgrade:

1. A `PreToolUse` command hook goes in the bundle (the manifest `hooks`
   field), where exit code 2 denies the tool call. No other hook event has an
   equivalent: the manifest accepts `PostToolUse`, `Stop`, `UserPromptSubmit`
   and the rest, but the runner does not run them. A repository that relied on
   one of those loses that behavior.
2. Tool rules go in the bundle's `toolPolicy` and approval policy, or in the
   operator's `CURIE_DISALLOWED_TOOLS`.
3. Environment variables go in the runner environment the installation
   declares (`agentSandbox.runner.extraEnv`).
4. Subagents go in the bundle's `agents/`. Subagents defined under
   `.claude/agents` in the workspace are no longer offered.

Workspace instruction files still reach the model: `CLAUDE.md`,
`.claude/CLAUDE.md`, the rule files under `.claude/rules`, <!-- doclint:ignore-line -->
`CLAUDE.local.md` and the files they import.
The [runner README](../runner/README.md#claude-settings-and-workspace-instructions)
lists what is read and the differences from the CLI's own loading.

### Connector action executor (0.13.0)

0.13.0 adds the connector action executor
([ARCHITECTURE.md](../ARCHITECTURE.md#the-action-ledger-and-the-connector-action-executor)):
the platform can restore a recorded action by calling the connector's own
`restore` verb under the same pinned connector image, with no model in the
path. It is off by default. `actionExecutor.enabled: true` (compose:
`CURIE_ACTION_EXECUTOR_ENABLED=true`) turns it on for both the API and the
worker; with the connector reconciler also on, the worker Role gains a
single-object `get` on Deployments, and nothing else. Restores run on the
cluster tier only.

**Running the executor with the connector reconciler off.** The executor reads
two things about the connector it acts through: that connector's Deployment, by
name, and the digest the agent's in-force version renders it at (from the API).
By default it reads them only beside the connector reconciler, so with
`worker.connectorReconciler.enabled: false` every forward execution and restore
is refused before dispatch. An installation that keeps the reconciler off on
purpose, for example because its hosted connectors are pinned and managed
outside Curie, can set:

```yaml
actionExecutor:
  enabled: true
  connectorReadsWithoutReconciler: true
worker:
  connectorReconciler:
    enabled: false
```

The worker Role then gains one rule, `get` on `apps/deployments` in the release
namespace, and none of the reconciler's `create`, `list`, `patch` or `delete`
rules; the worker receives `CURIE_ACTION_EXECUTOR_CONNECTOR_READS=true` and
`CURIE_CONNECTOR_APP_NAME`, and logs `connector reconcile loop off` when the
executor starts. The reconcile loop is not started. With
`worker.serviceAccount.create: false`, grant the same `get` to your own service
account. The render fails with the executor off or the reconciler on, and the
worker refuses to boot on the same combinations.

The executor still acts only at the pinned digest. Your connector Deployment
must carry the name and the pod template the API renders for the in-force
version (`<release>-<agent>-mcp-<connector>`, the `server` image pinned by
`@sha256:` and the caller proxy's gated set), and show a completed rollout. An
execution is refused `connector_digest_unavailable`, with no sandbox claimed,
when that Deployment cannot be read (a missing grant answers 403), is absent,
is mid-rollout, or serves a different digest. A forward tool the caller proxy
does not gate is refused `tool_not_grant_bound`.

One thing stays tied to the reconciler: restore capability probes are requested
from a reconcile pass, so in this mode none runs and no new restore capability
is recorded: an action on a digest with no recorded capability is not undoable. Forward executions and the digest an
action records do not depend on probes.

**A connector tool named `restore` is unchanged unless the connector also
serves `observe_version`.** A lone `restore` stays an ordinary tool: in the
model's catalog, gated only if your bundle's approval patterns gate it, and
never called by the executor. Only a connector that advertises the pair, with
the schemas in
[Writing a connector the platform can undo](writing-a-reversible-connector.md#the-paired-verbs),
has its `restore` hidden from the model. A runner boot whose probe of a
connector fails hides that connector's `restore` too, lone or not, until the
next boot probes it.

What changes for existing installs:

* `POST /actions/{id}/undo` ignores a caller's `observed_state` (the executor
  observes the live version itself through the connector), no longer returns `target` or `prior_state`, and no longer marks the action
  undone. It answers `202` with an execution id and state; the action is marked
  undone only when that restore is confirmed. With the executor off, an undo
  that would be granted is refused `executor_disabled` (HTTP 503). The undo
  actor is the authenticated principal, and a body `actor` that differs is
  refused.
* Actions recorded before the upgrade, and any action whose connector replied
  with a cleartext `prior`, are not undoable and are not migrated. Only a sealed
  reply from a hosted connector at a pinned digest, with `SNAPSHOT_SEALING_KEY`
  declared as a `SecretRef`, produces an undoable action.
* `SNAPSHOT_SEALING_KEY` and `SNAPSHOT_SEALING_KEYS_RETAINED` are reserved. A
  bundle declaring either in any form other than a `SecretRef` on a connector is
  refused at intake, and a chart render with either under
  `agentSandbox.connectorSecrets` or `agentSandbox.runner.extraEnv` fails.
  Rename any existing secret that uses these names before upgrading.
* `curie local actions` and `curie cluster actions` (`list`, `show`, `undo`,
  `execution`) are new; `execution <id>` is the receipt of a restore.

### Automated remediation (0.13.0)

0.13.0 adds automated remediation for protected hooks
([Automated remediation](#automated-remediation),
[ARCHITECTURE.md](../ARCHITECTURE.md#automated-remediation)). It is off by
default and an upgrade changes nothing you did not turn on, with two exceptions
below.

- **Switch.** `remediation.enabled` (default `false`; compose
  `CURIE_REMEDIATION_ENABLED`) renders into the API and the worker. It requires
  `actionExecutor.enabled`, and a render with remediation on and the executor off
  fails.
- **Executor concurrency changes even with remediation off.**
  `actionExecutor.maxConcurrentSandboxes` (default `2`, at least `1`; compose
  `CURIE_ACTION_EXECUTOR_MAX_CONCURRENT_SANDBOXES`) is new. The executor loop
  previously ran one execution at a time and may now run up to that many, and the
  API's claim route enforces the count across worker replicas, keeping one slot
  for write-kind executions. It is what leaves sandbox quota to ordinary turns.
  Set it to `1` to keep one-at-a-time behavior.
- **Database.** Revisions 0087 to 0096 are hand-written and additive: they add the
  policy, nomination, breaker, reservation, qualification and escalation tables
  and new nullable columns on the ledger and the executions table, replace the
  `agent_actions`/`action_executions` `authority_kind` and `kind` checks and the
  approvals `purpose` check to admit the new values, and keep every existing row.
  Nothing is written to the new tables until remediation is on and a policy is
  bound. No forward-only flag is needed.
- **Runner, worker and API together.** The runner's `/v1/execute` gains a `read`
  phase (the [ACI producer interface](interfaces/aci-producer/INTERFACE.md)).
  Roll the runner image with the worker and API: a read sent to an older runner is
  refused, which makes that sample unsuccessful and leaves a verifier
  `verifier-unavailable`.
- **New surfaces.** The policy routes under
  `/agents/{agent}/hooks/{hook}/remediation-policy`, the qualification routes under
  `/agents/{agent}/remediation-qualifications/{id}`, the internal
  `POST /v1/internal/remediation/nominations` route, `POST /action-executions/{id}/samples`,
  and `curie local|cluster remediation-policy`, `remediation` and
  `remediation-qualification`. The approvals `purpose` gains
  `remediation`, which resolves without waking a model.
- **Nothing frozen changes.** `packages/aci-protocol` and `packages/plugin-format`
  are untouched, and no bundle needs to change.

### Agent memory (0.12.0)

0.12.0 adds agent and channel memory, with writes off by default (see
[Letting the agent remember facts](#letting-the-agent-remember-facts)). The
state API holds each sandbox to its own channel's memory
([ADR-0188](adr/0188-the-sandbox-memory-credential-is-scoped-to-its-own-channel.md)):
code running in the sandbox, such as a Bash command or a hook, cannot read or
write another channel's memory and cannot write the memory guidance. A fact's
author is the sender of the turn the write happened in, while that turn's
credential is held: code that copies the credential during a turn can write as
that turn's sender until the turn ends. Then the worker reports the turn ended
and the API refuses writes with its credential (403, "this conversation's turn
has ended"), even though it has not expired
([#3776](https://github.com/curie-eng/curie/issues/3776)). Reads still work. The
worker sends that report in the background, so a slow API never delays a reply.
The report is best effort, and expiry is the backstop: if the worker crashes or
is killed before it reports, the report fails or times out, the API predates
this, or a steered message hands its credential over after the live turn's
owner has already reported, the credential is still refused at its expiry,
which is the turn's stream deadline (its time limit). A message steered into a live turn gets a
credential for its own sender, which expires no later than the live turn's time
limit when the same worker opened that turn, and at the message's own time
limit otherwise. With writes off, the sandbox cannot write memory at all.

Upgrade the worker with or before the API. A sandbox booted by an older worker
holds a credential without the new claims; the API treats it as read-only on
agent memory and refuses it on channel memory, logging a warning, until that
sandbox is replaced (at most 24 hours).

Conversation transcripts are held the same way
([#3767](https://github.com/curie-eng/curie/issues/3767)): code in the sandbox
can read and write only its own channel's threads. A sandbox booted by an older
worker keeps its old transcript reach until it is replaced, so its history is
not cut off at the upgrade; each such request logs a "legacy sandbox token"
warning and counts on `curie.state.legacy_token`.

### Sandbox state token lifetime (0.12.1)

The boot env tokens (`CURIE_HISTORY_TOKEN`, `CURIE_MEMORY_TOKEN`, and
`CURIE_STATE_TOKEN`) expire at the turn's stream deadline plus 60 seconds,
and no later than 24 hours. When the worker deletes the sandbox claim, it
tells the API, and the API refuses that credential immediately (403, "this
sandbox credential has been released") even though it has not expired. Each
claim gets its own credential id, so a retry after a failed claim boots with a
credential the API still accepts. The report is best effort. A failed report
stays in Valkey until a later cleanup pass lands it, or until that record expires with the token. A warm
sandbox keeps the token it booted with only while that token still covers the
next turn. Otherwise the next new turn replaces the sandbox. A token minted before this change has no
credential id. It stays valid until its own expiry. Upgrade the worker with
or before the API. An older API answers 404 to the release report, which the
worker logs once.

### Bundles that carry their own stdio MCP servers (0.11.0)

From 0.11.0 the platform runner no longer contains `mcp-server-github` or
`slack-mcp` (#3230). The shipped `examples/dark-factory`,
`examples/github-issues` and `examples/mean-tester` bundles now declare a
runner layer in `connectors.yaml` that installs them. An agent already running
one of these bundles loses its server on `curie cluster upgrade` alone, because
the platform runner is what changes. After upgrading to 0.11.0, rebuild and
redeploy each such agent from the updated bundle:

```bash
curie build --plugin-dir examples/dark-factory --registry <ref>
curie cluster deploy --plugin-dir examples/dark-factory --agent <agent> ...
```

The same applies to your own bundle if it ships a `runner.Dockerfile`: declare
`runner.build` in its `connectors.yaml`, or nothing builds it. A deploy of a
bundle with a `runner.Dockerfile` and no `runner:` declaration prints a warning
saying so.

### State-identity migration (Alembic revision 0037)

Before upgrading to a release containing revision 0037, take a
transaction-consistent database backup. The revision restores the shared posture
for unambiguous legacy general state and makes a NULL `binding_scope` a single
state identity. Run these **read-only** preflights against the target database
immediately before the upgrade:

```sql
-- Every duplicate shared identity, including reserved namespaces.
SELECT agent_id, namespace, key, count(*) AS row_count
FROM curie.workflow_state_entries
WHERE binding_scope IS NULL
GROUP BY agent_id, namespace, key
HAVING count(*) > 1
ORDER BY agent_id, namespace, key;

-- memory=false owners that 0037 would promote, but whose general state is
-- already split between shared and binding-scoped rows.
SELECT agents.id AS agent_id,
       count(*) FILTER (WHERE state.binding_scope IS NULL) AS shared_rows,
       count(*) FILTER (WHERE state.binding_scope IS NOT NULL) AS isolated_rows
FROM curie.agents AS agents
JOIN curie.workflow_state_entries AS state ON state.agent_id = agents.id
WHERE agents.memory = false
  AND state.namespace NOT IN ('memory', 'transcript')
GROUP BY agents.id
HAVING bool_or(state.binding_scope IS NULL)
   AND bool_or(state.binding_scope IS NOT NULL)
ORDER BY agents.id;
```

Both result sets must be empty. Do not auto-merge a reported row: the database
cannot choose between state values or versions, nor infer whether a mixed
agent's general state should be shared or isolated. For each duplicate, inspect
its values and versions, then explicitly merge or delete until one row remains.
For each mixed `memory=false` agent, choose shared or isolated policy and
move/merge every general-state row into that one shape. Re-run the preflights,
then the upgrade. On any refusal, the whole 0037 transaction rolls back: agent
flags, state rows, the constraint, and the Alembic revision stay unchanged.

### Slack route identity migration (Alembic revision 0070)

Revision 0070 is a contract migration (ADR-0168 decision 3), and it ships in
v0.11.0. It stores the identity on every Slack binding, `default` where none was
named, and makes the binding key `(kind, address, adapter)`, so two identities
can bind one channel. Before it changes anything it refuses, naming each row,
while a Slack binding or an approval route's Slack notification still carries an
`endpoint`, which is the retired custom-transport form, or while an approval
raised through one is pending or owed its resume. Clear each of them first, on
the release you are upgrading from:

- Settle each approval it names: resolve it, or let it expire, and let its
  resume turn finish. A resume replays the transport the approval was raised
  through, so after the upgrade it would be dropped.
- Clear the route on each Slack binding it names, or delete the binding. The
  v0.10.x API accepts only a body that clears both route fields, and it ignores
  an `adapter` query parameter:

  ```bash
  curl -X PATCH "$CURIE_API_URL/agents/<agent id>/channels?kind=slack&address=<address>" \
    -H "X-API-Key: $CURIE_API_KEY" -H 'Content-Type: application/json' \
    -d '{"kind": "slack", "address": "<address>", "endpoint": null, "adapter": null}'
  ```

  The upgrade then binds it as the `default` identity. Bind a named identity
  once the upgrade has finished; v0.10.x cannot store one.
- Drop `endpoint` and `adapter` from each Slack notification in the agent's
  approval routes.

Then upgrade from v0.10.x with
`curie cluster upgrade --to 0.11.0 --forward-only`, or set
`api.migrate.forwardOnly=true` on a direct `helm upgrade`. Without it the schema
check refuses the upgrade before any mutation. As with any contract, a rollback
below v0.11.0 is refused once the migration has run.

During the roll, v0.10.x pods keep serving against the migrated schema. Their
schema check treats a revision they do not know as a compatible expand and runs
only when an API pod starts, and the worker has none, so nothing stops them.
Three things they do fail against it:

- A v0.10.x API pod answers a Slack binding write with a 500: creating an agent
  with a Slack channel, adding or changing a Slack binding (`surfaces --add`, or
  a deploy that binds a channel), or moving a binding to Slack. It writes a
  Slack binding with no identity, which 0070's check refuses.
- A v0.10.x API pod compares a publication replay's reply adapter as stored, so
  a replay of a publication raised before the migration, which now names
  `default`, is refused as a conflict.
- A v0.10.x API pod refuses a publication create whose Slack reply names
  `default` with no endpoint, with a 422 the worker reports as an approval
  backend error. Every Slack turn carries that shape after the migration.

The window runs from the `-schema-migrate` Job to the last v0.10.x API pod
stopping. The chart's worker upgrade drain (`worker.upgradeDrain.enabled`, on by
default) runs before the migration and pauses worker claims until the
post-upgrade hook, which `helm upgrade --wait` runs only after the Deployments
have rolled. So it keeps the publication failure out of the window, and it is
also what keeps v0.10.x workers, which resolve a turn by `(kind, address)`
alone, from choosing between two identities bound on one channel. It does not
cover the window when the drain is disabled, when the roll outlasts
`worker.upgradeDrain.quiesceTtlSeconds`, or on a `helm upgrade` without
`--wait`; in those cases hold publications and second-identity binds until the
worker and API Deployments have rolled. The drain pauses worker claims, not API
writes, so hold binding changes until the API Deployment has rolled either way,
and retry any write that failed during it.

A local stack runs the same schema check in its one-shot `curie-migrate`
service, which takes no forward-only flag, so `curie local up` on a volume that
predates 0070 fails at that service. Run `curie local up --dry-run`, with the
flags you normally pass, to print the exact compose command it would run.
Run that command with its trailing `up -d --wait` replaced by
`run --rm -e CURIE_SCHEMA_FORWARD_ONLY=true curie-migrate`, then run
`curie local up` again. If the local data is disposable, `curie local down
--wipe` followed by `curie local up` starts from an empty database, which
applies every migration without the flag.

### Tracker issue identity migration (Alembic revision 0080)

Revision 0080 is a contract migration (ADR 0197, "Identity"). A factory work
item is keyed by its tracker issue, as (tracker kind, tracker host, scope id,
issue id), and the repository chosen at admission is stored on it as (code host
kind, code host host, project id) with its path. The GitHub repository id,
issue number and installation columns are replaced, not kept beside the new
ones, so an application from before 0080 cannot serve against the migrated
schema and a rollback below it is refused once it has run. Upgrade with
`curie cluster upgrade --forward-only`, or set `api.migrate.forwardOnly=true`
on a direct `helm upgrade`.

Every existing work item, publication lineage and poll cursor is GitHub, and
the migration fills in the GitHub host. It takes it from the
`GITHUB_API_URL` the chart passes to the migrate Job from
`api.githubApiUrl`, the way the API derives its GitHub web host
(`api.github.com` is `github.com`). A migration run outside the chart, on a
GitHub Enterprise install, must set `GITHUB_API_URL` or
`CURIE_MIGRATION_GITHUB_HOST` (the bare host, which wins); otherwise it
assumes `github.com` and the stored rows will not match the host the GitHub
adapter reports.

Primary keys, execution request ids and advisory lock keys are unchanged, so
a label, mention or review that is replayed after the upgrade still matches
the request it admitted before. A poll cursor that never recorded its
repository id is dropped, and of two cursors for one repository (it was
renamed) only the newer is kept; the next poll reads back over the lookback
window and admission discards what it has already seen.

The work items API and `curie <tier> work-items --json` (schema
`work-items/v2`) replace `repo_full_name`, `github_issue_number` and
`issue_url` with a `tracker` object (`kind`, `host`, `scope_id`, `issue_id`,
`display_key`, `url`) and a `repository` object (`code_host_kind`, `host`,
`project_id`, `path`). `tracker.url` is the tracker's own link to the issue.

A downgrade restores the GitHub columns and refuses while any row names a
tracker or code host other than GitHub.

### Factory triage removal (Alembic revision 0188)

Revision 0188 is a contract migration. It drops schema that only integration
branch installs carry: the separate triage path's tables and columns. No
release ever shipped them, so an install that came from a released version has
nothing to lose. Because it is a contract revision, an upgrade that has it
pending needs `curie cluster upgrade --forward-only`, or
`api.migrate.forwardOnly=true` on a direct `helm upgrade`. Without it the
upgrade is refused, but the guarantee depends on the path. With
`curie cluster upgrade`, the CLI first records its upgrade ownership on the
cluster, then Validate refuses before Helm Apply, so the release itself is not
changed and the ownership record is released. With a direct `helm upgrade`,
the chart's worker drain hook (pre-upgrade, weight -10) runs before the schema
migration hook (weight -5) refuses, so new worker claims can already be paused
when the refusal arrives. The final roll hold (`upgrade-drain-hold`, weight 10)
runs after the migration hook, so it never runs, and the pause is only the
300-second handoff lease on the pause marker, last renewed by the refusing
migration process. Workers claim again once that lease lapses. After a direct
refusal, wait out the 300 seconds before retrying (see the drain gate details
under [curie cluster upgrade](#curie-cluster-upgrade)). Prefer the CLI, or
set the forward-only value before the first direct attempt. A local stack runs the
same check in its one-shot `curie-migrate` service, so follow the
`CURIE_SCHEMA_FORWARD_ONLY=true` recipe at the end of the Slack route identity
migration section above. An upgrade that also retains `FACTORY_MODEL_AUTH_MODE`
in `extraEnv` has [one combined recipe](#upgrade-with-retained-model-auth-entries-and-0188-pending).

#### Before upgrading: an existing triage binding

An older triage example told operators to bind its bundle to a trigger label of
their own choosing. An install that did so holds an agent whose deployed bundle
carries `workflow/result.json`. <!-- doclint:ignore-line -->
The platform refuses that declaration only at
deploy, an already deployed version is not re-validated, and the intake still
admits an issue that carries a configured trigger label. Without the steps
below, that agent would run as an implementation agent on its old trigger
label. Do them before the upgrade:

1. Find the agent. The CLI has no command that lists a deployed bundle's files,
   so check each factory agent in turn. `curie cluster versions <agent>` lists
   its immutable versions, and `curie cluster surfaces <agent>` lists its
   bindings with their trigger labels. An agent is the one you want when its
   deployed bundle carries `workflow/result.json`, <!-- doclint:ignore-line -->
   which you can confirm from
   the repository or directory the bundle was deployed from, or when one of its
   bindings uses a label that was chosen for triage.
2. Stop its work. Remove the trigger label from every open issue that carries
   it. Let in-flight runs finish, or cancel them with
   `curie cluster kill <agent> --yes`, which stops the agent's runs. Then
   confirm the agent has no queued or running request: `curie cluster work-items
   --agent <agent>` lists its work items, and
   `curie cluster observability runs --agent-id <agent id>` lists its recent
   runs. Both must show nothing unfinished. There is no single command that
   reports queued requests, so repeat the check until it stays clean.
3. Remove the binding, or replace the bundle. The API refuses to remove an
   agent's final surface, and an agent serves a tracker location through one
   surface, so a binding is never relabeled in place.
   To remove the binding, run
   `curie cluster surfaces <agent> --remove <KIND=ADDRESS>`, using a binding
   that `curie cluster surfaces <agent>` printed. When it is the agent's only
   surface, delete the agent with `curie cluster delete <agent> --yes` instead.
   To replace the bundle and keep the agent, first check the new label, before
   deleting anything. The API refuses to add a
   surface whose effective label another agent already serves on the same
   location (409, naming that agent). Because step 4 runs after the old
   binding is gone, a refusal there leaves the agent with no tracker
   surface. List every other agent's bindings with
   `curie cluster surfaces <other agent>` and confirm none on the same
   location (for Jira, the same binding name) uses the new label, whether
   set on the surface or inherited from the tracker's configured label.
   Also record what the old binding carries, because the re-add creates a
   fresh row. Its adapter name and caller list are readable
   (`curie cluster surfaces <agent>`, `curie cluster callers <agent>
   --surface <KIND=ADDRESS>`). Its reply endpoint is not: the API and the CLI
   never return it on a read, so take it from wherever you first configured
   the route, and write it down now. Without it a binding that had a reply
   route cannot be rebuilt. Removing the row also invalidates every adapter
   token minted for it.
   Then write the implementation bundle
   with `curie example dark-factory render --out <dir>` and run these in
   order:
   1. When the old binding is the agent's only surface, add a temporary one
      under a label no issue carries, so it admits nothing. For GitHub or
      GitLab use another repository of the same kind:
      `curie cluster surfaces <agent> --add <KIND=OTHER_ADDRESS> --label <unused label>`.
      GitLab accepts only a project that a configured GitLab binding lists.
      Jira can use another location only when a second Jira binding is already
      configured, since a Jira surface address is the name of a configured
      binding and the API answers 422 `surface_unconfigured` for any other;
      and an agent holds one surface per location, so a second surface on the
      same binding is refused with 409. Without a second Jira binding, use a
      GitHub surface as the temporary one, which the API accepts for any
      repository name, and give it a repository no agent is bound to:
      `curie cluster surfaces <agent> --add github=<OWNER/UNUSED_REPO> --label <unused label>`.
   2. Remove the old binding:
      `curie cluster surfaces <agent> --remove <KIND=ADDRESS>`.
   3. Deploy the implementation bundle:
      `curie cluster deploy --plugin-dir <dir> --agent <agent>`.
   4. Bind the agent again under a different label, on the same location or
      another one:
      `curie cluster surfaces <agent> --add <KIND=ADDRESS> --label <new label>`.
      For Jira this is the original `jira=<binding-name>`. Pass the reply
      route you recorded (`--adapter` and `--endpoint`, which a non-Slack
      surface takes together) when the old binding had one, then restore the caller list with
      `curie cluster callers <agent> --surface <KIND=ADDRESS> --set <ids>`
      (`PUT /agents/{id}/channels/callers`), which replaces the list whole and
      does not change the binding's generation. Then replace the adapter
      token the removal invalidated: for the mail adapter,
      `curie cluster channel-token <agent> --kind <KIND> --address <ADDRESS>`;
      for another adapter, mint a new one through `POST /channels/token`.
   5. Remove the temporary surface, if you added one:
      `curie cluster surfaces <agent> --remove <KIND=OTHER_ADDRESS>`, or for
      Jira `--remove github=<OWNER/UNUSED_REPO>`.
   No binding keeps the old label.
4. Upgrade with `curie cluster upgrade --to <version> --forward-only`, or set
   `api.migrate.forwardOnly=true` on a direct `helm upgrade`. When the release
   also retains `FACTORY_MODEL_AUTH_MODE` in `api.extraEnv` or `worker.extraEnv`,
   use the [one combined upgrade](#upgrade-with-retained-model-auth-entries-and-0188-pending)
   below instead; either change alone is refused.

#### Upgrade with retained model auth entries and 0188 pending

This is the upgrade from the latest release to a build that carries both the
typed `factory.modelAuthMode` value and revision 0188, for a release that
selected personal mode through `FACTORY_MODEL_AUTH_MODE` in `api.extraEnv` and
`worker.extraEnv`. Run it as one upgrade. The chart refuses the retained
entries at render, and the schema check refuses the pending contract revision
without `--forward-only`, so neither fix works alone. Do the steps in this
order. Name one cluster target and carry it through every `curie cluster`
command here, the binding commands in the triage steps and `status` included:
`--context "$CONTEXT" --namespace "$NAMESPACE" --release "$RELEASE"`. Left out,
each command falls back to the kubeconfig's current context, to the
`CURIE_NAMESPACE` environment variable and then namespace `curie`, and to
release `curie`, any of which may be another installation. `--context` is a
flag of `curie cluster` itself, so it may sit before or after the subcommand.
The binding commands (`surfaces`, `callers`, `kill`, `work-items`, `versions`,
`delete`, `deploy`) also talk to the platform API, and when `CURIE_API_URL` is
set (or `--api-url` passed) they dial that URL directly and ignore the context,
namespace and release for that call. Unset it, or point it at the target
release's API, and likewise `CURIE_API_KEY`, before running them.

1. Finish [an existing triage binding](#before-upgrading-an-existing-triage-binding)
   steps 1 to 3 when the release has such a binding, with the same target on
   every command there.
2. Back up the database. `--forward-only` gives up the patch rollback window
   (see [cluster upgrade](#curie-cluster-upgrade)).
3. Write a private values file that repeats each list without the variable
   (keep every other entry; use `[]` for a list that becomes empty) and sets
   the mode. A values file replaces a list whole, so these lists win over the
   retained ones, and the upgrade renders `FACTORY_MODEL_AUTH_MODE=personal`
   once in each of the API and the worker:

   ```yaml
   # model-auth-mode.yaml
   factory:
     modelAuthMode: personal
   api:
     extraEnv:
       - name: ACME_API_EXTENSION   # every other retained api entry, unchanged
         value: kept
   worker:
     extraEnv: []
   ```

4. Make sure the target checks ran, then rehearse. `--to <version>` is the
   release you are upgrading to; its chart is the release asset the CLI
   downloads. A dry run does not download it. When the archive is not already
   cached, the dry run skips the rendered-chart, live-schema and Helm timeout
   checks, prints `phase validate pending: chart metadata, schema
   compatibility, and Helm timeout after release chart download from <url> to
   <path>`, and can still exit 0. That exit proves only the retained
   configuration checks. Warm the cache first by saving the asset at the
   `<path>` that line names (by default
   `${XDG_CACHE_HOME:-$HOME/.cache}/curie/v<version>/curie-<version>.tgz`, from
   `https://github.com/curie-eng/curie/releases/download/v<version>/curie-<version>.tgz`),
   then rerun. Stop if the plan still prints `phase validate pending`:
   validation did not run. A plan that ends in a validate refusal exits
   nonzero:

   ```bash
   curie cluster upgrade --context "$CONTEXT" \
     --namespace "$NAMESPACE" --release "$RELEASE" \
     --to <version> --values-file model-auth-mode.yaml --forward-only --dry-run
   ```

5. Run the same command with `--yes` in place of `--dry-run`. A real run
   downloads the archive before Validate and refuses to start on a pending
   release chart, so its checks always run, before Apply. Require a successful
   exit, exact convergence and a passed canary, then confirm
   `curie cluster status --context "$CONTEXT" --namespace "$NAMESPACE"
   --release "$RELEASE"` prints `factory model auth mode: personal`.

On a direct `helm upgrade` instead of the CLI, pass the same file and the
forward-only value in one command, against the same target:
`helm upgrade "$RELEASE" <chart> --kube-context "$CONTEXT" -n "$NAMESPACE"
--reset-then-reuse-values -f model-auth-mode.yaml
--set api.migrate.forwardOnly=true --timeout <minimum>s`. It has none of the
CLI's validation, and its guarantees differ (see
[Factory triage removal](#factory-triage-removal-alembic-revision-0188)). Setting only
`factory.modelAuthMode` while the old entries are retained still fails the
render. Later mode changes need only
`curie cluster factory --model-auth-mode <mode>`.

### Before you upgrade, check what would be removed

```bash
curie diff -f curie.yaml
```

`diff` reads the release's live StatefulSets and renders the target chart, so a
stateful component that chart would DELETE is reported directly as
`stateful_removals` and counted in `changes`, instead of surfacing as an
ordinary value add. A non-empty list is not a routine change count: `curie
apply` on that same file will REFUSE.

`migration` names the object-store rename (`minio` → `rustfs`) that `curie
apply --migrate-store` carries the data across. Its absence beside a non-empty
`stateful_removals` means there is no automatic carry -- a store disabled
through the chart's own BYO gate (`postgres.deploy: false`) removes a component
`--migrate-store` has nothing to move.

`chart_version_differs: true` means the value-level entry comparison cannot see
a NON-STATEFUL component added, removed, or renamed between versions. A renamed
component's old keys appear as ordinary resets, which reads far milder than the
swap it would be. Stateful components are the exception: those come from the
live read above, whatever the chart versions say.

`curie diff --chart <ref>` points the comparison at the same chart `curie apply
--chart <ref>` would use, and reports that chart's version as the target. A dev
build run outside a source checkout needs it, since resolving and rendering a
chart is now part of `diff`.

`curie apply` refuses outright when the upgrade would delete a StatefulSet the
release is running, and names it. `--migrate-store` is the option to reach
for: apply stages the object store, upgrades, loads it back, and verifies it,
all in one command, so the store's data survives. It carries the object store
only; if the same upgrade would also delete another stateful component, apply
still refuses and names that component, since `--migrate-store` gives it no
way to carry that data too. It is opt-in rather than automatic because the
migration has a window where the store is empty and the bot cannot answer, so
an apply that only changes a log level must never silently start moving data.
`--allow-stateful-removal` proceeds WITHOUT the data instead, for a store you
genuinely intend to discard. The two flags are
mutually exclusive: passing both is rejected by the parser with a nonzero
exit, never silently resolved by picking one.

If `curie apply` cannot read the cluster to run this check (an unreachable or
erroring apiserver), it now fails rather than assuming nothing is at risk. An
unreachable cluster classifies as transient (exit code 3), so an automation
loop can retry the same command. This also applies to `--dry-run`: a dry run
that could not read the cluster cannot honestly claim the store is safe, so it
now errors instead of printing a plan.

`curie diff` fails closed the same way, and classifies the same: it mutates
nothing and resolves no credential (an unresolvable one is reported, never
fatal), but answering "no removals" when the cluster read failed is the false
assurance this check exists to prevent.

Without the CLI, the same check by hand:

```bash
# what the release runs today
kubectl get sts -n <ns> --no-headers | awk '{print $1}'
# what the target chart would render
helm template <release> <chart> -n <ns> -f values.yaml \
  | awk '/^kind: StatefulSet/{f=1} f&&/^  name:/{print $2; f=0}'
```

Anything in the first list and not the second is about to be deleted.

### Pass a values FILE, not `--reuse-values`

`--reuse-values` does not merge the new chart's defaults, so any value key the
new chart introduces is simply absent. Upgrading across a chart that adds a
component fails outright:

```
Error: UPGRADE FAILED: template: <a template referencing a NEW value key>:
  executing ... at <.Values.rustfs.deploy>: nil pointer evaluating interface {}.deploy
```

Capture the release's current values and pass them as a file instead. That
merges over the new chart's defaults, so new keys get their defaults and your
settings are preserved -- including the generated store passwords, which must be
re-supplied or the upgrade rotates them out from under a running database.

```bash
helm get values <release> -n <ns> -o yaml > values.yaml
helm upgrade <release> <chart> -n <ns> -f values.yaml --timeout <minimum>s
```

Set `<minimum>` from the `curie.ai/minimum-helm-timeout-seconds` annotation on
the chart's rendered pre-upgrade drain Job, using the same chart, values file,
and overrides as the upgrade. That annotation accounts for the effective drain
wait, the Job's 120 second allowance, the effective worker termination grace,
and 60 seconds for scheduling and Helm operations. The default is 21900 seconds.
Raising `worker.deliveryBudgetSeconds` raises the effective drain wait and
termination grace automatically, so read the annotation for the customized
values instead of reusing the default timeout.

`curie cluster up` and `curie apply` preserve values without asking the operator
to choose `--reuse-values` versus `--reset-then-reuse-values`. They persist
`config.schemaVersion` on the release, run pure migrations from supported
v0.8.x user values onto the v0.9.0 schema (legacy extraEnv entries with a
first-class successor, external Secret references), and overlay the result so
new chart defaults still apply. A second upgrade with no input change is a
no-op. Plan and diff output stay redacted.

### Migrating the bundle store (0.5.x → 0.6.0, `minio` → `rustfs`)

0.6.0 renamed the in-cluster object store. The chart cannot migrate it for you,
and the store is on the hot path of **every** turn: each Slack thread creates a
sandbox whose `bundle-fetch` init container downloads the bundle before the
runner starts. An empty store means the bot stops answering, not merely that
rollbacks break.

Export first, upgrade second, import third. The export and the rollback point
are both taken while the old store is still up.

```bash
# 1. Export every object while MinIO is still running
STAGE=/var/lib/curie-bundle-migration && mkdir -p "$STAGE"
aws configure set default.s3.addressing_style path
IP=$(kubectl get svc -n <ns> <release>-minio -o jsonpath='{.spec.clusterIP}')
export AWS_ACCESS_KEY_ID=minio
export AWS_SECRET_ACCESS_KEY=$(kubectl get secret -n <ns> <release>-secrets \
  -o jsonpath='{.data.minioRootPassword}' | base64 -d)
aws s3 sync s3://curie-bundles "$STAGE" --endpoint-url "http://$IP:9000"
find "$STAGE" -type f | wc -l          # note this count

# 2. Rollback point
helm get values <release> -n <ns> -o yaml > values.yaml
helm list -n <ns>                       # note the revision

# 3. Upgrade
helm upgrade <release> <chart> -n <ns> -f values.yaml --timeout <minimum>s

# 4. Import into RustFS
IP=$(kubectl get svc -n <ns> <release>-rustfs -o jsonpath='{.spec.clusterIP}')
export AWS_ACCESS_KEY_ID=rustfs
export AWS_SECRET_ACCESS_KEY=$(kubectl get secret -n <ns> <release>-secrets \
  -o jsonpath='{.data.rustfsSecretKey}' | base64 -d)
aws s3 mb s3://curie-bundles --endpoint-url "http://$IP:9000"
aws s3 sync "$STAGE" s3://curie-bundles --endpoint-url "http://$IP:9000"
```

Verify by object, not by total. Compare name-and-size for every object, and
checksum at least the bundle each active deployment points at -- `head-object`'s
ETag is the MD5 for a single-part upload:

```bash
aws s3api head-object --bucket curie-bundles --key "<active bundle key>" \
  --endpoint-url "http://$IP:9000" --query ETag --output text
md5sum "$STAGE/<active bundle key>"
```

A byte total is not enough on its own: a concurrent `git push` can legitimately
add an object mid-migration, so counts and totals can differ for a benign
reason. Diffing per object tells the two cases apart.

**The bot is down between steps 3 and 4** -- the store exists but is empty. The
window is however long the copy takes (seconds for a small install). Do it
deliberately rather than discovering it.

**Rolling back.** `helm rollback <release> <revision> -n <ns>` restores the
previous chart. Deleting a StatefulSet does not delete the PVCs its
`volumeClaimTemplates` created, so the old store's volume survives the upgrade
and the rollback re-attaches it with the data intact. Keep the export anyway.

### Approvals pending across a worker roll

An upgrade restarts the worker, and an approval can easily be pending for hours
or days -- so approvals routinely straddle a roll. The worker remembers where it
posted each Slack approval card so it can settle that card (strip the
Approve/Reject buttons) when the approval is resolved out of band or EXPIRES.
That memory used to be keyed by conversation and is now keyed by approval id.

A resolution through the buttons carries its own card location, so it settles
either way. An **expiry** carries no click: if the worker cannot find the
remembered card, the expired approval keeps buttons that answer every later
click with an error.

**No operator action is required.** On startup the worker moves any remaining
conversation-keyed entries onto their approval id once, so those approvals
settle normally. The pass is best-effort and cannot fail startup; if Valkey is
unreachable at that moment the affected cards simply stay live until their
memory lapses (14 days).

One narrow window stays open while the roll is in progress. The startup pass
runs once, so it cannot see an entry written after it finished -- and a replica
still on the old build keeps serving, and keeps recording cards the old way,
until it is replaced. An approval created by such a replica after the new one
started can therefore still keep live buttons if it later expires. The window
closes on its own once the roll completes and every replica is on the new
build; anything missed lapses with its existing 14 day memory.

One residual case is not recoverable: a card remembered by a build old enough
that the entry did not record which approval it belonged to cannot be paired
with anything. If such an approval expires, its message keeps its buttons.
Edit or delete that Slack message by hand, or ignore it -- the approval itself
is expired in the API either way, so a click on it cannot approve anything.

## When the schema upgrade refuses over an approval's reply identity

Two revisions record where an approval's reply has to go back through:
`0022` writes `approvals.reply_kind`, and `0024` writes the `reply_adapter`
that names the egress identity authenticating it. Both establish that from the
bindings the installation actually has, and both **refuse** rather than guess
when a row's identity cannot be established. An upgrade that stops here fails
the `-schema-migrate` Job with a message naming every offending approval id.

Nothing is deleted and no approval is settled to clear it. Deleting the row
destroys the audit history, and settling one does not help anyway: neither
preflight reads `status`. The supported recovery is a round trip.

### 1. Report

**Read the failed Job's log.** The refusal is self-sufficient: it lists every
approval the migration could not reconstruct, its `reply_channel`, its status
and why it could not be reconstructed, and then prints a declaration document
skeleton with one entry per row, ready to fill in.

```sh
kubectl -n curie logs job/curie-schema-migrate
```

That matters rather than being a convenience. `schema_compat.json` sets the
minimum schema the API serves to its own head, so the API that answers the
identity report **refuses to start against a pre-head schema** -- and a blocked
installation is on one by definition. On an installation that is *not* blocked,
the same facts come from the CLI:

```sh
curie --json cluster approvals <agent> --report-identity > identity-report.json
```

Two things about that command line are not optional. `cluster approvals` takes
a **required positional agent**, so the command has to name one even though this
report is installation-wide and ignores it -- pass any existing agent. And the
report is a payload, so it needs the global **`--json`** flag: the default human
output summarizes the facts and does not emit a document you can feed back.

The CLI wraps the report under `identity_report`, which carries `approvals`
(one facts entry per approval) and `declarations` (the skeleton, one entry per
row, every field but the id left for you). Lift the skeleton into the document
the migration consumes:

```sh
jq '{declarations: .identity_report.declarations}' identity-report.json > declarations.json
```

That is the same document the failed Job prints, in the same shape.

### 2. Declare

Fill the skeleton in by hand. It is a statement that a human knows what the
approval was **raised** on -- not what its address happens to be bound to now,
which is the thing the schema already cannot tell.

```json
{
  "declarations": [
    {
      "approval_id": "0f2b1d6e-...",
      "reply_kind": "email",
      "reply_adapter": "smtp-primary",
      "actor": "U0OPERATOR",
      "reason": "raised on the smtp-primary egress, retired since"
    }
  ]
}
```

Every field is required. `reply_adapter` may be `null`, and only `null`, for a
Slack row, which legitimately has no adapter. A document that is unparseable,
missing a field, or naming an approval the migration does not report is refused
whole: none of its declarations are applied, and the refusal names the file and
the offending entry. A declaration for a row the migration **can** reconstruct
is also refused -- the migration's own answer wins, because overriding
provenance the schema can still prove is a rewrite, not a recovery.

### 3. Supply it to the upgrade

The document is mounted from a Secret you create, never passed as a Helm value:
`helm get values` would keep an inline declaration in the release forever and
re-apply it to every later upgrade, whereas a Secret can be deleted afterwards,
which makes the grant single-use.

```sh
kubectl -n curie create secret generic curie-approval-declarations \
  --from-file=declarations.json=./declarations.json
```

Then set `api.migrate.provenanceDeclarationsSecret=curie-approval-declarations`
and run the upgrade. The Job mounts it read-only and reads it through
`CURIE_APPROVAL_PROVENANCE_DECLARATIONS`. Delete the Secret and unset the value
once the upgrade succeeds; a document left mounted that names an
already-migrated approval produces a loud refusal on the next upgrade rather
than silently re-applying.

### 4. Read the record back

Each honored declaration appends exactly one `approval_audit_entries` row, so
the bypass is attributed and reviewable rather than silent:

```sql
SELECT approval_id, actor, reason, evidence
FROM curie.approval_audit_entries
WHERE action = 'provenance_declaration_honored'
ORDER BY created_at;
```

`evidence` carries the declared kind and adapter, the revision that honored it,
and the reason the migration could not reconstruct the row on its own.

### The fence, and why your API stays up

Both revisions take `curie.agent_channels` and then `curie.approvals` in ACCESS
EXCLUSIVE for the length of their own transaction, so the preflight, the
backfill and the constraint tightening are one unit and a binding cannot be
re-pointed in the middle of them. A concurrent approval insert or binding write
**blocks and then succeeds**: an in-flight turn's approval request is queued,
never refused.

The mode is the strongest one each revision needs, taken up front on purpose.
A weaker fence would let a reader through, but the revision's own `ADD COLUMN`
needs ACCESS EXCLUSIVE anyway, so the fence would have to be upgraded mid
transaction -- and an ordinary resolver that reads an approval and then writes
its decision closes that cycle, which PostgreSQL breaks by aborting one side.
Taking the strong lock first costs concurrent reads of these two tables a brief
wait for the migration's duration, and buys back never killing a live
resolution.

The two tables are locked one after the other, `agent_channels` first, because
that is the order every writer touching both uses: deleting an agent removes its
bindings and then cascades into its approvals, and publication writes the
binding before the approval. In that order a writer cannot deadlock against the
fence. A reader can: the approval-recovery endpoint reads `approvals` and then
`agent_channels`, the opposite order, and no single order suits both. When a
read and the fence do cycle, PostgreSQL detects it after `deadlock_timeout`
(1 s by default) and aborts one side. Both outcomes are safe. An aborted
migration has changed nothing and the migrate Job retries it (`backoffLimit: 3`);
an aborted recovery read changed nothing and is answered with HTTP 409 and a
plain instruction to retry, rather than a 500.

If the fence cannot be taken inside `CURIE_MIGRATION_FENCE_LOCK_TIMEOUT_MS`
(`api.migrate.fenceLockTimeoutMs`, default 15000) the migration refuses
**before mutating anything**, names the session that held the table, and the
database is exactly as it was. Stop that writer, or raise the bound, and
re-run.

## Factory tool observations

The Kubernetes worker observes the runner selected for each GitHub factory
agent and repository. Selection uses the same repository, agent and platform
pool routing as a factory claim. The loop starts with the worker and ticks
every 300 seconds under a Postgres advisory lock. One subject's failure does
not stop the remaining subjects or the worker.

Tool facts require an immutable digest declared by the deployment: a repository
runner entry, an agent runner image digest, or the worker's platform runner
digest. A deployment whose runner is a mutable tag with no declared digest gets
`unknown` with reason `unreadable` for tools. A probe whose cluster-reported
runner digest differs from its declaration also produces `unknown` with reason
`unreadable`. Missing repository pools and stale runner bases produce `unknown`
with reason `runner_unavailable`.

The probe uses a separate short-lived claim with no workspace, bundle fetch,
model credential or connector secret. It looks up the fixed catalog in PATH
as the sandbox user with the image's default environment, without executing
catalog programs. It releases its claim and confirms removal within its
120-second budget. Capacity refusal defers the subject until another tick.

The same probe records `uname -s` and `uname -m` for its process platform.
Linux on `x86_64` or `aarch64` becomes `linux/amd64` or `linux/arm64` in the
observation digest. Missing or unsupported platform answers produce `unknown`
with reason `unreadable`. The observer needs no cluster-scoped permission.

Catalog version 1 contains `bash`, `sh`, `git`, `curl`, `wget`, `jq`, `make`,
`gcc`, `cc`, `python3`, `pip`, `uv`, `pytest`, `ruff`, `node`, `npm`, `npx`,
`pnpm`, `yarn`, `tsc`, `cargo`, `rustc`, `rustfmt`, `go`, `java`, `mvn`,
`gradle`, `ruby`, `bundle`, `php`, `composer`, `dotnet`, `docker`, `kubectl`,
`helm`, `terraform`, `psql`, `sqlite3`, `redis-cli`, `valkey-cli`, `gh` and
`shellcheck`. Versions and subcommands are outside this catalog.

Observations expire 900 seconds after their original observation time. Reading
facts or ticking an unchanged subject never extends a positive observation;
renewal requires another successful probe. Unchanged subjects reprobe when
300 seconds or less remain, keeping the old rows readable until replacement.
A changed selection, configuration or catalog deletes old rows before
replacement. The API reads these cached rows without starting a run or
accepting uploaded observations. A name outside
the current catalog answers `unknown` with reason `outside_catalog`; missing or
expired observations remain `unknown`.

The separate `docker` service fact is `configured` only when the selected
repository runner enables per-claim daemon provisioning. It never claims the
daemon has been observed healthy. Other services remain `unknown`.

## Which claim env reaches which sandbox container

Almost nobody writes a `SandboxClaim` by hand -- the worker creates them. But
reproducing a sandbox by hand is the normal way to build a proof, a bug repro,
or a support investigation, and the claim's env has a shape that is easy to get
wrong in a way that looks like success.

A sandbox pod runs up to three staging **init containers** before the runner
starts: `bundle-fetch` and `bundle-extract` pull the plugin bundle out of the
object store into `CURIE_PLUGIN_DIR`, and `workspace-init` fetches and unpacks
the repository workspace. Each one reads its own env.

A `SandboxClaim` env entry carries an optional `containerName`. **An entry with
no `containerName` is injected into the runner container only** -- the
`envVarsInjectionPolicy: Overrides` on the SandboxTemplate governs which side
wins for a container the entry names, not which containers it reaches. So an
entry the init containers need must be repeated once per init container, each
with an explicit `containerName`:

```yaml
spec:
  env:
    # Reaches the runner only -- correct for runner-side keys.
    - name: CURIE_SESSION_ID
      value: thread-42
    # Staging keys must be repeated per init container.
    - name: CURIE_BUNDLE_REF
      value: bundles/my-agent-v7.tgz
    - name: CURIE_BUNDLE_REF
      value: bundles/my-agent-v7.tgz
      containerName: bundle-fetch
    - name: CURIE_BUNDLE_REF
      value: bundles/my-agent-v7.tgz
      containerName: bundle-extract
```

| Env | Claim-settable? | Who consumes it |
|---|---|---|
| `CURIE_BUNDLE_REF` | Yes -- runner **and** `containerName: bundle-fetch` **and** `containerName: bundle-extract` | The init pair fetches and extracts the bundle; the runner reads the ref only to diagnose a staging failure. |
| `CURIE_WORKSPACE_REF` | Yes -- `containerName: workspace-init` only | `workspace-init`. Deliberately NOT injected into the runner: it is a short-lived signed URL and the claim is plaintext in etcd. |
| `CURIE_WORKSPACE_SHA256` | Yes -- `containerName: workspace-init` only | `workspace-init`, to verify the fetched archive. |
| Scoped tokens (`CURIE_RUNNER_TOKEN`, `CURIE_HISTORY_TOKEN`, `CURIE_MEMORY_TOKEN`, `CURIE_STATE_TOKEN`, `CURIE_PROGRESS_TOKEN`, `CURIE_ISSUE_READ_TOKEN`, `CURIE_CONNECTOR_CALLER_TOKEN`) | Don't. Worker-filtered, not schema-rejected | The runner, from a per-claim Secret (`<claim>-tokens`) that a per-claim SandboxTemplate copy reads by `secretKeyRef`. The Secret, template and a `replicas: 0` warm pool are garbage-collected with the claim, and the reaper sweeps orphans. Same plaintext-in-etcd caveat for a hand-written claim. |
| `CURIE_SESSION_ID`, `CURIE_HISTORY_REF`, `CURIE_PLUGIN_DIR`, and the rest of the boot env | Yes -- runner, no `containerName` | The runner. |
| `CURIE_CREDENTIALS` | Don't. Worker-filtered, not schema-rejected | The runner, from the chart Secret's `secretKeyRef`. The worker strips this key off every claim it writes; a claim you write yourself is not filtered, and the value would sit in plaintext in etcd. |
| Per-agent connector secrets (the keys named by `CURIE_CONNECTOR_SECRET_KEYS`) | Don't. Worker-filtered, not schema-rejected | The runner, from the per-agent SandboxTemplate's `secretKeyRef`. Same plaintext-in-etcd caveat. |
| `S3_ENDPOINT`, `BUNDLE_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `AWS_*` | Don't. Chart-managed defaults | `bundle-fetch`. Wired from values and Secrets, not a per-claim decision. An explicitly targeted claim entry would override them under `Overrides`. |

**Nothing on this list is enforced by the CRD.** The vendored `SandboxClaim`
schema accepts any env name, and `envVarsInjectionPolicy: Overrides` means a
claim entry that names a container wins over the template's own value for it.
The "Don't" rows above are the worker's discipline and the chart's wiring, both
of which a hand-written claim bypasses entirely. Treat them as what you must not
do, not as what you cannot do -- in particular, a credential you put on a claim
is persisted in plaintext in etcd and nothing will stop you.

**How the mistake shows up.** It does not look like a mistake. Every init
container exits 0 -- an empty ref is its documented no-op path, which is what a
warm or unbound pod needs. The claim reports `Pod is Running but not Ready`, and
the runner crash-loops on `[manifest.missing]`, which reads like a broken
bundle. Two things now name the real cause:

- each staging init container logs, on its no-op path, that a `spec.env` entry
  with no `containerName` reaches the runner only, and which `containerName` to
  add (`kubectl logs <pod> -c bundle-fetch`);
- the runner refuses to boot with `CURIE_BUNDLE_REF` set over an empty plugin
  dir, and says so in those terms instead of blaming the bundle.

## Langfuse v4 read APIs

For a Langfuse v4 backend, set `LANGFUSE_API_VERSION=v4` on the API process.
The default is `v3`, which keeps the legacy reads used by the bundled v3 server.
With Helm, set this through `api.extraEnv`; for a local Compose override, add it
under the API service's `environment`.

The setting switches trace and observation reads to Observations API v2 and
aggregate reads to Metrics API v2. The worker evaluation recorder sends trace
spans over OTLP/HTTP and submits eval scores through the Langfuse score
ingestion path supported by v4 in `events_only` mode.

In v4, run counts and latency aggregates use logical root observations rather
than trace rows. If a trace contains several application roots, each root
contributes to these aggregates. Do not compare the v3 and v4 aggregate counts
as if their units were identical.

The Runs list scans up to 5,000 matching observations to find the most
recently active trace IDs. Each listed trace and each exact read use the
earliest logical root for the summary, or the earliest exported observation
if the project has no logical root. The summary timestamp is that observation's
start time. The eval matrix groups matching tagged observations by trace ID and
uses the same root preference within its scan. A read that requires complete
results returns an upstream error when it exceeds the pagination bound.

## API database pool bounds

The API serves its requests from one main database pool of 15 connections
(5 plus 10 overflow). The readiness check and the worker's request heartbeat
use a separate liveness pool of 4 connections, which gets the same connect,
command, session and keepalive bounds, so they keep answering while the main
pool is exhausted. The database and Valkey waits listed here are bounded,
so a holder stuck on one of them releases its connection. A quarantined
identity write lease is the exception: it keeps its connection by design
until the process exits, and only a restart clears it, which is what the
`/health` backstop below is for. Set any of these through `api.extraEnv`; no chart
template change is needed. A value of 0 is accepted only where the table says
so.

| Variable | Default | What it bounds |
|---|---|---|
| `DB_POOL_TIMEOUT_SECONDS` | `30` | How long a request waits for a free slot in the main pool before it fails. Opening a new connection in that slot, or checking an idle one, comes after this wait and has its own bounds below. |
| `DB_CONNECT_TIMEOUT_SECONDS` | `10` | The driver's handshake when it opens one database connection. |
| `DB_COMMAND_TIMEOUT_SECONDS` | `75` | One database call when the server never answers, for example a dead TCP flow. Above the statement timeout on purpose, so on a healthy connection the server's own timeout fires first and the connection stays reusable. 0 disables it. |
| `DB_STATEMENT_TIMEOUT_SECONDS` | `60` | Postgres `statement_timeout`. 0 leaves the server's setting. |
| `DB_LOCK_TIMEOUT_SECONDS` | `30` | Postgres `lock_timeout`, advisory locks included. 0 leaves the server's setting. |
| `DB_IDLE_IN_TRANSACTION_TIMEOUT_SECONDS` | `900` | Postgres `idle_in_transaction_session_timeout`. Deliberately long, because some requests hold a transaction open across slow external calls. The server ends the session of any transaction left idle, with no statement running, for this long, even one whose request would have continued, for example a request still waiting on an external call after 901 seconds. That request fails on its next database call, and its pool connection returns when the request unwinds, not when the server ends the session. 0 leaves the server's setting. |
| `DB_TCP_KEEPALIVE_IDLE_SECONDS`, `DB_TCP_KEEPALIVE_INTERVAL_SECONDS`, `DB_TCP_KEEPALIVE_COUNT` | `30`, `10`, `3` | TCP keepalive on both ends of each connection, so a dead peer is noticed and Postgres releases a dead client's locks. With an idle of 0 the API sets neither the client socket options nor the server session settings, so whatever the operating system and the Postgres server already apply stays in effect. |
| `DB_TCP_USER_TIMEOUT_SECONDS` | `60` | Unacknowledged sent data on a database socket, which keepalive does not cover. With 0 the API does not set it, so the operating system default stays in effect. |
| `VALKEY_SOCKET_TIMEOUT_SECONDS`, `VALKEY_SOCKET_CONNECT_TIMEOUT_SECONDS` | `5`, `2` | Every Valkey command and connection the API makes, so a Valkey that stops answering cannot hold a caller, or the database connection it holds. A `socket_timeout` or `socket_connect_timeout` query parameter on `VALKEY_URL` takes precedence over these, and the API does not validate it, so keep any such value finite. |
| `IDENTITY_FENCE_ACQUIRE_TIMEOUT_SECONDS` | `30` | One deadline over an identity write's advisory lock wait and its Valkey acknowledgment. Expiry fails that write as unavailable. |
| `DB_POOL_WATCH_INTERVAL_SECONDS` | `5` | How often the pool watch samples the main pool. 0 disables the watch, and both probes then ignore the pool. |
| `DB_POOL_PROBE_TIMEOUT_SECONDS` | `1` | How long the watch's own probe checkout may wait. |
| `DB_POOL_READY_STARVED_SECONDS` | `30` | Starvation before `/ready` fails. |
| `DB_POOL_RESTART_STARVED_SECONDS` | `120` | Starvation, with the database still answering, before `/health` fails. 0 disables this part of `/health`. |

The session bounds are applied with `SET` right after each connection opens,
not as connection startup parameters. The API must connect to Postgres
directly or through a session mode connection pooler, because both these
session settings and the identity write's session advisory lock need the same
server connection across statements. A transaction mode pooler can move the
API to a different server connection between transactions, so the lock and
its unlock could land on different server sessions. A transaction mode pooler
is not supported for the API.

### Readiness, liveness and a wedged pool

The pool watch calls the main pool starved when it is at capacity and nobody,
including a one second probe checkout, has been handed a connection since its
previous sample. Once a sample has seen the pool at capacity, only a handout
counts as recovery, even when a later sample reads below capacity, because a
slot freed by a discarded connection whose replacement cannot be opened serves
nobody. A busy pool that
keeps handing out connections is never unhealthy, however long its callers
wait.

1. `/ready` keeps its database check and also answers 503 with
   `Database pool is exhausted` once the pool has been starved for
   `DB_POOL_READY_STARVED_SECONDS`. Starvation is timed from the last
   handout, or from the watch's last sample of a pool that was below
   capacity, whichever is later, so the clock can start up to one sample
   interval (5 seconds by default) before the pool actually filled. The
   default equals the default pool timeout, but the two are separate
   settings, and a request that arrived during the starvation may still be
   waiting out its own pool timeout. The chart's readiness probe then needs
   24 consecutive failures at 5 seconds (120 seconds) before the pod leaves
   the Service, so a single replica does not flap on a short stall.
2. `/health` answers 503 with `Database pool is wedged` once the pool has been
   starved for `DB_POOL_RESTART_STARVED_SECONDS` while the database still
   answers on the API's separate liveness pool. Kubernetes restarts a
   container on a failing liveness probe, not a failing readiness probe, so
   this is the restart backstop. An unreachable database never fails
   `/health`: a restart cannot help, and the API refuses to boot without its
   database. The chart's liveness probe needs 12 consecutive failures at 15
   seconds (180 seconds), so a wedged pod restarts about five minutes after
   the wedge begins.

The connection bounds above release a stuck connection on their own. A lock
wait ends at the lock timeout. A peer that has gone away is noticed by TCP
keepalive in about 60 seconds (30 seconds idle, then 3 probes 10 seconds
apart). A reply that never arrives on a connection that still looks alive
ends within about 150 seconds, twice the command timeout. Any handout clears
the starved state, so the next liveness probe succeeds, and a successful probe
is what resets the kubelet's failure count. At the defaults each of those
releases comes well before the 120 seconds of starvation plus 12 failed probes
a restart needs, so a wedge those bounds can cure does not reach one. The restart exists for holders nothing else
releases, such as a quarantined identity write lease, which keeps its
connection until the process exits by design.

The two endpoints read the watch differently. `/ready` first runs its own
query on the liveness pool and answers 503 with
`Database is unavailable` when that fails, then applies the watch's cached
pool decision. `/health` makes no database or network call: it reads only
the watch's last sample. A watch that is disabled or has stopped sampling
never fails either probe.

While the pool is at capacity the API records, on every sample, three gauges
labeled `pool="main"`: `curie.db.pool.checked_out`,
`curie.db.pool.oldest_checkout.age` (seconds) and `curie.db.pool.starved.age`
(seconds starved, 0 when not). It also logs one ERROR line on the
`curie_api.db_pool_watch` logger on the first such sample and then at most
every 30 seconds:

```text
database pool exhausted pool=main checked_out=15 capacity=15 oldest_checkout_age_s=412 starved_for_s=398 holders=[15x412s@curie_api/identity_fence.py:LINE:mutation|awaiting=FILE:LINE:FUNCTION]
```

This example is 15 identity writes parked on the identity fence's advisory
lock. Each holder is the age of its checkout, the innermost API code location
of the task holding the connection (file, line number and function), and the
innermost call it is waiting in, by file name, line number and function,
oldest first and grouped with a count when identical. The walk follows a task
into the body of an async context manager, so a write waiting inside the
fence names `mutation` rather than the request middleware that entered it.
Whether that innermost call is in the database driver or the Valkey client
says whether the write waits on the lock or on its Valkey acknowledgment.
The real line carries values where this example shows `LINE`, `FILE` and
`FUNCTION`. A holder whose task has finished prints `unknown`. The line
carries no SQL, parameters or exception text.

## Known gotchas

Notes from the first installs of the chart on fresh clusters, kept for the
next operator.

- **A hand-written `SandboxClaim`'s `spec.env` reaches the runner container
  only** unless each entry names a `containerName`. Staging a plugin bundle or a
  workspace by hand therefore needs the entry repeated per init container --
  see [Which claim env reaches which sandbox container](#which-claim-env-reaches-which-sandbox-container)
  above. It used to fail silently: every init container exited 0 (#2612).

**The agent-sandbox controller is enabled by default.** The chart ships the
agent-sandbox CRDs and deploys the vendored controller when
`agentSandbox.controller.deploy=true`, which is the default. A cluster that
has the CRDs but no controller silently never binds claims. Plain `cluster up`
keeps the default when the controller is absent. It infers
`agentSandbox.controller.deploy=false` for a Deployment owned by another Helm
release, or for a healthy unowned external controller whose named container
image is compatible with the vendored chart image. Unowned reuse requires an
Available Deployment at its current generation, with at least one desired
replica, all replicas updated, ready and available and none unavailable. Unhealthy, incompatible or
unreadable controller data blocks reuse.

- **gVisor stays off without runsc on the node.** Use the
  `values-e2e-nogvisor` overlay on nodes without `runsc`. All other
  security rails were verified ON in the first fresh-cluster install:
  default-deny egress, metadata-endpoint block, read-only rootfs, non-root,
  and per-agent secret isolation.
- **langfuse-web restarts ~2x during first boot** while ClickHouse and
  Postgres come up, then stabilizes. This is startup ordering, not a
  crashloop; do not treat the early restarts as a failure.
- **Exactly one Curie release may connect to a given Slack app.** Slack Socket
  Mode fans events across every connected client, so two releases sharing one
  app silently split mentions. Give each long-lived release its own app. If a
  second dispatcher is already connected, stop the extra client; do not retry
  mentions or approval clicks hoping Slack picks the owner. Leave-unacked
  approval routing is not an operator retry procedure. See
  [Slack's multiple-connections contract](https://docs.slack.dev/apis/events-api/using-socket-mode/#using-multiple-connections).
- **kube-router applies NetworkPolicy a few seconds after pod start.** A
  brand-new pod can see open egress for the first seconds before the policy
  lands. This is functionally irrelevant for runners (the first model call
  comes later) but worth knowing when reading probe output from the first
  seconds of a pod's life.


## Refused factory trigger labels

`curie.factory.intake.notice.oldest_owed_age_seconds` is the age of the oldest
refusal notice still awaiting its App-owned issue comment, zero when none is
owed. The API records refusals in `factory_intake_notices` independently of
work items and retries delivery with capped backoff beside status-comment
synchronization. A growing age means issue-visible answers are delayed;
check GitHub availability and the factory App's comment permissions.


## Factory polling cadence

Polling intake has its own start-to-start timer on the GitHub tracker's
`poll_interval_s`, 45 seconds by default. The label pass reads all repositories
and delivers its new status comments and refusal notices before review, comment
and cancellation traffic. That later traffic stops at the next label deadline
and rotates its first repository. The five second delivery loops retry owed
answers and recover existing comments by their markers.

A trigger label that remains on an open issue is answered within 60 seconds of
its event or intake recovery, whichever is later, within this polling envelope:

| Bound | Limit |
| --- | --- |
| Served repositories | 20 |
| Bound trigger labels per repository | 4 |
| Open labeled issues per repository | 50, one listing page per label |
| Unanswered events per pass | 10, in any distribution |
| Events per labeled issue | 99, one response |
| Comments per labeled issue | 200, three responses |
| Labels per labeled issue | 99, one response |
| Pull requests of any state per repository | 2,500, 25 pages of 100 |
| Tracker response time | 200 milliseconds |
| Tracker and factory credential | Available |

The cold-cache label pass, including answer delivery, has a 15 second budget.
Repositories and issues within a repository each have a concurrency limit of ten.
Publication discovery shares one complete repository listing within each pass.
Webhook intake keeps its separate reconciler interval and has no polling promise.
A label removed before the next pass may never be observed.

`curie.factory.intake.label_pass.age_seconds`, labeled by `repository`, records
the age since that repository's last clean label pass at each completion. A
retried row leaves the reference time unchanged. Outside the envelope, the age
and `curie.factory.intake.notice.oldest_owed_age_seconds` show delayed intake
and delayed refusal delivery respectively. Repository labels are bounded to
20 values, with additional repositories sharing `other`.

## GitHub account linking

For a personal-mode installation with Console organization sign-in, register
`https://console.example.com/api/identity/me/github-link/callback` as a callback
URL in the factory GitHub App settings. Use your Console origin in place of
`https://console.example.com`. Set `factory.githubAppClientId` to the App OAuth
client id, `factory.githubAppClientSecretExistingSecret` to an existing Secret
in the release namespace, and `factory.githubAppClientSecretExistingSecretKey`
to its client-secret key. These become `FACTORY_GITHUB_APP_CLIENT_ID` and
`FACTORY_GITHUB_APP_CLIENT_SECRET` in the API. Keep the client secret in that
Secret, outside Helm values and release history.

People can then use **Settings > Claude plan > Link GitHub** to prove ownership
of their GitHub account. Curie reads the numeric account id, revokes the
short-lived user token, and retains only the account link and display login.
Without both client settings, the linking action is hidden and its routes
answer 404. GitHub Enterprise Server uses the factory code host web and API
bases. The callback requires HTTPS on the Console origin.

### Account linking in service mode

On an installation with `factory.modelAuthMode: service`, a person whose mention
in a factory run's Slack thread is refused because no account is linked to them
gets a private message with a **Link your accounts** button
([ADR 0322](adr/0322-service-installations-link-accounts-through-github-sign-in.md)).
They sign in with GitHub, check the two account names, confirm, and send their
message again. The link works once, for 10 minutes. Linking gives no permission:
Curie still reads the person's current repository access from GitHub each time.

Set it up once:

1. In the factory GitHub App's settings, under **Identifying and authorizing
   users**, add the callback URL
   `https://console.example.com/api/identity/connect/github/callback`, with your
   Console origin in place of `https://console.example.com`. It must match exactly.
   GitHub redirects the person's browser there, so the address has to open from
   their browser and does not have to be public.
2. On the same page, copy the **Client ID** and generate a client secret. Store
   the secret in a Kubernetes Secret in the release namespace.
3. Set these values and upgrade the release:

   ```yaml
   console:
     origin: https://console.example.com
   factory:
     githubAppClientId: Iv1.example
     githubAppClientSecretExistingSecret: acme-github-oauth
     githubAppClientSecretExistingSecretKey: clientSecret
   ```

The Console must be served over `https` at that origin, with `/api` passed on to
the API as the bundled Console image does. An installation that already uses
Console organization sign-in keeps the origin and path of `CURIE_OIDC_REDIRECT_URI`
instead of `console.origin`. The App needs no additional permission. The Slack
app needs `app_mentions:read` and `chat:write`, which it already has. With
`users:read` and `team:read` the page also shows the person's Slack name and
workspace name; without them it shows the ids only.

Until every value is set, the private message names the ones that are missing.
Curie cannot check step 1: when the callback URL is not registered, GitHub shows
the person a `redirect_uri` error. Try the link once yourself after the setup.
`factory.accountLinking: false` turns the offer off: open links stop working,
existing links stay, and an unlinked person reads only the thread's refusal. This flow is not offered in personal mode, on a tenant with
a configured directory or HTTP identity authority, or for a repository outside
the configured GitHub host.

One person has one Slack account per workspace and one GitHub account per host.
An account that belongs to someone else is refused and never moved. To see who
is linked, and to remove a link:

```bash
curie cluster account-links
curie cluster account-links --unlink <LINK_ID>
```

A removed link stops counting at the person's next message, and they can link
the account again. Remove the links of a person who confirmed a link that
someone else sent them: the Slack account in the pair could otherwise use their
repository permission in factory threads.

### Factory voice drafts

The API provides the recognition and draft lifecycle used by factory voice
adapters. Receiving messages also requires a release with the corresponding
source adapter installed and configured. For Helm installations, set
`factory.voiceModelClaim` to the name of a pre-populated PVC in the release
namespace. This mounts the claim read-only at `/var/run/curie/voice` and enables
`FACTORY_VOICE_ENABLED=true` for the API. An empty claim name leaves recognition off.

Place `ggml-base.en.bin` in the root of the claim. The Linux API distribution
uses the CPU build of pywhispercpp. The expected SHA-256 is
`a03779c86df3323075f5e796cb2ce5029f00ec8869eee3fdfb897afe36c6d002`.
Obtain the file from the pinned model repository during provisioning and verify
it before mounting the volume. A missing file or different digest disables
recognition. For a standalone API, set `FACTORY_VOICE_MODEL_PATH` to the
mounted file. [Model weights](https://huggingface.co/ggerganov/whisper.cpp/blob/5359861c739e955e79d9a303bcbc70fb988958b1/ggml-base.en.bin)

Budget memory for the API and its recognition child together. A one-CPU run
of the short synthetic fixtures used 311 MiB peak child RSS. Longer recordings
can use more. Set the API request and limit for the deployment’s observed API
usage plus child memory.

A source adapter reopens the original attachment for a pending draft and posts
the transcript in the original conversation. Reply with `edit <code> <text>`
to replace the displayed text, `confirm <code>` to submit it, or `reject <code>`
to close the draft. An edit acknowledges the draft ID. The adapter then delivers
the edited text with its new code, retrying delivery after an interruption. The
deadline runs from intake.
`FACTORY_VOICE_DRAFT_TTL_SECONDS` defaults to 900. Expiry and terminal decisions
remove detailed source data and the transcript. A small receipt remains for
deduplication indefinitely. The API checks for expired drafts every minute.
With voice disabled, the sweep releases its database connection and stops
as soon as no draft holds source data.
Before rolling back to an API version without retention support, stop intake
and let the current API purge outstanding drafts after their deadlines.
The confirmation response reports whether steering queued the
guidance or applied it to an execution request.

### Slack voice feedback in a factory run thread

Factory voice feedback is off by default. With the voice service enabled, use
a threaded app mention for the clip. Invite the app into the source channel.
Its bot token needs `app_mentions:read` to receive the mention, `users:read`
to verify its app identity, `files:read` to read the clip, and `chat:write` to
deliver the draft. Reading the original message also requires the channel's
history scope (`channels:history` for a public channel or `groups:history`
for a private channel). Curie checks the sender's linked identity and current
factory feedback permissions before retrieving any bytes. When Slack omits the
duration, the gateway still caps the download at the smaller of its file limit
and 10 MiB. The decoder enforces the five-minute limit before recognition.

When the transcript arrives, mention the same app in the same thread with
`confirm <code>` to submit the displayed text, `reject <code>` to close the
draft, or `edit <code> <replacement text>` to request a correction. An edit
produces a new code. Only the original author can confirm it. A queued
acknowledgment means the factory has accepted guidance. An applied
acknowledgment identifies guidance consumed by an execution.

A deployed local Socket Mode replay transcribed a WebM clip and applied one
confirmed Retry label edit to the same pull request, preserving the timeout.
The WAV case exercised silence refusal. The AAC case exercised expiration of
the source receipt without checking its transcript. Live Slack delivery with
an app mention, the download fields, native clip encoding and workspace
permissions remain unverified.
