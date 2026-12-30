# charts/curie

The umbrella Helm chart that installs the whole Curie (Relay) stack on a
single node. It installs the backing-store stack (Langfuse + Postgres + Valkey +
ClickHouse + RustFS + OTel Collector, dev profile, BYO (bring-your-own)
toggles, the three preflights) plus the security rails as chart defaults.

The chart is a direct port of the proven `compose.dev.yaml` dev stack: same
images and the same headless-bootstrapped Langfuse dev project. The chart
ClickHouse default is `:25.12.11.4` (AVX required on x86, coupled to
`langfuse.image.tag`) while compose stays on `:24.8.14.39` so an SSE4.2-only
developer host can still boot the local stack; both sides name a patch build
rather than a moving `25.12` / `24.8` alias (#2319). Rather than vendoring the upstream Langfuse chart and its
Bitnami subcharts, each component is a first-class template here -- this keeps
the single-node footprint controllable and avoids the Bitnami-catalog
(`bitnamilegacy/*`) instability. It still follows the Langfuse chart *idiom*:
every backing store is toggle-gated with a single-block bring-your-own surface.

## Install a released chart

Add the public chart repository, refresh its index, and confirm the available
Curie versions before installing:

```bash
helm repo add curie https://raw.githubusercontent.com/curie-eng/curie/gh-pages
helm repo update
helm search repo curie/curie --versions
helm install curie curie/curie --namespace curie --create-namespace
```

The Helm index supplies discovery and download metadata only. It does not
verify the release signature or provenance. Follow the
[release verification instructions](../../docs/release-verification.md) when
you need that stronger guarantee.

## Install from a source checkout

The defaults are the flagship path: GHCR (GitHub Container Registry) images, the runner substrate and its
controller on, a modest single-node footprint, and graceful degradation when the
cluster lacks Slack tokens or runsc. So a fresh install is two commands.

**Step 1 -- bare install.** Nothing to build, no overlays, no `--set`:

```bash
helm install curie charts/curie -n curie --create-namespace
kubectl get pods -n curie -w
```

This brings up the full stack (Langfuse + stores + OTel), the four app services
from GHCR, and the runner sandbox substrate. Two things degrade gracefully so the
install is green with zero secrets:

- **Slack** is not connected (no tokens), so the dispatcher Deployment is skipped
  rather than crash-looped, and the runner stays in offline fake-model mode.
- **gVisor** kernel isolation is `auto`: if the cluster has the `gvisor`
  RuntimeClass, runner pods use it; if not, they run without it and `NOTES.txt`
  prints a warning. Either way the install does not block.

**Upgrading chart versions.** Merge the new chart defaults with the release's
retained values. Plain `--reuse-values` omits keys introduced by the new chart,
which can render a required value as blank. Helm 3.14 and newer provide the
safe merge directly:

```bash
helm upgrade curie <new-chart> -n curie --reset-then-reuse-values --timeout <minimum>s
```

For an auditable values file instead, capture the release's user supplied
values privately and pass that file over the new defaults:

```bash
(
  set -euo pipefail
  upgrade_values="$(mktemp)"
  trap 'rm -f "$upgrade_values"' EXIT HUP INT TERM
  chmod 600 "$upgrade_values"
  helm get values curie -n curie -o yaml > "$upgrade_values"
  test -s "$upgrade_values"
  helm upgrade curie <new-chart> -n curie -f "$upgrade_values" --timeout <minimum>s
)
```

Keep the file private because retained values can contain credentials. Remove
it after the upgrade even when Helm fails. The commands below use
`--reuse-values` only for same chart configuration changes, not a chart version
upgrade. The pre-upgrade drain Job publishes the required minimum in the
`curie.ai/minimum-helm-timeout-seconds` annotation. For customized worker or
drain budgets, use the annotation rendered from the same chart and values as
the upgrade, and pass that value with an `s` suffix to `helm upgrade --timeout`.
The default minimum is 21900 seconds. The chart derives it from the effective
drain wait, 120 seconds for the Job, the effective worker termination grace,
and 60 seconds for scheduling and Helm operations. Raising
`worker.deliveryBudgetSeconds` raises both the effective drain wait and worker
grace automatically, so the Helm timeout must rise too.

**Upgrading a personal mode release.** A release that selected personal
subscription mode by setting `FACTORY_MODEL_AUTH_MODE` in `api.extraEnv` and
`worker.extraEnv` fails its next render with this chart: the variable is now
chart-owned and comes from `factory.modelAuthMode`. Retained values keep the
old entries (`--reuse-values` and `--reset-then-reuse-values` both replay
them), and Helm replaces a list whole, so give both lists again without the
variable, with `[]` for a list that becomes empty, and set the value, in the
same upgrade. See [Factory model auth mode](#factory-model-auth-mode) for the
values file and command.

**Upgrade drain and claim state.** Before each upgrade, a hook pauses new worker
claims and waits for accepted deliveries to finish. The chart stores an
installation identity in its managed Secret and reuses it across upgrades. A
reinstall mints a new identity, so a late hook from the removed installation
cannot pause the fresh workers.

`curie cluster status` and `curie doctor` report the current claim state. While
claims are paused, `curie cluster message` reports `waiting for upgrade revision
<revision> since <timestamp>`; if safe marker metadata is unavailable, it uses
the platform-authored `waiting for upgrade; marker metadata unavailable` reason
instead of echoing marker data. A post-upgrade release clears only its own
revision. If a newer revision is already active, the older release leaves that
marker in place, so a successful release Job means release processing completed;
confirm the actual claim state with `curie cluster status`. The marker TTL is a
last-resort expiry, not a promise of prompt convergence for a current pause.

The drain, attest and release hook Jobs share `worker.upgradeDrain.resources`.
Worker dependency imports peaked at approximately `148Mi` in subprocess
measurements, so the default memory request and limit are both `384Mi`, giving
more than twice that peak. When overriding this block, size both the memory
request and limit to at least twice the deployed worker image's measured peak.

**Step 2 -- connect Slack + a real model.** When you have Slack tokens and a
model credential, upgrade in place (the exact command is also printed in
`NOTES.txt` after step 1):

```bash
helm upgrade curie charts/curie -n curie --reuse-values \
  --timeout <minimum>s \
  --set dispatcher.slack.appToken=xapp-... \
  --set dispatcher.slack.botToken=xoxb-... \
  --set dispatcher.slack.signingSecret=... \
  --set agentSandbox.runner.fakeModel=false \
  --set agentSandbox.runner.credentials=sk-ant-... \
  --set 'security.networkPolicy.allowedEgress[0].cidr=160.79.104.0/23' \
  --set 'security.networkPolicy.allowedEgress[0].ports[0].protocol=TCP' \
  --set 'security.networkPolicy.allowedEgress[0].ports[0].port=443'
```

Setting the two Slack tokens is what makes the dispatcher deploy. The runner
NetworkPolicy is fail-closed (`security.networkPolicy.allowedEgress` is empty by
default), so the `allowedEgress` flags are required to let real model calls reach
the API -- here Anthropic's published range (`160.79.104.0/23`, TCP 443). Add
further entries for any MCP (Model Context Protocol) endpoints the runner must reach. Because this upgrade
flips to a real model, under the default `security.gvisor.mode=auto` it now fails
closed on a cluster without the `gvisor` RuntimeClass (runsc) -- install runsc +
the containerd handler on every node first, or add `--set security.gvisor.mode=off`
(or `-f charts/curie/values-e2e-nogvisor.yaml`) to run real code without kernel
isolation knowingly.

The dispatcher also needs to reach the platform API: a Slack Approve click is
relayed to the API as an approval resolve. By default it is wired to the in-chart
API Service (`http://<fullname>-api:<api.service.port>`, derived, so an overridden
`api.service.port` tracks automatically) and authenticates with the chart Secret's
`apiKey` by reference. Point it at an API this chart did not deploy with
`dispatcher.apiBaseUrl`:

```bash
helm upgrade curie charts/curie -n curie --reuse-values \
  --timeout <minimum>s \
  --set dispatcher.apiBaseUrl=https://your-api.example
```

| Value | Default | Meaning |
| --- | --- | --- |
| `dispatcher.apiBaseUrl` | `""` | Empty derives the in-chart API Service. A set value is used verbatim (BYO), and is **required** when `api.deploy: false`, where no in-chart Service exists to derive from. |
| `ui.apiBaseUrl` | `""` | Empty derives the in-chart API Service for the UI's `CURIE_API_TARGET` nginx upstream. A set value is used verbatim (BYO). **Required** when `api.deploy: false` and `ui.deploy` is true: the UI's probes hit nginx `/` rather than the upstream, so an empty override fails the render closed instead of shipping a Ready UI that fails every `/api/` request. |
| `dispatcher.apiPreflightTimeoutSeconds` | `120` | Bounded time for API `/health`, followed by a fresh same-size discovery-and-Slack budget. The bare dispatcher default remains 30 seconds. |
| `dispatcher.startupProbe.initialDelaySeconds` | `0` | Delay before Kubernetes begins the dispatcher heartbeat startup probe. |
| `dispatcher.startupProbe.periodSeconds` | `10` | Interval between dispatcher startup probes. |
| `dispatcher.startupProbe.timeoutSeconds` | `5` | Timeout for each dispatcher startup probe. |
| `dispatcher.startupProbe.failureThreshold` | `27` | Consecutive failures allowed. With the other defaults, the earliest failure cutoff is 260 seconds. |
`postgres`, `langfuse.web`, `langfuse.worker`, and `api` each declare a paired
`readinessProbe`/`livenessProbe`. Every failure cutoff below is
`initialDelaySeconds + (failureThreshold - 1) * periodSeconds`, and on every one
of these containers the liveness cutoff must strictly exceed the readiness
cutoff -- otherwise a container still legitimately booting (WAL recovery,
Prisma/ClickHouse boot migrations, API warm-up) gets killed and restarted back
into the same boot path instead of being given time to finish it.
policy P3 in `ci/policy/` enforces this ordering render-wide.

| Value | Default | Meaning |
| --- | --- | --- |
| `postgres.readinessProbe.initialDelaySeconds` | `5` | Delay before the first probe. |
| `postgres.readinessProbe.periodSeconds` | `5` | Probe interval. |
| `postgres.readinessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `postgres.readinessProbe.failureThreshold` | `12` | Failures before the container is marked unready; earliest cutoff 60 seconds. |
| `postgres.livenessProbe.initialDelaySeconds` | `20` | Delay before the first probe. |
| `postgres.livenessProbe.periodSeconds` | `10` | Probe interval. |
| `postgres.livenessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `postgres.livenessProbe.failureThreshold` | `30` | Failures before the container is restarted; earliest cutoff 310 seconds. |
| `langfuse.web.readinessProbe.initialDelaySeconds` | `20` | Delay before the first probe. |
| `langfuse.web.readinessProbe.periodSeconds` | `10` | Probe interval. |
| `langfuse.web.readinessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `langfuse.web.readinessProbe.failureThreshold` | `30` | Failures before the container is marked unready; earliest cutoff 310 seconds. |
| `langfuse.web.livenessProbe.initialDelaySeconds` | `90` | Delay before the first probe. |
| `langfuse.web.livenessProbe.periodSeconds` | `20` | Probe interval. |
| `langfuse.web.livenessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `langfuse.web.livenessProbe.failureThreshold` | `15` | Failures before the container is restarted; earliest cutoff 370 seconds. |
| `langfuse.worker.readinessProbe.initialDelaySeconds` | `20` | Delay before the first probe. |
| `langfuse.worker.readinessProbe.periodSeconds` | `10` | Probe interval. |
| `langfuse.worker.readinessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `langfuse.worker.readinessProbe.failureThreshold` | `30` | Failures before the container is marked unready; earliest cutoff 310 seconds. |
| `langfuse.worker.livenessProbe.initialDelaySeconds` | `90` | Delay before the first probe. |
| `langfuse.worker.livenessProbe.periodSeconds` | `20` | Probe interval. |
| `langfuse.worker.livenessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `langfuse.worker.livenessProbe.failureThreshold` | `15` | Failures before the container is restarted; earliest cutoff 370 seconds. Deliberately equal to `langfuse.web`'s: same boot migrations, same single-replica constraint. |
| `api.readinessProbe.initialDelaySeconds` | `5` | Delay before the first probe. |
| `api.readinessProbe.periodSeconds` | `5` | Probe interval. |
| `api.readinessProbe.timeoutSeconds` | `3` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `api.readinessProbe.failureThreshold` | `24` | Failures before the container is marked unready; earliest cutoff 120 seconds. |
| `api.livenessProbe.initialDelaySeconds` | `30` | Delay before the first probe. |
| `api.livenessProbe.periodSeconds` | `15` | Probe interval. |
| `api.livenessProbe.timeoutSeconds` | `5` | Per-probe timeout (explicit, never the kubelet 1-second default). |
| `api.livenessProbe.failureThreshold` | `12` | Failures before the container is restarted; earliest cutoff 195 seconds. |

The dispatcher starts its heartbeat only after every boot preflight succeeds.
Until then, the startup probe gates readiness and liveness so Kubernetes does
not restart the pod during normal API warmup or the following Slack checks.
With the defaults, API health and discovery/Slack each have a 120-second
budget, a final started Slack call can use at most two more seconds, and the
startup probe cannot fail the pod before 260 seconds. Helm rendering rejects a
cutoff that does not strictly outlast that full application startup envelope
and names the values to adjust. This keeps delayed API readiness restart free
while preserving a bounded failure: if the API never becomes ready, the
dispatcher exits with guidance to check `CURIE_API_URL` and whether the API pod
is Ready before the startup probe budget expires.

Two limits worth knowing. With `api.deploy: false` and an empty
`dispatcher.apiBaseUrl` the dispatcher is pointed at a Service that does not
exist; its boot preflight fails and the pod CrashLoopBackOffs naming the
unreachable URL. That is intentional (a loud boot failure beats a silent
dead-end at click time) and the fix is to set `dispatcher.apiBaseUrl`. And
because the API's `/health` is unauthenticated, that first preflight proves only
reachability. The following authenticated `/agents` discovery refuses startup
when a BYO API expects a different key. Match `apiKey` to the API you point at.

`api.deploy: false` also moves the runner sandbox's memory, history and state
calls onto that external host, and the sandbox is under Rail 1's default-deny
egress. The in-chart `runner-allow-api` policy selects this release's API pods,
so it does not render, and NetworkPolicy has no hostname peer to derive from
`dispatcher.apiBaseUrl`. Set `api.egress` to the endpoint's CIDRs (`{cidr,
ports}` entries, same shape as the allowlist); the chart requires it at render
whenever the URL the runner actually dials is external -- `api.deploy: false`,
or `api.deploy: true` with `dispatcher.apiBaseUrl` / worker `extraEnv`
`CURIE_API_URL` / `CURIE_RUNNER_API_URL` pointing off-cluster -- because the
failure it prevents is silent: agents boot with no
prior memory and no thread transcript, `remember` writes never persist, and the
only symptom is a warning line inside the sandbox.
`security.networkPolicy.allowedEgress` remains the documented legacy allow for
the inverse (`deploy: true` + external URL) so an install that already has a
non-empty model allowlist keeps rendering. The chart cannot prove those CIDRs
cover the hostname; `api.egress` is the dedicated one-peer key. The same effective-endpoint rule applies to the collector:
`otelCollector.egress` is required when the runner's OTLP URL is external,
including an `agentSandbox.runner.extraEnv` `OTEL_EXPORTER_OTLP_ENDPOINT`
override while the in-chart collector is still deployed.
`mailAdapter.apiEgress.httpsCidrs` above is the same idea for the mail adapter
pod: one BYO peer, declared explicitly, per pod that has an egress policy.

**Cluster variants:**

- **Cluster already runs the agent-sandbox controller** (cluster-scoped, one per
  cluster): add `--set agentSandbox.controller.deploy=false`.
- **No runsc and you want the no-gvisor shape to be explicit/deterministic**
  (skip the RuntimeClass lookup): `-f charts/curie/values-e2e-nogvisor.yaml`.
  `auto` handles a runsc-less cluster only for the fake-model default; a
  real-model install (`fakeModel=false`) under `auto` now fails closed on a
  runsc-less cluster, so on such a cluster use this overlay (or `--set
  security.gvisor.mode=off`) to run real code without gVisor, or `--set
  security.gvisor.mode=require` to fail-hard.
- **Production sizing:** the default `resources`/persistence blocks are a modest
  single-node footprint (fits an 8-16 GB node). Raise them for real load.
- **External stateful services:** `-f charts/curie/values-external.yaml` is the
  canonical overlay when PostgreSQL, Valkey, ClickHouse, and S3-compatible
  object storage already exist outside the chart. Credentials stay in
  operator-provisioned Kubernetes Secrets. See "Values surface and the BYO
  idiom".

**Local dev profile (offline, locally-built images).** `values-dev.yaml` repoints
every image at a locally-built, cluster-imported tag with `imagePullPolicy: Never`
for a fully disconnected cluster, so you MUST build and import the images first
(see "Publishing and pulling images" below) or the pods die `ErrImageNeverPull`:

```bash
# Prereq: build + import each first-party image into the cluster runtime first.
helm install curie-dev charts/curie -n curie-dev --create-namespace \
  -f charts/curie/values-dev.yaml
kubectl get pods -n curie-dev -w
```

Reach the Langfuse UI after a stock install:

```bash
curie cluster observability
```

The command reports the Langfuse UI URL and a connection hint when the Service
is not externally reachable. Pass `--open` to open a reachable Langfuse URL in
your browser. It reports access surfaces only and does not read or rotate
Langfuse credentials.

For a sealed install, Helm's post install notes show how to retrieve the
generated Langfuse admin password. Sign in as `dev@curie.local` unless
`langfuse.init.userEmail` was overridden.

## Collector operation and backends

API, dispatcher, worker, and runner emit OTLP traces, correlated logs, and
low-cardinality metrics to the **collector**, never directly to Langfuse or a
log/metrics backend. The in-chart collector receives gRPC on
`curie-otel-collector:4317` and HTTP on `:4318`. Applications use standard
`OTEL_EXPORTER_OTLP_*` settings. The chart owns one destination for every
instrumented workload:

`otelCollector.metricsTemporalityPreference` defaults to `delta` for push
exporters. It sets `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` on every
instrumented workload, including runner sandboxes. Set it to `cumulative` for
a backend that requires cumulative counters and histograms. Prometheus remote
write requires cumulative points, so the supplied SRE observability overlay
sets this value to `cumulative`. The collector
copies each runner's anonymous `service.instance.id` resource value onto its
metric points so concurrent sandboxes retain separate series; it does not add
an instance label to other services. For a release wide served turn count, use
`curie.turn.completed` with `source=worker` and `outcome=done`. Runner
completions count sandbox results and can differ from served turns.

- `otelCollector.deploy: true` (default) wires the in-cluster collector.
- `otelCollector.deploy: false` plus `otelCollector.endpoint` wires an
  external collector, with optional `protocol`, `headers`, or
  `headersExistingSecret`.
- `otelCollector.telemetryDisabled: true` is the explicit no-OTLP
  acknowledgement. `security.checkDefaultCredentials` refuses a production
  render that has neither a chart collector nor an external endpoint unless
  this flag is set.
- Outside that production gate, `deploy: false` with an empty endpoint remains
  the supported local/offline no-endpoint mode: SDK export stays inert while
  stderr diagnostics remain available.

`api.extraEnv`, `dispatcher.extraEnv`, `worker.extraEnv`, and
`agentSandbox.runner.extraEnv` remain per-workload overrides, including
`valueFrom`. They do not satisfy the production availability gate, because the
four services can drift.

```yaml
otelCollector:
  deploy: false
  endpoint: https://otel.example.com:4318
  protocol: http/protobuf
  headersExistingSecret: acme-otel-auth
  headersSecretKey: headers
```

Langfuse ingest is HTTP-only, so the collector forwards traces to Langfuse over
HTTP. Logs and metrics retain explicit collector pipelines. Their destinations
are operator-configured collector exporters; installing Grafana, Loki, Tempo,
Prometheus, or another retained backend is deliberately separate from this
chart's OTLP write path.

### Optional trace processors

`otelCollector.extraProcessors` defines additional Collector processors by
component ID. `otelCollector.extraTracePipelineProcessors` selects their IDs in
execution order. Selected processors run after `memory_limiter` and before
`batch` on every trace pipeline. With both values empty, logs and metrics keep
their processor lists, and `traces/langfuse` runs `memory_limiter`,
`filter/langfuse_platform_noise`, then `batch`.

The chart always renders `traces/langfuse`. It receives OTLP, runs
`memory_limiter`, any selected extra processors, the built-in
`filter/langfuse_platform_noise`, and `batch`, and exports only to
`otlphttp/langfuse`. The filter uses `error_mode: ignore` and drops spans
named `curie.sandbox.cleanup` and spans whose names start with `curie.background.`.
It drops `http.server.request` only when `service.name` is `curie-api`, `curie.source`
is `GET`, and `curie.operation` is one of: `/health`, `/ready`, `/agents`,
`/agents/{agent_id}`, `/approvals`, `/approvals/{approval_id}`,
`/approvals/{approval_id}/audit`, `/langfuse/traces`, `/langfuse/traces/{trace_id}`,
`/observability/metrics/summary`, `/observability/metrics/series`, or
`/observability/runners`, `/cluster-message-replies/{reply_ref}`, or
`/v1/internal/work-items/runtime-owners`. These probe and polling handlers read state without
emitting child spans. The API middleware exports the route template in `curie.operation`
and the method in `curie.source`. Unknown routes, missing attributes, other services,
and write requests stay, preserving HTTP parents of ingress, approvals, and webhooks.

A second pipeline named `traces` renders only when `debugExporter.enabled` is
true or `extraPipelineExporters` is non-empty. It runs `memory_limiter`, the
selected extra processors, and `batch`, and exports to the debug exporter and
`extraPipelineExporters`. It does not export to Langfuse and it does not run
the platform noise filter, so an operator backend still receives the spans
Langfuse drops.

`filter/langfuse_platform_noise` is a built-in processor name. An
`extraProcessors` entry with that name is refused, as is selecting it from
`extraTracePipelineProcessors`. An upgrade using `--reuse-values` from a
release whose values predate the extra processor keys still renders the
built-in filter. An explicitly supplied non-map `extraProcessors` or non-list
`extraTracePipelineProcessors` is rejected. For example, an operator can
suppress further routine spans before batching and export while retaining
user, state, and action spans:

```yaml
otelCollector:
  extraProcessors:
    filter/routine_spans:
      error_mode: ignore
      traces:
        span:
          - 'IsMatch(name, "^(health|background)")'
  extraTracePipelineProcessors: [filter/routine_spans]
```

The chart refuses an extra processor that replaces a built-in processor, a
malformed component ID or non-map configuration, an undefined pipeline
reference, a duplicate selected ID, or a selected built-in ID. The selection
affects trace pipelines only; logs and metrics keep their existing processor
order. The built-in platform noise filter is not part of that selection.
The operator owns the filter expression and must validate it against the
pinned Collector image and representative spans before applying it. On
Collector contrib 0.119.0, `otelcol-contrib validate --config=...` accepted
the example filter; an OTLP/HTTP input with `health.check`,
`background.poll`, `user.message`, `state.update`, and `action.execute`
produced exactly the final three spans at a detailed debug exporter.

The SRE bot Prometheus overlay includes alerts for dead lettered messages,
slow sandbox claims, refused capacity reclamation, and transcript persistence
failures. It counts a counter's first observed sample so failures are visible
even when a process has just started. See
[`examples/sre-bot/observability/prometheus-values.yaml`](../../examples/sre-bot/observability/prometheus-values.yaml).

The chart-managed collector is a bounded gateway, not a lossless store. Every
network exporter uses retry plus a bounded sending queue. `memory_limiter` runs
before `batch`, and the default persistent `file_storage` queue uses a 1Gi PVC
at `/var/lib/otelcol/storage`; that volume and the queue limit bound outage
storage. Queue overflow and retry expiry are explicit loss, exposed through
collector self-metrics rather than hidden by an unbounded backlog. The default
60-second termination grace period gives the collector a finite drain window;
it does not promise a drain that cannot complete.

Collector internal metrics are exposed on port 8888 and include receiver
accepted/refused, exporter sent/send-failed/enqueue-failed, queue
size/capacity, process resource use, and uptime. They let an operator
distinguish no application traffic from a telemetry delivery problem. Process
health remains the health endpoint; data-flow health is these self-metrics and
stderr exporter diagnostics.

The Collector self-metrics port is ingress-isolated by the default-on
`security.otelCollectorNetworkPolicy`. The policy selects only this release's
Collector pods, leaves OTLP gRPC/HTTP ingestion unrestricted on 4317/4318,
admits the kubelet health probe on 13133, and does not admit port 8888 until
`metricsIngress` names an explicit standard
Kubernetes `NetworkPolicyPeer`. Empty peers, empty selectors, and catch-all
`0.0.0.0/0` or `::/0` IP blocks are rejected at render time. For example:

```yaml
security:
  otelCollectorNetworkPolicy:
    metricsIngress:
      - namespaceSelector:
          matchLabels:
            kubernetes.io/metadata.name: observability
        podSelector:
          matchLabels:
            app.kubernetes.io/name: prometheus
```

`otelCollector.service.metricsPort` changes the Service, container, and policy
port together. Set `security.otelCollectorNetworkPolicy.enabled: false` only
when an external control plane supplies equivalent isolation; setting
`otelCollector.deploy: false` omits the policy along with the chart-owned
Collector.

The production chart omits the `debug` exporter to avoid copying telemetry to
collector stdout. `values-dev.yaml` explicitly enables it and selects an
ephemeral queue for disposable development. Use the same explicit persistence
override for any short-lived test installation; production installs retain the
PVC by default.

Kubernetes keeps Events for about an hour, so the Warning events behind an
OOMKill, eviction, failed schedule or probe failure are usually gone before an
incident review. Set `otelCollector.kubernetesEvents.enabled=true` to add a
`k8sobjects/events` receiver that watches `events.k8s.io` Events in the release
namespace and feeds them into the logs pipeline. The chart then runs the
collector as its own ServiceAccount bound to a namespaced Role with only
get/list/watch on events. The logs pipeline exports to `nop/logs` by default,
so Helm refuses the setting unless `extraLogPipelineExporters` names a durable
log exporter (or the development `debug` exporter is enabled).

Additional trace destinations are configured through
`otelCollector.extraExporters`, a map of exporter names to collector exporter
configuration, and `otelCollector.extraPipelineExporters`, an ordered list of
those names. The map is rendered under `exporters` and the list is appended to
the traces pipeline. `extraLogPipelineExporters` and
`extraMetricPipelineExporters` do the equivalent for the respective signal
pipelines. Helm rejects a missing exporter or a network exporter without its
bounded retry and persistent queue protections. The development-only `debug`
exporter is available only when enabled. The chart default keeps metrics on
`nop/metrics`. The SRE-bot overlay
(`examples/sre-bot/observability/curie-values.yaml`) appends
`prometheusremotewrite/soak` so a Prometheus with
`web.enable-remote-write-receiver` retains Curie series. A locally rendered
overlay is not proof that a live Collector is exporting, and a disposable
runtime proof is not proof the permanent soak overlay is deployed; see
`examples/sre-bot/docs/METRICS-ROLLOUT.md`.

The `awsemf` Collector exporter in contrib 0.119.0 rejects the
`retry_on_failure` and `sending_queue` fields because they do not use
exporterhelper. An operator can list an already configured `awsemf` exporter under
`otelCollector.exportersWithoutExporterHelper`, with a nonblank reason naming
the exporter and the Collector version whose schema was checked. Only that
exporter is exempt from the chart's helper retry and queue requirements; the
exporter's own durability controls remain the operator's responsibility. Helm
rejects a stale or empty exemption, and refuses exemptions for other exporter
types. Adding another exporter type requires a chart change and a schema/runtime
proof for its native durability controls. All other network exporters still need
the bounded retry and persistent queue configuration.

Built-in exporter names (`otlphttp/langfuse`, `nop/logs`, `nop/metrics`, and
`debug`) are reserved and cannot be overridden through `extraExporters`.
Sensitive header names such as `Authorization`, tokens, API keys, secrets,
passwords, and credentials must use exact Collector environment expansion
(`${env:NAME}`), with that variable supplied through `otelCollector.extraEnv`
and a Kubernetes Secret reference. This prevents a literal backend credential
from being rendered into the Collector ConfigMap.

Exporter credentials belong in a Kubernetes Secret, not in
`extraExporters`: that map becomes `collector-config.yaml` in a ConfigMap.
`otelCollector.extraEnv` accepts complete `EnvVar` entries so the exporter can
use Collector environment expansion while the credential itself is resolved
only on the Pod. This example adds an authenticated OTLP/HTTP destination with
the required bounded retry and persistent queue:

```yaml
otelCollector:
  extraEnv:
    - name: BACKEND_AUTH
      valueFrom:
        secretKeyRef:
          name: acme-otel-backend
          key: authorization
  extraExporters:
    otlphttp/acme-secure-sink:
      endpoint: https://otel-backend.example.com:4318
      headers:
        Authorization: ${env:BACKEND_AUTH}
      retry_on_failure:
        enabled: true
        max_interval: 5s
        max_elapsed_time: 5m
      sending_queue:
        enabled: true
        storage: file_storage
        queue_size: 1000
  extraPipelineExporters: [otlphttp/acme-secure-sink]
```

The referenced Secret is not copied into a ConfigMap or tracked values file.
Changes to either value roll the collector Deployment, so the configured
pipeline and environment are applied on `helm upgrade`.

## Components

| Component | Image | Notes |
|---|---|---|
| Langfuse web + worker | `langfuse/langfuse:3.225.5`, `langfuse/langfuse-worker:3.225.5` | Observability + eval backbone. Headless-bootstrapped dev org/project. Web and worker stay on one reviewed migration set; do not replace the version with floating `:3`. Both Deployments use Recreate, so a Langfuse image change is a brief outage while boot migrations run. |
| Postgres | `postgres:16.15-alpine@sha256:cf78e766...` | Langfuse transactional store + app state. StatefulSet. Digest-pinned: PostgreSQL's version is two components, and `postgres.podSecurityContext.fsGroup` (70) is the `postgres` gid read out of those exact bytes. |
| Valkey | `valkey/valkey:8.1.10-alpine` | Langfuse cache/queue + dispatcher Streams queue. Same pin as `compose.dev.yaml` and the CI rust job's Valkey service. |
| ClickHouse | `clickhouse/clickhouse-server:25.12.11.4` | Langfuse OLAP store. Coupled to `langfuse.image.tag` 3.225.5; chart default requires AVX on x86 (see preflight). Native ARM64 does not require x86 AVX. `compose.dev.yaml` deliberately stays on the SSE4.2-safe `24.8.14.39`. |
| RustFS | `rustfs/rustfs:1.0.0-beta.12` plus `amazon/aws-cli:2.32.6` init | Langfuse object storage; BYO real S3 in prod. |
| OTel Collector | `otel/opentelemetry-collector-contrib:0.119.0` | Bounded OTLP gateway (gRPC+HTTP), durable queue by default; traces -> Langfuse over HTTP, logs/metrics -> configured exporters. |
| Mail adapter | `ghcr.io/curie-eng/curie-mail-adapter` | Off by default. One `Recreate` replica with durable SQLite on single-writer storage; no platform key/database credential or ServiceAccount token. The only first-party workload with its own egress NetworkPolicy, so its OTLP export needs an explicit peer (see below). |

The mail adapter's `mailAdapter.persistence` block renders a 1 GiB RWO PVC by
default or mounts a named same-namespace single-writer Filesystem `existingClaim`
with exactly one `ReadWriteOnce` or `ReadWriteOncePod` access mode. Its
root filesystem remains read-only; only the state mount and an `emptyDir` at
`/tmp` are writable. Enabling it also requires an explicit
`mailAdapter.agentmail.httpsCidrs` list, or `mailAdapter.agentmail.egressMode=publicHttps`.
AgentMail is fronted by CloudFront, so `/32` pins resolved from `api.agentmail.to`
break when CloudFront moves the name (#2824): use published CloudFront ranges, a
controlled proxy, or `publicHttps`, which allows TCP 443 to any public address with
private, loopback, link-local, CGNAT, documentation, multicast and reserved ranges
denied (public-space pod, Service or node ranges must be added to
`mailAdapter.agentmail.publicHttpsExcept`). The trade-off is that this pod can then
reach any public HTTPS host. One egress-only NetworkPolicy then
allows DNS, this release's API pods, those provider/proxy CIDRs (or public
addresses) on TCP 443, and
-- when the release exports to its own in-chart collector -- that Collector on
its gRPC and HTTP ports, or else the required `mailAdapter.otelEgress.httpsCidrs`
peers for an external collector, so the adapter's OTLP export is not dropped by
its own rail. When `api.deploy=false`, the in-chart API selector is replaced by the
required `mailAdapter.apiEgress.httpsCidrs` peers on
`mailAdapter.apiEgress.port`; the chart does not infer IPs from `apiBaseUrl`.
The policy has no Kubernetes API carve-out and never selects runner sandboxes.

The adapter is the only first-party workload with an egress-restricting
NetworkPolicy, so it is the only one whose OTLP export its own rail can drop
while api, dispatcher and worker keep exporting from the same rendered env. That
case therefore fails closed rather than shipping silently: when the release's
effective OTLP endpoint is not this release's in-chart collector -- including an
`otelCollector.endpoint` that still names the in-chart Service with
`otelCollector.deploy=false` -- the render is refused until
`mailAdapter.otelEgress.httpsCidrs` names the collector's narrow range (or a
controlled egress proxy's), on `mailAdapter.otelEgress.port` or the port derived
from the endpoint URL. The chart infers no IPs from the endpoint and invents no
broad allow. Set `otelCollector.telemetryDisabled=true` to deliberately accept
an unobservable release. Everything else about the rail, including the AgentMail
CIDRs, keeps working unchanged. See
[`docs/operations.md`](../../docs/operations.md#connecting-email) for the
mode-0600 credential workflow, retention, erase, and recovery procedure.

## Publishing and pulling images

First-party service images are published to GHCR by the `Release images`
workflow (`.github/workflows/release.yaml`) on every push to `main`, as
`ghcr.io/curie-eng/curie-<service>` tagged with the commit SHA and `latest`.
All six first-party services build in the matrix: `curie-api`,
`curie-dispatcher`, `curie-mail-adapter`, `curie-worker`, `curie-ui`, and
`curie-runner`. The chart defaults every first-party image to the chart
`appVersion` (empty `tag` in values, resolved by the `curie.image` helper), so
the bare install (above) pulls `ghcr.io/curie-eng/curie-*:<appVersion>` from
GHCR with no image overrides -- except `curie-mail-adapter`, whose Deployment is
off by default (`mailAdapter.deploy`), so its image is published and defaulted
but not pulled until an operator enables the email channel. The workflow still
publishes a mutable `latest` tag alongside the SHA and version tags; that is a
fact about the release artifacts, not about what this chart resolves to.

- **Pull policy for the five Deployment-managed services** (api, dispatcher,
  mail-adapter, worker, ui): `imagePullPolicy: Always`. The default tag is the
  chart `appVersion`, so this is a cheap no-op on a node that already has that
  immutable ref, and it still self-heals a node that cached a same-named ref
  under a different digest.
- **The runner image is the exception:** it uses `imagePullPolicy: IfNotPresent`
  because a sandbox pod is cold-created per Slack thread, and an `Always`
  (re-)pull inside that boot window blew past the worker's claim timeout and
  killed runs. Its presence on the node comes from the `runner-prewarm` DaemonSet
  (`agentSandbox.runner.prewarm`, default on with the sandbox substrate),
  which pulls the runner image `Always` and keeps that same `appVersion` ref
  pinned on every node; a Release-revision annotation rolls those pods on every
  `helm upgrade` so an upgraded chart's new `appVersion` is pulled before the
  next claim. When `agentSandbox.runner.bundleFetch.enabled` is true the same
  DaemonSet also pins `fetchImage` and `extractImage` (default `amazon/aws-cli`
  and busybox) so the bundle-fetch init pair is not a first-claim cold pull.
- **Override `tag` (or set `digest`)** to pin an explicit version. Empty `tag`
  is the default and resolves to `.Chart.AppVersion`; `digest` wins over `tag`
  when set.

A GHCR package inherits its repo's visibility, so on a **private** repo the image
is not anonymously pullable and the node needs credentials. Two supported paths:

- **Private + pull Secret (default posture).** Create a docker-registry Secret
  in the release namespace and reference it:
  ```bash
  kubectl create secret docker-registry ghcr-pull -n <ns> \
    --docker-server=ghcr.io --docker-username=<gh-user> \
    --docker-password=<a PAT or token with read:packages>
  helm install ... --set 'agentSandbox.runner.imagePullSecrets[0].name=ghcr-pull'
  ```
  The chart wires `imagePullSecrets` onto the runner SandboxTemplate pod.
- **Public package.** In the GHCR package settings make the package public; then
  no pull Secret is needed and `imagePullSecrets` stays empty.

For offline dev/e2e, `-f values-dev.yaml` overrides all six first-party images
back to locally-built, cluster-imported tags with `imagePullPolicy: Never`, so a
disconnected cluster never attempts a GHCR pull. `curie-mail-adapter` is
overridden the same way even though `mailAdapter.deploy` is false in that
profile, so `--set mailAdapter.deploy=true` on a disconnected cluster starts
rather than hanging on a GHCR pull. That path requires building and importing
each image first:

```bash
for svc in api dispatcher mail-adapter worker ui; do
  docker build -f apps/$svc/Dockerfile -t curie-$svc:local .
done
docker build -f runner/Dockerfile -t curie-runner:latest .
# import each into the cluster runtime, e.g. for k3s:
for img in curie-api:local curie-dispatcher:local curie-mail-adapter:local \
           curie-worker:local curie-ui:local curie-runner:latest; do
  docker save "$img" | ssh <node> 'sudo k3s ctr images import -'
done
```

Skip the build+import and the `Never` pull policy leaves the pods stuck at
`ErrImageNeverPull`. For a from-GHCR install with no local build, just use the
bare `helm install` (the default) -- no overlay needed.

## Values surface and the BYO idiom

Keys are **camelCase** (Go templates cannot dot-index hyphenated keys). Every
backing store is condition-gated by `<store>.deploy` and carries its BYO fields
on the same block. To use an external instance, flip `deploy: false` and fill
`host` / `port` / `auth` (or `existingSecret`):

The checked-in canonical overlay is `values-external.yaml`. It sets every
backing store to `deploy: false`, fills the existing host / TLS / identity /
`existingSecret` fields, names the three object-store buckets, and includes
narrow `rustfs.egress`. Use it as the baseline for a documented
external-services install:

```bash
helm install acme charts/curie -n acme --create-namespace \
  -f charts/curie/values-external.yaml
```

Replace the placeholder hosts, Secret names, CIDRs, bucket names, and
`rustfs.auth.accessKey` with the operator's own. The overlay contains no
credential values. A successful render is not proof that the external
services are healthy.

Create these before install; the chart does not provision them when
`<store>.deploy` is false:

- PostgreSQL at `postgres.host`, with `postgres.auth.username` able to use
  `postgres.auth.database` (chart defaults: user `postgres`, database
  `postgres`). api and worker always set `DB_SCHEMA=curie` (hardcoded, not a
  values key). Langfuse Prisma migrates that same database. There is no
  values key for a second database or for renaming the application schema.
- Valkey or Redis-compatible store at `valkey.host`.
- ClickHouse at `clickhouse.host`. The chart has no ClickHouse database
  values key; Langfuse uses its built-in names. `clickhouse.clusterEnabled`
  stays false, the chart default.
- Three buckets on the object-store endpoint (`rustfs.bucket`,
  `worker.workspace.bucket`, `agentSandbox.runner.bundleFetch.bucket`).
  `rustfs.deploy: false` also skips the in-chart bucket-bootstrap Job.
- Kubernetes Secrets in the release namespace carrying keys
  `postgresPassword`, `valkeyPassword`, `clickhousePassword`, and
  `rustfsSecretKey`.

Single-store snippet, same fields:

```yaml
# Use a managed Postgres instead of the in-cluster one
postgres:
  deploy: false
  host: my-rds.example.com
  port: 5432
  auth: { username: curie, database: curie }
  existingSecret: my-pg-secret   # must carry key: postgresPassword
  sslMode: require               # RDS / Cloud SQL / Neon that enforce TLS
```

A BYO Postgres that enforces TLS (RDS with `rds.force_ssl=1`, Cloud SQL, Neon)
also needs `postgres.sslMode: require` alongside `postgres.deploy: false` and
`postgres.host`. One helper (`curie.postgres.dsnParams`) renders the per-driver
suffix onto every DSN: `?ssl=require` for the api and worker (SQLAlchemy +
asyncpg) and `?sslmode=require&sslaccept=accept_invalid_certs` for both Langfuse
Deployments (Prisma). Prisma accepts only `disable|prefer|require` for
`sslmode`; `no-verify` is not in that set and is treated as `prefer`. The
api migrate init container lifts `ssl=` out of the DSN into the asyncpg connect
kwarg, because asyncpg's DSN parser would otherwise forward `ssl` as a server
setting and the API would never leave init. `postgres.sslMode: require` against
the in-chart Postgres fails the render: that StatefulSet serves no TLS
listener. Neither suffix verifies the server certificate, so api, worker, and
Langfuse traffic is encrypted but not authenticated; a `verify-full` mode needs
a mounted CA bundle and is a second step. Leave `sslMode` empty (the default)
for the in-cluster store: the rendered DSNs stay suffix-free.

Flipping `postgres.deploy` to `false` removes the in-cluster StatefulSet and
Service. Helm does not delete a StatefulSet PVC, so if
`postgres.persistence.enabled` was true (the default) the volume
`data-<release>-postgres-0` stays Bound and billed. A later `helm rollback`
re-binds that claim by name: that is a free rollback onto the in-cluster data,
and also a second copy of every credential until you remove it. Once the
managed database is the source of truth and you no longer want that rollback
path, delete the leftover volume:

```bash
kubectl delete pvc -n <namespace> data-<release>-postgres-0
```


Toggles (all default `true`): `langfuse.deploy`, `postgres.deploy`,
`valkey.deploy`, `clickhouse.deploy`, `rustfs.deploy`, `otelCollector.deploy`.
Flipping any to `false` removes its resources from the render; consumers
(Langfuse env, the collector config, application OTEL env) repoint at the BYO
fields on the same block (`host`/`port` for stores, `otelCollector.endpoint`
for an external collector).

BYO ClickHouse picks its URL scheme the same way: `clickhouse.scheme` governs
`CLICKHOUSE_URL` for both Langfuse deployments and their readiness gate, derived
as `https` when `clickhouse.deploy: false` and `httpPort` is 8443 and `http`
otherwise, with an explicit `http`/`https` winning. `https` additionally enables
TLS for the Langfuse migration connection on `nativePort`. A TLS ClickHouse
needs both ports set -- `httpPort: 8443` and `nativePort: 9440` (the migration
DSN uses `nativePort` and only the flag changes, not the port) -- or an
explicit `scheme: https` plus both ports.

A BYO Valkey that only accepts TLS -- in-transit-encrypted ElastiCache, Azure
Cache for Redis, Redis Cloud, Upstash -- also needs `valkey.tls: true` alongside
`valkey.deploy: false` and `valkey.host`. It reaches every consumer of that
store at once: the api, worker and dispatcher, the drain, attest, and release
`worker-upgrade-drain` hook Jobs, and both Langfuse Deployments. It requires
`valkey.deploy: false` -- `valkey.tls: true` against the in-chart Valkey fails
the render, because that StatefulSet serves no TLS listener. Verification uses
the system CA bundle, so a store fronted by a private CA (or one requiring
mutual TLS) is not supported by this knob; that needs CA material distributed
to all eight containers, which is a separate decision.

BYO Langfuse requires a bare external hostname in `langfuse.host`. Consumers
compose its URL as
`<scheme>://<langfuse.host>:<langfuse.web.service.port>`, where the scheme is
`langfuse.scheme` when set (`http` or `https` only) and otherwise derived --
`https` when the port is 443, `http` otherwise. Set `langfuse.scheme: https`
for a TLS endpoint on any other port. Do not include a scheme, port, or path in
`langfuse.host`. With `langfuse.deploy: false`, the chart omits
the Langfuse Service, web and worker Deployments, and model-pricing Job. Helm
rendering fails with an error naming `langfuse.host` when that value is missing
or empty, instead of emitting the hostname of a Service the chart did not
create.

```yaml
langfuse:
  deploy: false
  host: langfuse.example.com
  existingSecret: acme-langfuse-credentials
  init:
    projectPublicKey: pk-lf-acme-example
  web:
    service:
      port: 3000
```

Set `langfuse.init.projectPublicKey` to the external project's public key. Its
secret key must match: supply it as `langfuse.init.projectSecretKey`, or under
`langfuseInitProjectSecretKey` in `langfuse.existingSecret`; otherwise the
sealed chart-generated key will not authenticate to the external project. When
the chart collector is enabled, that existing Secret must also supply its
complete `otlpAuthHeader` value. As an alternative for collector
authentication, set `otelCollector.otlpAuthHeader` explicitly; see the
credential details below.

The URL scheme is selected by `langfuse.scheme`: derived as `https` when the
port is 443 and `http` otherwise, with an explicit value winning. On the
cleartext path (`http`), the Basic header warning still applies -- deploy a
cleartext BYO Langfuse only across a trusted private transport or behind a
proxy that provides TLS: an on-path observer can recover the full project
credential because the Basic header is encoded, not encrypted.

### Langfuse Postgres startup readiness

`langfuse.postgresReadiness` is enabled by default. Both `langfuse-web` and
`langfuse-worker` render a `wait-for-postgres` init container from it, because
both run Prisma schema migrations against Postgres at boot (#2330). The check
is a credential-free `pg_isready` protocol-readiness check only; it does not
validate authentication or run migrations. Its `image` is empty by default and
falls back to `postgres.image`; override it for a BYO Postgres/private
registry when the default image is unavailable there.

Defaults are `attempts: 60`, `intervalSeconds: 2`, and
`probeTimeoutSeconds: 2`: the wait is bounded to approximately 2--4 minutes,
depending on how quickly each probe fails. While a Pod remains in `Init`, use
`kubectl logs <langfuse-web-pod> -c wait-for-postgres` or
`kubectl logs <langfuse-worker-pod> -c wait-for-postgres` (whichever Pod is
stuck) and check the Postgres endpoint, DNS, and network path. Exhaustion
fails the init container so Kubernetes restarts it. After a successful
protocol check, the Langfuse container itself owns authentication and
migrations: bad credentials and permanent migration failures are terminal
there and are not retried by this gate.

**Upgrading from a release that set `langfuse.web.postgresReadiness`:** that
path is deprecated but still honoured — values supplied there are merged over
the `langfuse.postgresReadiness` defaults and now apply to **both**
Deployments, not web only, for consistency: whatever an operator configured
under the old key -- a disable, a BYO `image`, a tuned attempt budget -- must
take effect uniformly across both Deployments rather than silently applying to
web only and letting the two diverge. The render does not refuse the old key:
`helm upgrade --reuse-values` replays a release's stored
user-supplied values, so a key set on an earlier version comes back on every
upgrade, and failing the render on it would break the upgrade path for exactly
the operators who customized the gate. Move any `--set`s or overlay files from
`langfuse.web.postgresReadiness.*` to `langfuse.postgresReadiness.*`; the
alias is removed in a future minor. `helm install`/`upgrade` prints a NOTES.txt
reminder whenever the deprecated key is still set.

Both Langfuse Deployments read their probe cadences from values
(`langfuse.web.readinessProbe`/`.livenessProbe` and
`langfuse.worker.readinessProbe`/`.livenessProbe`); only the probe handlers stay
in the template, because the handler is a correctness choice about the image
rather than a sizing knob. On each container the liveness failure cutoff
(`initialDelaySeconds + (failureThreshold - 1) * periodSeconds`) outlasts the
readiness cutoff by design -- 370 seconds against 310 -- so the kubelet cannot
restart a container that is still inside the boot window readiness was sized to
tolerate. policy P3 in `charts/curie/ci/policy/` pins that ordering for
every container in the rendered chart.

`langfuse-worker` also carries its own `readinessProbe` (`httpGet /api/ready`)
and `livenessProbe` (`tcpSocket` on the same port 3030) once the container is
running. Liveness is deliberately a TCP check rather than an HTTP path: the
worker is `replicas: 1` and runs the same boot migrations as web, and init
containers do not re-run on a liveness restart, so an HTTP liveness probe
hitting a Postgres/Valkey blip would restart the only replica straight into
those migrations against a store that is still recovering — the crash-loop
class this gate exists to prevent.

Secrets: all credentials are written to one `<release>-secrets` Secret. A sealed
`helm install` (the default) generates strong random values for all fourteen
chart owned credentials: the backing store passwords, Langfuse
salt/encryptionKey/nextauthSecret, the two Langfuse init credentials, the
api/webhook keys, `worker.internalWorkerToken`,
`api.approvalChatAttesterSecret`, and `api.remediationAuthorityKey` (mounted
into the API Deployment only, and refused at render when it equals
`api.apiKey`). Set `security.allowDevDefaults: true`
(values-dev.yaml, i.e. `curie cluster up --dev`) to keep the deterministic
published defaults for dev/CI.

Each Deployment, StatefulSet and DaemonSet that consumes chart-owned Secret
keys carries a `checksum/secret` pod-template annotation. It hashes only that
pod's consumed keys from the same once-per-render plaintext content emitted by
the Secret, including rendered `extraEnv` references. A `helm upgrade` that
changes a consumed key rolls its consumers; unchanged Secret content, unrelated
keys, replica counts and image tags leave the checksum unchanged. The first
upgrade onto this chart adds the annotation and rolls each current consumer
once, including all four backing StatefulSets when they use chart-owned
credentials. Pods that consume no chart-owned keys, chart Jobs and the
SandboxTemplate carry no such annotation. Foreign `existingSecret` contents are
excluded, so rotating one in place still needs a manual restart; existing
component-specific rotation mechanisms continue to apply. Restarting a store
does not rotate the password in its persisted database; coordinate that
database-side change separately.

Dev installs derive their installation identity from the namespace and release
name so identical inputs render identical checksums (#1135, ADR-0144). Reinstalling
that same namespace/release in dev reuses the identity. Sealed fresh installs
still mint unique random identities, and upgrades preserve the stored identity.

The eleven non init credentials persist through `lookup`, so `helm upgrade`
re-uses them. Their explicit `--set` overrides and per store `existingSecret`
values take precedence for rotation or recovery. The Langfuse init project
secret and user password are first boot inputs. A fresh install generates them,
but changing them during an upgrade does not rotate records already initialized
in Langfuse. Existing releases need Langfuse side rotation and coordinated
consumer Secret updates. This chart does not perform that migration. Point
`langfuse.existingSecret` (and each store's `existingSecret`) at your own
Secrets to bring your own. `langfuse.encryptionKey` must be 64 hex chars
(`openssl rand -hex 32`).

With chart-managed init credentials and no OTel header override, the collector
derives its header from the resolved Langfuse project secret key, so a sealed
install ships the generated credential rather than a published default.

Upgrade note for `langfuse.existingSecret`: that Secret must now also carry an
`otlpAuthHeader` key holding the full header value the OTel Collector sends to
Langfuse, `Basic <base64(publicKey:secretKey)>`. The collector follows
`langfuse.existingSecret` like every other Langfuse consumer instead of reading a
chart-derived header it could not authenticate with, so an install already on
this path must add that key (or set `otelCollector.otlpAuthHeader`) before
upgrading. Without it the collector pod fails to start with
`CreateContainerConfigError`, which is the deliberate replacement for a silent
401 on every trace export.

Upgrade note for `langfuse.existingSecret` (#2327): the chart now actually reads
`langfuseSalt` and `langfuseEncryptionKey` from that Secret. `values.yaml`
already listed both as required keys, but the template ignored them -- an
install already on this path was salting and encrypting with the chart-managed
Secret's values instead, because those two keys ignored `existingSecret` while
`NEXTAUTH_SECRET` and the `LANGFUSE_INIT_*` keys already honored it. Both
Deployments now read the BYO Secret for real: a missing key fails loud with
`CreateContainerConfigError`, a differing one fails silently and stops
decrypting columns already written. Before upgrading, copy the live values out
of the chart-managed `<release>-secrets` Secret into your BYO Secret, unless no
encrypted data is worth preserving.

Caveat: generation relies on Helm `lookup`, which is empty under client-side
rendering. Driving this chart via `helm template | kubectl apply` or ArgoCD's
client-side Helm (no live API lookup) regenerates these values on every sync and
would rotate live store credentials -- pin them via `--set`/`existingSecret` (or
use the `helm install/upgrade` path / `curie cluster up`) in that case.

Guard against supplied development values on a shared/production cluster with
`--set security.checkDefaultCredentials=true`: the chart then refuses to render
while `langfuse.init.projectSecretKey` or `langfuse.init.userPassword` still
carries its published dev default (a Langfuse admin-takeover risk on a reachable
UI; the project key also feeds the OTel Collector auth header on the
non-`existingSecret` path). Those two checks compare the chart inputs before
fresh-install credential generation, so they do not inspect the generated Secret.
Override those values, or point `langfuse.existingSecret` at a Secret this chart
does not manage, to clear them. Naming the chart's own Secret does not clear
them, because the chart still fills those keys from those very values. A third
condition fails the render whenever the header the collector would actually send
is the published dev header `Basic cGstbGYtY3VyaWUtZGV2OnNrLWxmLWN1cmllLWRldg==`,
whether `otelCollector.otlpAuthHeader` is set to it directly or the chart
composed it from the `langfuse.init` keys; `langfuse.existingSecret` does not
clear it, because that header is what the collector sends regardless of where the
Langfuse credential comes from. The same flag also refuses a render that disables
the chart collector without setting `otelCollector.endpoint` or
`otelCollector.telemetryDisabled=true`, so a production install cannot silently
drop every workload's OTLP destination. It is off by default so the zero-secret
bare install stays green.

### In-chart RustFS storage

The in-chart RustFS volume claim defaults to `rustfs.persistence.size: 10Gi`.
Every Langfuse event upload costs about three inodes, and 10Gi on ext4 holds
655,360 of them, well past the 2-day event retention window. The earlier 3Gi
default could run out of inodes long before it ran out of bytes (#4408).

A StatefulSet's volume claim template cannot change after creation, so an
existing install keeps its claim size on upgrade: the chart reads the size back
from the live RustFS StatefulSet's `data` claim template with Helm `lookup` and
renders that instead of the default. To grow an existing volume on a storage
class with `allowVolumeExpansion: true`, patch the claim directly:

```bash
kubectl patch pvc data-<release>-curie-rustfs-0 -n <namespace> \
  -p '{"spec":{"resources":{"requests":{"storage":"10Gi"}}}}'
```

The StatefulSet's claim template keeps the old size after that, which is fine:
it only applies to claims that do not exist yet.

`lookup` is empty when the chart is rendered without cluster access (`helm
template`, Argo CD). Those renders get the 10Gi default, which Kubernetes
refuses on an existing StatefulSet with a different size, so pin
`rustfs.persistence.size` to the size the StatefulSet's `data` claim template
requests, not the size of the PVC, which is larger once patched as above:

```bash
kubectl get statefulset <release>-curie-rustfs -n <namespace> \
  -o jsonpath='{.spec.volumeClaimTemplates[0].spec.resources.requests.storage}'
```

A `storage-guard` init container checks the volume. When free inodes or free
bytes are under 10%, it deletes the event objects under `<rustfs.bucket>/events/`
that have not changed within `langfuse.eventUpload.retentionDays`, the same
objects the bucket's lifecycle rule expires, because RustFS exits on a full
volume before its own expiry can run. It touches nothing outside that prefix, and `retentionDays: 0` disables it.

Because it is an init container, the guard runs when the pod starts (install,
an upgrade that changes the pod, a reschedule, `kubectl delete pod`), not when
only the RustFS container restarts. A RustFS container already crash-looping on
a full volume recovers after `kubectl delete pod <release>-curie-rustfs-0 -n
<namespace>`, which recreates the pod and runs the guard.

### Key-free object store auth

Pointing the bundle store at a real cloud object store (`rustfs.deploy: false`)
normally means a scoped IAM user and long-lived keys in a Secret. That works and
is genuinely least-privilege, but it is not the only option: clearing
`rustfs.auth.accessKey` selects a key-free path (#1325) in which the chart omits
every S3 credential from the API, the worker, the sandbox bundle-fetch init
container, and Langfuse, so the AWS SDK falls through its provider chain to
the **web-identity provider** (`AWS_ROLE_ARN` + `AWS_WEB_IDENTITY_TOKEN_FILE`)
fed by a projected ServiceAccount token.

Bind the role through the ServiceAccount annotations. On EKS with IRSA the
pod-identity webhook reads the annotation and injects the projected token and
both env vars:

```yaml
rustfs:
  deploy: false
  host: s3.us-east-1.amazonaws.com
  port: 443
  region: us-east-1
  bucket: langfuse           # Langfuse event and media uploads
  auth:
    accessKey: ""            # selects the key-free path
  # Rail 1 is fail-closed. The in-chart runner-allow-rustfs policy selects the
  # in-cluster rustfs pod and does not render here. NetworkPolicy cannot
  # target rustfs.host (a DNS name), so these CIDRs are required at render.
  # On EKS the tight form is VPC interface endpoints for s3 and sts with
  # private DNS enabled, which turns each requirement into a /32 rather than
  # an AWS public service CIDR range.
  egress:
    - cidr: 192.0.2.10/32    # S3 VPC interface endpoint
      ports: [{ protocol: TCP, port: 443 }]
  stsEgress:
    - cidr: 192.0.2.11/32    # STS VPC interface endpoint
      ports: [{ protocol: TCP, port: 443 }]
api:
  serviceAccount:
    annotations:
      eks.amazonaws.com/role-arn: arn:aws:iam::000000000000:role/curie-api
worker:
  workspace:
    bucket: curie-workspaces # repository workspace archives
  serviceAccount:
    annotations:
      eks.amazonaws.com/role-arn: arn:aws:iam::000000000000:role/curie-worker
agentSandbox:
  runner:
    bundleFetch:
      bucket: curie-bundles  # plugin bundles (API writes, runner reads)
    serviceAccount:
      annotations:
        eks.amazonaws.com/role-arn: arn:aws:iam::000000000000:role/curie-runner
langfuse:
  serviceAccount:
    annotations:
      eks.amazonaws.com/role-arn: arn:aws:iam::000000000000:role/curie-langfuse
```

The chart talks to **three buckets** on that same endpoint, not one. Create them
before install; the in-chart RustFS Job creates them only while `rustfs.deploy`
is true. The defaults are three distinct names, so a single-bucket BYO install
fails on two of the three paths.

- `rustfs.bucket` (default `langfuse`): Langfuse event and media uploads.
- `worker.workspace.bucket` (default `curie-workspaces`): repository workspace archives.
- `agentSandbox.runner.bundleFetch.bucket` (default `curie-bundles`): plugin bundles.

The bundle fetch uses path style addressing, so it appends
`agentSandbox.runner.bundleFetch.bucket` to this endpoint. For another AWS
region, change the region in `rustfs.host` and set `rustfs.region` to control
the SigV4 signing region used by the bundle fetch init container and by
Langfuse's event/media uploads. This setting also sets `S3_REGION` for the API
and worker S3 clients.

**Runner egress is a separate required list.** Rail 1 default-denies the
sandbox, and the in-chart `runner-allow-rustfs` policy is a pod selector on
this release's rustfs component, so it does not render when
`rustfs.deploy` is false. Putting S3 in `security.networkPolicy.allowedEgress`
alongside the model API used to be the only workaround, and a model-only
allowlist then installed green while every sandbox hung in `Init` on the first
turn. The chart now refuses that shape at render: `rustfs.egress` must cover
the object-store endpoint, and on this key-free path `rustfs.stsEgress` must
cover STS (`AssumeRoleWithWebIdentity`). Both are `{cidr, ports}` entries like
`allowedEgress`. Do not put a DNS name here; NetworkPolicy has no hostname
peer. A default route, an IPv4 prefix shorter than `/8`, an IPv6 prefix
shorter than `/32`, a ports item with only `protocol` or with `endPort`, or a
CIDR that reaches `169.254.169.254`, `fd00:ec2::254` or the IPv4-mapped
`::ffff:169.254.169.254` is refused: these lists
are store endpoints, not a second model allowlist.

On EKS, create VPC **interface** endpoints for `s3` and `sts` in the cluster
VPC with private DNS enabled, then put each endpoint's ENI address in as a
`/32` on TCP 443. That keeps the fail-closed posture meaningful instead of
opening an AWS public service CIDR range. Gateway endpoints for S3 do not
give the sandbox a unicast address to allow. Static-key BYO still needs
`rustfs.egress` (the fetch talks to S3) and does not need `rustfs.stsEgress`.
Opting out of Rail 1 (`security.networkPolicy.enabled: false`) skips both
requirements because there is then no runner NetworkPolicy to satisfy.

Scope each role to the bucket it actually uses:

- **API role:** read/write on the bundle bucket. The API writes each uploaded bundle.
- **Worker role:** read/write on the workspace bucket, and read on the bundle
  bucket (the eval lane fetches the same objects the API wrote).
- **Runner role:** read-only on the bundle bucket. NetworkPolicy selects pods
  rather than containers, so any identity the bundle-fetch init container can
  assume is equally reachable by the runner beside it, and the runner is
  prompt-injectable by design.
- **Langfuse:** `rustfs.bucket` for the `events/` and `media/` prefixes. Langfuse
  still consumes `rustfs.auth` static keys for that bucket; the key-free path
  only omits credentials from the API, the worker, and the sandbox bundle-fetch
  init container. Scope those keys (or a Langfuse-specific IAM user) to
  `rustfs.bucket`. Langfuse never deletes `events/` objects after ingest. The
  in-chart RustFS gets an expiration rule for that prefix
  (`langfuse.eventUpload.retentionDays`, default 2), but a BYO bucket is not
  touched, so add the same lifecycle rule to it yourself.

Two constraints are worth stating plainly.

**Clearing the key with `rustfs.deploy: true` is refused at render.** The
in-chart RustFS is configured with those same static credentials and has no
web-identity path, so the combination would install green and then fail every
bundle read and write. The chart fails with a message naming both options
instead.

**The instance role is deliberately unavailable, and this is not an oversight
to work around.** The instinct on AWS is to drop the keys and let the node's
IAM role answer via the metadata endpoint. Rail 1 denies `169.254.169.254` by
construction, and `security-networkpolicy.yaml` computes an `except` so that a
broad operator `allowedEgress` CIDR cannot re-permit it. Opening it would hand
the node's IAM role to a prompt-injectable agent, which is strictly worse than a
bucket-scoped IAM user. Web identity reads a **mounted token** rather than a
network endpoint, so it needs no metadata access and leaves Rail 1 intact --
which is exactly why it is the key-free path this chart supports.

Off EKS, there is no pod-identity webhook, so a self-managed cluster (k3s
included) needs an OIDC provider wired to IAM and the projected token volume
supplied by the operator before the key-free path resolves to anything. Until
that is in place, static keys in a Secret remain the supported choice, and they
are the safer of the two available options rather than a limitation to route
around.

## The three preflights

The chart ships three default-on preflights under `preflights.*`, plus a
conditional gVisor RuntimeClass preflight under `security.gvisor` (described
under the security rails; it is not in this block and does not run on the
fake-model default). (a) is a blocking `pre-install,pre-upgrade` hook. (b) is
a `helm test` that must be run explicitly; it never runs during
`helm install`. (c) is a blocking `post-install,post-upgrade` hook. A green
`helm install` does not prove NetworkPolicy is enforced, so run
`helm test <release> -n <ns>` before treating the security rails as live.
All three are re-runnable via that same `helm test` command.

**(a) CPU-AVX / ClickHouse-pin check** (`preflights.avxCheck`). A pre-install /
pre-upgrade hook Job.

- The x86 build of ClickHouse >= 25.x requires AVX and SIGILLs with exit 132 on
  SSE4.2-only x86 CPUs. The native ARM64 build does not require x86 AVX.
- Chart defaults require AVX on x86: `clickhouse.image.tag` is `25.12.11.4` because
  `langfuse.image.tag` 3.225.5's migration set from 39 onward cannot apply on
  24.8, and the 25.12 line is not in `clickhouse.sse42SafeTags`.
- The default-on Job first detects the architecture. Native ARM64 passes;
  unsupported architectures fail. On x86, it reads `/proc/cpuinfo`; if the node lacks AVX it FAILS
  the install unless the operator pins a tag in `clickhouse.sse42SafeTags`
  (`24.8`, `24.3`, `23.8`). That override cannot apply the current Langfuse
  migration set. Skipped when `clickhouse.deploy: false`.
- Test knob `preflights.avxCheck.forceNoAvx: true` simulates an x86 node without
  AVX on either supported architecture, exercising the failure branch for the default tag.
- Read the verdict: `kubectl logs -n <ns> job/<release>-preflight-avx`.

**(b) NetworkPolicy-enforcement probe** (`preflights.networkPolicyProbe`). A
`helm test` Job. A CNI that silently ignores NetworkPolicy is a security
false-pass: the security rails' isolation policies would render but enforce nothing. The probe
does a before/after egress check -- reach an external target with no policy
(expect reachable), apply a default-deny-egress policy to itself (RFC1918
private ranges stay allowed so the control path survives; the public target is
denied), retry (expect blocked). It reports `enforcement=true` only if the after
egress is actually blocked, and `enforcement=false` (fails loudly) otherwise.

**(c) Controller-ready gate** (`preflights.controllerReady`). A post-install /
post-upgrade hook Job, also re-runnable via `helm test`. Default `enabled:
true`, gated also on `agentSandbox.controller.deploy` (also default true).

1. The vendored agent-sandbox controller runs a cluster-scope NetworkPolicy
   informer. If its RBAC cannot satisfy that cluster LIST, the manager
   crash-loops and no SandboxClaim ever binds. The Deployment has no
   readiness probe, so `rollout status` can pass while the manager still
   blocks on cache sync.
2. Each poll first fails on a forbidden-NetworkPolicy line in the current
   controller log.
3. It then passes on a stable serving leader (issue #4197): the controller
   Deployment has finished rolling out its current generation, the
   leader-election Lease names a current Running, Ready, non-terminating
   controller pod, the same holder has led for at least
   `preflights.controllerReady.stableLeaderSeconds` (default 180, minimum 150),
   and it renews the Lease while the hook watches. A manager whose informer
   caches cannot sync exits after the 120s controller-runtime cache-sync
   timeout and loses the lease, so a longer continuous term proves sync. This
   is what lets an upgrade that does not restart the controller pass, even
   when its startup log has rotated away, its metrics port is unreachable
   from the control plane, or it restarted long before the upgrade. Both lease
   timestamps come from the controller, so the hook node's clock does not
   matter.
4. Otherwise it checks pod restarts and previous logs. A lost leader-election
   lease or a pod restart fails the gate with its existing cause-specific
   diagnostic. A controller this upgrade restarted holds a fresh lease, so it
   is judged here.
5. The Job then passes when it observes "Starting workers" or a positive sum of
   `controller_runtime_reconcile_total` samples with `result="success"` from
   the current Running controller pod. It reads metrics on port 8080 through
   the Kubernetes pod proxy. Successful reconciles require synced informer
   caches, and their counter persists when the startup log rotates away.
   Failed metrics requests and zero successful reconciles keep polling within
   `preflights.controllerReady.timeoutSeconds` (default 180).
6. An upgrade over a crash-looping controller may need a manual pod delete
   plus `helm test`, because the hook waits for a healthy controller that
   never arrives.
7. Skipped when `agentSandbox.controller.deploy: false` (BYO controller) or
   `preflights.controllerReady.enabled: false`.
8. Read the verdict: `kubectl logs -n <ns> job/<release>-preflight-controller`.

## Single-node footprint (measured on a disposable single-node k3s cluster, 4 GB / 4 core)

The ~3.3 GB / ~82% node memory figure was taken while rustfs was capped at
512Mi and OOMKilling; HTTP /health still returned 200 between kubelet SIGKILLs,
so the pod looked Ready. With the #2706 floor, rustfs resident size is ~1120Mi
under ordinary Langfuse traffic and a 4 GB node is no longer an honest fit.
Langfuse web is the other anchor (~950 MB resident with the heap cap raised to
1 GB; its Node default heap of ~512 MB OOM-crashes under a tight container
limit, so the dev profile sets `NODE_OPTIONS=--max-old-space-size` and a
1536 MB web limit). ClickHouse settles around ~255 MB single-replica with
cluster mode off. Resize to >=8 vCPU / 16-20 GB for integration and soak
testing.

## High availability and PodDisruptionBudgets

Every backing store (Postgres, Valkey, ClickHouse, RustFS) ships as a
single-replica StatefulSet -- correct for the single-node dev footprint, but it
means a node drain evicts the store with no budget guarding it. Two levers move
this toward production HA:

- **Real HA is a BYO concern.** These in-chart stores are single-writer and do
  not cluster. For genuine high availability, set `<store>.deploy: false` and
  point the BYO `host`/`port`/`auth` block at a managed or replicated instance
  (e.g. RDS/Aurora Postgres, a Valkey/Redis cluster, ClickHouse Cloud, real S3).
- **Optional PodDisruptionBudgets.** Each store carries a
  `<store>.podDisruptionBudget` block, OFF by default:

  ```yaml
  postgres:
    podDisruptionBudget:
      enabled: true
      minAvailable: 1
  ```

  When enabled, the chart renders a `policy/v1` PodDisruptionBudget selecting
  that store's pods. **Caveat for single-replica stores:** a `minAvailable: 1`
  budget on one replica allows zero voluntary disruptions, so a `kubectl drain`
  of the node blocks until an operator intervenes. That is the point -- it stops
  a routine drain from silently taking the datastore down -- but it requires you
  to handle drains deliberately (scale up first, or delete the PDB for planned
  maintenance). Enable it only once you run multiple replicas or explicitly want
  drains gated.
- **Optional compute-plane PodDisruptionBudgets (#1574).** The api, worker, ui
  and dispatcher Deployments each carry a `<component>.podDisruptionBudget`
  block, also OFF by default because every one ships at `replicas: 1`:

  | Values key | Default | When enabled |
  |---|---|---|
  | `api.podDisruptionBudget` | `{enabled: false, maxUnavailable: 1}` | Bounds how many API pods a drain evicts at once. Raise `api.replicas` for it to protect anything. |
  | `worker.podDisruptionBudget` | `{enabled: false, maxUnavailable: 1}` | Bounds how many workers a drain evicts at once. Each evicted worker still drains its in-flight turns inside its termination grace (ADR-0131). |
  | `ui.podDisruptionBudget` | `{enabled: false, maxUnavailable: 1}` | Bounds how many UI pods a drain evicts at once. Raise `ui.replicas` for it to protect anything. |
  | `dispatcher.podDisruptionBudget` | `{enabled: false, maxUnavailable: 1}` | Accepted only as `minAvailable: 1` with `allowBlockingDrain: true`. The dispatcher is one replica with strategy `Recreate` by design (#2944), so a budget that permits a disruption protects nothing and is refused. |

  Setting `minAvailable` replaces `maxUnavailable`, since a `policy/v1` budget
  carries exactly one of the two. A budget that allows zero voluntary
  disruptions at the configured replica count (`minAvailable` at or above
  `replicas`, or `maxUnavailable: 0`) blocks every drain of the node running
  that pod, so the render refuses it unless `allowBlockingDrain: true` says
  that is intended. Each budget selects exactly its own Deployment's pods,
  which `ci/compute-pdb-assertions.sh` checks against every rendered pod
  template.

Production sizing (raise every `resources` block and persistence size, supply
real secrets) is covered in **Production sizing** above; PDBs and BYO stores are
the availability half of the same "not sized for prod out of the box" story.

## Sandbox resource envelope (ADR-0059)

[ADR-0059](../../docs/adr/0059-sandbox-is-a-bounded-resource-envelope.md)
(Architecture Decision Record) treats
sandbox capacity as a security property, not a performance-tuning afterthought:
disk is the one resource dimension a sandbox pod could otherwise consume without
limit. Decision 2 bounds every writable `emptyDir` in the sandbox pod with an
explicit `sizeLimit`:

| Volume | Values key | Default |
|---|---|---|
| `bundles` (fetched archive + extracted plugin dir) | `agentSandbox.runner.bundleFetch.sizeLimit` | `2Gi` |
| `aws-config` (init only AWS CLI path addressing config) | `agentSandbox.runner.bundleFetch.awsConfigSizeLimit` | `16Mi` |
| One per `agentSandbox.runner.hardening.writablePaths` entry (`/tmp`, `/home/runner` by default) | `agentSandbox.resourceProfiles.<profile>.<field>`, or the generic `agentSandbox.runner.hardening.writablePathSizeLimit` (sets every writable path) | `standard`: `512Mi` each; `factory`: home `15Gi`, tmp `4Gi`, other paths `512Mi` |
| `workspace` (the managed repository checkout at `/workspace`) | per agent `agentSandbox.workspaceSizeLimits.<agent>`, the generic `agentSandbox.runner.workspace.sizeLimit`, or the profile's workspace field | `standard`: `1Gi`; `factory`: `15Gi`; per agent: none |
| `attachments` (one turn's inbound attachments) | `agentSandbox.runner.attachments.sizeLimit` | `512Mi` |

### Resource profiles

`agentSandbox.resourceProfiles` defines two named envelopes. The generic keys
`agentSandbox.runner.resources`, `agentSandbox.runner.workspace.sizeLimit` and
`agentSandbox.runner.hardening.writablePathSizeLimit` are empty by default, so
the selected profile supplies the values.

| Field | `standard` | `factory` |
|---|---|---|
| Memory request / limit | `192Mi` / `768Mi` | `8Gi` / `8Gi` |
| CPU request / limit | `50m` / `1` | `50m` / `2` |
| Ephemeral storage request / limit | `512Mi` / `4Gi` | `10Gi` / `20Gi` |
| Workspace volume | `1Gi` | `15Gi` |
| Home volume | `512Mi` | `15Gi` |
| Tmp volume | `512Mi` | `4Gi` |
| Other writable paths | `512Mi` | `512Mi` |

An agent with `factory.sandboxEgress.<agent>: true` while `factory.enabled` is
true uses `factory`. The generic template and every other agent use `standard`.
`agentSandbox.agentResourceProfiles.<agent>: standard|factory` overrides that
choice, either to opt a factory agent back to the lightweight envelope or to opt
another agent in. The dark-factory example values select `factory` for
`dark-factory` explicitly.

Precedence, highest first:

1. `agentSandbox.workspaceSizeLimits.<agent>`, which sets that agent's workspace
   only.
2. An explicitly set generic key. For `agentSandbox.runner.resources` this works
   per resource pair: setting either the request or the limit of cpu, memory or
   ephemeral-storage takes that resource's pair from the generic side, with the
   unset side filled from `standard`. `agentSandbox.runner.workspace.sizeLimit`
   sets the workspace. `agentSandbox.runner.hardening.writablePathSizeLimit`
   sets every writable path.
3. The selected profile's field, which you can change with
   `agentSandbox.resourceProfiles.<profile>.<field>`.

The worker's per-agent API override, `curie cluster overrides <agent>
--runner-resources`, still applies on top of the rendered envelope at claim time.

Read the factory envelope as five separate bounds: RAM (the 8Gi memory limit),
the workspace volume, the home volume, the tmp volume, and aggregate ephemeral
disk (the 20Gi ephemeral-storage limit). The volume ceilings are independent
upper bounds, not reservations. Their sum, 15 + 15 + 4 = 34Gi, can exceed the
shared 20Gi ephemeral-storage limit, which is an additional constraint on their
combined use. The 10Gi ephemeral-storage request is what the scheduler reserves.
A pod is evicted when any single volume passes its own ceiling or when the total
passes 20Gi, and the eviction message names the volume.

Capacity consequences of the factory profile:

1. The 8Gi memory request means a factory sandbox needs a node with 8Gi of
   unrequested allocatable memory.
2. The default `resourceQuota.hard.requestsMemory` of `10Gi` admits exactly one
   factory sandbox at a time (the factory profile requests 8Gi). Beside that
   sandbox, six standard sandboxes fit and a seventh is refused. `limits.cpu`
   binds before `requests.memory`: the factory profile limits CPU at 2, the
   standard profile limits CPU at 1, and `limitsCpu` stays 8. `requests.memory`
   would allow ten standard sandboxes at 192Mi in the 2Gi remainder. A second
   factory sandbox does not fit. Raise `resourceQuota.hard.requestsMemory` for
   factory concurrency, or opt the agent to `standard` with
   `agentSandbox.agentResourceProfiles` on a small trial cluster.
   `limitsMemory` stays 16Gi. The 10Gi request quota is what refuses the
   second factory sandbox.
3. Existing sandbox pods keep the volume limits and resources they were created
   with. Kubernetes cannot resize an `emptyDir` `sizeLimit` in place, so new
   limits apply to sandboxes created after the upgrade.
4. `helm upgrade --reuse-values` from a release made by an older chart carries
   that chart's computed defaults forward as values, so the factory agent keeps
   the old envelope on that path. `curie cluster upgrade` (or
   `--reset-then-reuse-values`) picks up the profile, and explicit operator
   values survive `curie cluster upgrade`.

`helm install` prints every effective envelope together in the NOTES under
"Sandbox resource envelopes".

The profiles also carry one install-wide field, `apiMemoryLimit`: the API
container's memory limit, which the schema-migrate Job shares. It is `512Mi` in
`standard` and `2Gi` in `factory`, and the install uses `factory` when
`factory.enabled` is true, else `standard`. It applies only while
`api.resources.limits.memory` is unset, which is the chart default. Any explicit
`api.resources.limits.memory`, including `512Mi`, wins for every install, and a
release made by an older chart keeps the `512Mi` it stored when upgraded with
`--reuse-values`. The API memory request (`256Mi`) and CPU (`100m` / `1`) do
not change with the profile. The factory `2Gi` is headroom, not a measured
need: after #4895 the factory publication listing over 231 pages peaked near
170 MB under both a `512Mi` and a `2Gi` limit.

`agentSandbox.workspaceSizeLimits` maps an agent name to that agent's workspace
ceiling, for example `dark-factory: 24Gi`, so one build-heavy agent can compile
in its checkout without enlarging every sandbox. Each listed agent gets its own
SandboxTemplate and warm pool, and the worker routes that agent's claims there.
A value must be a binary quantity (`Ki`, `Mi`, `Gi`, `Ti`); anything else fails
render. The kubelet also counts `emptyDir` usage against the pod's
`ephemeral-storage` limit, so that agent's runner `ephemeral-storage` limit must
cover the workspace plus its home scratch, or the pod is evicted at the smaller
bound. `ci/sandbox-emptydir-sizelimit-assertions.sh` pins the rendering.

**This is a backstop, not an instantaneous cap.** `sizeLimit` is enforced by
periodic kubelet measurement of the volume's usage, not a write-time quota, so a
fast writer can briefly overshoot it before the pod is evicted. That is still a
meaningful improvement: the offending sandbox is evicted on its own account
rather than exhausting node disk and pushing the node into `DiskPressure`, which
degrades every co-scheduled pod including other tenants' sandboxes. Pair it with
the `ephemeral-storage` request/limit on `agentSandbox.runner.resources` (ADR-0059
decision 1, tracked in issue #755) for the scheduling-time bound that keeps a node
from being overcommitted in the first place -- the two are complementary and both
should be set. Raise any of the values above for a legitimately disk-heavy agent
(a large repo clone, a big dependency tree, a generated artifact); the defaults
bound a runaway, not ordinary work.

## Security rails

The security-boundary rails ship **on by default** (ADR-0006). The runner-surface
rails attach to the agent-sandbox, so their NetworkPolicy / RBAC (Role-Based Access Control) / probe resources
render only when `agentSandbox.deploy: true` (there are no runner pods to protect
otherwise). With the sandbox off, the rendered manifests are byte-identical to a
chart without those rails. The data-tier ingress rail is independent of the
sandbox and renders whenever an in-chart store is deployed.

| Rail | What ships | Values |
|---|---|---|
| 1. Default-deny egress + metadata block | NetworkPolicies selecting `component: runner-sandbox`: default-deny egress, allow-DNS, an operator-declared egress allowlist, and (optional) ingress lock that admits only this release's worker pods to the runner port. Arbitrary internet, `169.254.169.254`, and private ranges reached through a broad route are denied by construction. | `security.networkPolicy.*` |
| 2. Per agent secret isolation | Per agent SandboxTemplates inject connector credentials through `secretKeyRef` environment entries, and each claim's scoped tokens ride a per-claim Secret instead of the SandboxClaim. The release runner ServiceAccount has no bound Role, and no runner pod mounts a Kubernetes API token (`automountToken` must stay `false`; the render fails otherwise). The control plane does not create per agent Roles. | `agentSandbox.connectorSecrets`, `agentSandbox.runner.serviceAccount.*` |
| 3. Non-root / read-only rootfs | Pod + container securityContext on the runner: `runAsNonRoot`, uid 1000, `readOnlyRootFilesystem`, drop ALL caps, no privilege escalation, RuntimeDefault seccomp, plus writable emptyDir scratch (`/tmp`, `/home/runner`) and `HOME`. | `agentSandbox.runner.hardening.*` |
| 4. gVisor kernel isolation | `runtimeClassName` on runner pods, driven by the `security.gvisor.mode` tri-state (`auto`/`require`/`off`) + a preflight that fails the install if the RuntimeClass is missing or downgraded, firing in `require` (always) and in `auto` for real-model runs + an optional RuntimeClass object. | `security.gvisor.*`, `security.gvisorPreflight.*` |
| 5. Data-tier ingress isolation | Per deployed store (Postgres, RustFS, ClickHouse, Valkey): a default-deny-ingress NetworkPolicy plus a scoped-allow that permits ingress on the store's ports ONLY from this release's app pods (`name`+`instance` label). Blocks any co-tenant pod from opening `Postgres:5432` etc. | `security.dataTierNetworkPolicy.*` |
| 6. Tenant capacity ceiling | A `ResourceQuota` bounding aggregate cpu/memory and sandbox pod count (scoped to the sandbox PriorityClass; a scoped quota cannot constrain ephemeral-storage, so per-pod disk is bounded by the `LimitRange`/pod limits times the pod-count cap), plus a `LimitRange` supplying per-container defaults so a sandbox pod created outside this chart's own templates still inherits a ceiling. Renders whenever `agentSandbox.deploy: true`. | `resourceQuota.*`, `limitRange.*` |

**Runner template admission and per-claim tokens (#3842).** A `SandboxClaim`
env entry is plain text in etcd, so the worker keeps the scoped tokens (runner,
history, memory, state, progress, issue-read and connector-caller) off the claim.
For a claim that carries them it writes a per-claim Secret, a per-claim copy of
the pool's SandboxTemplate whose runner container reads each token by
`secretKeyRef`, and a `replicas: 0` warm pool. The Secret and pool are owned by
the template and the template by the claim, so Kubernetes garbage collection
removes all three when the claim goes. The worker's reaper also deletes
per-claim templates whose claim no longer exists. The worker's Role grants
Secret `create` only (no read, list, or watch), and `list` and `delete` on
SandboxTemplates. Three ValidatingAdmissionPolicies bound to the worker
ServiceAccount enforce the shape (Kubernetes 1.30 or newer, rendered with
`agentSandbox.deploy`):

- `<fullname>-runner-resources` admits a SandboxTemplate only with no `hostPath`
  volume, no host network, PID or IPC, no mounted ServiceAccount token (pod
  `automountServiceAccountToken: false`, no projected token), the chart runner
  ServiceAccount, no privileged container, added capability or host port, and
  only images the chart renders (the runner image, each
  `agentSandbox.runnerImages` entry, repository runner images from
  `factory.bindings[].repos[].runner.image`, the bundle-fetch images when enabled) plus
  `agentSandbox.runner.admission.extraImages`. It checks the explicit Secret name and key
  in each container and init container environment reference and in each Secret
  or projected volume item. The allowed pairs come from the rendered runner
  templates, plus the matching claim's token keys and Docker TLS file keys.
  Whole-Secret imports through `envFrom` and volumes are refused. Volume and
  projection types must come from rendered templates, with an allowance for
  the claim's TLS volume. Generic ephemeral volumes must match rendered
  scratch volumes. Templates and claims cannot add standalone PVC templates.
  Pod labels must match a rendered runner template's full label set, plus the
  template's own claim label on a per-claim copy. A claim can add only its own
  admission claim label. Templates use `Unmanaged` while Rail 1 is enabled.
  The worker can patch a Sandbox's operating mode for suspension and resumption.
  Admission keeps its pod template and other fields fixed during worker updates.
  A connector deployment gives its agent a CLI-created runner template: a
  clone of the chart's template that adds the `curietech.ai/agent` label. The
  CLI registers that agent as an annotation on the release Namespace,
  `<fullname>.runner-admission.curietech.ai/<agent>`, whose value lists the
  Secret `name/key` pairs the template reads beyond the chart's, one per line.
  Admission then admits that agent's label and those keys and nothing else. A
  registration never covers the chart's shared Secret, a claim's token Secret,
  or a whole-Secret import. The worker has no write on Namespaces, so only the
  operator's identity can register an agent, and that identity needs `patch`
  on the release Namespace for `cluster deploy`, `cluster up` and
  `cluster upgrade`. During `cluster upgrade` and `cluster up`, the CLI aligns
  retained CLI templates with the chart's runner labels, replaces each
  `envFrom` Secret import with explicit references to the keys the Secret
  holds at that moment, and registers them. A key added to such a Secret later
  is not imported; add it to the template as an explicit reference and run
  `cluster up`. A plain `helm upgrade` installs the policy but runs neither
  step, so an install with CLI-created runner templates upgrades through
  `cluster upgrade` or `cluster up`.
- `<fullname>-runner-claim-cleanup` lets the worker delete only SandboxTemplates
  labelled `curietech.ai/sandbox-claim`, never the chart's.
- `<fullname>-worker-secrets` lets the worker create only Opaque `*-tokens`
  Secrets labelled `curietech.ai/sandbox-claim` in the release namespace.

The chart also refuses a runner `eks.amazonaws.com/role-arn` that equals the api,
worker, or langfuse ServiceAccount's. It cannot see the role's IAM policy or an
EKS Pod Identity association, so keep the runner role read-only on the bundle
bucket. The Docker substrate is unchanged: it has no Secret and still passes
tokens in the container env.

**Factory repository runner resources (ADR 0216).** Repository `runner`
declarations under `factory.bindings[].repos[]` add one SandboxTemplate and
SandboxWarmPool per factory agent and distinct image index digest. Repositories
sharing a digest share the pair. The runner, workspace-init and attachments-init
containers use the repository image while preserving the agent's connector
Secret references, label, workspace limit, placement and security settings.
The chart prewarms these images and includes them in runner admission.

When repository runners are configured, the current repository-keyed map requires
exactly one true agent in `factory.sandboxEgress`, `agentSandbox.deploy: true`,
and the chart-managed `worker.warmPool`. Template names are
`<fullname>-agent-<agent>-img-<first12-indexhex>-runner`, with `-pool` appended
for pools. Pool names must fit 63 characters. Conflicting duplicate repository
declarations, conflicting image identities and digest-prefix or ordinary-agent
name collisions fail rendering.

The chart produces `CURIE_REPO_RUNNER_POOLS` only when repository runners exist.
It maps repository paths to pool names, index and platform digests, base digest,
Docker setting and egress. Worker `extraEnv` cannot set this reserved name.
Worker repository routing remains deferred.

**Factory Docker daemons (ADR 0217).** When a repository runner sets
`docker.enabled: true` and `worker.deploy` is true,
`templates/docker-daemon.yaml` renders the fixed boundary for per-run Docker
daemons and includes a `daemon` object in each Docker repository's
`CURIE_REPO_RUNNER_POOLS` entry. It carries the resolved namespace, pinned image,
integer port, release selector labels and individual Pod settings. Resource
requests default to `500m` CPU, `1Gi` memory and `10Gi` ephemeral storage; limits
default to `2`, `4Gi` and `20Gi`. `factory.docker.storageSizeLimit` defaults to
`20Gi`, `maxClaimLifetimeSeconds` to `86400` and `pingTimeoutSeconds` to `2`.
Missing new leaves on retained releases receive these defaults. Namespace quota
and LimitRange remain separate. The worker
(`apps/worker/src/curie_worker/sandbox/tool_daemon.py`) creates each Docker
claim's daemon Pod, headless Service, ingress NetworkPolicy and per-claim mTLS
Secret before the claim, reuses a retained route only after an authenticated
ping, and deletes those objects on every retirement path, with an orphan sweep
for objects older than the claim timeout. With `factory.docker.createNamespace`
false, removing the last Docker repository also removes the worker's Role here,
so daemon objects alive at that upgrade are left for the operator: each Pod
stops at its `activeDeadlineSeconds`, while its Service, Secret and
NetworkPolicy remain until deleted by hand.

1. A daemon namespace, `factory.docker.namespace` or
   `<release-namespace>-<fullname>-docker` by default. The chart creates it
   with `pod-security.kubernetes.io/enforce: privileged` unless
   `factory.docker.createNamespace` is false, in which case the operator
   creates it with that label.
2. A Role and RoleBinding there for the worker ServiceAccount: create, get,
   list and delete on pods, services and networkpolicies, get on pods/log,
   create and get on pods/portforward, create and delete on secrets.
3. A ResourceQuota from `factory.docker.quota.hard` and a Container LimitRange
   from `factory.docker.limitRange` (`max`, `min`, `default`,
   `defaultRequest`). All are required.
4. NetworkPolicies in the daemon namespace: default-deny ingress and egress,
   DNS to `security.networkPolicy.dnsNamespace`, and one egress policy per
   class. Pods labelled `curietech.ai/docker-egress: public` reach
   `0.0.0.0/0` and `::/0` on TCP 80 and 443 with the metadata, private and
   `security.networkPolicy.clusterCidrs` ranges excepted. A repository with
   `docker.egressAllowlist` gets the class `repo-<first 16 hex of
   sha256(path)>` and only its allowlist, validated like the other one-peer
   egress lists.
5. With Rail 1 on, `<fullname>-runner-allow-docker-daemon` lets the factory
   agent's runner sandboxes (`curietech.ai/agent` set to the one factory agent
   repository runners belong to) dial daemon pods on the full TCP range 1
   through 65535 (`port: 1`, `endPort: 65535`). Other agents' sandboxes get no
   such allow. Daemon ingress stays default-deny until the worker's per-run
   policy admits the sandbox with the same `curietech.ai/sandbox-claim`
   value, so a sandbox reaches only its own daemon. The runner uses
   `DOCKER_PUBLISHED_HOST` to reach ports published by containers on its
   daemon. The Docker API remains on `factory.docker.port` (2376) with
   unchanged per-claim mTLS.
6. Three ValidatingAdmissionPolicies with Deny bindings, which need
   Kubernetes 1.30 or newer:
   `<fullname>-docker-daemon-pods` admits only a worker-created pod with one
   `dockerd` container on `factory.docker.daemonImage` (digest required), the
   exact ordered arguments `dockerd`, `--userns-remap=default`,
   `--authorization-plugin=curie-authz`,
   `--host=tcp://0.0.0.0:<factory.docker.port>`, `--tlsverify`,
   `--tlscacert=/certs/ca.pem`, `--tlscert=/certs/server-cert.pem`,
   `--tlskey=/certs/server-key.pem`, the
   claim, managed-by, selector and egress-class labels, no added
   capabilities on dockerd, no init or ephemeral containers (it also matches
   `pods/ephemeralcontainers`), no lifecycle hooks or exec probes, mounts only
   at `/var/lib/docker` and `/certs` with no `volumeDevices`, no `env` or
   `envFrom` (a caller environment could point the entrypoint's PATH into a
   mounted Secret), no ServiceAccount token, only `emptyDir` volumes with a
   positive `sizeLimit` or `secret` volumes, no host namespaces or ports,
   positive cpu, memory and ephemeral-storage requests and limits, and
   `activeDeadlineSeconds`.
   `<fullname>-docker-daemon-objects` holds the worker's Services to
   ClusterIP, its Secrets to Opaque or TLS, and its NetworkPolicies to
   ingress-only policies selecting their own claim. Every peer must be in
   the release namespace, with `app.kubernetes.io/component: runner-sandbox`,
   this release's `app.kubernetes.io/instance`, and
   `curietech.ai/sandbox-claim` exactly equal to the policy's metadata claim
   label. Each ingress rule requires nonempty peer and port lists, no
   `ipBlock`, and TCP `port: 1` with `endPort: 65535`.
   `<fullname>-docker-daemon-cleanup` lets the worker delete only
   NetworkPolicies labelled `curietech.ai/sandbox-claim`, never the chart's.

**Upgrade note.** Existing claims retain their old ingress policies until
reclaimed. New admission refuses older workers' ingress policies until the
worker rollout completes.

Opting a repository into Docker widens that repository's egress to what its
class allows. Runner admission is unchanged.

**Credential access.** A sandbox can inspect credentials injected into its own
process, including any explicitly configured shared model credential. Operators
who add credentials, mount a Kubernetes API token, or grant runner RBAC change
the default boundary. Claim 2 of the security probe uses two real SandboxClaims
and their bound runners to verify scoped connector delivery, absence of an API
token, and explicit Kubernetes rejection of Secret GET and list requests.

**Fail-closed egress.** `security.networkPolicy.allowedEgress` is EMPTY by
default: a fresh install denies all egress except DNS until the operator declares
where the model API and MCP endpoints live (`{cidr, ports}` entries). An unset
allowlist never means allow-all. A live-registry `pip install` under that default
is a truthful refusal (`Network is unreachable`, exit 1), not a hang: on
`curie-runner:0.8.7` it took ~368s (pip's default retry budget across every
resolved address). The runner image now ships `/etc/pip.conf` with `retries = 0`
so the same command fails on the first unreachable attempt. See
[Repository toolchain in the managed sandbox](../../docs/guides/repository-toolchain-in-the-managed-sandbox.md). The BYO in-chart peers are not on that list
either, because each names one endpoint rather than a class of destinations: set
`rustfs.egress` (and `rustfs.stsEgress` on the key-free path) so the sandbox
bundle-fetch can reach S3 and STS, `otelCollector.egress` when the runner's
OTLP URL is external, and `api.egress` when the runner's API URL is external.
Each is required at render on that effective-endpoint path, so the install
fails loudly instead of shipping a sandbox holding an address it can never
reach. `deploy: false` is the common BYO shape; the same requirement fires
when the in-chart pod is still deployed but `dispatcher.apiBaseUrl` or a
supported extraEnv override points the runner elsewhere. See **Key-free object
store auth** above.

**The controller does not get a second vote on egress (#765, ADR-0067).**
NetworkPolicy allows are additive across objects selecting the same pods -- Rail
1 above cannot narrow a separately-managed, broader policy, only be unioned with
it. Left to its own default, the vendored agent-sandbox controller reconciles
its own shared NetworkPolicy per SandboxTemplate with a built-in "allow public
internet minus RFC1918" rule, which would silently re-open exactly what Rail 1
was configured to close. Whenever `security.networkPolicy.enabled` is `true`
(the default), the runner SandboxTemplate sets
`spec.networkPolicyManagement: Unmanaged`, so the controller skips its policy
for this template. Admission requires worker-written templates to keep
`Unmanaged` and the labels that select the runner pods for Rail 1. With
`security.networkPolicy.enabled: false` the field is left unset, so the
controller's own baseline policy still applies rather than nothing.

**Skill/tool web access.** The same allowlist also carries outbound web access a
skill or tool needs (e.g. a web-search provider). `curie cluster up --allow-web-egress
<CIDR>` (repeatable) appends one entry per CIDR on TCP 443, additive to the model
rule at index `[0]` and without weakening it; the raw helm equivalent is `--set
'security.networkPolicy.allowedEgress[1].cidr=<CIDR>'` plus
`...[1].ports[0].protocol=TCP` and `...[1].ports[0].port=443` (index `[1]`
because the model entry is `[0]`; use index `[0]` instead when installing sealed
with no model credential, so the array has no gap). This is the platform enablement the weather
example (#36) depends on -- its skill answers via a live web search, which the
sealed default denies. `--allow-web-egress 0.0.0.0/0` opens the public internet
(minus the `169.254.169.254` metadata endpoint and the private ranges below, all
carved out of the broad route); narrow the CIDR to a specific provider for a
tighter posture. Omit the flag and the install stays fully sealed.

Every egress entry also excepts each private range it strictly contains:
`10.0.0.0/8`, `100.64.0.0/10`, `169.254.0.0/16`, `172.16.0.0/12`,
`192.168.0.0/16`, `fc00::/7`, `fe80::/10`, and each
`security.networkPolicy.clusterCidrs` entry (pod or Service CIDRs outside those
ranges). A runner cannot reach a pod, Service, or VPC host through a broad route.
To re-allow a private peer, add a narrow `allowedEgress` entry for it, such as
`10.20.0.5/32`; an entry equal to or inside a private range gets no except.
Upgrade note: an install that reached private endpoints through `0.0.0.0/0`
loses that access and needs those narrow entries.

**Pod Security Admission.** `curie cluster up` labels a namespace it creates with
`pod-security.kubernetes.io/enforce=baseline` and `warn` and `audit` at
`restricted`. Labels are not applied to a namespace that already exists, or one
created with raw `helm --create-namespace`. Label it yourself:

```bash
kubectl label namespace <namespace> pod-security.kubernetes.io/enforce=baseline pod-security.kubernetes.io/warn=restricted pod-security.kubernetes.io/audit=restricted --overwrite
```

**Data-tier ingress isolation.** The backing stores hold every credential and all
trace/app data, so `security.dataTierNetworkPolicy.enabled` (default `true`)
wraps each DEPLOYED in-chart store in a default-deny-ingress NetworkPolicy plus a
scoped-allow that only admits this release's own app pods (matched by
`app.kubernetes.io/name` + `app.kubernetes.io/instance`) on the store's ports.
Without it, any pod in a NetworkPolicy-enforcing cluster could open `Postgres:5432`
and exfiltrate. BYO stores (`<store>.deploy: false`) are external and get no
policy. Claim 5 of the security probe verifies it empirically (an app-labeled pod
reaches each store while a non-app-labeled pod is blocked), which also catches a
non-enforcing CNI.

The Valkey allow-ingress policy also admits MCP connector pods so connector
proxies can spend one-shot grants. Set
`security.dataTierNetworkPolicy.allowMcpConnectorValkeyIngress: false` when
those proxies do not need this release's in-chart Valkey. The default is
`true`, preserving the current policy for fresh installs and older release
values reused during upgrade. This removes only the MCP connector peer and its
Valkey port rule; the release app peer, Valkey default-deny policy, and all
other NetworkPolicies remain. The value must be a boolean. It does not replace
caller-proxy preflight or the chart's NetworkPolicy verification. See
[issue #4318](https://github.com/curie-eng/curie/issues/4318).

**gVisor needs runsc on the node**, and `security.gvisor.mode` is a tri-state
(default `auto`):

- **`auto`** -- at install/upgrade time the chart looks up the `gvisor`
  RuntimeClass. A real model (`fakeModel=false` or `inference.deploy`) stamps
  that class on runner pods even when lookup is empty, so `helm template`,
  Argo CD, and Flux show the gVisor shape. That same path renders the blocking
  `preflight-gvisor` hook, so a runsc-less real-model install fails closed
  instead of silently running on the host kernel. Fake-model auto still omits
  the class when lookup is empty (a templated render shows the no-gvisor shape)
  and `NOTES.txt` warns; when lookup finds the class, those pods use it. That
  never-blocks path is the fake-model default, so a bare install works on any
  cluster.
- **`require`** -- always stamp the RuntimeClass AND run the `preflight-gvisor`
  hook, which blocks the install with a clear remediation if the runtimeclass is
  missing or downgraded to runc. The fail-hard production posture.
- **`off`** -- never stamp a RuntimeClass; kernel isolation disabled knowingly.
  `-f charts/curie/values-e2e-nogvisor.yaml` selects this deterministically
  (skipping the lookup); every other rail stays on.

The class name and handler live on `security.gvisor.runtimeClassName` / `.handler`;
set `security.gvisor.installRuntimeClass=true` to have the chart create the
RuntimeClass object (the node must still provide the runtime).

**Tenant capacity ceiling (ADR-0059 decision 4).** ADR-0008 makes the namespace
a reachability boundary (namespace-per-tenant compute); the `ResourceQuota` and
`LimitRange` complete it with a bound on consumption, since nodes are shared
beneath the namespace and one tenant's sandboxes can otherwise exhaust node
capacity another tenant's sandboxes depend on. The `ResourceQuota` is scoped
via `scopeSelector` to the sandbox `PriorityClass` name. That name derives
from `priorityClasses.sandbox.name` when
`resourceQuota.sandboxPriorityClassName` is empty (the default -- empty
means derive). Set the override only for a PriorityClass managed outside
this chart whose name differs from `priorityClasses.sandbox.name`; pinning
it is what lets a later rename leave the quota scoped to a class nothing
carries. The quota then binds only sandbox pods and not the control plane
or data tier that, in the N=1 self-host topology, share this same release
namespace. The `LimitRange` has no scope (Kubernetes does not support one
on `LimitRange`) and so applies
namespace-wide, but ships `default`/`defaultRequest` only -- never `min`/`max`
-- so it only ever fills a resource dimension a container leaves undeclared
(today, `ephemeral-storage` everywhere in the chart) and can never reject an
already-configured control-plane pod at admission time. Both objects are
independently toggleable (`resourceQuota.enabled`, `limitRange.enabled`,
each default `true`) and every ceiling is overridable, per ADR-0059 decision 6.

The `ResourceQuota` is an admission ceiling, not a scheduling guarantee
(#2949). It admits up to min(`sandboxPodCount`, `requestsCpu` / runner cpu
request, `requestsMemory` / runner memory request, `limitsCpu` / runner cpu
limit, `limitsMemory` / runner memory limit) sandboxes (8 with the shipped
defaults, bound by `limitsCpu`) whether or not the nodes can hold them; past node capacity, sandboxes sit Pending until the
claim times out. `helm install`/`upgrade` NOTES compare that ceiling with
what fits on the schedulable nodes and warn when it is higher. That report
lists Nodes and Pods cluster-wide during install/upgrade; if the helm identity
cannot, the release fails, so set `resourceQuota.capacityReport=false`. A quota
refusal is a pod create rejected with "exceeded quota"
(`kubectl describe resourcequota <fullname>-sandbox-quota`); an unschedulable
sandbox is a Pending pod with `FailedScheduling` events. The arithmetic and a
worked example sit at `resourceQuota` in `values.yaml`.

**Which pods outrank sandboxes (ADR-0059 decision 5, #3182).** Every
long-running platform workload carries `priorityClassName:
priorityClasses.platform.name`: the control plane (api, worker, dispatcher),
the data tier (postgres, valkey, clickhouse, rustfs), the observability and
UI tier (langfuse web/worker, the OTel collector, the UI, inference, the
mail adapter), and the vendored agent-sandbox controller. At priority 0 those
observability and UI pods were preempted by the very sandboxes whose traces
and metrics they carry (#3182); `ci/render-assertions.sh` Assertion 8 holds
the inventory exhaustive, so a new template that forgets its class fails the
render. The runner-prewarm DaemonSet deliberately stays unclassed (priority
0, below the sandbox class): the image-cache pod is the designated sacrifice
a full node evicts first.

Hosted connectors are not chart templates, so the inventory cannot see them.
The chart passes `priorityClasses.platform.name` to the API as
`CURIE_CONNECTOR_PRIORITY_CLASS`, and the API sets it as `priorityClassName`
on every connector Deployment it renders. At priority 0 a connector was the pod
a full node preempted to admit a new sandbox, and every turn that called it
failed its capability probe until the connector was rescheduled. An empty name
renders connectors without a class. Connector pods created before this change
keep their old pod template until the agent's connectors are deployed again.

**Priority class on hooks (#3206).** When
`priorityClasses.platform.create: true`, preinstall and preupgrade hooks omit
the platform priority class because it can be absent until normal resources
are applied. Postinstall and postupgrade hooks use the configured class. When
`priorityClasses.platform.create: false`, hooks use the configured class, so
operators must create the named class before installing the chart.

**Verifying the rails.** The security-boundary probe suite re-runs as a `helm test`:

```bash
helm test <release> -n <ns>
kubectl logs -n <ns> job/<release>-security-probe            # claims 1, 2, 4, 5
kubectl logs -n <ns> <release>-security-probe-hardening      # claim 3
```

Claim 1 does a before/after egress control (reachable under a temporary allow-all
-> blocked under the chart default-deny) so a non-enforcing CNI is caught as a
false-pass rather than trusted. Claim 4 reports honestly: if the gvisor
runtimeclass is absent it is marked NOT-TESTABLE (per the security-boundary test plan, never faked), with
enforcement asserted separately by the preflight and proven live in the security-boundary test plan
(`uname` = `4.19.0-gvisor`).

## End to end connector identity on a test cluster (ADR 0176)

`curie cluster up --e2e-connector-identity` (chart value
`e2eConnectorIdentity.enabled`) installs the identity the end to end connector
uses on a separate **test** cluster. Pass it only on that cluster's owner
release (ADR 0129), never on the cluster that runs the factory. It needs
Kubernetes 1.30 or newer for `admissionregistration.k8s.io/v1`.

What it grants, and how the cluster enforces it:

- A service account, `<fullname>-e2e-connector`, with a cluster grant of
  exactly: read, create and delete namespaces; create RoleBindings; and `bind`
  on one ClusterRole, `<fullname>-e2e-connector-namespace`. No namespace update
  or patch, and no other cluster scoped write.
- The `-namespace` ClusterRole is bound only by a RoleBinding the connector
  creates inside a namespace it created. That RoleBinding is its only source of
  namespaced reads and writes, so every other namespace is unreadable to it.
- A ValidatingAdmissionPolicy, failing closed, matched to that service account
  and to every service account inside a prefixed namespace, so a token the
  identity mints there is held to the same rules. It admits a namespace create
  only when the name starts with `e2eConnectorIdentity.namespacePrefix` (default
  `curie-e2e-`), the namespace carries `e2eConnectorIdentity.ownerLabel`
  (default `curietech.ai/e2e-owner=<release>`), and it sets
  `pod-security.kubernetes.io/enforce` to `baseline` or `restricted`, so no pod
  there may be privileged, share host namespaces or mount a host path. It
  admits a namespace delete only for a prefixed, labelled namespace; admits a
  namespaced write only inside one; denies every other cluster scoped write;
  and refuses a RoleBinding naming anything but a service account of its own
  namespace, so no grant reaches a user, a group or another namespace.

A namespace an administrator creates with the prefix and label is inside the
identity's scope by definition: the label is the ownership claim. Only the
identity and cluster administrators can create such a namespace.

`ci/e2e-connector-identity-assertions.sh` pins the rendered grant.
`ci/runtime/e2e-connector-identity-runtime.sh` proves each denial against a live
API server by impersonating the service account:

```bash
CURIE_E2E_IDENTITY_CONTEXT=<test cluster context> \
  bash charts/curie/ci/runtime/e2e-connector-identity-runtime.sh
```

It creates only objects named from its run id and deletes them on exit.

## End to end connector on the factory cluster (ADR 0176)

`e2eConnector.enabled` defaults to false. A factory bundle may declare a hosted connector named `e2e` (see `apps/e2e-connector/README.md`). While the flag is false the API renders no end to end connector and deploy is refused with `e2e_connector_not_configured`.

Turn it on only when a separate test cluster already has the identity above. Set `serviceAccount`, `serviceAccountNamespace`, and `workerClusterRole` to that identity, and set `ownerLabel.value` to the same value the test cluster admission policy expects. The connector process uses the factory worker image. `E2E_CLUSTER_KUBECONFIG`, plus the optional `E2E_REGISTRY_PUSH_CONFIG` and `E2E_BUILD_CACHE_CONFIG` (both docker `config.json` files), are supplied with `curie secrets`, mounted on the connector, and omitted from the sandbox template and from the per agent sandbox Secret.

`e2eConnector.enabled` also turns on the worker's end to end namespace reaper (#3245). Every `e2eConnector.reaperIntervalSeconds` (default 60, minimum 10) it deletes each namespace in the `namespacePrefix` and `ownerLabel` scope whose TTL has passed or whose run has finished, whether or not the agent called `env_destroy`. It reads `E2E_CLUSTER_KUBECONFIG` from each agent's connector Secret through the connector reconciler's Secret list grant, so `e2eConnector.enabled` also requires `worker.connectorReconciler.enabled`; the chart refuses to render without it. A worker started without that grant or without the internal worker token still runs the reaper, and every pass fails, so the stalled alert fires. The worker exports three gauges, `curie_e2e_reaper_last_success_seconds`, `curie_e2e_namespaces_expired`, and `curie_e2e_namespaces_overdue`, and the SRE example pages on `CurieE2EReaperStalled`, `CurieE2EReaperSignalAbsent`, and `CurieE2EExpiredNamespacesAccumulating`. See `apps/e2e-connector/README.md` for what each one means and how a refused child delete is handled.

The `image_build` tool (#3246) builds a commit that is fetchable by SHA from an allowlisted https host, with kaniko, in a Job in the run's own namespace, and pushes it with crane. These values configure it:

1. `e2eConnector.registry` is the registry prefix, such as `registry.test:5000/e2e`; a trailing `/` is ignored by both the connector and the worker. Images land at `<registry>/<namespace>/<name>`. Empty makes `image_build` refuse with `e2e_registry_not_configured`. The push credential `E2E_REGISTRY_PUSH_CONFIG` exists only in the connector and in a per build Secret on the test cluster, never in the sandbox or in the container that runs Dockerfile `RUN` steps. It must hold basic `user:password` credentials; an `identitytoken` or `registrytoken` config is refused with `e2e_connector_misconfigured`.
2. `e2eConnector.buildCacheRepo` defaults to `null`, which renders `<registry>/cache`. An explicit empty string disables the cache. The cache is used only when this value is non empty and `E2E_BUILD_CACHE_CONFIG` is stored, so an authenticated registry needs that config to cache at all.
3. **Cache credential warning.** `E2E_BUILD_CACHE_CONFIG` is mounted in the build container, so Dockerfile `RUN` steps can read it. Scope it to the cache repository only and never give it push access to run repositories. The shared cache can also be poisoned between runs; that affects only test images, which never ship.
4. `e2eConnector.registryInsecure` allows plain http to the registry and cache. `e2eConnector.registryTokenHosts` lists hosts besides the registry whose https token realm may receive the push credential; an entry without a port means 443.
5. `e2eConnector.builderImage`, `gitImage` and `pushImage` override the connector's pinned defaults when empty strings are left alone. `e2eConnector.buildTimeoutSeconds` (default 1200, 60 to 3600) bounds one build. `e2eConnector.sourceHosts` (default `github.com`) lists the https hosts a build may fetch from.
6. The worker receives `CURIE_E2E_REGISTRY`, `CURIE_E2E_REGISTRY_INSECURE` and `CURIE_E2E_REGISTRY_TOKEN_HOSTS` so teardown retention can list and delete the images a run pushed before it deletes the namespace.

**Registry delete and garbage collection requirement.** Teardown deletes every image digest a run pushed, so the registry must allow manifest deletes (a 405 fails the namespace and keeps it). Deleting a manifest does not free blobs. The registry needs its own garbage collection, and `registry:2` requires an operator to run it. The same applies to the cache repository, which this chart never garbage collects. The build pod runs with baseline Pod Security (kaniko is root but not privileged), so an installation with `podSecurity: restricted` refuses `image_build`.

## Uninstalling and CRD lifecycle

`helm uninstall <release> -n <ns>` removes everything the chart templated, but
**not** the CRDs (Custom Resource Definitions). The agent-sandbox CRDs (`sandboxes.agents.x-k8s.io` and the
related types) are vendored under `charts/curie/crds/`, which Helm installs
before any template but never upgrades or deletes (this is Helm's documented
`crds/` behavior, not a chart choice). A full teardown therefore needs a manual
step:

```bash
helm uninstall <release> -n <ns>
kubectl delete crd sandboxes.agents.x-k8s.io \
  sandboxtemplates.extensions.agents.x-k8s.io \
  sandboxwarmpools.extensions.agents.x-k8s.io \
  sandboxclaims.extensions.agents.x-k8s.io
```

Only delete the CRDs if no other release on the cluster uses the agent-sandbox
controller -- deleting a CRD deletes every custom resource of that kind
cluster-wide. Likewise, upgrading the CRDs to a newer controller release is a
manual `kubectl apply` of the new definitions; `helm upgrade` will not touch
them.

## What the agent-sandbox subchart needs to know

- **Fullname/labels:** resources are `<release>-<component>` and carry
  `app.kubernetes.io/{name,instance,component,managed-by}` plus `helm.sh/chart`.
  Reuse `curie.selectorLabels` / `curie.fullname` from `_helpers.tpl`.
- **Where to plug in:** add a `charts/curie/agent-sandbox/` (or an
  `agentSandbox.*` values block + templates) gated by `agentSandbox.deploy`,
  same condition+BYO idiom. The runner image pre-pull, `SandboxWarmPool`, and
  the control-channel Service belong there.
- **Backing services to target:** the runner queue is Valkey at
  `<release>-valkey:6379` (password in secret key `valkeyPassword`); traces go
  to the collector at `<release>-otel-collector:4317/4318`, NOT to Langfuse
  directly.
- **NetworkPolicy is enforced** on the k3s target (probe proves it), so the security rails'
  runner-egress policies will actually bite -- design the sandbox egress allow
  (model API + declared MCP endpoints) accordingly. RFC1918 vs public is a clean
  split point, as the probe's own deny policy demonstrates.
- **Resource headroom:** on the current 4 GB node the backbone leaves little
  room for bursty runner pods; the sandbox substrate's warm-pool sizing should assume the resize,
  or run against the planned `kind` fallback for pure lifecycle tests.

## Agent Sandbox substrate

`agentSandbox.deploy: true` (the default) adds the runner `SandboxTemplate`
(`<release>-runner`) and `SandboxWarmPool` (`<release>-runner-pool`) that the
worker's sandbox substrate (`curie_worker.sandbox`) claims from. Set it false
to install only the control plane + backing stores without the runner substrate.

- **CRDs** (`sandboxes.agents.x-k8s.io` + the three
  `*.extensions.agents.x-k8s.io`) are vendored from the upstream v0.5.0
  release into this chart's `crds/` directory, so Helm installs them before
  any template renders. Helm never upgrades or deletes `crds/` content:
  removing them after a teardown is a manual
  `kubectl delete crd <name>`.
- **Controller**: `agentSandbox.controller.deploy: true` installs the vendored
  upstream controller bundle (`files/agent-sandbox/controller.yaml`: namespace
  `agent-sandbox-system`, RBAC, webhook Service, and the Deployment running
  with `--extensions`). It is cluster-scoped; install it from exactly one
  release per cluster, or leave it false on clusters that already run
  agent-sandbox. **Cluster permissions (blast radius):** the controller's
  ClusterRoles grant cluster-wide `create/delete/get/list/patch/update/watch`
  on `pods`, `services`, and `persistentvolumeclaims` (it places sandbox pods
  and their Services), full control of the `sandboxes` / `sandboxclaims` /
  `sandboxtemplates` / `sandboxwarmpools` custom resources, `get/patch/update`
  on those four CRDs by name, plus `leases` (leader-election) and `events`. Its NetworkPolicy permission is
  **split by verb along the read/mutate line** (issue #350, ADR-0023): the
  vendored manifest drops the `networkpolicies` rule from its
  `agent-sandbox-controller-extensions` ClusterRole, and `templates/agent-sandbox.yaml`
  replaces it with (1) a cluster-scoped **read-only** ClusterRole/ClusterRoleBinding
  (`agent-sandbox-controller-networkpolicies-read`) granting only
  `get/list/watch` cluster-wide, and (2) a namespaced
  `Role`/`RoleBinding` (`agent-sandbox-controller-networkpolicies`) granting the
  mutating verbs `create/delete/patch/update` (plus `get`) in `.Release.Namespace`
  only. The cluster-wide read is required because the upstream controller's
  NetworkPolicy informer LISTs/WATCHes at cluster scope; without it the controller
  crash-loops before any `SandboxClaim` binds (#350). #66's guarantee still holds
  in its load-bearing form -- **no cluster-wide mutate**: a compromised controller
  (or a leaked SA token) can no longer delete the fail-closed egress NetworkPolicy
  that IS Rail 1's containment in any *other* namespace, because delete/patch are
  confined to this release's own namespace, where the controller legitimately
  manages those policies. The Deployment is also hardened
  with a non-root
  (uid 65532) / read-only-rootfs / drop-ALL-caps / RuntimeDefault-seccomp
  securityContext. On a shared multi-tenant cluster, prefer running the
  controller from a dedicated platform release (or `controller.deploy: false`
  with an externally-managed controller) given the residual cluster-wide
  pod/service/PVC reach.
- **Runner image**: the pool runs `curie-runner`, defaulting to
  `ghcr.io/curie-eng/curie-runner:<appVersion>` with `imagePullPolicy: IfNotPresent`
  (per-thread cold boots must not contain a pull; the `runner-prewarm` DaemonSet
  keeps the runner image and, when bundle-fetch is enabled, the bundle-fetch
  init images on every node -- see "Publishing and pulling images").
  For offline
  dev/e2e, `-f values-dev.yaml` overrides it to a locally-built, cluster-imported
  tag with `imagePullPolicy: Never` (`docker build -f runner/Dockerfile -t
  curie-runner .` from the repo root, then
  `docker save curie-runner:<tag> | ssh <node> 'sudo k3s ctr images import -'`).
  Fake-model mode (`agentSandbox.runner.fakeModel`, default true) round-trips ACI
  events with no credential.
- **Per-claim env**: the template sets `envVarsInjectionPolicy: Overrides` so
  the substrate's resume path can inject `CURIE_HISTORY_REF` /
  `CURIE_SESSION_ID` per claim. Claims carrying env bind a fresh sandbox
  rather than a pre-warmed one; the fast path (no env) binds warm.
- Traces flow to `<release>-otel-collector:4318` (HTTP) when the chart collector
  is deployed, or to `otelCollector.endpoint` when that BYO field is set. The
  env block is omitted only for explicit `telemetryDisabled` or local/offline
  no-endpoint mode. The runner is under Rail 1, so on the BYO path the endpoint
  alone gets it nowhere: `otelCollector.egress` must name the collector's CIDRs
  or the default-deny drops every sandbox span while api, dispatcher and worker
  keep exporting normally. The chart requires it at render rather than letting
  that asymmetry ship silently. The mail adapter has the same requirement for
  its own policy, under `mailAdapter.otelEgress.httpsCidrs` (above).

## Deploying without inbound access

A deploy is normally triggered by a GitHub webhook — an *inbound* request. A
cluster behind a firewall or NAT cannot receive one, so on those installs
push-to-deploy does not work at all. That is the common case for self-hosted.

Outbound always works, so the API can ask instead:

```yaml
api:
  commitPollIntervalSeconds: 60     # 0 disables it (the default)
```

It asks GitHub whether `dev_branch` and `prod_branch` have moved, for every
repository an agent is bound to, and hands any new commit to the same
`process_push` the webhook calls — so the two lanes cannot disagree about what a
push means. `deploy.yaml` still decides which *agent* the push lands on.

The webhook stays the fast path wherever it reaches; polling is the floor.
Running both is safe: a poll for a push the webhook already handled is a no-op.

Polling is per *repository*, not per agent — several agents share one repository
(ADR-0091), and per-agent polling would race N deploys of the same commit.

Give the platform a credential even if every repository is public: an
unauthenticated caller gets 60 GitHub requests an hour, which a handful of
repositories on a 60s interval exhausts in minutes.

## Serving the API over TLS

The API is the only endpoint reached from outside the cluster. Two things cross
it in the clear without TLS: the `X-API-Key` header, on every authenticated
call, and the GitHub webhook delivery, whose HMAC protects integrity but not
confidentiality.

Off by default, because it cannot be defaulted honestly — an ingress needs a
controller, a hostname, and a certificate source, none of which the chart can
invent. A default-on Ingress with no controller renders an object that silently
does nothing.

```yaml
api:
  ingress:
    enabled: true
    host: curie.example.com
    className: nginx
    annotations:
      cert-manager.io/cluster-issuer: letsencrypt-prod
      # Match the webhook body cap; a smaller proxy limit rejects a large push
      # before the API can apply its own bound.
      nginx.ingress.kubernetes.io/proxy-body-size: 25m
    tls:
      enabled: true
      secretName: curie-api-tls     # empty = the controller's default cert
```

Then point the GitHub webhook at `https://curie.example.com/github/webhook`.

Set `tls.enabled: false` only when something upstream already terminates TLS —
it renders the routing rules without a `tls` block, rather than silently
keeping one.

## Secrets at rest

Curie holds real credentials in Kubernetes Secrets: the model credential, the
Slack tokens, the GitHub App private key, and every agent's connector secrets.

**Kubernetes Secrets are base64-encoded, not encrypted**, unless the cluster
encrypts them at rest. That is a property of the cluster, not of this chart, and
it is not detectable from inside one — a pod can read neither etcd nor the
apiserver's `EncryptionConfiguration`. There is therefore no preflight for it,
deliberately: a check that cannot fail correctly is worse than none, because it
reports a pass it did not earn. The install notice says so instead.

Verify it for your distribution:

| | |
|---|---|
| k3s | `k3s secrets-encrypt status` — see the note below before enabling |
| kubeadm | `--encryption-provider-config` on kube-apiserver |
| EKS | `aws eks describe-cluster --name <c> --query cluster.encryptionConfig` |
| GKE | on by default |

#### Enabling it on k3s

Order matters, and getting it wrong leaves a half-configured cluster.

**1. Start the server with the flag.** This must come *before* `enable`:

```yaml
# /etc/rancher/k3s/config.yaml
secrets-encryption: true
```

```bash
systemctl restart k3s
```

Running `enable` first, on a server started without the flag, half-succeeds: it
writes a config the server never loads, and reports `missing annotation on node`
followed by `Encryption Status: Disabled, no configuration file found`.

**2. Try k3s's own command.**

```bash
k3s secrets-encrypt enable && systemctl restart k3s && k3s secrets-encrypt reencrypt
k3s secrets-encrypt status     # expect: Encryption Status: Enabled
```

On **v1.36.2** this fails with `Put ".../v1-k3s/encrypt/config": EOF`, even with
step 1 done (issue #1243). If it succeeded, you are finished — skip step 3.

**3. If step 2 failed, write the configuration directly.**

Read the hazard below first. Generate a key and write the file k3s already
points the API server at:

```bash
head -c 32 /dev/urandom | base64          # the key; keep a copy somewhere safe

cat > /var/lib/rancher/k3s/server/cred/encryption-config.json <<'JSON'
{
  "kind": "EncryptionConfiguration",
  "apiVersion": "apiserver.config.k8s.io/v1",
  "resources": [
    {
      "resources": ["secrets"],
      "providers": [
        { "aescbc": { "keys": [ { "name": "key1", "secret": "PASTE_THE_BASE64_KEY" } ] } },
        { "identity": {} }
      ]
    }
  ]
}
JSON
chmod 600 /var/lib/rancher/k3s/server/cred/encryption-config.json
```

No restart is needed — k3s runs the API server with
`--encryption-provider-config-automatic-reload=true`, which you can confirm with
`journalctl -u k3s | grep encryption-provider-config`.

`aescbc` first means new writes are encrypted; `identity` second means Secrets
already stored in plaintext are still readable. Re-encrypt the existing ones by
rewriting them:

```bash
kubectl get secrets -A -o json | kubectl replace -f -
```

> **Hazard, before you do this.** Once anything is written under `aescbc`, that
> file is the only way to read it back. If it is lost, reverted to
> identity-only, or the key changes, **every Secret written while encryption was
> active becomes permanently undecryptable** — including the ones holding your
> Slack tokens and model credential. Back up both the file and the key, and do
> not let a config-management tool overwrite it.

If that risk is not one you want to carry on a single-node cluster, a reasonable
alternative is to leave encryption off and keep the most sensitive value out of
etcd entirely, as below.

### The GitHub App private key

This is the most sensitive value the chart handles: it can mint tokens carrying
the App's configured permissions for every repository where it is installed.
Two ways to supply it.

Managed repository workspaces need App **Contents: Read** permission. Approval-
gated publication additionally needs **Contents: Read and write** and **Pull
requests: Read and write**. Curie prefers a repository-scoped installation token
when the App is configured and falls back to `api.githubToken`; neither
credential is mounted into a sandbox. Publication Jobs run in the dedicated
namespace named by `worker.publication.namespace` (release-scoped when empty).
For a private runner image, create the referenced image pull Secret in that
namespace separately; the chart deliberately does not copy the platform Secret.

`curie ... deploy --workspace` and `--no-workspace` are deprecated compatibility
options and no longer enable or disable coding. Every session exposes the Claude
Code file tools and `mcp__curie__publish_changes`. The publication tool is only
an approval request: it cannot publish without a managed workspace. Human
approval is the default. An operator can set one agent's publication policy to
automatic, and publication still runs outside the sandbox. No GitHub credential
is mounted into the sandbox.

Publication refuses every change under `.github/`, including workflows,
composite actions, and `CODEOWNERS`, plus any extra repository-relative path
in `worker.publication.protectedPaths` (`CURIE_PUBLICATION_PROTECTED_PATHS`
on the worker). The publication job pushes the branch to the base repository,
not a fork, so a `push` or `pull_request` workflow in that repository runs
the changed files with the repository's Actions secrets before a person
reviews the pull request. Keep those secrets in GitHub environments that
require reviewers.

The publication Job only pushes, using the origin, header form and CA path in
the API's push credential. The API opens or updates the pull request (ADR 0197).

### Code host CA bundle

A self-managed code host whose certificate no public root covers needs one PEM
bundle, supplied as a ConfigMap you create:

```yaml
codeHostTrust:
  caBundle:
    configMapRef:
      name: corp-code-host-ca
      key: ca.crt
```

The chart mounts that key read-only at `/etc/curie/code-host-trust/ca.crt` in
the api, the worker and every sandbox runner. The api adds it to the public
roots for its code host HTTP clients. git (`GIT_SSL_CAINFO`, `http.sslCAInfo`)
and the sandbox's `SSL_CERT_FILE` and `REQUESTS_CA_BUNDLE` use it as their
whole store, so include the public roots if the sandbox reaches public HTTPS
hosts through them. Create the ConfigMap in the release namespace only. A
publication Job runs in the publication namespace, so the worker copies the PEM
it has mounted (`CURIE_CODE_HOST_CA_BUNDLE`) into that Job's own ConfigMap and
mounts it read-only at the path the push credential names.

The worker also refuses new third-party dependency names by default, including
new transitive lockfile entries. It compares `pyproject.toml`, `uv.lock`,
`Cargo.toml`, `Cargo.lock`, `package.json`, `pnpm-lock.yaml` and
`package-lock.json` by basename at any repository depth after applying the patch
to the base tree. Version changes to existing names are allowed. Path, workspace,
editable, virtual and directory sources are ignored; Git sources count as
third-party. A new file has an empty dependency set before the patch, and an
in-scope file that cannot be parsed is refused. Set
`worker.publication.allowDependencyAdditions: true` to allow additions across
every publication in the install, including factory work and human-approved
requests. The default is `false`, rendered as
`CURIE_PUBLICATION_ALLOW_DEPENDENCY_ADDITIONS` on the worker. This opt-in keeps
the `.github/` and `worker.publication.protectedPaths` refusals.

One allowed root `https://github.com/owner/repository` URL in the initial
message establishes the thread's selection and causes the worker to acquire its
managed workspace at claim time. An initial message without a repository URL
uses a generic sandbox and does not redeem a repository credential. If a root
URL arrives after that generic route is already running, Curie may acquire the
workspace only at an authenticated idle boundary where no turn can accept a
steer, the latest structured history is durable, and no approval suspension or
unresolved side-effect boundary is active. It prepares and verifies the
workspace, cold-claims a replacement with the same logical session and history
reference, and only then atomically fences the old route. If that safe
boundary cannot be verified, Curie refuses the handoff and keeps the old route
authoritative, as required by Accepted
[ADR 0136](../../docs/adr/0136-a-late-workspace-handoff-replaces-the-sandbox-at-a-fenced-turn-boundary.md).
The first established selection remains pinned to the agent and thread, and
choosing another repository requires a new thread.

Set `api.githubRepoAllowlist` to exact `owner/repository` entries or explicit
owner-wide `owner/*` entries. Empty is deny-all. Curie checks this policy before
selection or credential resolution and again before publication, including for
already-selected threads. The GitHub App path mints a token narrowed to the
selected repository. The `api.githubToken` fallback may carry broader authority
than one repository, so scope it narrowly; the allowlist controls where Curie
may present it, and credential audit rows record which path was used.

```yaml
api:
  githubRepoAllowlist:
    - acme-corp/acme-bot
    - acme-labs/*
```

**Recommended — a Secret you manage.** The chart only references it, so the key
never passes through helm values and never lands in release history (helm
retains 10 revisions by default, and `helm get values` can print them):

```yaml
api:
  githubAppId: "1234567"
  githubAppExistingSecret: my-github-app
  githubAppExistingSecretKey: privateKey    # the default
```

Create that Secret however you like — `kubectl create secret generic`, External
Secrets Operator against AWS Secrets Manager or Vault, or Sealed Secrets. This
is the same bring-your-own idiom every backing store in this chart uses.

The CLI can point a release at it instead of a values file:

```bash
curie cluster github-app --app-id 1234567 --existing-secret my-github-app
```

`--existing-secret-key` defaults to `privateKey`, the same default as the
chart — pass it explicitly if your Secret uses a different key, since the CLI
always sets this field. The command signs a JWT and calls GitHub `GET /app`
before the helm upgrade; a 401 or App-id mismatch leaves the last known-good
credential in place. The command also rolls the API deployment onto the
referenced Secret, so there is nothing further to restart.

**Quick trial — let the chart hold it.** `curie cluster github-app --app-id …
--private-key …` puts the PEM in the chart's own Secret. Fine to prove the flow
works; move to `githubAppExistingSecret` before you rely on it. Once a release
has `githubAppExistingSecret` set, `--private-key` is refused rather than
silently ignored — run `--existing-secret` again to adopt a (possibly new)
BYO Secret, or `--disconnect` first to go back to the chart-held path.

### Rotating the key

A GitHub App can hold several private keys at once, so rotation has no downtime
and needs no coordination with any repository:

1. Generate a second private key on the App's settings page — both are now valid
2. Deploy the new one, and roll the API onto it:
   - **BYO Secret**: update the Secret, then run
     `curie cluster github-app --app-id <id> --existing-secret <name>
     --existing-secret-key <key>` — it performs the rollout for you. Pass
     `--existing-secret-key` whenever the Secret uses a non-default key: the
     CLI always sets this field, so omitting it resets the reference to
     `privateKey`. Updating the Secret alone is not enough.
   - **Chart-held**: re-run
     `curie cluster github-app --app-id <id> --private-key <path>` — same
     rollout.
   - If you update the Secret by hand and skip the CLI, you must run
     `kubectl -n <ns> rollout restart deployment/<release>-api` yourself
     before the next step.
3. Delete the first key on GitHub

Installations, permissions, and the App ID are untouched. This is a real
advantage over a personal access token, where rotation means re-issuing the
credential *and* re-authorizing what it could reach.

Step 2 needs an explicit rollout because `GITHUB_APP_PRIVATE_KEY` reaches the
api pod as a `secretKeyRef` environment variable, and Kubernetes resolves that
exactly once, at pod start — nothing re-reads the Secret until the pod
restarts.

### The other direct-passthrough credentials

The GitHub App key was the first of twelve credential keys read straight from
`.Values` with no in-chart generation (`charts/curie/templates/secrets.yaml`
calls these direct passthrough, as opposed to the thirteen keys
`curie.managedSecret` generates and persists). Issue #1759 gave the other
eleven the same `existingSecret` / `existingSecretKey` escape, one pair per
key, all winning over their plain value when set:

| Credential | Plain value | BYO fields |
|---|---|---|
| Model credential | `agentSandbox.runner.credentials` | `agentSandbox.runner.credentialsExistingSecret` / `credentialsExistingSecretKey` (default key `agentCredentials`) |
| Per-adapter egress secrets | `worker.adapterCredentials` | `worker.adapterCredentialsExistingSecret` / `adapterCredentialsExistingSecretKey` (default key `adapterCredentials`) -- the referenced key must hold the already-JSON-encoded map |
| Outbound GitHub token | `api.githubToken` | `api.githubTokenExistingSecret` / `githubTokenExistingSecretKey` (default key `githubToken`) |
| Sealing private key | `sealing.privateKey` | `sealing.privateKeyExistingSecret` / `privateKeyExistingSecretKey` (default key `sealingPrivateKey`) |
| Sealing previous private key | `sealing.previousPrivateKey` | `sealing.previousPrivateKeyExistingSecret` / `previousPrivateKeyExistingSecretKey` (default key `sealingPreviousPrivateKey`) |
| Slack app token | `dispatcher.slack.appToken` | `dispatcher.slack.appTokenExistingSecret` / `appTokenExistingSecretKey` (default key `slackAppToken`) |
| Slack bot token | `dispatcher.slack.botToken` | `dispatcher.slack.botTokenExistingSecret` / `botTokenExistingSecretKey` (default key `slackBotToken`) |
| Slack signing secret | `dispatcher.slack.signingSecret` | `dispatcher.slack.signingSecretExistingSecret` / `signingSecretExistingSecretKey` (default key `slackSigningSecret`) |
| Mail channel token | `mailAdapter.channelToken` | `mailAdapter.channelTokenExistingSecret` / `channelTokenExistingSecretKey` (default key `mailChannelToken`) |
| Mail egress secret | `mailAdapter.egressSecret` | `mailAdapter.egressSecretExistingSecret` / `egressSecretExistingSecretKey` (default key `mailEgressSecret`) -- when set, `worker.adapterCredentialsExistingSecret` must source the worker's paired credential map |
| AgentMail API key | `mailAdapter.agentmail.apiKey` | `mailAdapter.agentmail.apiKeyExistingSecret` / `apiKeyExistingSecretKey` (default key `mailAgentmailApiKey`) |

For example, to keep the model credential and both Slack tokens entirely out
of helm values and release history:

```yaml
agentSandbox:
  runner:
    credentialsExistingSecret: my-model-credential
    credentialsExistingSecretKey: agentCredentials   # the default
dispatcher:
  slack:
    appTokenExistingSecret: my-slack-tokens
    appTokenExistingSecretKey: slackAppToken          # the default
    botTokenExistingSecret: my-slack-tokens
    botTokenExistingSecretKey: slackBotToken          # the default
```

As with `githubAppExistingSecret`, a Secret missing the referenced key fails
that one pod at `CreateContainerConfigError` rather than the chart silently
falling back to an empty credential.

The CLI preservation mechanism covers all eight pairs outside the mail surface
tracked by #1801. The three mail pairs were already retained with the mail
surface and its paired worker credential source. A plain `curie cluster up`
runs a full `helm upgrade --install` with no `--reuse-values`, so the CLI
explicitly re-supplies each recorded source that the invocation does not
replace or clear. That preservation lives in `cli/src/ops/up.rs`.

### Several Slack identities

`dispatcher.slack` is the Slack identity named `default`
([ADR-0168](../../docs/adr/0168-one-installation-hosts-several-bot-identities.md)
decision 1). `dispatcher.slack.identities` lists more, each by
`existingSecret` reference only; a plain token in an entry fails the render.
Once the list is non-empty, `default` takes its secrets by reference too: a
plain `appToken`, `botToken` or `signingSecret` in the `dispatcher.slack` block
fails the render, so `curie cluster comms --slack`, which writes plain block
tokens, is refused on such an install. With no entries the block keeps
accepting plain values, as it always has.

```yaml
dispatcher:
  slack:
    appTokenExistingSecret: my-slack-tokens
    botTokenExistingSecret: my-slack-tokens
    identities:
      - name: sales
        appTokenExistingSecret: slack-sales      # key defaults to slackAppToken
        botTokenExistingSecret: slack-sales      # key defaults to slackBotToken
```

With entries, the dispatcher, gateway, worker and API each receive
`CURIE_SLACK_IDENTITIES` from `templates/_slack-identities.tpl`. This declares
identity names and token environment names; the API and worker receive no token
values. Entry `n`'s bot token is `CURIE_SLACK_BOT_TOKEN__<n>` in the dispatcher
and gateway. Only the dispatcher gets `CURIE_SLACK_APP_TOKEN__<n>` and, when set,
`CURIE_SLACK_SIGNING_SECRET__<n>`.
`default` always keeps the `SLACK_*` names. The render refuses a duplicate
name, a name that is not lowercase letters and digits in runs joined by single
hyphens (at most 40 characters, so every name is one a binding's `adapter` can
carry), a name of `curie-cluster-message` (reserved for the platform's
built-in cluster-message reply adapter), a missing token reference, `default`
configured twice or not at all, and an `extraEnv` entry naming any of these
variables. `charts/curie/ci/slack-identities-assertions.sh` pins all of it.

### Channel gateway upgrade

An existing Slack install upgrades with the same values file and Secret objects.
`channelGateway.deploy: null` automatically deploys the gateway when Slack is
configured and `channelGateway.url` is empty. Setting `deploy: false` explicitly
requires an external URL; the render refuses otherwise and names both fixes.
Installs without Slack do not deploy a gateway automatically. The gateway adds
one Deployment and a 1Gi replay PVC by default; its storage class follows
`global.storageClass` unless `channelGateway.replayStorageClass` is configured.

The chart moves Slack bot-token references from the API and worker into the
gateway, preserving their Secret names and keys. The dispatcher retains its
intake credentials. The API and worker receive distinct caller credentials,
generated and persisted in the chart Secret, and use verified internal TLS.
No operator token changes are needed for a chart-managed install. Custom launchers
must remove raw Slack tokens from API and worker environments because both
applications now reject them. This is a runtime credential-custody change.

With no `channelGateway.tlsSecret`, Helm creates
`<fullname>-channel-gateway-tls` containing `ca.crt`, `tls.crt` and `tls.key`.
The server certificate covers this release's service DNS names. Both it and the
signing CA last ten years. Helm `lookup` preserves the complete
Secret across upgrades. Use a Helm client with Kubernetes API access; offline
renderers cannot persist generated certificates and must instead provide a
managed `channelGateway.tlsSecret` containing the certificate and key, plus
`ca.crt` for a private CA. Publicly trusted certificates may omit `ca.crt`; callers
then use their system trust roots. API and worker
mount only `ca.crt`; the gateway alone mounts the server key. The added CA is
trusted by the API request and undo recovery clients, worker shared client,
reply sink and file-download transports, scoped to the configured gateway origin.
The protected worker receives its CA path from its launcher environment.

Rotate before the server certificate expires. For operator-managed certificates,
replace the named Secret's certificate and key, and CA when private.
For chart-managed certificates, schedule a brief Slack delivery maintenance
window, delete only this release's gateway TLS Secret, and run `helm upgrade`
with the unchanged values file so Helm generates a new CA and certificate.
TLS data checksums roll the gateway, API and worker together during the upgrade
so all use the new certificate and trust bundle; then verify delivery.
After changing an operator-managed Secret, run `helm upgrade` with API access
to refresh those checksums. Rotation is explicit;
ordinary upgrades never silently rotate the certificate. Do not delete the
replay PVC during rotation.

`channelGateway.identityLookup.existingSecret` turns on the gateway's Slack
user email lookup for an external HTTP identity provider. It names an
operator-supplied Secret whose `channelGateway.identityLookup.tokenKey`
(default `token`) holds a dedicated identity caller credential; the gateway
receives it as `CURIE_CHANNEL_GATEWAY_IDENTITY_TOKEN` and the provider uses
the same value. `channelGateway.identityLookup.timeoutSeconds` (default 5)
bounds each Slack call. That caller can only read a user's email. Restart the
gateway after rotating the Secret. See the
[http identity operator guide](../../docs/http-identity-operator.md).

`channelGateway.lookupIdentities` (default `[]`) gives directory reads their
own provider credentials, so no agent's app needs a directory scope. Each
entry is `{name, kind, existingSecret, key}`: `name` follows the Slack
identity name pattern and must not be `default` or a declared Slack identity,
`kind` is `slack` (a bot-token-only app with `users:read` and
`users:read.email`), and `existingSecret` names a Secret whose `key` (default
`token`) holds the credential. The chart renders
`CURIE_CHANNEL_GATEWAY_LOOKUP_IDENTITIES` and one
`CURIE_CHANNEL_GATEWAY_LOOKUP_TOKEN__<index>` per entry into the gateway alone,
and only its user email read uses them. The provider sets
`CURIE_CHANNEL_GATEWAY_SLACK_IDENTITY` to the entry's name.

An external gateway uses `channelGateway.url`; configure separate
`channelGateway.apiToken` and `channelGateway.workerToken`. For a private CA,
`channelGateway.tlsSecret` supplies `ca.crt` to callers. For a chart-deployed
gateway it also supplies `tls.crt` and `tls.key`. Explicit
`channelGateway.allowInsecure: true` permits HTTP on a development network.
A supplied TLS Secret always selects HTTPS. Its single replica and Recreate
strategy keep the persistent SQLite replay ledger under one owner.

Protected-worker provisioners must migrate `process.json` v1 once before
starting the upgraded image; see the
[one-shot process migration](../../packages/channel-gateway/README.md#protected-worker-process-files).
The runtime continues rejecting v1; there is no dual-version startup path.

A plain `curie cluster up` re-supplies a recorded list along with the
`dispatcher.slack` token fields, so an operator does not need to pass it again
on a later `up`. The one shape `up` refuses outright is a list explicitly
recorded as empty (`[]`, as opposed to the key being absent); leave the key out
rather than clearing it to an empty list.

The API validates a Slack binding's identity against this declared list and
stores it on the binding, so a declared identity can be bound to any channel,
including one another identity already answers in (ADR-0168 decision 3).

Each identity's bot token is also the one its turns are answered with. The
worker delegates assistant status, replies, approval cards and attached-file
fetches to that identity's gateway ports. The API asks the same identity's
membership source for approval authorization. Each Slack app therefore needs
its own `files:read` and `usergroups:read` scopes. An undeclared identity is
refused before a turn runs; missing provider credentials refuse at the gateway.
Neither application borrows another bot's identity.

A second identity also puts a rate limit on fan-out between siblings (ADR-0168
decision 6): 5 sibling-written turns per session key, and 5 conversations
opened per ordered identity pair, both in a 600 s window. A bot fanning work
out to a sibling across more than 5 threads in ten minutes is cut off past the
fifth, and the drop is visible on Slack as the placeholder edited to a notice
that names nobody, so the exchange cannot restart itself.

### The connector caller key pair

The worker signs each sandbox's connector caller token (ADR-0168 decision 7)
with an Ed25519 key, and the API renders the public half into a caller proxy in
front of every hosted connector. The proxy refuses a call whose token is
missing, invalid or expired, or names an agent the connector's `admits` list
does not, and forwards the rest to the server over loopback. The proxy runs
from the worker image (`CURIE_CONNECTOR_PROXY_IMAGE`, from `worker.image`), so
nothing new is pulled from a new place. It pulls with `worker.image.pullPolicy`
and `worker.imagePullSecrets`, which the connector pod carries, so a private
worker image needs its pull Secret in the namespace the connectors run in.

A caller that is not an agent, such as a keep-alive Job, has no token. Each
proxied connector also gets a Service named after its own with `-direct`,
which selects the same pods on the server's own port. No rendered policy opens
that port, so the caller also needs an ingress policy of your own naming it.

`curie cluster up` generates the pair on a release that records none and
re-supplies it on every upgrade, as it does the sealing keypair. `--dev` mints
none. With `security.allowDevDefaults` exactly `true` (as `--dev` and
`values-dev.yaml` set it) and neither half of the pair set, the chart ships the
published dev pair (the 32-byte seed `curie-dev-connector-caller-seed!`),
which, like every other published dev credential, is not production material.
It is never written to the release values, so a later sealed `cluster up` sees
no recorded pair and generates a fresh one. A plain `helm install` or `helm
upgrade` that sets no `connectorCaller` value generates nothing. With no key
the API refuses to render a hosted connector (`hosted_connector_requires_caller_key`,
issue #3552), so `cluster deploy` of a bundle that hosts one fails until the
release has a pair. The api and worker carry a `checksum/connector-caller`
annotation of the effective public key and the Secret reference, so an upgrade
that supplies or replaces the pair rolls them onto it. A hosted connector's
proxy moves to a new key only when it is next rendered: the next `cluster
deploy` of its agent, or the next pass when `worker.connectorReconciler` is on.
Leaving dev mode with no replacement pair while the published one is live is
refused, since running proxies would keep trusting it; supply a pair (or run
`curie cluster up`), then redeploy each agent that hosts a connector.

To bring your own pair, name a Secret holding both halves as standard base64:
the 32-byte seed under `connectorCaller.signingKeyKey` (default `signingKey`)
and its 32-byte public key under `connectorCaller.verifyKeyKey` (default
`verifyKey`). With PyNaCl installed:

```bash
python3 -c 'import base64, nacl.signing as s; k = s.SigningKey.generate(); print(base64.b64encode(bytes(k)).decode()); print(base64.b64encode(bytes(k.verify_key)).decode())'
```

```yaml
connectorCaller:
  existingSecret: my-connector-caller   # holds signingKey and verifyKey
```

Only the worker receives the signing key, and only the API the public key.
`cluster up` carries `existingSecret` forward as well.

To rotate, set `connectorCaller.previousVerifyKey` to the current public key
and set the new pair; the upgrade rolls the api and worker. A pair kept in your
own `existingSecret` and rotated in place under the same name and keys still
needs a `kubectl rollout restart` of both Deployments, since the chart cannot
read that Secret's content. Tokens live 24 hours,
so clear `previousVerifyKey` a day later.

The worker that signs the token, the runner that presents it in
`X-Curie-Caller`, and the proxy that checks it arrive in the same release, so
no earlier runner image carries the header and every hosted connector refuses
one. Keep any agent-specific runner image on this release too.

The first upgrade that gives the release a caller key rolls every hosted
connector pod once, because its rendered Deployment gains the proxy. That is
the `curie cluster up` upgrade of a release recording none. `curie cluster
upgrade` generates no key and refuses an installed release unless its recorded
values name a nonblank `connectorCaller.existingSecret` or supply both nonblank
`connectorCaller.signingKey` and `connectorCaller.verifyKey`. The refusal names
`connector_caller_pair_required` before drain, schema mutation or Helm apply,
including dry run, same version and resume. Chart development defaults do not
satisfy this recorded configuration requirement. Run the printed `curie cluster
up` command without `--dev` to generate a missing pair; repair a partial pair
by supplying both halves or a named Secret before retrying. Upgrade note: a keep-alive Job that dialled the
connector Service now dials `<name>-direct`, keeping its port, because the
connector Service lands on the proxy, which refuses a caller without a token.
Its peer-ingress policy keeps naming the server's port.

A sandbox booted by a worker that held no signing key carries no token, and a
proxied connector refuses every call it makes: the runner reports that
connector as refusing this sandbox and its tools as unavailable. The next turn
on its thread that a worker holding the key takes claims a fresh sandbox
instead, and a turn already in progress finishes first. Every sandbox from
before the upgrade is such a sandbox, and so is one booted during the roll by
a worker pod the roll has not replaced yet. The pre-upgrade drain
(`worker.upgradeDrain`) stops every worker taking new work until its
post-upgrade release, but `cluster up` runs Helm without `--wait`, so that
release can clear the pause while a worker pod from before the upgrade is
still running, and that pod can take turns until it is replaced. Upgrading
first with no key and generating one later does not remove this: the second
upgrade rolls workers that do not yet hold the key in the same way.

Each caller proxy spends approval grants in this release's Valkey. The API is
given `CURIE_CONNECTOR_GRANT_STORE_SECRET_NAME`, the name of the Secret its
own `VALKEY_PASSWORD` reads (`valkey.existingSecret`, else the release
Secret), and renders the proxy with a credential-free Valkey address plus a
`secretKeyRef` to key `valkeyPassword` of that Secret. The password is never
written into a connector Deployment, ReplicaSet or Pod. A `VALKEY_URL` whose
password differs from `VALKEY_PASSWORD` is refused at render
(`grant_store_password_not_in_secret`). Earlier releases wrote the whole Valkey
URL, password included, into each proxy's environment as a literal, and the
superseded ReplicaSets of a connector Deployment keep that value until their
history is pruned. After upgrading from such a release and letting the
connector Deployments roll (the next `cluster deploy` of each agent, or the
next pass of `worker.connectorReconciler`), rotate the Valkey password. Then
restart the connector Deployments, for example `kubectl rollout restart
deployment -n <namespace> -l
app.kubernetes.io/component=mcp-connector,app.kubernetes.io/part-of=<release>`:
each caller proxy reads the password from the Secret only when its container
starts, so a running proxy keeps the old password and cannot spend grants until
it restarts. The same restart applies after any later rotation of the Valkey
password.

### A connector's own ServiceAccount

`connectorServiceAccounts` (default `[]`) names the ServiceAccount one
agent's hosted connector runs as. Without an entry the connector pod runs as
the namespace's `default` ServiceAccount. Use it for a connector that
authenticates to a cloud provider through workload identity federation, so
the cloud identity bound to its ServiceAccount token is not shared with every
other pod running as `default`:

```yaml
connectorServiceAccounts:
  - agent: acme-bot
    connector: storage
    serviceAccountName: acme-bot-storage
```

The API receives the list as JSON in `CURIE_CONNECTOR_SERVICE_ACCOUNTS` and
sets `serviceAccountName` on that connector's Deployment pod template; no
other object changes, and a connector without an entry renders exactly as
before. The mapping is install configuration rather than a `connectors.yaml`
field, so a bundle cannot name another agent's ServiceAccount or a Curie
component's own. The chart does not create the ServiceAccount and grants the
worker nothing new: create it in the release namespace, with its cloud
federation, before deploying the agent. A missing ServiceAccount leaves the
connector's Deployment unable to create a pod. The pod template leaves
`automountServiceAccountToken` unset, so the ServiceAccount's own setting
decides whether its token is mounted. The schema and the API both refuse a
name that is not a DNS-1123 subdomain, an entry with a missing, empty or
unknown key, and the API also refuses one agent and connector named twice.
The contract is in
[the connector host interface](../../docs/interfaces/connector-host/INTERFACE.md).

### HTTP identity operator files

HTTP identity (ADR 0246,
[criterion 20](../../docs/superpowers/specs/2026-10-26-http-invocation-execution-v1.md), section 20)
is off by default and the default render is unchanged. Two values select it,
each naming a Secret the operator creates; the chart never creates, reads or
checksums either one.

| Value | Secret key | Mounted into | Environment |
| --- | --- | --- | --- |
| `api.httpIdentity.existingSecret` | `api-runtime.json` | the `api` container only, at `/var/run/curie/http-identity` | `CURIE_HTTP_IDENTITY_DIR` |
| `api.httpIdentity.providerCaBundle: true` (with the Secret above) | `provider-ca.pem` (optional) | the same `api` volume, beside `api-runtime.json` | `CURIE_HTTP_IDENTITY_DIR` |
| `dispatcher.httpIdentity.existingSecret` | `receivers.json` | the `dispatcher` container only, at `/var/run/curie/http-receiver` | `CURIE_HTTP_RECEIVER_DIR` |

Each file is mounted read-only with mode 0440 and the pod's `fsGroup` set to
the image's group, and the process refuses a file that is group-writable or
grants any permission to other users. Selecting the dispatcher without the API
fails the render, because the API holds the receiver registrations it verifies.
Both environment names are reserved even while unselected. The worker, runner,
bundles and agent Secrets never receive either file; the worker uses its
existing internal worker token and API URL for current-authority checks.

`api-runtime.json` holds, as strict JSON with no unknown or missing members:
`schema_version` 1; `providers`, each the tenant's complete HTTP authority
configuration and its lookup bearer; `receivers`, each an exact receiver
registration and that receiver's key; `context_keys`, each a core sealing key
with its key ID and generation; and `signing_key`, the key ID and generation
used to seal. `receivers.json` holds `schema_version` 1 and `receivers`, each a
receiver scope, its bindings with their pinned channel credentials, and the same
receiver key. Every key is an independently generated 32 bytes in unpadded
base64url, never derived from or reused as another credential.

The proposed external verifier port uses `source_authenticators` in
`api-runtime.json`. Build a derived API image with the verifier installed in
the API Python environment. Select the image with `api.image.repository` and
`api.image.digest` and mount the configuration using the same API Secret.
The [operator guide](../../docs/http-identity-operator.md#register-an-external-channel-source)
describes the build and registration contract.

`provider-ca.pem` is for a provider whose TLS certificate comes from a private
CA, such as a cluster issuer. When it is mounted, its certificates are the only
trust anchors for every provider lookup of that API: no system or environment
CAs are mixed in, hostname verification stays on and TLS 1.2 is the minimum.
Providers that need different anchors in one installation are not supported.
The file holds one through 16 PEM `CERTIFICATE` blocks, each a CA certificate
(basicConstraints CA true), separated only by newlines, at most 262,144 ASCII
bytes. An empty, malformed or non-CA bundle stops the API. Leaving
`providerCaBundle` false keeps the default verified trust store.

All of these files are read once at startup. A missing, unsafe or invalid file stops
the process with a fixed message naming only the failing stage, and a selected
dispatcher identity that did not pass Slack preflight or whose `auth.test` does
not match its registration stops the dispatcher rather than starting that
identity on the legacy path. Changing a Secret takes effect only when the
workload is rolled. No chart NetworkPolicy selects the API pods, so selecting
HTTP identity needs no egress value: the API reaches an in-cluster provider
Service or an external HTTPS host on 443 as it does today. `api.egress` is the
runner's route to an external API and does not apply here; an egress control
outside the chart must allow the lookup itself. Rendering these mounts is wiring; key custody, the effective
mounts on a real cluster and activation remain separate qualification.

### Personal Claude enrollment

`personalClaude.grantNamespace` (default `""`, off) names the namespace that
holds personal custody Secrets. Set it to a namespace you create yourself and
dedicate to that purpose, because Secret get and list cannot be label-scoped.
It must differ from the release namespace; the chart fails the render
otherwise. When set, the API gets Secret create, get, list and delete there
(Role `<fullname>-api-personal-grants`), the worker gets Secret get
(`<fullname>-worker-personal-grants`), each bound to its ServiceAccount in the
release namespace, and both Deployments receive
`CURIE_PERSONAL_GRANT_NAMESPACE`. Changing it requires every user to
reconnect. See `docs/operations.md`, "Personal Claude enrollment".

### Factory model auth mode

`factory.modelAuthMode` (default `service`) selects the installation's model
auth mode for new work: in `service` new WorkItems are admitted to run on the
installation's model credential, and in `personal` each new one is admitted to
run on its owner's enrolled personal Claude subscription. An execution request
already created keeps the mode it recorded, so changing the value does not
move existing work. `curie cluster factory --model-auth-mode personal` writes
it. The chart renders it as `FACTORY_MODEL_AUTH_MODE` into both the API and the
worker from one helper, so the two cannot disagree. Any other value fails the
render, and so does setting `FACTORY_MODEL_AUTH_MODE` through `api.extraEnv` or
`worker.extraEnv`, even with an equal value. Personal mode needs the Kubernetes
sandbox substrate: a personal render whose `worker.extraEnv` sets
`CURIE_SANDBOX_SUBSTRATE` to anything but `kubernetes` fails, because the
worker would refuse to start. The literal is compared as the worker reads it,
with surrounding whitespace trimmed and case ignored, so ` Kubernetes `
passes. Only a literal value is accepted there: a
`valueFrom` entry cannot be verified before the worker starts, and an empty
value is a worker startup error, so both are refused in personal mode. The API
and the worker read their settings case-insensitively, so an `extraEnv` entry
named `factory_model_auth_mode` (any case variant) fails the render too.
`ci/factory-model-auth-mode-assertions.sh` pins this.

A release that selected personal mode through `FACTORY_MODEL_AUTH_MODE` in
`api.extraEnv` and `worker.extraEnv` must drop those entries and set the value
in one upgrade, because the new chart refuses the retained entries and
`curie cluster factory --model-auth-mode` writes only `factory.modelAuthMode`.
Setting only `factory.modelAuthMode` while the old entries are retained still
fails the render. When revision 0188 (the triage schema drop) is pending in
the same upgrade, `--forward-only` is also required, or the schema check
refuses it. The values file and the exact `curie cluster upgrade` command for
both are in
[Upgrade with retained model auth entries and 0188 pending](../../docs/operations.md#upgrade-with-retained-model-auth-entries-and-0188-pending).
Later mode changes need only `curie cluster factory --model-auth-mode <mode>`.

### Reserved environment variables

Every workload accepting `extraEnv` uses the reserved names and replacement
values in `files/reserved-env.yaml`. An entry colliding with a chart-owned name
fails Helm rendering before upgrade hooks or resources are applied, even when
its value equals the chart value. For example, remove
`CURIE_RUNNER_TOTAL_TIMEOUT_S` from `worker.extraEnv` and set
`worker.runnerTotalTimeoutSeconds` instead. Apply that edit to retained values
before upgrading a release that previously configured the timeout via `extraEnv`.

The existing OTEL overrides and worker `CURIE_API_URL` / `CURIE_API_KEY`
overrides remain supported: their helpers omit the chart entry, so each name
appears once. Repeating any name within `extraEnv` itself is refused. Workloads
without an `extraEnv` surface cannot append entries to their chart-owned env.

### Opting into on-demand attachments

The default `worker.attachments.enabled: false` keeps the lane off. Operators
may opt in with `worker.attachments.enabled: true` and
`worker.attachments.mode: lazy` after installing compatible API, worker and
runner images. Activation is an explicit operator choice. Lazy mode requires
a real runner (`agentSandbox.runner.fakeModel: false`) and the existing
attachments cache mount. The chart creates an internal broker Service on
`worker.attachments.broker.port` (default `8093`) and permits ingress only from
the API pods. It supplies the API facade settings and worker transfer budgets
from the same values. There is no new external ingress.

The runner retains a writable attachments `emptyDir` with the finite
`agentSandbox.runner.attachments.sizeLimit` (default `512Mi`) and existing
sandbox resource limits. Lazy mode renders no eager `attachments-init`
container. Listing references does not materialize their bytes. A requested file
must fit the available cache; storage exhaustion is an explicit fetch failure.
Legacy `maxFileBytes` and `threadMaxBytes` apply only in `mode: eager`.

For an isolated source-built local stack, export
`CURIE_ATTACHMENT_ENABLED=true`, `CURIE_ATTACHMENT_MODE=lazy` and
`CURIE_ATTACHMENT_ACCESS_ENABLED=true` before `curie local up --build`, together
with the existing real-model settings. Choose a unique
`CURIE_ATTACHMENT_BROKER_PORT` for each simultaneous local stack (default
`28093`). The broker binds loopback by default. The API reaches the host-network worker
through `host.docker.internal` where Docker Desktop forwards that loopback
listener. Native Linux or other topologies may require
`CURIE_ATTACHMENT_BROKER_HOST` set to a verified private Docker bridge/gateway
interface and `CURIE_ATTACHMENT_BROKER_URL` set to the matching API-reachable
origin. A refused/unreachable broker blocks lazy activation. Do not broaden the
bind to a LAN-facing interface to hide a networking error. Internal authentication
is required on every broker request. Keep the
existing Compose project, override files and endpoints consistent for startup
and teardown. The local runner receives a claim-owned writable named tmpfs cache volume;
`CURIE_ATTACHMENT_CACHE_SIZE_BYTES` controls its finite capacity (default
`536870912`, or `512Mi`). Its contents consume effective memory resources, so
a file below the volume capacity can still fail when the runner's memory limit
is exhausted. Claim deletion removes only that claim's volume.


## Declared Slack test drivers

`testInstallation.enabled` defaults to `false`. The existing
`testInstallation.drivers` entries name `channel_id`, `bot_id` and
`bot_user_id`, plus `agent` for a sibling driver; `testInstallation.threadTurnLimit`
bounds driver turns per thread in ten minutes. The chart passes the same values
to the dispatcher for legacy and selected HTTP intake. Existing production,
published-secret and driver-identity checks apply to both paths.

Selected HTTP intake admits only listed, marked bot mentions, attributes them
to the configured driver user, and applies normal API identity admission.
Root pings reply without a turn; bot direct messages and test-driver approval
replies remain refused. See the
[gateway implementation notes](../../packages/channel-gateway/README.md#adr-0202-implementation-declared-http-test-drivers).
