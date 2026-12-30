# Curie Interface Catalog (Swappable Seams)

These files document the "strong black lines" that already exist in the code — the
seams where one curated default component can be swapped without rewriting the system.
The governing restraint is
[**"the second implementation teaches the interface"**](architecture-vision.md): we do not
write speculative adapter layers ahead of a real second implementation. Each `INTERFACE.md`
is documentation of where the code already draws the line, not a new abstraction.

## The seams

<!-- BEGIN GENERATED: seam-table (curie dev docs-lint) -->
| Seam | Kind | Impls | Grade | Epic(s) | INTERFACE.md |
|---|---|---|---|---|---|
| Substrate / SandboxClient | CLEAN | 3 (k8s, docker, static) | not separately graded | #86, #44 | [Substrate / SandboxClient](interfaces/substrate/INTERFACE.md) |
| Harness in-proc / ModelSession | CLEAN | 1 production + fake + blocked-preflight | A- | (folds into #25) | [Harness in-proc / ModelSession](interfaces/harness-modelsession/INTERFACE.md) |
| ACI producer (frozen protocol) | CLEAN, frozen | 1 + reference | A- | #25, #47 | [ACI producer (frozen protocol)](interfaces/aci-producer/INTERFACE.md) |
| Channel / ingress | CLEAN | 4 reply adapter implementations behind the `ReplySink` port (Slack, HTTP, built-in cluster-message relay, acknowledge-only tracker for GitHub/GitLab/Jira) + a second wire ingress producer (Rust CLI) | B- | #7, #19, #27, #38, #1515 | [Channel / ingress](interfaces/channel-ingress/INTERFACE.md) |
| Channel interaction message | CLEAN | 4 renderers (Slack, terminal, mail, Discord) | not separately graded | ADR-0020 | [Channel interaction message](interfaces/channel-interaction/INTERFACE.md) |
| Model provider / credentials | SOFT | 2 prefix-routed (Anthropic, OpenRouter) + base-URL-selected provider-native endpoints (Zhipu, Moonshot, DeepSeek, Ollama) | not separately graded | #24, #46 | [Model provider / credentials](interfaces/model-provider/INTERFACE.md) |
| Telemetry / OTEL | SOFT | 1 | B+ | #47, #1817, #1818, #1819 | [Telemetry / OTEL](interfaces/telemetry-otel/INTERFACE.md) |
| Evals (case + scorer) | SOFT | 2 scorers (grader family + trajectory matcher) | B | #8, #26 | [Evals (case + scorer)](interfaces/evals/INTERFACE.md) |
| Blob storage (S3/RustFS) | CLEAN | 2 backends (S3/RustFS and local filesystem for single-host dev) behind the ObjectStore port | B+ | #83 | [Blob storage (S3/RustFS)](interfaces/blob-storage/INTERFACE.md) |
| Relational DB (Postgres) | SOFT | 1 | A- | #84 | [Relational DB (Postgres)](interfaces/relational-db/INTERFACE.md) |
| Queue / stream (Valkey) | CLEAN | 1 (redis-py) behind the broker port | not separately graded | #85, #7 | [Queue / stream (Valkey)](interfaces/queue-stream/INTERFACE.md) |
| Bundle format | CLEAN, frozen | 1 | not separately graded | #30 | [Bundle format](interfaces/bundle-format/INTERFACE.md) |
| Approval / authorizer | CLEAN | 6 approver sets behind one authorizer (Slack channel, Slack user group, explicit user list, email list, no verifiable approvers, IdP approver team) | not separately graded | #22 | [Approval / authorizer](interfaces/approval/INTERFACE.md) |
| Workflow state store | SOFT | 1 (API state router) | not separately graded | #23, #248 | [Workflow state store](interfaces/workflow-state/INTERFACE.md) |
| Memory | CLEAN | 1 loader (StateApiMemoryStore) + facts store (MemoryFactsStore) | not separately graded | #28 | [Memory](interfaces/memory/INTERFACE.md) |
| Conversation history | CLEAN | 1 loader (StateApiTranscriptStore) | not separately graded | #20 | [Conversation history](interfaces/conversation-history/INTERFACE.md) |
| Triggers | SOFT | 10 hardcoded (Slack, GH push, GH review, commit poll, generic HMAC hook, GH factory issue intake, GH factory poll intake, factory missed-label reconcile, tracker intake poll, code-host review feedback poll) + per-agent cron scheduler (worker cron_loop) | not separately graded | #29 | [Triggers](interfaces/triggers/INTERFACE.md) |
| CLI output (agent-facing `--json`) | CLEAN | 90 outputs behind one trait | not separately graded | #456 | [CLI output (agent-facing `--json`)](interfaces/cli-output/INTERFACE.md) |
| Harness package (declared contribution) | CLEAN | 1 supported built in Claude contribution | not separately graded | #3828 | [Harness package (declared contribution)](interfaces/harness-package/INTERFACE.md) |
| Connector host (bundle-declared MCP servers) | CLEAN | 1 (Kubernetes) + in-memory fake | not separately graded | #1063, #1184 | [Connector host (bundle-declared MCP servers)](interfaces/connector-host/INTERFACE.md) |
| Sealed credential (cluster-sealed connector secrets) | SOFT | 2 halves (Rust sealer, Python opener) over one frozen wire | not separately graded | #1240 | [Sealed credential (cluster-sealed connector secrets)](interfaces/sealed-credential/INTERFACE.md) |
| Third-party port adapter (deployed service) | NONE | lifecycle unbuilt; generic HTTP edge shipped | not separately graded | #19, #158 | [Third-party port adapter (deployed service)](interfaces/port-adapter-service/INTERFACE.md) |
| Publication lineage authority | CLEAN | 1 (API authority through PublicationLineageClient) | not separately graded | #2274, #3923 | [Publication lineage authority](interfaces/publication-lineage-authority/INTERFACE.md) |
| Cluster lifecycle admission | SOFT | 1 Helm and kubectl lifecycle coordinated by the Rust CLI with a worker pre-upgrade hook | not separately graded | #2301, #2010 | [Cluster lifecycle admission](interfaces/cluster-lifecycle/INTERFACE.md) |
| Model pricing / PriceBook | CLEAN | 1 price source (OpenRouterPriceBook) + disabled fallback | not separately graded | #3223, #3923 | [Model pricing / PriceBook](interfaces/model-pricing/INTERFACE.md) |
| Forge tracker and code host | CLEAN | GitHub and GitLab pairs, Jira and Linear trackers, Bitbucket Cloud and Data Center code hosts, and in-memory pairs | not separately graded | #3831 | [Forge tracker and code host](interfaces/forge-tracker/INTERFACE.md) |
| MCP service-key authentication | SOFT | 1 deployment-owned service identity mode | not separately graded | #3273, #3308 | [MCP service-key authentication](interfaces/mcp-service-auth/INTERFACE.md) |
| Protected hook source authority | CLEAN | 1 production resolver (ProvisionedSourceAuthority) + 2 test resolvers | not separately graded | #3603 | [Protected hook source authority](interfaces/protected-hook-source-authority/INTERFACE.md) |
| Channel read | CLEAN | 1 Slack reader pair (history and canvas) plus HTTP test fakes | not separately graded | ADR-0100, ADR-0200, #2877, #3819 | [Channel read](interfaces/channel-read/INTERFACE.md) |
| Mail provider | CLEAN | 1 in-tree (AgentMail) + out-of-tree providers loaded from the `curie.mail_provider` entry-point group | not separately graded | ADR-0228 | [Mail provider](interfaces/mail-provider/INTERFACE.md) |
| Commissioning network producer | CLEAN | ProbeKit (managed-behavioral-v1) and LocalCiliumNetworkProducer (local-cilium-v1) | not separately graded | ADR-0236, ADR-0238, #4557 | [Commissioning network producer](interfaces/commissioning-network-producer/INTERFACE.md) |
| HTTP identity facts | NONE | 0 active providers; facts-only v1 contract and synthetic vectors | not separately graded | #4890 | [HTTP identity facts](interfaces/http-identity/INTERFACE.md) |
<!-- END GENERATED: seam-table -->

## Kind legend

- **CLEAN** — a real `Protocol` / typed port class draws the line in code.
- **SOFT** — the swap happens through env vars, a URL/endpoint, a key prefix, or a wire
  payload; there is no code interface, and that is a deliberate decision, not an omission.
- **NONE** — the seam is not built yet; the file records the intended line and the placement
  constraint a future implementation must honor.

Seams not in the six-job Swap-readiness grade table below (substrate, model provider, queue,
bundle format, approval, workflow-state, memory, triggers) are **not separately graded**.

## Swap-readiness grade

Reproduced verbatim from the "Swap readiness" section of
[architecture-vision.md](architecture-vision.md). Only the six production-platform jobs are
graded here.

| Job | Port contract | Current adapter | Grade | Cheapest next step |
|---|---|---|---|---|
| Harness / runtime | Frozen ACI protocol (`packages/aci-protocol`), tri-language, CI-guarded | claude-agent-sdk runner | A-: strongest seam in the system; docked for the plugin-format entanglement and SDK-shaped resume | Write the "implement an ACI server" guide from the conformance suite so the port is documented, not just enforced |
| Observability | OTLP to collector (write), API DTOs (read) | Langfuse behind `langfuse.py` | B+: write side clean but for three vendor span attributes (`langfuse.trace.name`, `langfuse.session.id`, `langfuse.user.id`); read side spans several API modules plus routers | Map the three `langfuse.*` attributes to neutral names in the collector; rename the `/langfuse/*` API routes |
| Evals | Our stream schema + `EvalMatrix` DTO; store behind recorder | Langfuse traces + `eval_pass` scores | B: schema is ours; the case format converged into one frozen, drift-gated schema (#8, ADR-0019), leaving the `version:`/`suite:` tag convention as the unfrozen part | Freeze the tag convention into the schema, or record it as a deliberate soft contract |
| Blob storage | S3 protocol (boto3 + AWS CLI, path-style, endpoint-configurable) | RustFS | B+: config-only within S3-compatible stores; the client is now built in one shared place (`packages/aci-protocol/src/aci_protocol/s3.py::build_s3_client`, #572), and the `ObjectStore` port (`apps/api/src/curie_api/storage.py::ObjectStore`) names the contract, but the second, non-S3 adapter is deferred by decision until a real demand lands (#282) | None needed until a non-S3 demand exists |
| Relational DB | SQLAlchemy 2.0 + alembic | Postgres | A-: managed-Postgres swap is a DSN change; enumerated Postgres-isms in models | Leave as is; a non-Postgres target reworks the enumerated leakage in the relational-db INTERFACE, not only UUID and the schema-scoped enum |
| Communication | `QueuedTurn` (channel-neutral, in `aci-protocol`) + versioned `ReplySink` events | Slack (Bolt + `SlackReplyAdapter`), Discord (`adapters/discord`), and email (`apps/mail-adapter`) | B-: ingress and reply egress are neutral, with Slack-specific rendering and interactions held in its adapter; the HTTP adapter plus two first-party services prove the wire, with Slack still owning interactive approvals | Give Discord and email the interactive approval path Slack already owns, or exercise a complete third-party adapter lifecycle |
