# Architecture Decision Records

Every architecture decision in Curie is recorded here as a numbered ADR. An ADR
captures **what was decided and when**, along with the reasoning and the
alternatives weighed at that time.

ADRs are immutable once Accepted. When the thinking changes you add a **new ADR
that supersedes** the old one rather than editing it, so the chain of
supersessions is the history of how intent shifted — not just a snapshot of the
current state.

## Claiming a number

**The next free number is one past the highest number allocated across the
working tree, `origin/main`, `origin/next`, and open PRs that add an ADR.**
Do not trust an `ls` of your branch alone: a branch that has not been rebased
shows a stale tail, and every number collision this repo has had came from
exactly that. The docs gate (`scripts/check-docs.sh` → `curie_doclint
--require-remote-adr-scan`) fetches both trains, lists open PR additions, and
reports the full allocation union. A collision this PR **adds or renames into**
fails the required check; collisions only among other open PRs or already on
the trains are logged as warnings so an unrelated or repairing PR is not
blocked. When this PR adds or renames an ADR, a failed remote scan still fails
closed; otherwise a scan failure is a warning.

## The index

The table below is generated from the ADR files themselves by
`curie_doclint` — number from each filename, title from its heading, status
read verbatim from its `Status:` line. **Do not hand-edit it.** Run
`bash scripts/check-docs.sh` to regenerate, then commit the result.

<!-- BEGIN GENERATED: adr-index (do not edit by hand; run scripts/check-docs.sh) -->
| # | Decision | Status |
|---|---|---|
| 0001 | [Record architecture decisions](0001-record-architecture-decisions.md) | Accepted |
| 0002 | [Kubernetes Agent Sandbox as the interactive runtime substrate](0002-kubernetes-agent-sandbox-as-runtime-substrate.md) | Accepted |
| 0003 | [Stateless-first sessions; rehydrate on resume; no cross-hibernation cache assumption](0003-stateless-first-rehydrate-on-resume.md) | Accepted |
| 0004 | [Langfuse as the single observability + eval backbone](0004-langfuse-observability-and-eval-backbone.md) | Accepted |
| 0005 | [claude-agent-sdk adapter behind a frozen ACI session contract](0005-claude-agent-sdk-adapter-and-frozen-aci.md) | Accepted |
| 0006 | [Security rails are chart defaults, not hardening backlog](0006-security-rails-as-chart-defaults.md) | Accepted |
| 0007 | [Adopt-not-build boundaries; build only five things](0007-adopt-not-build-boundaries.md) | Accepted |
| 0008 | [Multi-tenancy: one code path, pooled RLS, hard-siloed compute](0008-multi-tenancy.md) | Accepted |
| 0009 | [Per-agent secrets and connector credentials](0009-per-agent-connector-auth.md) | Accepted |
| 0010 | [Approval gates and human-in-the-loop](0010-approval-gates-and-human-in-the-loop.md) | Accepted |
| 0011 | [OpenCode as the second harness behind the ACI](0011-opencode-second-harness.md) | Superseded by [ADR-0060](0060-the-harness-is-a-declared-package.md) (the steer spike passed; adoption was withdrawn for other reasons, recorded there) |
| 0012 | [A substrate-agnostic worker and a channel-agnostic runner (the thin-shim thesis)](0012-substrate-and-channel-agnostic-core.md) | Accepted |
| 0013 | [Concurrency and delivery: at-least-once streams with an idempotent, side-effect-aware kernel](0013-concurrency-and-delivery-model.md) | Accepted |
| 0014 | [A git push is the deploy: immutable bundles, promote-not-rebuild, evals as a CI gate](0014-git-push-is-the-deploy.md) | Accepted |
| 0015 | [The credential plane: no broker, prefix-mapped, fail-loud and fail-closed](0015-credential-plane.md) | Accepted |
| 0016 | [Swappable jobs around an opinionated core; the second implementation teaches the interface](0016-swappable-jobs-around-an-opinionated-core.md) | Accepted |
| 0017 | [Tri-language frozen contracts: Pydantic as source of truth, generate the rest, gate on drift](0017-tri-language-contract-codegen.md) | Accepted |
| 0018 | [Greeting/help pre-model short-circuit in the kernel](0018-greeting-help-pre-model-short-circuit.md) | Accepted |
| 0019 | [Freeze the eval-case format: one schema, frozen in place under apps/worker](0019-freeze-eval-case-format.md) | Accepted |
| 0020 | [The message port: a rendering-free channel interface with capability negotiation](0020-message-port-rendering-free-channel-interface.md) | Accepted |
| 0021 | [Curie is a harness for coding agents: the CLI's primary user is Claude Code](0021-agentos-is-a-harness-for-coding-agents.md) | Accepted |
| 0022 | [Eval completeness: run the same evals at every tier, grade what actually happened, and promote real traces into cases](0022-eval-completeness-tier-parity-and-trace-promotion.md) | Accepted |
| 0023 | [Controller NetworkPolicy RBAC: cluster-scope read, namespace-scope mutate](0023-controller-networkpolicy-rbac-cluster-read-namespace-mutate.md) | Accepted |
| 0024 | [`cluster deploy` reaches the platform API via the UI `/api` proxy](0024-deploy-reaches-api-via-ui-proxy.md) | Accepted |
| 0025 | [The memory port and its first loader: a scoped namespace over the durable state store](0025-memory-port-and-first-loader.md) | Accepted |
| 0026 | [Extract the storage port now; defer the second (GCS/Azure) adapter](0026-extract-storage-port-defer-second-adapter.md) | Accepted |
| 0027 | [A thin broker port at the non-sacred seams; defer the second broker](0027-thin-broker-port-defer-second-broker.md) | Accepted |
| 0028 | [The sandbox substrate is a resilience-only fallback, not a product swap axis](0028-substrate-is-resilience-fallback-not-product-swap-axis.md) | Accepted |
| 0029 | [The conversation-history port and its first loader: transcript replay over the durable state store](0029-conversation-history-port-and-first-loader.md) | Accepted |
| 0030 | [A proactive within-episode memory agent over the frozen ACI injection seam](0030-proactive-within-episode-memory-agent.md) | Draft |
| 0031 | [Harness-neutral runner seams for the second harness](0031-harness-neutral-runner-seams.md) | Superseded by [ADR-0060](0060-the-harness-is-a-declared-package.md) and [ADR-0061](0061-out-of-process-harness-boundary.md) (decisions 2/3/5 become manifest fields in 0060; decision 4 carries forward unchanged; decision 1 becomes 0061's recorded fallback) |
| 0032 | [Explicit named-provider egress, resolved at install](0032-explicit-provider-egress.md) | Accepted |
| 0033 | [Scoped, least-privilege sandbox state token](0033-scoped-sandbox-state-token.md) | Accepted |
| 0034 | [Approval authorizers resolve membership in the API](0034-approval-authorizers-resolve-membership-in-the-api.md) | Accepted |
| 0035 | [One-shot post-approval allowance at resume boot](0035-one-shot-post-approval-allowance.md) | Accepted |
| 0036 | [ACI semver, reader-policy asymmetry, and a wire-lock gate that enforces it](0036-aci-semver-and-reader-policy.md) | Accepted |
| 0037 | [Opt-in binding hook and Pareto model routing](0037-opt-in-binding-hook-and-pareto-model-routing.md) | Accepted |
| 0038 | [An observability CLI helper for the agent-dev loop](0038-observability-cli-helper-for-the-agent-dev-loop.md) | Accepted |
| 0039 | [Bounded delivery: a delivery cap and a dead-letter graveyard](0039-bounded-delivery-and-a-dead-letter-graveyard.md) | Accepted |
| 0040 | [Adopt the Agent Client Protocol as an edge projection](0040-adopt-acp-as-an-edge-projection.md) | Accepted |
| 0041 | [Every verb is answered at every tier](0041-every-verb-is-answered-at-every-tier.md) | Accepted |
| 0042 | [Adopt LLM-as-a-Verifier: a continuous-score semantic grader and a live progress signal](0042-llm-as-a-verifier-grader-and-progress-signal.md) | Accepted |
| 0043 | [The interface catalog is generated from declared front-matter and gated in CI](0043-generated-interface-catalog-and-doc-lint-gate.md) | Accepted |
| 0044 | [Workflow-controlled agents run on Curie as a callable substrate first, a unified plane only on demand](0044-workflow-controlled-agents-callable-substrate.md) | Accepted |
| 0045 | [The status line is the mutable part of an immutable ADR](0045-the-status-line-is-the-mutable-part-of-an-immutable-adr.md) | Accepted |
| 0046 | [Converged approval gates: durable provenance, loud route resolution, and observe-only resume reconciliation](0046-converged-approval-gates-and-durable-provenance.md) | Accepted |
| 0047 | [ADR-0047: Canonical env-var names for the API base URL and model credential](0047-canonical-env-var-names.md) | Accepted |
| 0048 | [ADR-0048: Declare the model endpoint's wire protocol and credential keys](0048-declared-model-wire-protocol-and-credential-keys.md) | Accepted |
| 0049 | [The boot env is a declared contract: BootEnv, producer ownership, and generated env keys](0049-boot-env-contract.md) | Accepted |
| 0050 | [A declared approval policy is armed exactly as declared, or the runner refuses to boot](0050-declared-approval-policy-is-armed-exactly-or-not-at-all.md) | Accepted |
| 0051 | [Eval cases run in a fresh conversation by default, with per-case opt-in shared history](0051-eval-cases-run-in-a-fresh-conversation-by-default.md) | Accepted |
| 0052 | [The release trust model: one signed manifest, closed-world coverage](0052-release-asset-trust-model.md) | Accepted |
| 0053 | [Add an expected terminal status to the frozen eval-case format](0053-expected-terminal-status-in-eval-cases.md) | Accepted |
| 0054 | [Local Docker runner containers are hardened and network-isolated](0054-local-docker-runner-hardening.md) | Accepted |
| 0055 | [The fake model is a plumbing fixture, not a subject under test](0055-the-fake-model-is-a-plumbing-fixture.md) | Accepted |
| 0056 | [An operator opt-in makes a policy gate grantable; a heuristic never does](0056-operator-opt-in-for-policy-gate-grantability.md) | Accepted |
| 0057 | [`cluster deploy` self-plumbs a port-forward so the generated key stays off the cleartext proxy](0057-cluster-deploy-self-plumbs-port-forward-for-generated-key.md) | Accepted |
| 0058 | [A pushed tag is not release authority: ancestry, checks, and an approval environment gate publication](0058-tag-push-is-not-release-authority.md) | Accepted |
| 0059 | [The sandbox is a bounded resource envelope; capacity is a tenant boundary](0059-sandbox-is-a-bounded-resource-envelope.md) | Accepted |
| 0060 | [The harness is a declared package, not a class](0060-the-harness-is-a-declared-package.md) | Superseded by [ADR 0140](0140-curie-supports-one-model-harness-until-a-second-one-exists.md) |
| 0061 | [The harness boundary is an out-of-process adapter, wire-compatible with Omnigent](0061-out-of-process-harness-boundary.md) | Draft; program stopped under [ADR 0140](0140-curie-supports-one-model-harness-until-a-second-one-exists.md) before its prerequisite spike ran |
| 0062 | [Harness conformance has teeth](0062-harness-conformance-has-teeth.md) | Superseded by [ADR 0140](0140-curie-supports-one-model-harness-until-a-second-one-exists.md) |
| 0063 | [Message-driven approval reply surface](0063-message-driven-approval-reply-surface.md) | Accepted |
| 0064 | [Fail-forward cluster teardown](0064-fail-forward-cluster-teardown.md) | Accepted |
| 0065 | [Tag protection, not the workflow gate, binds a write actor](0065-tag-protection-not-the-workflow-gate-binds-a-write-actor.md) | Accepted |
| 0066 | [A skip propagates through the whole ancestor graph, so every publishing job carries its own guard](0066-a-skip-propagates-through-the-whole-ancestor-graph.md) | Accepted |
| 0067 | [The runner SandboxTemplate sets networkPolicyManagement: Unmanaged so Rail 1 is not additively defeated](0067-controller-networkpolicymanagement-unmanaged-for-rail-1.md) | Accepted |
| 0068 | [A `--model` sweep row with zero completed turns fails loudly instead of reporting 0%](0068-eval-sweep-fails-loudly-on-zero-completed-turns.md) | Accepted |
| 0069 | [The policy-gate resume reconciliation stays observe-only](0069-policy-gate-resume-reconciliation-stays-observe-only.md) | Accepted |
| 0070 | [A bundle-local `.env` is an opt-in, lowest-priority credential source](0070-bundle-local-dotenv-is-an-opt-in-lowest-priority-credential-source.md) | Accepted |
| 0071 | [Adopting a pre-plugin bundle scaffolds the skeleton, not the logic](0071-adopting-a-pre-plugin-bundle-scaffolds-the-skeleton-not-the-logic.md) | Accepted |
| 0072 | [Keep the hand-rolled Rust ACI emitter; typify cannot express the wire contract's runtime semantics](0072-keep-the-hand-rolled-rust-aci-emitter-over-typify.md) | Accepted |
| 0073 | [The durable state store reaches bundle code as an auto-mounted MCP server, not a bundle-shipped one](0073-agentos-state-mcp-server-and-state-boot-env.md) | Accepted |
| 0074 | [Versioned JSON Schemas for every agent-facing CLI result](0074-versioned-json-schemas-for-cli-results.md) | Accepted |
| 0075 | [The Agent Proxy: credentials and egress leave the sandbox](0075-the-agent-proxy-credential-and-egress-boundary.md) | Accepted |
| 0076 | [A closed, versioned attribute schema for the runner's OTel span stream](0076-closed-typed-telemetry-attribute-schema.md) | Accepted |
| 0077 | [Skill-tier durable approvals stay unavailable, reported not absent](0077-skill-tier-durable-approvals-stay-unavailable.md) | Accepted |
| 0078 | [Route message-driven approval cards through the connected Slack transport](0078-approval-cards-over-connected-transport.md) | Accepted |
| 0079 | [Inbound triggers as a new event kind, ingested by the API](0079-inbound-triggers-as-a-new-event-kind.md) | Accepted |
| 0080 | [Rename the project to Curie](0080-rename-to-curie.md) | Accepted |
| 0081 | [A nightly graded parity ladder verifies the real-model promise CI cannot](0081-nightly-graded-parity-ladder.md) | Accepted |
| 0082 | [Connected-transport approval cards ride a real CLI-posted placeholder](0082-connected-transport-approval-cards-via-a-real-placeholder.md) | Accepted |
| 0083 | [Console sessions and CLI-minted login codes](0083-console-sessions-and-cli-minted-login-codes.md) | Accepted |
| 0084 | [Publish a verification contract for agents driving Curie](0084-publish-a-verification-contract-for-agents-driving-curie.md) | Accepted |
| 0085 | [Acceptance, not implementation, authorizes an ADR](0085-acceptance-not-implementation-authorizes-an-adr.md) | Accepted |
| 0086 | [Bundles declare connectors; the platform hosts them](0086-bundles-declare-connectors-the-platform-hosts-them.md) | Accepted |
| 0087 | [The API renders connector objects; the CLI applies them](0087-the-api-renders-connector-objects-the-cli-applies-them.md) | Accepted |
| 0088 | [Per user delegated OAuth for MCP](0088-per-user-delegated-oauth-for-mcp.md) | Accepted |
| 0089 | [Bundles declare their deploy targets](0089-bundles-declare-their-deploy-targets.md) | Accepted |
| 0090 | [A reconciler applies connectors, so agent repos need no CLI](0090-a-reconciler-applies-connectors-so-agent-repos-need-no-cli.md) | Accepted |
| 0091 | [Git-flow resolves deploy targets, so one repo serves many agents](0091-git-flow-resolves-deploy-targets-so-one-repo-serves-many-agents.md) | Accepted |
| 0092 | [A GitHub App gives the platform its own repository identity](0092-a-github-app-gives-the-platform-its-own-repository-identity.md) | Accepted |
| 0093 | [Local-model assets are pre-provisioned, never implicitly downloaded](0093-local-model-assets-are-pre-provisioned-never-implicitly-downloaded.md) | Accepted |
| 0094 | [A bundle carries its own sealed connector keys](0094-a-bundle-carries-its-own-sealed-connector-keys.md) | Accepted |
| 0095 | [One tiered memory lifecycle for agent and channel memory](0095-tiered-memory-lifecycle.md) | Draft |
| 0096 | [A third-party port adapter is a deployed service, not a loaded plugin](0096-port-adapters-are-deployed-services.md) | Accepted |
| 0097 | [One file declares an installation](0097-one-file-declares-an-installation.md) | Accepted |
| 0098 | [Thinking depth is an operator knob, never a bundle one](0098-thinking-depth-is-an-operator-knob-never-a-bundle-one.md) | Accepted |
| 0099 | [Hooks are bundle-declared turns the system starts](0099-hooks-are-bundle-declared-turns-the-system-starts.md) | Accepted |
| 0100 | [Agents search their own surface through the channel port](0100-agents-search-their-own-surface-through-the-channel-port.md) | Accepted |
| 0101 | [Closed schemas version on every change: minor for optional, major for required](0101-schema-compatibility-for-closed-schemas.md) | Accepted |
| 0102 | [Accepted alongside implementation with explicit approval](0102-accepted-alongside-implementation-with-explicit-approval.md) | Accepted |
| 0103 | [Previous schema shape gate](0103-previous-schema-shape-gate.md) | Accepted |
| 0104 | [A named security posture is computed from the layers that exist, never configured](0104-a-named-security-posture-is-computed-not-configured.md) | Accepted |
| 0105 | [External native session checkpoints are a harness capability](0105-external-native-session-checkpoints.md) | Draft |
| 0106 | [An approver is an authenticated principal, never a caller-asserted string](0106-an-approver-is-an-authenticated-principal.md) | Accepted |
| 0107 | [An agent reads its own runs through a first-party surface, scoped by structured identity](0107-an-agent-reads-its-own-runs-through-a-first-party-scoped-surface.md) | Draft |
| 0108 | [A deploy target carries its environment's values](0108-a-deploy-target-carries-its-environments-values.md) | Draft |
| 0109 | [Retention, capacity, and back pressure are one policy: a claim is admitted, not discovered](0109-retention-capacity-and-back-pressure-are-one-policy.md) | Accepted |
| 0110 | [Deterministic security posture classification distinguishes manifest declarations from operator gates](0110-deterministic-security-posture-classification.md) | Draft |
| 0111 | [The default memory compaction algorithm](0111-the-default-memory-compaction-algorithm.md) | Draft |
| 0112 | [A turn source names what caused the turn, not the channel it arrived on](0112-a-turn-source-names-what-caused-the-turn.md) | Draft |
| 0113 | [Bundles declare connector build inputs and tiers deliver pinned images](0113-bundles-declare-connector-build-inputs-and-tiers-deliver-pinned-images.md) | Accepted |
| 0114 | [Cluster up infers detected install facts](0114-cluster-up-infers-detected-install-facts.md) | Accepted |
| 0115 | [Agents call each other directly, with no third party in the path](0115-agents-call-each-other-with-no-third-party.md) | Draft |
| 0116 | [Session identity arrives over the ACI so a sandbox can be pre-bound](0116-session-identity-arrives-over-the-aci-so-a-sandbox-can-be-pre-bound.md) | Accepted |
| 0117 | [A tool that changes the world reports what it changed, and the platform can put it back](0117-a-tool-that-changes-the-world-reports-what-it-changed.md) | Accepted |
| 0118 | [Binding cardinality is the multi surface opt in](0118-binding-cardinality-is-the-multi-surface-opt-in.md) | Accepted |
| 0119 | [A resumed thread rebuilds its prefix so the prompt cache still hits](0119-a-resumed-thread-rebuilds-its-prefix-so-the-prompt-cache-still-hits.md) | Accepted |
| 0120 | [First-party email delivery state is local durable single-writer state](0120-durable-first-party-email-state.md) | Accepted |
| 0121 | [A restore is the connector's own verb, run under the same pinned connector](0121-a-restore-is-the-connectors-own-verb-run-under-the-same-pinned-connector.md) | Accepted |
| 0122 | [A warm pool's runner token is per version, not per pod](0122-a-warm-pools-runner-token-is-per-version-not-per-pod.md) | Accepted |
| 0123 | [A pending approval's approver set does not follow its route binding](0123-a-pending-approvals-approver-set-does-not-follow-its-route-binding.md) | Accepted |
| 0124 | [A snapshot is sealed to the connector that wrote it](0124-a-snapshot-is-sealed-to-the-connector-that-wrote-it.md) | Accepted |
| 0125 | [Managed repository workspaces and approval-gated publication are platform capabilities](0125-managed-repository-workspaces-and-approval-gated-publication.md) | Accepted |
| 0126 | [Runtime repository selection is sticky authorized thread state](0126-runtime-repository-selection-is-sticky-authorized-thread-state.md) | Accepted |
| 0127 | [An inbound ACP client admits any ACP harness behind the harness port](0127-an-inbound-acp-client-admits-any-acp-harness.md) | Draft |
| 0128 | [An installation owns the model gateway and operator bindings select its aliases](0128-install-owned-model-gateway-and-agent-aliases.md) | Draft |
| 0129 | [One release owns a cluster's shared singletons; every other release declares what it needs from them](0129-one-release-owns-a-clusters-shared-singletons.md) | Accepted |
| 0130 | [Deliberate progress is bounded durable channel state, not answer streaming](0130-deliberate-progress-is-bounded-durable-channel-state.md) | Accepted |
| 0131 | [A delivery has one deadline and one renewable fenced owner](0131-a-delivery-has-one-deadline-and-one-renewable-fenced-owner.md) | Accepted |
| 0132 | [Gate evals on the worst cohort and require cross-family verifiers](0132-worst-cohort-eval-gates-and-cross-family-verifiers.md) | Draft |
| 0133 | [The control agent renders screens; a human presses the buttons](0133-the-control-agent-renders-screens-a-human-presses.md) | Draft |
| 0134 | [A hook shares one thread per partition](0134-a-hook-shares-one-thread-per-partition.md) | Draft |
| 0135 | [A skill bundle has two conformance profiles](0135-a-skill-bundle-has-two-conformance-profiles.md) | Draft |
| 0136 | [A late workspace handoff replaces the sandbox at a fenced turn boundary](0136-a-late-workspace-handoff-replaces-the-sandbox-at-a-fenced-turn-boundary.md) | Accepted |
| 0137 | [Coding tools are built in and an initial repository URL selects the workspace](0137-coding-tools-are-built-in-and-an-initial-repository-url-selects-the-workspace.md) | Draft |
| 0138 | [Provider-side web search is a default-on bundle capability](0138-provider-side-web-search-is-a-default-on-bundle-capability.md) | Proposed |
| 0139 | [Bundle owners classify every vanilla MCP tool](0139-bundle-owners-classify-every-vanilla-mcp-tool.md) | Draft |
| 0140 | [Curie supports one model harness until a second one exists](0140-curie-supports-one-model-harness-until-a-second-one-exists.md) | Accepted |
| 0141 | [Admission pins the Jobs a connector token may create](0141-admission-pins-jobs-a-connector-token-may-create.md) | Draft |
| 0142 | [Database compatibility is a release contract; migrations run in one upgrade phase](0142-database-compatibility-windows-and-a-single-upgrade-phase.md) | Accepted |
| 0143 | [A coding thread owns one fenced pull request lineage](0143-thread-owned-pull-request-lineage.md) | Accepted |
| 0144 | [The cluster lifecycle admits before it mutates, and its pause authority is installation-scoped](0144-the-upgrade-lifecycle-admits-before-it-mutates.md) | Draft |
| 0145 | [A labelled issue is a backlog item and the stream is its queue](0145-a-labelled-issue-is-a-backlog-item-and-the-stream-is-its-queue.md) | Accepted |
| 0146 | [For a headless lane, at capacity means wait, not reply](0146-headless-capacity-is-a-wait-not-a-reply.md) | Accepted |
| 0147 | [Publication approval is a per-agent operator policy, not a platform constant](0147-publication-approval-is-a-per-agent-operator-policy.md) | Accepted |
| 0151 | [A permission-gate card shows a bundle-authored sentence; the machine summary stays the audit record](0151-bundle-authored-human-approval-summary.md) | Draft |
| 0152 | [Registry destinations are operator-declared, not a platform preset](0152-no-cidr-trusted-registries-preset.md) | Draft |
| 0153 | [A channel-port turn carries its attachments, and the worker fetches them from the adapter that produced them](0153-a-channel-port-turn-carries-its-attachments.md) | Accepted |
| 0154 | [A channel adapter is a principal, and its credential is scoped to what an adapter does](0154-adapter-principal-with-a-scoped-credential.md) | Superseded by [ADR-0156](0156-adapter-principal-with-a-scoped-credential.md) |
| 0155 | [Tenant boundary and principal identity land together](0155-tenant-boundary-and-principal-identity-land-together.md) | Superseded by [ADR-0166](0166-tenant-boundary-and-principal-identity-land-together.md) |
| 0156 | [A channel adapter is a principal, and its credential is scoped to what an adapter does](0156-adapter-principal-with-a-scoped-credential.md) | Accepted |
| 0157 | [Factory work dispatches from SQL over the runs stream](0157-factory-work-dispatches-from-sql-over-the-runs-stream.md) | Accepted |
| 0158 | [A custom connector is a bundle built HTTP MCP server that holds its own credential](0158-a-custom-connector-is-a-bundle-built-http-mcp-server-that-holds-its-own-credential.md) | Draft |
| 0159 | [A canary is a weighted second active deployment and every trace carries its version](0159-a-canary-is-a-weighted-second-active-deployment-and-every-trace-carries-its-version.md) | Draft |
| 0160 | [A long scheduled sweep stays on one sandbox](0160-a-long-scheduled-sweep-stays-on-one-sandbox.md) | Accepted |
| 0161 | [Signed GitHub issue events admit one WorkItem](0161-signed-github-issue-events-admit-one-work-item.md) | Accepted |
| 0162 | [WorkItems own durable execution identity](0162-work-items-own-durable-execution-identity.md) | Accepted |
| 0165 | [The tracker owns dependencies and Curie admits ready work](0165-the-tracker-owns-dependencies-and-curie-admits-ready-work.md) | Draft |
| 0166 | [Tenant boundary and principal identity land together](0166-tenant-boundary-and-principal-identity-land-together.md) | Accepted |
| 0167 | [Agent and channel memory are written by the agent, guided by editable guidance](0167-agent-and-channel-memory-are-written-by-the-agent-guided-by-editable-guidance.md) | Accepted |
| 0168 | [One installation hosts several bot identities](0168-one-installation-hosts-several-bot-identities.md) | Accepted |
| 0169 | [A mean tester tests an agent the way a person does, from any installation](0169-a-mean-tester-tests-an-agent-the-way-a-person-does.md) | Accepted |
| 0170 | [Conversation transcripts live in their own per-thread table](0170-conversation-transcripts-live-in-their-own-per-thread-table.md) | Accepted |
| 0171 | [A factory run may take three hours and is bounded by time, not turns](0171-a-factory-run-may-take-three-hours-and-is-bounded-by-time-not-turns.md) | Accepted |
| 0172 | [The mean tester is one bundle on off-the-shelf MCP servers, and it only reports](0172-the-mean-tester-is-one-bundle-on-off-the-shelf-mcp-servers.md) | Accepted |
| 0173 | [A bundle may layer its own runner image on the platform's](0173-a-bundle-may-layer-its-own-runner-image.md) | Accepted |
| 0174 | [Publication prechecks use an execution scoped capability](0174-publication-prechecks-use-an-execution-scoped-capability.md) | Accepted |
| 0175 | [A bot may limit who can talk to it](0175-a-bot-may-limit-who-can-talk-to-it.md) | Accepted |
| 0176 | [A factory run may test end to end in a namespace it owns on a separate cluster](0176-a-factory-run-may-test-end-to-end-in-a-namespace-it-owns-on-a-separate-cluster.md) | Accepted |
| 0177 | [An approval is answered where it was asked, including by email](0177-an-approval-is-answered-where-it-was-asked-including-by-email.md) | Accepted |
| 0178 | [The connector caller token names the run and work item](0178-the-connector-caller-token-names-the-run-and-work-item.md) | Accepted |
| 0179 | [A settled approval card is a record of the decision, and the requester's thread reads in order](0179-a-settled-approval-card-is-a-record-and-the-thread-reads-in-order.md) | Accepted |
| 0180 | [The turn receipt is an install choice](0180-the-turn-receipt-is-an-install-choice.md) | Accepted |
| 0181 | [Every mean tester probe only reads or asks](0181-every-mean-tester-probe-only-reads-or-asks.md) | Accepted |
| 0182 | [A signed hook may complete a preposted reply](0182-a-signed-hook-may-complete-a-preposted-reply.md) | Accepted |
| 0184 | [Settled stream entries are trimmed; receipts live in Postgres; backlog is counted, not rated](0184-settled-stream-entries-are-trimmed-receipts-live-in-postgres-backlog-is-counted.md) | Draft |
| 0185 | [Enterprise plugins are licensed services behind open ports](0185-enterprise-plugins-are-licensed-services-behind-open-ports.md) | Draft |
| 0186 | [A factory ticket declares its base branch and keeps it](0186-a-factory-ticket-declares-its-base-and-keeps-it.md) | Accepted |
| 0187 | [The factory polls GitHub for its work, and the platform reads the issue](0187-the-factory-polls-github-and-the-platform-reads-the-issue.md) | Accepted |
| 0188 | [The sandbox memory credential is scoped to its own channel](0188-the-sandbox-memory-credential-is-scoped-to-its-own-channel.md) | Accepted |
| 0189 | [Deployed agents see only their bundle's skills](0189-deployed-agents-see-only-their-bundles-skills.md) | Accepted |
| 0190 | [Automated hook sources cannot widen their tool access](0190-automated-hook-sources-cannot-widen-their-tool-access.md) | Accepted |
| 0191 | [Protected hooks use a separately authorized delivery lane](0191-protected-hook-delivery-authority.md) | Accepted |
| 0192 | [The model sees the platform sender](0192-the-model-sees-the-platform-sender.md) | Accepted |
| 0193 | [Cluster up reads a missing RuntimeClass before install](0193-cluster-up-reads-a-missing-runtimeclass-before-install.md) | Accepted |
| 0194 | [The plugin-format contract is the frozen schema plus a parity gate](0194-plugin-format-contract-is-the-frozen-schema-plus-a-parity-gate.md) | Accepted |
| 0195 | [A version-only delta reuses its parent's checks](0195-a-version-only-delta-reuses-its-parents-checks.md) | Accepted |
| 0196 | [Combined preparation PR checks can prove an unchanged release merge](0196-combined-preparation-pr-checks.md) | Draft |
| 0197 | [The factory reaches code hosts and trackers through two ports](0197-the-factory-reaches-code-hosts-and-trackers-through-two-ports.md) | Accepted |
| 0198 | [Identity links live in provider identity namespaces](0198-identity-links-live-in-provider-identity-namespaces.md) | Accepted |
| 0199 | [The factory admits only tickets it can start and finish](0199-the-factory-admits-only-tickets-it-can-start-and-finish.md) | Accepted |
| 0200 | [Agents read and edit canvases shared into their bound channels](0200-agents-read-and-edit-canvases-shared-into-their-bound-channels.md) | Accepted |
| 0201 | [Provider field mappings live with their realization](0201-provider-field-mappings-live-with-their-realization.md) | Accepted |
| 0202 | [A test installation admits a listed bot's actions and approval replies](0202-a-test-installation-admits-a-listed-bots-actions-and-approval-replies.md) | Accepted |
| 0203 | [Automated remediation is a pre-qualified action the platform executes and verifies](0203-automated-remediation-is-a-pre-qualified-action-the-platform-executes-and-verifies.md) | Accepted |
| 0204 | [The factory checks its environment before it admits a ticket](0204-the-factory-checks-its-environment-before-it-admits-a-ticket.md) | Accepted |
| 0205 | [An attachment belongs to its thread, and every boot rebuilds the thread's files](0205-an-attachment-belongs-to-its-thread.md) | Accepted |
| 0206 | [A factory run lost with its worker is re-admitted as a new attempt](0206-a-factory-run-lost-with-its-worker-is-re-admitted-as-a-new-attempt.md) | Accepted |
| 0207 | [A delivery owner rides through an ownership store outage shorter than its lease](0207-a-delivery-owner-rides-through-an-ownership-store-outage-shorter-than-its-lease.md) | Accepted |
| 0208 | [A factory PR opened after its request was cancelled is adopted by the next run](0208-a-factory-pr-opened-after-its-request-was-cancelled-is-adopted-by-the-next-run.md) | Accepted |
| 0209 | [Pause authority after a drain is a lease held by a live upgrade step](0209-pause-authority-after-a-drain-is-a-lease-held-by-a-live-upgrade-step.md) | Accepted |
| 0210 | [A bundle may declare a secret optional](0210-a-bundle-may-declare-a-secret-optional.md) | Accepted |
| 0211 | [A factory run that loses its sandbox is re-admitted like one that loses its worker](0211-a-factory-run-that-loses-its-sandbox-is-re-admitted-like-one-that-loses-its-worker.md) | Draft |
| 0212 | [A work item owner rides through a store outage and stops its turn when it cannot](0212-a-work-item-owner-rides-through-a-store-outage-and-stops-its-turn-when-it-cannot.md) | Draft |
| 0214 | [One factory agent serves every GitHub repository bound to it](0214-one-factory-agent-serves-every-github-repository-bound-to-it.md) | Accepted |
| 0215 | [Each tracker surface starts factory work under its own trigger label](0215-each-tracker-surface-starts-factory-work-under-its-own-trigger-label.md) | Accepted |
| 0216 | [A factory repository binding selects its own runner image, built from a tool catalog](0216-a-factory-repository-binding-selects-its-own-runner-image-built-from-a-tool-catalog.md) | Accepted |
| 0217 | [A factory run that opts into Docker gets its own daemon outside the sandbox](0217-a-factory-run-that-opts-into-docker-gets-its-own-daemon-outside-the-sandbox.md) | Accepted |
| 0218 | [Cluster up infers gVisor off when the RuntimeClass matches no node](0218-cluster-up-infers-gvisor-off-when-the-runtimeclass-matches-no-node.md) | Accepted |
| 0219 | [A deploy binds an agent's runner image at runtime, outside the Helm release](0219-a-deploy-binds-an-agents-runner-image-at-runtime-outside-the-helm-release.md) | Draft |
| 0220 | [One identity provider decides who may invoke and approve, on every channel](0220-one-identity-provider-decides-who-may-invoke-and-approve-on-every-channel.md) | Accepted |
| 0221 | [Cluster up reads the gVisor RuntimeClass for a fake-model install](0221-cluster-up-reads-the-gvisor-runtimeclass-for-a-fake-model-install.md) | Accepted |
| 0222 | [Coworker bundles own workflow policy and Curie enforces execution](0222-coworker-bundles-own-workflow-policy-and-curie-enforces-execution.md) | Accepted |
| 0224 | [Protected runtime commissioning precedes installation acceptance](0224-protected-runtime-commissioning-precedes-installation-acceptance.md) | Accepted |
| 0225 | [Turn action receipts are opt-in](0225-turn-action-receipts-are-opt-in.md) | Accepted |
| 0226 | [Persist terminal answers before channel delivery](0226-persist-terminal-answers-before-channel-delivery.md) | Accepted |
| 0227 | [Opt-in final-answer publication validation](0227-opt-in-final-answer-publication-validation.md) | Accepted |
| 0228 | [Mail services plug into one email adapter, which owns approvals by email](0228-mail-services-plug-into-one-email-adapter-which-owns-approvals-by-email.md) | Accepted |
| 0229 | [A hosted connector may declare the Host the caller proxy presents upstream](0229-a-hosted-connector-may-declare-the-host-the-caller-proxy-presents-upstream.md) | Accepted |
| 0230 | [Cluster upgrade and rollback report outcomes from one lifecycle record checked against the cluster](0230-upgrade-and-rollback-report-from-one-lifecycle-record-checked-against-the-cluster.md) | Draft |
| 0231 | [Remediation policy bind and arm need an authority the platform key cannot derive](0231-remediation-policy-bind-and-arm-need-an-authority-the-platform-key-cannot-derive.md) | Accepted |
| 0232 | [A contract migration ships one release after the code stops using what it drops](0232-a-contract-migration-ships-one-release-after-the-code-stops-using-what-it-drops.md) | Accepted |
| 0233 | [Factory publication recovery requires explicit operator adoption](0233-factory-publication-recovery-requires-explicit-operator-adoption.md) | Draft |
| 0234 | [Factory-owned pull requests accept authorized feedback without a mention](0234-factory-owned-pull-requests-accept-authorized-feedback-without-a-mention.md) | Accepted |
| 0235 | [Bitbucket Cloud publication discovery trusts tracker-authenticated receipts](0235-bitbucket-cloud-publication-discovery-trusts-tracker-authenticated-receipts.md) | Draft |
| 0236 | [The commissioning operator splits provisioner and control processes](0236-the-commissioning-operator-splits-provisioner-and-control-processes.md) | Accepted |
| 0237 | [Ordinary hook receipts preserve policy after stream retention](0237-ordinary-hook-receipts-preserve-policy-after-stream-retention.md) | Accepted |
| 0238 | [A managed CNI installation qualifies through its own behavioral network producer](0238-a-managed-cni-installation-qualifies-through-its-own-behavioral-network-producer.md) | Accepted |
| 0239 | [Release kind proof reuses a complete CI run on the same tree](0239-release-kind-proof-reuses-a-complete-ci-run-on-the-same-tree.md) | Accepted |
| 0240 | [A hosted connector declares the routes its bundle's stdio servers call through the caller proxy](0240-a-hosted-connector-declares-the-routes-its-bundles-stdio-servers-call-through-the-caller-proxy.md) | Accepted |
| 0241 | [A commissioning run separates destructive trials from final acceptance](0241-a-commissioning-run-separates-destructive-trials-from-final-acceptance.md) | Accepted |
| 0242 | [Commissioning session scope makes the last observer finite](0242-commissioning-session-scope-makes-the-last-observer-finite.md) | Accepted |
| 0243 | [Network case five measures new connection denial after replacement or policy change](0243-network-case-five-measures-new-connection-denial-after-replacement-or-policy-change.md) | Accepted |
| 0244 | [Attachments are fetched on demand through scoped platform tools](0244-attachments-are-fetched-on-demand-through-scoped-platform-tools.md) | Accepted |
| 0245 | [Protected lifecycle evidence binds host-owned contexts to actual SDK closure](0245-protected-lifecycle-evidence-binds-host-owned-contexts-to-actual-sdk-closure.md) | Accepted |
| 0246 | [Common admission resolves an optional HTTP identity before authorized enqueue](0246-common-admission-resolves-an-optional-http-identity-before-authorized-enqueue.md) | Accepted |
| 0247 | [A tree-identical parent or a schema window registration reuses checks](0247-a-tree-identical-parent-or-a-schema-window-registration-reuses-checks.md) | Accepted |
| 0249 | [A factory run may take twelve hours](0249-a-factory-run-may-take-twelve-hours.md) | Accepted |
| 0250 | [Verbatim Slack answers render as rich text sections with literal links](0250-verbatim-slack-answers-render-as-rich-text-sections-with-literal-links.md) | Accepted |
| 0251 | [A failed factory run keeps a private recovery checkpoint that only explicit restoration reads](0251-a-failed-factory-run-keeps-a-private-recovery-checkpoint-that-only-explicit-restoration-reads.md) | Accepted |
| 0252 | [HTTP identity resolves Enterprise Grid senders in their organisation](0252-http-identity-resolves-enterprise-grid-senders-in-their-organisation.md) | Accepted |
| 0253 | [Factory base labels resolve at claim and follow relabels](0253-factory-base-labels-resolve-at-claim-and-follow-relabels.md) | Accepted |
| 0254 | [HTTP identity applies to the channel identities an operator registers](0254-http-identity-applies-to-the-channel-identities-an-operator-registers.md) | Accepted |
| 0255 | [Claim-backed sandbox scratch is bounded by its storage request](0255-claim-backed-sandbox-scratch-is-bounded-by-its-storage-request.md) | Draft |
| 0256 | [Publication validates and pushes a Git object overlay](0256-publication-validates-and-pushes-a-git-object-overlay.md) | Accepted |
| 0257 | [A release registers its schema window only at the cut](0257-a-release-registers-its-schema-window-only-at-the-cut.md) | Accepted |
| 0258 | [A scheduled hook turn carries its deployment authority on HTTP identity bindings](0258-a-scheduled-hook-turn-carries-its-deployment-authority-on-http-identity-bindings.md) | Accepted |
| 0259 | [A binding requires HTTP identity when its invocation or approver role needs HTTP facts](0259-a-binding-requires-http-identity-when-its-invocation-or-approver-role-needs-http-facts.md) | Accepted |
| 0260 | [HTTP identity admits an email sender only on a signed email receiver proof](0260-http-identity-admits-an-email-sender-only-on-a-signed-email-receiver-proof.md) | Accepted |
| 0261 | [HTTP identity resolves Slack Connect senders from operator-trusted partner namespaces](0261-http-identity-resolves-slack-connect-senders-from-operator-trusted-partner-namespaces.md) | Accepted |
| 0262 | [The dispatcher qualifies each HTTP receiver once behind its own failure boundary](0262-the-dispatcher-qualifies-each-http-receiver-once-behind-its-own-failure-boundary.md) | Accepted |
| 0263 | [HTTP identity accepts a one-to-one direct message to a registered receiver's bot](0263-http-identity-accepts-a-one-to-one-direct-message-to-a-registered-receivers-bot.md) | Accepted |
| 0264 | [A selected delivery's reply slot is authenticated but outside its delivery intent](0264-a-selected-deliverys-reply-slot-is-authenticated-but-outside-its-delivery-intent.md) | Accepted |
| 0265 | [A file-bearing Slack message's sender team may come from the sender's own files](0265-a-file-bearing-slack-messages-sender-team-may-come-from-the-senders-own-files.md) | Accepted |
| 0266 | [Email receivers share a trusted sender domain under one namespace](0266-email-receivers-share-a-trusted-sender-domain-under-one-namespace.md) | Accepted |
| 0267 | [An email reply answers an approval under the HTTP approver role](0267-an-email-reply-answers-an-approval-under-the-http-approver-role.md) | Accepted |
| 0268 | [Personal subscription execution and its acceptance contract](0268-personal-subscription-execution-and-acceptance-contract.md) | Accepted |
| 0269 | [Factory failure retries share a bounded fresh request allowance](0269-factory-failure-retries-share-a-bounded-fresh-request-allowance.md) | Accepted |
| 0270 | [Hosted connectors receive the verified requester as a signed caller claim](0270-hosted-connectors-receive-the-verified-requester-as-a-signed-caller-claim.md) | Accepted |
| 0271 | [Per-request approver sets and separation of duties](0271-per-request-approver-sets-and-separation-of-duties.md) | Accepted |
| 0272 | [Approver DM delivery uses one selected recipient](0272-approver-dm-delivery-uses-one-selected-recipient.md) | Accepted |
| 0273 | [Approval routes own expiry and reminders](0273-approval-routes-own-expiry-and-reminders.md) | Accepted |
| 0274 | [A declared webhook wake skips overlap until the next poll](0274-a-declared-webhook-wake-skips-overlap-until-the-next-poll.md) | Accepted |
| 0275 | [A channel gateway owns provider authentication and I/O](0275-channel-gateway-provider-boundary.md) | Accepted |
| 0276 | [Static shells share capacity and receive agent inputs per claim](0276-static-shells-share-capacity-and-receive-agent-inputs-per-claim.md) | Accepted |
| 0277 | [Factory triage publishes tickets before implementation admission](0277-factory-triage-publishes-tickets-before-implementation-admission.md) | Superseded by [ADR 0286](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md) |
| 0278 | [Requester coding instructions are pinned preferences below repository rules](0278-requester-coding-instructions.md) | Accepted |
| 0279 | [A person acting through a GitHub App can select factory work, and refused trigger labels are answered on the issue](0279-a-person-acting-through-a-github-app-can-select-factory-work.md) | Accepted |
| 0280 | [A repository writer can ask the factory for facts on the ticket, and facts are never admission](0280-a-repository-writer-can-ask-the-factory-for-facts-on-the-ticket.md) | Accepted |
| 0281 | [Personal-mode refusals offer self-service account linking](0281-personal-mode-refusals-offer-self-service-account-linking.md) | Accepted |
| 0282 | [Factory capability evidence composes the deployment record and base commit](0282-factory-capability-evidence-composes-deployment-and-base-commit.md) | Draft |
| 0286 | [One labelled ticket: the factory investigates, asks on the ticket, and resumes on a plain answer](0286-one-labelled-ticket-the-factory-investigates-asks-and-resumes-on-a-plain-answer.md) | Accepted |
| 0287 | [Learned rules are a memory kind that applies only after a person accepts it](0287-learned-rules-are-a-memory-kind-that-applies-only-after-a-person-accepts-it.md) | Accepted |
| 0288 | [The runner carries a connector's approval ticket to its gated call](0288-the-runner-carries-a-connector-approval-ticket-to-its-gated-call.md) | Accepted |
| 0289 | [A factory pull request lineage has one maintenance allowance](0289-a-factory-pr-lineage-has-one-maintenance-allowance.md) | Accepted |
| 0290 | [Publish a factory conflict repair with two approved parents](0290-publish-conflict-repairs-with-two-approved-parents.md) | Accepted |
| 0291 | [A public Slack thread for each factory run](0291-a-public-slack-thread-for-each-factory-run.md) | Accepted |
| 0292 | [A voice draft requires confirmation before it can steer factory work](0292-confirmed-factory-voice-feedback.md) | Accepted |
| 0293 | [Registered Slack direct messages can carry file shares](0293-registered-slack-direct-messages-can-carry-file-shares.md) | Accepted |
| 0294 | [Selected Slack receivers can trust app attribution per installation](0294-selected-slack-receivers-can-trust-app-attribution-per-installation.md) | Accepted |
| 0295 | [Selected Slack app attribution does not require a posting bot user](0295-selected-slack-app-attribution-does-not-require-a-posting-bot-user.md) | Accepted |
| 0296 | [A halted permission pause answers with the blocked call's own response](0296-a-halted-permission-pause-answers-with-the-blocked-calls-own-response.md) | Accepted |
| 0297 | [Connectors verify the caller and the human decision](0297-connectors-verify-the-caller-and-the-human-decision.md) | Accepted |
| 0298 | [The runner loads no Claude settings source](0298-the-runner-loads-no-claude-settings-source.md) | Accepted |
| 0299 | [Factory autonomy governs work-item decisions](0299-factory-autonomy-governs-work-item-decisions.md) | Accepted |
| 0300 | [Connectors can verify inbound attachment bytes](0300-connectors-can-verify-inbound-attachment-bytes.md) | Accepted |
| 0302 | [Hosted connectors receive a signed schedule claim on scheduled turns](0302-hosted-connectors-receive-a-signed-schedule-claim-on-scheduled-turns.md) | Draft |
| 0304 | [A factory ask is addressed to a person](0304-a-factory-ask-is-addressed-to-a-person.md) | Accepted |
| 0305 | [Operator installed HTTP source proof verifiers](0305-operator-installed-http-source-proof-verifiers.md) | Accepted |
| 0306 | [HTTP approvers need no invocation access](0306-http-approvers-need-no-invocation-access.md) | Accepted |
| 0307 | [Co-worker teams and work types](0307-coworker-teams-and-work-types.md) | Accepted |
| 0308 | [Admission outcomes are visible without exposing operator details](0308-admission-outcomes-are-visible-without-exposing-operator-details.md) | Accepted |
| 0309 | [Structured approval and grant status on the reply wire](0309-structured-approval-and-grant-status-on-reply-wire.md) | Accepted |
| 0311 | [Hosted connectors store durable state in a connector-scoped platform namespace](0311-hosted-connectors-durable-state-namespace.md) | Accepted |
| 0312 | [Code-defined signals feed team intake rules](0312-code-defined-signals-and-team-scoped-work-intents.md) | Accepted |
| 0313 | [Console actions belong to the selected co-worker](0313-console-actions-belong-to-the-selected-co-worker.md) | Accepted |
| 0314 | [Local Docker publication cluster for single-user development](0314-local-docker-publication-cluster.md) | Proposed |
| 0315 | [A public factory run root names the issue of a private repository](0315-public-factory-run-root-names-a-private-issue.md) | Accepted |
| 0316 | [A public factory run root shows the title of a public issue](0316-a-public-factory-run-root-shows-the-title-of-a-public-issue.md) | Accepted |
| 0319 | [A factory ask carries a recommendation and takes one tap](0319-a-factory-ask-carries-a-recommendation-and-takes-one-tap.md) | Draft |
| 0320 | [An unanswered factory ask can continue with the recommended choice](0320-an-unanswered-factory-ask-can-continue-with-the-recommended-choice.md) | Draft |
| 0321 | [Unapproved work may open a draft pull request that is never a completed run](0321-unapproved-work-may-open-a-draft-that-is-never-a-completed-run.md) | Accepted |
| 0322 | [Service installations link accounts through GitHub sign-in](0322-service-installations-link-accounts-through-github-sign-in.md) | Accepted |
| 0323 | [A public factory thread shows the questions of a public ticket](0323-a-public-factory-thread-shows-the-questions-of-a-public-ticket.md) | Accepted |
<!-- END GENERATED: adr-index -->
