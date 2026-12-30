---
seam: Workflow state store
kind: SOFT
impls: 1 (API state router)
grade: not separately graded
epics:
  - "#23"
  - "#248"
order: 14
---
# INTERFACE: Workflow state store

> Part of the Curie swappable-seam catalog — see the [seam index](../../interfaces.md).
<!-- BEGIN GENERATED: header (curie dev docs-lint) -->
> **Kind:** SOFT &nbsp;·&nbsp; **Implementations today:** 1 (API state router) &nbsp;·&nbsp; **Swap-readiness grade:** not separately graded
<!-- END GENERATED: header -->

**Kind legend:** CLEAN = a real `Protocol`/typed port class · SOFT = swap via env/URL/prefix/wire, no code interface · NONE = not built yet.

## The black line

The durable workflow-state store is built. It shipped (#248, under epic #23) as the API
state router: a scoped KV/document store on Postgres JSONB. The router exposes
twelve state routes: six operations, covering the verbs this doc once said did not exist
(get / put-with-CAS / list / delete / append) plus the namespace listing added by #250,
each doubled by `agents.memory` (#1525 follow-up) into its original path plus a
binding-scoped `.../state/bindings/{kind}/{address}/...` sibling, both implemented by
the same shared function. The swap
axis here is the state backend, and it is a SOFT seam: the store is reached over the HTTP
state API, not a typed in-process port, so a second backend is a persistence change behind
that API rather than a `Protocol` swap. A separate concrete route store, `AffinityStore`,
records the `thread_key -> sandbox route` binding on Valkey, with atomic acquire and
TTL expiry, plus claim credential ids retained for release reporting. It is not the
general store. The typed in-process port the kernel
would write arbitrary run state through (#23) is still unextracted, per "the second
implementation teaches the interface."

## Current contract

The state API is the store today. Every route lives in
`apps/api/src/curie_api/routers/state.py`:

- `get_state` (`apps/api/src/curie_api/routers/state.py::get_state`)
- `put_state` — put with compare-and-swap (`apps/api/src/curie_api/routers/state.py::put_state`)
- `list_state` (`apps/api/src/curie_api/routers/state.py::list_state`)
- `delete_state` (`apps/api/src/curie_api/routers/state.py::delete_state`)
- `append_state` (`apps/api/src/curie_api/routers/state.py::append_state`)
- `list_namespaces` — the namespaces an agent has stored, each with its key count and
  last write time (#250) (`apps/api/src/curie_api/routers/state.py::list_namespaces`)

Each of those six has a binding-scoped twin on
`.../state/bindings/{kind}/{address}/...`, implemented by the same shared function:

- `get_state_for_binding` (`apps/api/src/curie_api/routers/state.py::get_state_for_binding`)
- `put_state_for_binding` (`apps/api/src/curie_api/routers/state.py::put_state_for_binding`)
- `list_state_for_binding` (`apps/api/src/curie_api/routers/state.py::list_state_for_binding`)
- `delete_state_for_binding` (`apps/api/src/curie_api/routers/state.py::delete_state_for_binding`)
- `append_state_for_binding` (`apps/api/src/curie_api/routers/state.py::append_state_for_binding`)
- `list_namespaces_for_binding` (`apps/api/src/curie_api/routers/state.py::list_namespaces_for_binding`)

The `{address}` segment carries the address with only `%` and `/` escaped (`%` as
`%25` first, then `/` as `%2F`), encoded once more as a path segment, and each route
decodes the segment once more
(`apps/api/src/curie_api/routers/state.py::_binding_address`). The callers are
`apps/worker/src/curie_worker/binding.py::binding_state_path` and
`cli/src/api.rs` (its `binding_address_segment` function). The server decodes the request path before
it routes, so an address encoded only once loses its escapes there, and one holding a
`/`, such as a GitHub `owner/name`, splits into two segments.

An address holding neither `%` nor `/` (a Slack channel, a mail address) is the same
on the wire as before this encoding, and the extra decode leaves it unchanged, so it
works across any mix of API, worker and CLI versions. An address holding a `/` never
reached an API without the extra decode. Only an address holding a literal `%` reads
differently across versions, in both directions. Upgrade the API before the workers
and CLIs that call it.

Identity is `(agent_id, binding_scope, namespace, key)` with
`postgresql_nulls_not_distinct=True`
(`apps/api/src/curie_api/models.py::WorkflowStateEntry`). A NULL `binding_scope` is
one agent-wide shared identity (general state when the agent has `memory=True`, and
always for the reserved `memory` namespace); a non-NULL
`"{kind}:{address}"` scope isolates general state when `memory=False`.

The reserved `transcript` namespace shares these routes but not this row identity.
The router dispatches it to `apps/api/src/curie_api/transcripts.py::put` and its
siblings, which store one `thread_transcripts` row per thread
(`apps/api/src/curie_api/models.py::ThreadTranscript`, ADR-0170) under a per-thread
byte cap instead of the namespace caps general state uses. Every other namespace,
including `memory`, keeps the `WorkflowStateEntry` identity above.

Memory and Conversation history are the CLEAN loaders already built over these
routes (`StateApiMemoryStore`, `StateApiTranscriptStore`).

Bundle code reaches the store two ways (#249), without shipping its own server. The
platform mounts an in-process `curie-state` MCP server into every sandbox
(`runner/src/curie_runner/state.py::build_state_server`), carrying get / set /
append / list / delete tools over the per-key and per-namespace routes; the
namespace listing is not exposed as a tool. `memory` and `transcript` are reserved
so a skill cannot corrupt the memory or history namespaces. `get` and `list` only
read, so the runner's side-effect classifier treats them as idempotent under every
harness (`runner/src/curie_runner/side_effects.py::PLATFORM_IDEMPOTENT_TOOLS`): a
read does not raise `side_effect_flag`, block a retry, or appear on the turn's
receipt. `set`, `append` and `delete` change the store and stay side-effecting. A bundle
script that talks to the store directly reads the same URL and scoped token from
`CURIE_STATE_URL` / `CURIE_STATE_TOKEN`.

Neither path uses the platform key, and neither carries the same reach as the
runner's own loaders: there are two scoped-token scopes (ADR-0033), minted
side by side at `apps/worker/src/curie_worker/binding.py::BindingResolver.boot_env`.
The broad `state` scope backs `CURIE_MEMORY_TOKEN` / `CURIE_HISTORY_TOKEN` and
reaches every namespace, because the memory and history loaders must read the
reserved ones (and write transcripts) to rehydrate the agent across a
suspend/resume. On the `memory` namespace its claims narrow it (ADR-0188,
`apps/api/src/curie_api/routers/state.py::_check_memory_reach`): the `binding`
claim names the one channel whose memory it reaches, the boot-env token is
`memory: "read"` and carries a `cred` id, and only the per-turn write credential on `Event.memory_token`
may write, only fact keys, with the API stamping its `sender` claim as the
author. A token with no `memory` claim (a pre-ADR-0188 worker's) fails closed
there. On `transcript` the `binding` claim holds it to its own channel's threads
(#3767, `apps/api/src/curie_api/routers/state.py::_check_transcript_reach`):
the API maps a transcript key back to its binding with
`apps/api/src/curie_api/threadkeys.py::transcript_binding`, ignoring the
identity segment, and the key's binding (and a binding path's) must be the
claim's. The unbound credential of a targetless cron reaches only its own
agent's `@cron` threads, a key no producer builds is refused, and a transcript
listing is filtered to the reachable threads. A pre-ADR-0188 token keeps its
ordinary transcript reach until it expires, with a "legacy sandbox token"
warning and a `curie.state.legacy_token` count. Protected history is excluded:
legacy credentials are refused on protected keys and protected binding paths,
and transcript listings filter out protected-shaped keys, including malformed
ones (`apps/api/src/curie_api/routers/state.py::_protected_transcript_key`,
`apps/api/src/curie_api/routers/state.py::_visible_transcripts`). General state
keeps the broad reach. The narrow
`state.app` scope backs the bundle-facing `CURIE_STATE_TOKEN` and is refused on
the reserved namespaces server-side by
`apps/api/src/curie_api/routers/state.py::forbid_reserved_namespace`, so a skill
cannot bypass the MCP tool's own client-side refusal by composing
`CURIE_STATE_URL` itself. `list_namespaces` has no `namespace` path param and so
cannot be gated that way; it filters the reserved namespaces out of the response
for an app-scoped caller instead (#856), and drops the `memory` row for a `state`
caller listing a binding whose memory it may not reach. The `transcript`
summary row, which counts every channel's threads, is returned to the platform
key only. Which scope
authenticated, with its verified claims, is carried through as
`apps/api/src/curie_api/routers/state.py::StatePrincipal` (its
`apps/api/src/curie_api/routers/state.py::StateCaller`), resolved by
`apps/api/src/curie_api/routers/state.py::require_state_access`.

Both boot scopes carry the same `cred` id. Before accepting either one,
`apps/api/src/curie_api/routers/state.py::_check_credential_current` checks Valkey
for a release record: a released id is refused with 403, and an unavailable check
returns 503. A token without `cred` retains its expiry-based lifetime. The worker reports
release through `apps/api/src/curie_api/routers/state.py::release_sandbox_credential`,
which keeps the refusal record for 24 hours. Thus sandbox state access depends on
Valkey authorization state as well as the Postgres data backend.

Every completed state delete, shared or binding scoped and including a
transcript or fact, and every operator edit or delete of a legacy memory log
entry, leaves one INFO line on
the `curie_api.state_mutation` logger, plus one `curie.state.mutation` count
when it changed stored state (#3673,
`apps/api/src/curie_api/state_mutation.py::record`). The line names the
operation, agent, scope, namespace, key or memory index, whether anything was
removed, and the `StateCaller` kind that authenticated the call (the memory
router always records `platform`, including for a Console session, which its
`require_api_key` dependency also accepts). It never
carries the stored value or a memory entry's content. A compare-and-delete that
conflicts is refused before anything is recorded, and a write that bypasses the
API, such as a direct database statement, leaves no record here. The memory
router's guidance PUT and DELETE also leave no mutation record, although they
mutate the same backing table.

### Hosted connector state namespaces (ADR-0311)

[ADR-0311](../../adr/0311-hosted-connectors-durable-state-namespace.md) opens the
same five per-key and per-namespace verbs to hosted connectors through a third
scoped token scope, `state.connector`, resolved in
`apps/api/src/curie_api/routers/state.py::require_state_access` as a dedicated
`apps/api/src/curie_api/routers/state.py::StateCaller` kind. Tokens carry
`agent`, `scope`, `exp`, `connector`, `reg`, `gen`, and `cred`, and are minted or
revoked administratively on `apps/api/src/curie_api/routers/agents.py` or
self-refreshed over verified HTTPS using the connector's registered peer bearer
credential on `apps/api/src/curie_api/routers/connector_proofs.py`. Verification
checks single-credential release in Valkey (403 on release, 503 if Valkey is
unavailable), matches `gen` and active admission against
`apps/api/src/curie_api/models.py::HostedConnectorRegistration` (returning 401 so
`packages/connector-auth/src/curie_connector_auth/state.py::ConnectorStateClient`
can self-refresh once), and charges a per-registration Valkey rate limit (default
120 requests per 60 seconds; 429 with `Retry-After`, or 503 if Valkey is
unavailable).

Connector state rows live in
`apps/api/src/curie_api/models.py::WorkflowStateEntry` at
`binding_scope = "@connector:<registration_id>"` and
`namespace = "connector:<connector_name>"`. A `state.connector` caller may access
only its own `connector:<name>` namespace and is refused with 403 on other
namespaces, binding-scoped paths, namespace listings, and `_rules`. Agent
sandboxes (`state` and `state.app`) are refused with 403 on every `connector:*`
namespace both server-side and in
`runner/src/curie_runner/state.py::_validate_namespace`. Any pre-upgrade
`connector:*` row outside `@connector:%` is quarantined: refused with 403 on all
binding-scoped routes for every caller (including platform), excluded from
`apps/api/src/curie_api/routers/state.py::list_namespaces` and
`apps/api/src/curie_api/routers/state.py::list_namespaces_for_binding`, and
excluded from the 256-namespace count cap in
`apps/api/src/curie_api/routers/state.py::enforce_caps`. Connector namespaces use
a configurable 16 MiB per-namespace cap (keeping the 64 KiB per-value cap), skip
the 256-namespace count cap, serialize writes with a per-connector-namespace
transaction advisory lock, and remain inspectable and purgeable via the platform
key even after connector admission is withdrawn.

The worker-side route store is separate. `AffinityStore` at
`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore` records the
`thread_key -> sandbox route` binding, and its methods are the closest thing to a
route-state contract:

- `get(thread_key) -> RouteRecord | None` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.get`)
- `put_if_absent(thread_key, record, ttl_seconds) -> bool`: atomic acquire (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.put_if_absent`, `SET ... nx=True`)
- `replace(thread_key, record, ttl_seconds) -> None` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.replace`)
- `replace_if_generation(...) -> bool`: the CAS primitive, replacing a route only while its claim and generation match (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.replace_if_generation`)
- `touch(thread_key, ttl_seconds) -> bool` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.touch`)
- `touch_if_live_claim(thread_key, claim_name, ttl_seconds) -> bool`: extend the TTL only while the route still names that claim; the substrate calls it in production (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.touch_if_live_claim`)
- `delete_if_claim(thread_key, claim_name) -> bool` — guarded delete via a Lua script (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.delete_if_claim`, script at `apps/worker/src/curie_worker/sandbox/affinity.py::_DELETE_IF_CLAIM`)
- `pressure_get(thread_key) -> RouteRecord | None` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.pressure_get`)
- `pressure_candidates(...) -> PressureScanResult` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.pressure_candidates`)
- `detach_if_unchanged(...) -> bool`: atomically detach an exact idle route while its victim lock is owned (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.detach_if_unchanged`)
- `live_claim_names(...) -> set[str]` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.live_claim_names`)
- `route_inventory(...) -> dict[RouteState, set[str]]` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.route_inventory`)
- `mark_suspended(thread_key, history_ref, ttl_seconds) -> RouteRecord` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.mark_suspended`)

`AffinityStore.executor_routes(scan_count=500) -> dict[str, RouteRecord]`
(`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore.executor_routes`)
also inventories unexpired `action-exec:<id>` routes for executor recovery,
excluding ordinary turn routes.

The stored value is a `RouteRecord` (`apps/worker/src/curie_worker/sandbox/types.py::RouteRecord`) JSON-serialized. This is route affinity, not general workflow state.

The same concrete store also retains `(agent, credential id)` by claim name for up to
24 hours through `AffinityStore.remember_claim_credential`, looks it up through
`AffinityStore.claim_credential`, removes it through `AffinityStore.forget_claim_credential`,
and scans retained records through `AffinityStore.iter_claim_credentials`
(`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore`). These are ids,
not bearer tokens. `SandboxSubstrate._report_boot_credential` reports the release
before claim deletion and removes the retained record only after the API accepts it.
A failed or unwired report remains for reaping to retry after confirming the claim is
gone (`apps/worker/src/curie_worker/sandbox/substrate.py::SandboxSubstrate._retry_unreported_credentials`).
Its TTL backstops those pending reports; it is not proof that the API recorded a release.

## Implementations today

One general store (the API state router over Postgres JSONB) plus one narrow concrete
route store: `AffinityStore` (`apps/worker/src/curie_worker/sandbox/affinity.py::AffinityStore`), bound directly to `redis.Redis` and to the sandbox-routing use case. Neither is abstracted behind a typed workflow-state port yet.

## Known leakage

The placement constraint the future in-process port must honor is already visible in two
shapes. First, it is stateless-first: per ADR-0003 a suspend/resume is a cold pod restart
(the live process never survives), so resume rehydrates from a caller-supplied `history_ref`
injected as `CURIE_HISTORY_REF` rather than assuming any in-process or cache warmth
(`apps/worker/src/curie_worker/sandbox/substrate.py::SandboxSubstrate.resume`). Second,
the route store uses Valkey TTL expiry as its baseline garbage collection: an idle route
record expires, and the reaper protocol depends on that automatic expiry. Under quota
pressure, `pressure_candidates` and `detach_if_unchanged` supplement TTL expiry by actively
detaching an unchanged idle route while its victim lock is owned. A durable
(non-TTL) backend for a future workflow-state port would have to add its own sweeper to
reclaim abandoned state, because it cannot inherit Valkey's expiry-as-GC for free.

The store's own seam already leaks in-process on the API side. The HTTP state API is
not the only reader and writer of `apps/api/src/curie_api/models.py::WorkflowStateEntry`:
the memory router queries and mutates that table directly through the ORM in the same
process, rather than calling its own state routes. `list_memory`, `create_memory`,
and `edit_memory`
(`apps/api/src/curie_api/routers/memory.py::list_memory`,
`apps/api/src/curie_api/routers/memory.py::create_memory`,
`apps/api/src/curie_api/routers/memory.py::edit_memory`) and
`apps/api/src/curie_api/routers/memory.py::delete_memory` all `select(WorkflowStateEntry)`
against the `memory` namespace, and the router imports the state module's public
`apps/api/src/curie_api/routers/state.py::enforce_caps` to reuse the size caps rather
than inheriting them from a route. That import is deliberate (the state module documents
it as the reason `RESERVED_NAMESPACES` is a literal there and not an import back from
`routers.memory`), but the consequence for this seam is concrete: a second state backend
placed behind the HTTP state API would not cover these calls, and the memory surface would
keep reading the Postgres table the first backend owned. Anything the API-side seam gains
by being HTTP (auth scope, reserved-namespace guard, size caps at the boundary) is
re-implemented or bypassed on this path. The memory seam's own file covers the same
bypass from the memory side.

The guidance endpoints are another direct ORM path through the same router:
`get_memory_guidance`, `put_memory_guidance` and `delete_memory_guidance`
(`apps/api/src/curie_api/routers/memory.py`) read or mutate the shared
`memory/guidance` row without calling the state API. PUT borrows `enforce_caps`,
but neither PUT nor DELETE calls `state_mutation.record`. A replacement state
backend must cover these paths as well as the legacy log operations.

Transcript rows are also deleted in-process. Work-item terminal transitions
(`apps/api/src/curie_api/workitems/lifecycle.py`) call
`apps/api/src/curie_api/transcripts.py::expire_for_work_item`, and the attachment
ledger's `apps/api/src/curie_api/thread_attachments.py::_settle` deletes an expired
`ThreadTranscript` row before an append; neither leaves a mutation record. A
replacement backend must cover them too.

## Cross-links

- **Epic(s):** #23 — full workflow state store API spec (get / put-CAS / list / delete / append); the store shipped as the API state router via #248, and the extracted in-process port lands under this epic
- **Vision doc:** [architecture-vision.md](../../architecture-vision.md) — not one of the six graded jobs
- **ADR(s):** [ADR-0003](../../adr/0003-stateless-first-rehydrate-on-resume.md) — stateless-first sessions; rehydrate on resume; no cross-hibernation cache assumption; [ADR-0311](../../adr/0311-hosted-connectors-durable-state-namespace.md) (hosted connector durable state namespace and state.connector scope)
