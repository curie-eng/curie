# 311. Hosted connectors store durable state in a connector-scoped platform namespace

Date: 2026-12-17

Status: Accepted

The maintainer explicitly approved acceptance on 2026-12-17 under
[ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md)
alongside implementation in the paths named under Realizing code below.

Amends [ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md)
("Hosted peer exchange") so a hosted connector's existing registered peer
bearer credential may also obtain short-lived `state.connector` tokens scoped
strictly to its own state namespace over verified HTTPS.

## Context

Hosted connectors that need durable business state, such as a grant-ledger
connector maintaining an audit ledger and active grants or an SLA-tracking
connector maintaining ticket timers and operator overrides, have had to mount
per-connector volumes backed by local SQLite databases or JSONL files. Local
storage pins connector deployments to a single replica and forces every
connector to build its own backup, recovery, and file-locking logic.

Curie already operates a durable Postgres JSONB compare-and-set key/value state
store in `apps/api/src/curie_api/routers/state.py`, backed by
`curie.workflow_state_entries`
([ADR 0003](0003-stateless-first-rehydrate-on-resume.md),
[ADR 0033](0033-scoped-sandbox-state-token.md),
[ADR 0073](0073-agentos-state-mcp-server-and-state-boot-env.md)). Hosted
connectors have had no authenticated, isolated path to reach that store without
holding the platform key or sharing mutable namespaces with agent sandboxes.

## Decision

Open the existing Postgres JSONB workflow state store to hosted connectors
under a dedicated, connector-scoped namespace and narrow token scope, without
adding a new datastore, storage engine, or credential type.

### 1. Identity, token format, minting, rotation, and revocation

1. **Identity and token format.** Reuse `HostedConnectorRegistration` (the
   immutable UUID allocated per `(agent_id, connector)` under
   [ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md)) and
   `curie_internal.sandbox_token` (`sbx.<payload>.<hmac>` HMAC-SHA256 tokens
   from [ADR 0033](0033-scoped-sandbox-state-token.md)) with a narrow scope
   `state.connector`. Every `state.connector` token carries seven required
   claims:

| Claim | Value |
| --- | --- |
| `agent` | Canonical agent UUID |
| `scope` | Literal `"state.connector"` |
| `exp` | Integer Unix expiry timestamp in seconds |
| `connector` | Connector name matching `^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$` |
| `reg` | Canonical `HostedConnectorRegistration.id` UUID |
| `gen` | Strict positive decimal integer string (`^[1-9][0-9]*$`) matching `HostedConnectorRegistration.state_token_generation` |
| `cred` | 32-hex random credential ID for single-token revocation |

   Tokens ride `X-API-Key` on `/agents/{agent_id}/state/...` and are rejected
   by `require_api_key` on every other router.

2. **Expand-only schema migration and withdrawal trigger.** Migration
   `0217_hosted_connector_state_token_generation.py` (following
   [ADR 0142](0142-database-compatibility-windows-and-a-single-upgrade-phase.md),
   with `SET LOCAL lock_timeout = '15000ms'`) adds
   `state_token_generation INTEGER NOT NULL DEFAULT 1` with
   `CHECK (state_token_generation >= 1)` to
   `curie.hosted_connector_registrations`. It also installs a `BEFORE UPDATE`
   row trigger that normalizes JSON `'null'::jsonb` in `NEW.admitted_agents` to
   SQL `NULL` and increments
   `NEW.state_token_generation = OLD.state_token_generation + 1` whenever
   `OLD.admitted_agents` transitions from non-null to SQL `NULL`. Application
   code does not separately bump the generation on withdrawal. This guarantees
   that `forget_hosted_state`, `set_connector_proof_config`, and N-1 API
   replicas running during rolling upgrades or rollbacks all invalidate
   existing connector state tokens atomically with exactly one increment.

3. **Administrative mint and revoke.** Reusing existing connector secret
   delivery machinery
   ([ADR 0086](0086-bundles-declare-connectors-the-platform-hosts-them.md),
   [ADR 0094](0094-a-bundle-carries-its-own-sealed-connector-keys.md),
   [ADR 0141](0141-admission-pins-jobs-a-connector-token-may-create.md),
   [ADR 0158](0158-a-custom-connector-is-a-bundle-built-http-mcp-server-that-holds-its-own-credential.md)):
   1. `POST /agents/{agent_id}/connectors/{connector}/state-token`
      authenticates a tenant-scoped administrator (returning 404 across
      tenants), accepts `ttl_s` between 60 seconds and 30 days (default 24
      hours / 86400 seconds), locks the registration row with
      `SELECT ... FOR UPDATE` and `populate_existing=True`, requires the
      registration to exist (404) and have active hosted admission
      (`admitted_agents is not None`, else 409), signs
      `gen=str(row.state_token_generation)`, and returns the token with
      `Cache-Control: no-store`. Operators deliver administratively minted
      tokens through existing connector Secret paths (`SecretRef`,
      `secret_files`, or `sealed_secrets`).
   2. `POST /agents/{agent_id}/connectors/{connector}/state-token/revoke`
      accepts either `{"credential_id": "<32-hex>"}` (single-token revocation,
      recording the credential ID in Valkey for the 30-day maximum token TTL)
      or `{"all": true}` (bulk revocation via one atomic SQL
      `UPDATE curie.hosted_connector_registrations SET state_token_generation = state_token_generation + 1 WHERE agent_id = :agent_id AND connector = :connector RETURNING state_token_generation`).

4. **Registered-connector self-refresh (amending ADR 0297).**
   `POST /v1/connector-proofs/state-token` accepts requests over verified HTTPS
   authenticated via `Authorization: Bearer` using the connector's existing
   registered opaque peer bearer credential
   (`HostedConnectorRegistration.peer_credential_sha256`, mounted at
   `CURIE_CONNECTOR_PEER_CREDENTIAL_FILE` and already admitted by
   `charts/curie/templates/runner-resources-admission.yaml` with no admission
   policy changes). After authenticating the caller, the API locks the
   registration row with `SELECT ... FOR UPDATE` and `populate_existing=True`,
   re-verifies the peer credential digest (401 on mismatch), proof requirement,
   and active hosted admission (`admitted_agents is not None`, else 403
   `binding_mismatch`) under the row lock, and mints a short-lived 1-hour
   (3600-second) `state.connector` token bound to that registration's current
   `state_token_generation` with `Cache-Control: no-store`. Rotating the peer
   credential (`PUT /agents/{agent_id}/connectors/{connector}/peer-credential`)
   followed by `revoke {"all": true}` immediately cuts off both active tokens
   and future self-refresh. Mint, self-refresh, peer-credential rotation, bulk
   revoke, and withdrawal lock only the single `hosted_connector_registrations`
   row, never acquire the state-namespace advisory lock, and perform no network
   I/O while holding the row lock.

5. **Verification order and revocation consistency.** `require_state_access`
   evaluates a `state.connector` token in fixed order:
   1. Verify HMAC signature, `agent` match against path `{agent_id}`,
      `scope="state.connector"`, and `exp` (401 on failure).
   2. Strictly validate `connector`, `reg` (UUID), `gen` (positive decimal
      integer string), and `cred` (32-hex) with no fallback to unscoped access
      (401 on failure).
   3. Check single-`cred` release in Valkey via `_check_credential_current`
      (403 on release; fail closed with 503 if Valkey is unavailable).
   4. Perform an unlocked lookup of `HostedConnectorRegistration` by `reg`,
      requiring `row.agent_id == agent_id`, `row.connector == connector`,
      `row.admitted_agents is not None`, and
      `row.state_token_generation == gen`. Any mismatch or withdrawn admission
      returns 401 so a connector holding a valid peer credential immediately
      self-refreshes onto the new generation via bounded single-retry instead
      of staying stuck until expiry.
   5. Charge the per-registration Valkey rate limit (429 with `Retry-After` and
      `Cache-Control: no-store` when exhausted; fail closed with 503 if Valkey
      is unavailable).

   Reading the registration row unlocked avoids a shared-lock contention
   hotspot on every state read. Revocation takes effect for every request whose
   auth check starts after the revoking transaction commits, leaving at most
   one already-authenticated in-flight request window.

### 2. Namespace isolation and legacy quarantine

1. **Collision-free storage partition.** Each hosted connector's sole namespace
   is `connector:<connector_name>`, stored in `curie.workflow_state_entries`
   under `binding_scope = "@connector:<registration_id>"`. Channel kinds match
   `^[a-z0-9]+(?:[-_][a-z0-9]+)*$`, so no channel binding scope can start with
   `@`, and shared agent state uses `binding_scope IS NULL`. Pre-upgrade API
   replicas cannot reach `@connector:*` rows because `_binding_scope` returns
   404 for unknown bindings.

2. **Connector reach rules.** A `state.connector` caller may read, write, list,
   append, and delete only inside its own `connector:<name>` namespace at
   `@connector:<registration_id>`. Cross-namespace requests (including
   `connector:<other>`, `memory`, `transcript`, `_rules`, and `default`), any
   `/bindings/{kind}/{address}/...` route, `GET /agents/{agent_id}/state`
   namespace listing, and `_rules` (`GET` and `POST`,
   [ADR 0287](0287-learned-rules-are-a-memory-kind-that-applies-only-after-a-person-accepts-it.md))
   all return 403. Cross-agent calls return 401 on state routes and 403 on
   `_rules`. Non-state routers reject `state.connector` tokens.

3. **Sandbox exclusion.** Agent sandboxes (`state` and `state.app` scopes,
   [ADR 0033](0033-scoped-sandbox-state-token.md),
   [ADR 0073](0073-agentos-state-mcp-server-and-state-boot-env.md),
   [ADR 0188](0188-the-sandbox-memory-credential-is-scoped-to-its-own-channel.md))
   are refused with 403 server-side on every `connector:*` namespace, refused
   client-side in `runner/src/curie_runner/state.py`, and cannot see
   `connector:*` entries in namespace listings.

4. **Platform-key operator access.** The platform key retains full access to
   `connector:<name>` for operator inspection, migration seeding, and cleanup.
   Platform CRUD on `/agents/{agent_id}/state/connector:{name}` and
   `/agents/{agent_id}/state/connector:{name}/{key}` resolves
   `HostedConnectorRegistration` by `(agent_id, name)` regardless of
   `admitted_agents` (returning 404 only when no registration row exists), so
   state belonging to a withdrawn connector remains inspectable and purgeable.
   `GET /agents/{agent_id}/state` for a platform caller queries
   `binding_scope IS NULL` (excluding `connector:*`) and adds connector
   summaries by joining `HostedConnectorRegistration` directly on
   `(binding_scope = '@connector:' || reg.id, namespace = 'connector:' || reg.connector)`
   rather than matching with `LIKE`, so reported counts match platform CRUD
   1-to-1.

5. **Legacy quarantine and mixed-version rollout.** Any pre-upgrade rows with
   `namespace LIKE 'connector:%'` stored at `binding_scope IS NULL` or a
   channel binding scope are physically disjoint from
   `@connector:<registration_id>` and are never silently transferred into
   connector ownership. They are refused with 403 on every
   `/bindings/{kind}/{address}/...` route for all callers (including the
   platform key), excluded from `list_namespaces` and
   `list_namespaces_for_binding`, and excluded from the agent's 256-namespace
   cap. Reusing the existing state path avoids introducing temporary
   compatibility routes or OpenAPI surface for rows that should not exist.

   Roll out upgrades in order: upgrade API replicas first, then runners, then
   connectors. Because older API replicas may still write `connector:*` at
   `NULL` or binding scope while the rollout is in progress, operators run the
   following read-only detection query after the API rollout completes, and
   purge any quarantined legacy rows once verified:

```sql
-- Detect quarantined pre-upgrade connector:* rows outside @connector:<reg_id>
SELECT agent_id, binding_scope, namespace, key
FROM curie.workflow_state_entries
WHERE namespace LIKE 'connector:%'
  AND (binding_scope IS NULL OR binding_scope NOT LIKE '@connector:%');

-- Purge confirmed quarantined rows after inspection
DELETE FROM curie.workflow_state_entries
WHERE namespace LIKE 'connector:%'
  AND (binding_scope IS NULL OR binding_scope NOT LIKE '@connector:%');
```

### 3. Operations, multi-replica concurrency, and key grammar

1. **Operations.** Connector namespaces expose the same five state verbs: `get`,
   `put` (with optional `expected_version` compare-and-set), `list`, `delete`
   (with optional `expected_version` compare-and-delete), and `append`
   (creating or extending a JSON array).

2. **Per-connector-namespace serialization.** At the start of `_put_state` and
   `_append_state` for a connector namespace, the API acquires a dedicated
   Postgres transaction advisory lock (`_CONNECTOR_NS_LOCK_CLASS = 311`, keyed
   by deterministic `blake2b(f"{agent_id}:{scope}:{namespace}")` truncated to
   signed int4) before calling `enforce_caps` and `_get_entry_locked`. This
   serializes simultaneous first appends on an absent key (preventing
   unique-constraint 500 errors), concurrent distinct-key writes racing the
   16 MiB namespace cap, and concurrent CAS puts. Lock ordering is strictly
   one-way (`311 -> row lock -> commit`), so no deadlock cycle exists.
   Connector namespaces skip lock class `933` and the 256-namespace count cap.

3. **Single-segment key grammar.** Keys are single URL path segments. Forward
   slashes (`/`) are forbidden because Uvicorn decodes `%2F` before Starlette
   routing, splitting slash-bearing keys across path segments.
   `ConnectorStateClient` rejects empty keys or keys containing `/` with
   `ValueError`. Connectors should structure hierarchical keys with `:`, `.`,
   or `-` (for example `grant:abc-123`, `events:2026-12`, or `index:expiring`).
   Other reserved URL characters (`?`, `#`, `%`, spaces) are percent-encoded
   with `quote(key, safe="")`.

### 4. Size limits, rate limits, and retention

| Limit or policy | Value | Setting / enforcement |
| --- | --- | --- |
| Per-value cap | 64 KiB | `state_max_value_bytes` (HTTP 413 on breach) |
| Per-connector namespace cap | 16 MiB | `state_connector_max_namespace_bytes` (configurable; agent namespaces remain 1 MiB; HTTP 413 on breach) |
| Per-connector rate limit | 120 requests per 60 seconds per registration UUID | `state_connector_rate_limit`, `state_connector_rate_window_seconds` in Valkey (HTTP 429 with `Retry-After` and `Cache-Control: no-store`; HTTP 503 if Valkey unavailable) |
| Retention | No automatic platform TTL eviction | Connector owns domain deletion and rolling log rotation; removing a connector revokes access while preserving rows across rollbacks; deleting an agent cascades registrations and state rows |

### 5. Connector SDK usage

`curie-connector-auth` (`packages/connector-auth`) provides
`ConnectorStateClient` with zero new dependencies (Python stdlib `http.client`,
`ssl`, and `urllib.parse`), along with `StateEntry`, `StateError`,
`StateConflictError`, `StateAuthError`, `StateCapacityError`, and
`StateRateLimitError(retry_after)`.

`ConnectorStateClient.from_env()` reads:

1. `CURIE_CONNECTOR_STATE_URL`: full base URL for the connector's namespace
   (for example `https://api.example.com/agents/<agent-id>/state/connector:acme-ledger`).
2. Static or mounted token mode: `CURIE_CONNECTOR_STATE_TOKEN` or
   `CURIE_CONNECTOR_STATE_TOKEN_FILE`.
3. Self-refresh mode: `CURIE_CONNECTOR_PEER_CREDENTIAL_FILE`,
   `CURIE_CONNECTOR_STATE_TOKEN_URL` (pointing at
   `/v1/connector-proofs/state-token`), and optional
   `CURIE_CONNECTOR_PROOF_CA_FILE`.

On HTTP 401, the client performs at most one token reload (from
`CURIE_CONNECTOR_STATE_TOKEN_FILE`) or peer-credential self-refresh and retries
the request once. A second 401 or a refresh error raises `StateAuthError`
without echoing any credential material.

```python
from curie_connector_auth import ConnectorStateClient, StateConflictError

client = ConnectorStateClient.from_env()

# Seed a new record once (expected_version omitted = unconditional create/write)
client.put("grant:g-1042", {"status": "pending"})

# Compare-and-set update of an existing record with bounded retry
for _ in range(5):
    current = client.get("grant:g-1042")
    if current is None:
        raise RuntimeError("expected pre-seeded grant:g-1042 entry")
    record = {"status": "active", "expires_at": "2026-12-18T12:00:00Z"}
    try:
        updated = client.put("grant:g-1042", record, expected_version=current.version)
        break
    except StateConflictError:
        continue
else:
    raise RuntimeError("CAS retry budget exhausted for grant:g-1042")

# Append-only time-bucketed audit log, list, and compare-and-delete
client.append("events:2026-12", {"event": "granted", "grant_id": "g-1042"})
active_entries = client.list()
client.delete("grant:g-1042", expected_version=updated.version)
```

## Migrating an existing local store

Migrating individual adopting hosted connectors from local volumes to
`ConnectorStateClient` happens in follow-up work outside this change. Adopting
connectors generally fall into two storage patterns:

1. **Grant-ledger pattern (replacing local SQLite on a single-replica volume,
   such as `acme-ledger`).**
   1. Store each active grant at `grant:<id>` and update status transitions
      with `put(..., expected_version=...)` CAS retries, raising or backing off
      when retries are exhausted rather than recording success.
   2. Track upcoming expirations either in a CAS-maintained `index:expiring`
      key mapping `grant_id -> expires_at` or, for small active sets, by
      scanning `list()` for `grant:*` keys.
   3. Coordinate background expiry sweepers across multiple replicas with a
      pre-seeded CAS lease key (`lease:expiry-sweeper` storing
      `{"owner": "<pod-id>", "expires_at": <unix-ts>}`). Pre-seed the lease
      key during offline cutover (before scaling to `replicas > 1`) so replicas
      never race on an absent key with `expected_version=None` (which performs
      an unconditional write rather than a create-if-absent guard). Each
      replica reads the existing lease, checks whether `expires_at` has passed,
      and claims it with `put(..., expected_version=current.version)` before
      sweeping, skipping the sweep if the CAS update conflicts or retries are
      exhausted.
   4. Write append-only audit records into time-bucketed keys
      (`events:YYYY-MM`) or fixed sequence shards (`events:0001`), rotating to
      a new shard before a key approaches the 64 KiB per-value cap.

2. **SLA-ledger and overrides pattern (replacing local JSONL files, such as
   `acme-triage`).**
   1. Store per-ticket SLA timers at `sla:<ticket-id>` with CAS updates so
      concurrent webhook or polling workers do not clobber each other.
   2. Store operator overrides at `override:<id>` (or a single CAS-guarded
      `overrides` key when the table is small) with `expected_version` checks.
   3. Append immutable event records into time-bucketed keys rotated under the
      64 KiB value limit.

3. **Cutover procedure.**
   1. Upgrade the platform API (applying migration `0217`) and verify the
      hosted connector registration exists.
   2. Pause writes to the connector or take a consistent snapshot of its local
      volume.
   3. Run an offline import script authenticated with the platform key or an
      administratively minted `state.connector` token to seed
      `connector:<name>`.
   4. Verify key counts, record counts, and content checksums between the
      snapshot and `connector:<name>`.
   5. Deploy the connector configured for `ConnectorStateClient` while keeping
      the prior volume snapshot read-only during burn-in.
   6. Remove the persistent volume mount and scale the connector deployment to
      `replicas > 1`.

## Consequences

1. Hosted connectors can store durable business state across restarts and
   horizontal scaling (`replicas > 1`) without per-connector persistent volumes
   or a second database engine.
2. Connector state is strictly isolated from agent sandboxes and from sibling
   connectors, while operators retain platform-key inspection and cleanup even
   after a connector is withdrawn.
3. Connector state requests depend on Valkey for both single-credential
   revocation and per-registration rate limiting, failing closed with HTTP 503
   when Valkey is unreachable.
4. The 64 KiB per-value cap, 16 MiB per-namespace cap, single-segment key
   grammar, and absence of secondary indexes require connectors to shard large
   append logs and maintain small explicit indexes or leases in JSON.
5. Reading `HostedConnectorRegistration` unlocked during state authentication
   avoids database lock contention on the hot path: every revocation or
   admission withdrawal takes effect for all requests whose authentication
   check begins after the revoking transaction commits, while concurrent
   requests whose check already completed before commit may finish.

## Alternatives considered

1. **Local persistent volumes or ReadWriteMany shared filesystems (such as
   EFS).** Rejected. ReadWriteOnce volumes pin connectors to a single replica
   and complicate rolling updates; ReadWriteMany filesystems still leave
   connectors responsible for distributed locking, SQLite corruption hazards,
   and separate backup pipelines.
2. **Dedicated per-connector Postgres schemas and database credentials.**
   Rejected. Provisioning roles, credentials, migrations, and network egress to
   Postgres for every connector widens the credential and blast-radius surface
   far beyond a scoped HTTP key/value store.
3. **Reusing the `caller-proxy` Ed25519 key inside the connector server.**
   Rejected. Under [ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md),
   the proxy key belongs exclusively to the platform-managed caller-proxy
   container; exposing it to connector implementation code would let the
   connector forge proxy-authenticated proof exchanges.
4. **Accepting the opaque peer bearer credential directly on the state
   router.** Rejected. Keeping state authentication on short-lived `sbx.`
   tokens bound to `state.connector`, `reg`, `gen`, and `cred` reuses the
   existing state auth pipeline, bounds leaked-token lifetime, supports
   per-token revocation, and keeps long-lived peer credentials confined to
   verified HTTPS exchange endpoints.
5. **Valkey-only revocation floor without a Postgres generation column.**
   Rejected. A Valkey restart or eviction would silently revive bulk-revoked
   tokens or tokens belonging to a withdrawn connector. Persisting
   `state_token_generation` on `HostedConnectorRegistration` with a database
   trigger makes bulk revocation and withdrawal durable across restarts and
   N-1 replicas.
6. **Exposing a distinct HTTP path for quarantined legacy `connector:*`
   rows.** Rejected. Adding a temporary route widens OpenAPI, telemetry, and
   authorization surfaces for pre-upgrade rows that should not exist; direct
   SQL inspection and purge after rollout is simpler and leaves no legacy path
   behind.

## Realizing code

1. `apps/api/alembic/versions/0217_hosted_connector_state_token_generation.py`
   adds `state_token_generation` and the withdrawal trigger on
   `curie.hosted_connector_registrations`.
2. `apps/api/src/curie_api/models.py` maps `state_token_generation` on
   `HostedConnectorRegistration`.
3. `apps/api/src/curie_api/config.py` defines
   `state_connector_max_namespace_bytes`, `state_connector_rate_limit`, and
   `state_connector_rate_window_seconds`.
4. `apps/api/src/curie_api/crud/hosted_connectors.py` implements locked
   registration reads, atomic generation increments, and SQL `NULL` withdrawal
   handling.
5. `apps/api/src/curie_api/routers/state.py` implements `state.connector`
   authentication, `@connector:<reg_id>` namespace isolation, legacy
   `connector:*` quarantine, connector-namespace advisory lock class `311`, and
   connector size and rate limits.
6. `apps/api/src/curie_api/routers/agents.py` implements administrative state
   token mint and revoke routes.
7. `apps/api/src/curie_api/routers/connector_proofs.py` implements
   `POST /v1/connector-proofs/state-token` peer-credential self-refresh.
8. `apps/api/src/curie_api/schemas/connectors.py` defines request and response
   schemas for connector state token minting and revocation.
9. `packages/connector-auth/src/curie_connector_auth/state.py` implements
   `ConnectorStateClient` and its typed state errors.
10. `runner/src/curie_runner/state.py` refuses `connector:*` namespaces
    client-side in sandbox state tools.
