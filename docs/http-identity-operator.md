# Adopt an external HTTP identity authority

An operator uses the platform API key to administer an authority and the
`invocation` or `approver` role of an agent. Console sessions, worker tokens,
channel tokens and directory ingestion credentials do not grant this authority.
The Rust CLI exposes these operations through `cluster identity-authority` and
`cluster role-filter`. Both accept the ordinary cluster connection flags,
`--api-url`, `--api-key`, `--dry-run` and global `--json`.

## Prepare the provider and runtime

The external identity provider must serve the existing
[HTTP identity lookup contract](../apps/api/src/curie_api/schemas/http_identity.py)
over HTTPS. Its response must echo the request scope and authority version,
report a verified human identity, and return complete, fresh group observations
with the required lag evidence. An unverified group claim in a turn body grants
nothing. A nonmember receives the fixed `caller_not_allowed` refusal.

Provision the bearer through the protected API runtime file, outside a bundle
or request body. `CURIE_HTTP_IDENTITY_DIR` selects a directory containing
`api-runtime.json`. Its `providers` entries each contain a complete
`configuration` and a `bearer`. A configuration contains `schema_version: 1`,
`tenant_id`, `version`, and the `selection` object shown below. The
`credential_ref` identifies that protected registration by ID and generation;
the registry also binds it to the tenant, issuer and exact lookup URL. The
operator API accepts only this reference, never a literal bearer.

The runtime document includes `receivers`, `context_keys`, and `signing_key`.
Use an empty `receivers` array when configuring only `email_receivers` or
`source_authenticators`. Use the
[initializer](../apps/api/src/curie_api/identity/http_initializer.py) and
[receiver registration models](../apps/api/src/curie_api/identity/http_invocation.py)
for the exact document shapes. Protect the directory and files using the
[operator file rules](../packages/curie-internal/src/curie_internal/operator_file.py).
The API reads the document once at startup. Replace the process after changing
it. For a private CA, put `provider-ca.pem` beside it; TLS hostname checks remain
mandatory. `CURIE_HTTP_IDENTITY_ADMISSION_WAIT_SECONDS` defaults to 3. It is how
long one lookup waits for a free concurrency slot before its exchange starts.
The client still allows two lookups at a time, and each exchange keeps its own
two second budget. The wait is also capped by the caller's remaining capacity
budget. If that bound is exceeded, the API refuses the turn before enqueue
with `identity_admission_unavailable`. A lookup that starts and then fails, and
a real caller denial, keep their existing results. The chart mounts an operator supplied Secret through
`api.httpIdentity.existingSecret`; enable `api.httpIdentity.providerCaBundle`
when providing the private CA. Slack receivers also need the matching protected
dispatcher registration through `dispatcher.httpIdentity.existingSecret`.

Register the credential before adoption. Adoption, replacement and their dry
runs refuse an unregistered reference with `provider_credential_unavailable`
before committing any authority change. Registrations must match the tenant,
issuer and exact lookup URL as well as the credential ID and generation.
This workflow requires configuration files and operator API calls, not custom
application code.

A provider that maps Slack senders by email does not need its own Slack token.
When Slack tokens live only in the channel gateway, set
`channelGateway.identityLookup.existingSecret` (and `tokenKey`, default
`token`) to a Secret holding a dedicated identity caller credential. Give the
provider that same value as `CURIE_CHANNEL_GATEWAY_IDENTITY_TOKEN`, with
`CURIE_CHANNEL_GATEWAY_URL` and `CURIE_CHANNEL_GATEWAY_CA_FILE` for the
gateway. The provider then asks the gateway for the sender's email with the
lookup request's `native_id` and namespace `key`, through the
[gateway user email lookup](../packages/channel-gateway/README.md#slack-user-email-lookup-for-identity-providers).
An unknown user should be answered `unresolved`; a gateway error or timeout
`unavailable`. To keep `users:read.email` off every agent's Slack app, add a
`channelGateway.lookupIdentities` entry of kind `slack` for a dedicated
bot-token-only app, and set the provider's
`CURIE_CHANNEL_GATEWAY_SLACK_IDENTITY` to that entry's name. The [chart installation reference](../charts/curie/README.md#http-identity-operator-files)
describes the protected files and activation wiring.

## Register an external channel source

This extension is proposed in
[Draft ADR 0305](adr/0305-operator-installed-http-source-proof-verifiers.md).

For Helm deployments, derive an image from the Curie API image for the selected
release. At image build time, install the verifier wheel and its pinned
dependencies into `/app/.venv` using a build stage with a Python package installer.
For example, run `uv pip install --python /app/.venv/bin/python /wheels/acme_source-1.0.0-py3-none-any.whl`
with the wheel and installer available in the build stage. Retain the base
image's runtime user and startup command. Push the derived image and configure
`api.image.repository` and `api.image.digest` to select it. Mount the protected
runtime file with `api.httpIdentity.existingSecret`. Rebuild the derived image
for each API upgrade and deploy it with matching worker code. The worker needs
its normal internal API URL and worker credential to classify external bindings
and recheck current authority.

Add a `source_authenticators` entry to `api-runtime.json`. Each
[registration](../apps/api/src/curie_api/identity/source_authenticator.py)
names one binding UUID and its channel kind, the API's configured identity
scope, a represented issuer, a receiver UUID and generation, and the verifier
name in `authenticator`. The API loads the uniquely named async function
from the `curie.channel_source_authenticator.v1` Python entry point group at
startup. An installed verifier is trusted API code. Rotate its receiver
generation when its trust or proof format changes.

Submit an existing binding scoped channel credential in `X-API-Key` and the
verifier's opaque proof in `X-Curie-Receiver-Proof`. The verifier authenticates
the source and returns a `SourceAttestationV1` for the registration and
binding generations, SHA-256 of the exact submitted body, delivery ID and
stable issuer and subject. It returns `None` for an invalid proof. The
attestation may also carry `expected_identity`, an issuer and subject pair for
the directory identity the source expects the lookup to resolve. The pair is
inside the verified attestation, so the verifier signature covers it. When it
is present, Curie compares it with the resolved identity after lookup and
before enqueue, and refuses `identity_mismatch` when they differ or the lookup
resolves no identity. The refusal names no identity values. When the field is
absent, admission is unchanged.

A web Ask page submits on the built-in email receiver. `POST /channels/turns`
with kind `email` verifies an
[EmailReceiverProofV1](../packages/curie-internal/src/curie_internal/identity_context.py).
That proof may include the same `expected_identity` pair, inside the signed
`curie-email-receiver-v1` payload. The comparison, the `identity_mismatch`
refusal, and the rule that an absent field keeps today's admission all apply
to that proof. Changing the pair after signing fails verification, so the turn
is not admitted. An external source registration is rejected when its binding,
receiver, or identity scope overlaps a built-in receiver, in
[http_invocation.py](../apps/api/src/curie_api/identity/http_invocation.py).
Approval answering exempts only an email origin, then requires the origin
binding on the Slack registration, in
[http_approval_answer.py](../apps/api/src/curie_api/identity/http_approval_answer.py).
Those checks are why the Ask page uses the email receiver. The optional field
on `SourceAttestationV1` remains the guard for any other external channel kind.

Use the
same stable subject as the turn's `author` and in any binding caller list.
The external HTTP identity authority must resolve that issuer and subject to
the same active human.

Configure an invocation filter for the agent, or use a migrated invocation role
with an explicit caller list on the target binding. A migrated role with
neither restriction refuses. Enqueue and worker revalidation apply the agent's
current invocation role, any retained team restriction, and the target binding's
caller list. A caller list on another binding applies there only. Surface account
selectors match the registered source kind, namespace and subject. Use an issuer
subject or group filter to apply the same identity policy across bindings.

A missing registration, unsupported identity mode, invalid proof or unverifiable
subject refuses HTTP identity admission. A matching external binding can qualify
an agent to opt in to connector requester identity. To register approval ticket
authority for that agent, also configure an approval-capable receiver for one of
its bindings. Approval creation and resume use the existing approval-capable
receiver types.

## Adopt and inspect

Create an adoption request with a fresh UUID `request_id`. An absent authority
starts with expected version and lifecycle generation zero. If replacing a
local directory authority, read its current version and generation first and
use those values. Adoption preserves the issuer and advances both counters.
The directory configuration read exposes its version; an existing local
projection has lifecycle generation zero before its first HTTP adoption.

```json
{
  "request_id": "00000000-0000-4000-8000-000000000010",
  "expected_version": 0,
  "expected_lifecycle_generation": 0,
  "selection": {
    "mode": "http",
    "issuer": "https://identity.example.com",
    "lookup_url": "https://identity.example.com/lookup",
    "credential_ref": {"id": "acme-provider", "generation": 1},
    "max_identity_age_ms": 5000,
    "max_membership_age_ms": 5000,
    "max_clock_skew_ms": 1000
  }
}
```

```bash
curie cluster identity-authority adopt --tenant "$TENANT_ID" --apply authority.json --dry-run --json
curie cluster identity-authority adopt --tenant "$TENANT_ID" --apply authority.json --json
curie cluster identity-authority get --tenant "$TENANT_ID" --json
curie cluster identity-authority list --json
```

The API routes are `PUT /identity/authorities/{tenant_id}` for adoption,
`GET /identity/authorities/{tenant_id}` for the current authority, and
`GET /identity/authorities` for a bounded list. Continue a list with `--after`
and its `next_cursor`. Adopt and replace dry runs authenticate to the API,
resolve the credential reference against its startup registry, and validate the proposed change without
committing it. Their requests use `?dry_run=true` on the mutation route. All dry
runs print the HTTP operation and path without connection credentials or request
contents. An absent or mismatched registration returns
`provider_credential_unavailable`; provision it and restart the API first.

## Restrict a role to issuer groups

Inspect the current role policy before writing. A missing policy has version
zero. If a legacy team policy exists, its version is still the CAS token even
when no role filters have been set.

```bash
curie cluster role-filter list --tenant "$TENANT_ID" --agent "$AGENT_ID" --json
```

Create the filter request:

```json
{
  "request_id": "00000000-0000-4000-8000-000000000011",
  "expected_version": 0,
  "groups": [{"issuer": "https://identity.example.com", "id": "operators"}]
}
```

```bash
curie cluster role-filter set --tenant "$TENANT_ID" --agent "$AGENT_ID" --role invocation --apply groups.json --json
```

`PUT /identity/roles/{tenant_id}/{agent_id}/{role}` replaces that role's filter
with issuer group selectors. This replaces the entire filter, including any
`surface_account` and `issuer_subject` selectors previously present. Any listed
group may match. An active HTTP authority is required, and every group issuer
must equal that authority's issuer. The other role,
legacy caller restrictions, approval route eligibility, and existing migration
state remain in force. `approver` restricts approval resolution for that agent;
it does not independently grant approval permission. These are agent role
filters, not separate per route ACLs.

Drive the actual ingress with two independently authenticated senders. Confirm
that a verified member queues a turn and a nonmember receives
`caller_not_allowed` with no new queued delivery. Repeat after changing provider
membership to establish that current observations control admission.

To remove a filter, write a request containing a new `request_id` and the
current `expected_version`, without `groups`, then run:

```bash
curie cluster role-filter remove --tenant "$TENANT_ID" --agent "$AGENT_ID" --role invocation --apply removal.json --json
```

This calls `DELETE /identity/roles/{tenant_id}/{agent_id}/{role}` and restores
the role's unrestricted filter while preserving its other policy settings.

## Rotate, retire and recover

For rotation, provision the new protected credential generation and restart the
API, then submit the full new selection with the current authority version and
lifecycle generation to `cluster identity-authority replace`. This calls
`POST /identity/authorities/{tenant_id}/replace` and increments both counters.
It preserves the issuer. Sender scopes using the old authority version refuse.

Retirement uses a request with `request_id`, `expected_version`, and
`expected_lifecycle_generation`, without `selection`:

```bash
curie cluster identity-authority retire --tenant "$TENANT_ID" --apply retirement.json --json
```

`POST /identity/authorities/{tenant_id}/retire` increments both counters and
stores a disabled selection. It revokes console sessions for the issuer's
principals and emits
`identity.http_authority_retired` with the revocation count. It retains the
ownership boundary so retirement cannot reopen legacy admission. HTTP identity dependent turns refuse with
`identity_authority_unavailable`. Replacement with a current version can
reactivate the same issuer after its credential is provisioned. Reactivation
applies adoption's revocation of sessions belonging to inactive principals.

Every successful mutation records an `identity.operator_request` audit event
with actor `platform`. Repeating the same request UUID and payload, while its
authority and credential prerequisites still hold, returns its original result
without another mutation or audit event. That result is a
receipt, so use `get` or `list` for current state. Reusing the UUID with different
content is `operator_request_conflict`. A stale version or generation returns
409 with a fixed, nonempty `detail`. Read current state and issue a new request
UUID after resolving the conflict. Validation returns 422 without reflecting
submitted values; missing platform authority returns 401.
