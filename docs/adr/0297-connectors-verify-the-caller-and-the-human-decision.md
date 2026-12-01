# 297. Connectors verify the caller and the human decision

Date: 2026-12-01

Status: Accepted

The maintainer explicitly approved acceptance on 2026-12-01, with implementation following in runs 1 to 6, beginning with `packages/connector-auth` and the connector key router in `apps/api`.

Amends [ADR 0271](0271-per-request-approver-sets-and-separation-of-duties.md) decisions 1, 2, 3, 4, 5 and 7 for proof-required calls. The amendment introduces a provenance-only signer and route binding, seals source and decision facts, preserves the explicit-users resolution path and delivers a signed receipt to the connector.

## Context and scope

The worker already signs caller (`cct`), upload (`ccu`) and execution grant (`ccg`) credentials. The caller proxy checks their closed claim sets and forwards identity headers and a spent grant ID over loopback. The preparing connector's ticket establishes eligibility before the decision. A receiving connector needs independently verifiable evidence of the caller and, for a protected effect, of the person who approved the actual operation.

Use two receiver-facing compact JWS profiles. Extending the existing credentials would break strict readers and expose reusable proxy admission or grant material to the implementation. Separate keysets and token types let a receiver distinguish a workload from a human decision even when issuer, caller and destination match. Remote `url:` and unhosted fallback endpoints are outside this contract and receive neither proof.

## Wire contract

Send one `X-Curie-Workload` HTTP header on each proof-required hosted MCP request or upload POST. In this version `X-Curie-Approval` covers only approved `/mcp` tool calls, and `/upload` carries only the workload token. Headers work for binary uploads and MCP initialization as well as tool calls. Preserve provider Authorization. Reject repeated or comma-joined proof headers. Each JWS has three unpadded base64url segments, UTF-8 JSON objects for header and payload, and a 64-byte Ed25519 signature over the first two segments joined by a period. Reject duplicate or unknown members, invalid types and malformed encodings. All members below are required unless an omission is specified.

| Member | Workload and approval profiles |
| --- | --- |
| Protected `alg`, `typ`, `kid` | Exactly three strings. Algorithm `EdDSA`. Workload type `curie-workload+jwt`, approval type `curie-approval+jwt`. `kid` is the unpadded base64url SHA-256 JWK thumbprint (RFC 7638) of the OKP public key, 43 ASCII characters. Select keys from the expected header's purpose-specific set. |
| `iss`, `tenant_id` | Issuer string `urn:curie:installation:<installation-uuid>`, pinned by receiver configuration. Tenant UUID string. All UUIDs in this contract use lowercase hyphenated text. |
| `aud` | Single string `urn:curie:connector:<tenant-uuid>:<connector-uuid>`. Allocate an immutable UUID per hosted connector registration, including distinct registrations sharing an image or name. Pin the receiver's exact audience and tenant. |
| `sub`, `act` | Direct call: `sub` is `urn:curie:agent:<tenant-uuid>:<agent-uuid>`, `act` is null. A peer call from A: `sub` is A's connector URN, `act` is exactly the object `{"sub":"<originating-agent-urn>"}`. All URN tenants equal `tenant_id`. Approval assertions require an agent subject and null `act`. |
| `iat`, `exp`, `jti` | `iat` and `exp` are JSON integer Unix seconds from 0 through 2^53−1. The receiver samples Unix time once. Require `iat <= floor(now) < exp + 5` and `0 < exp - iat <= 300` for workload, at most 60 for approval. Five seconds of expiry leeway only. Reject a future `iat`. `jti` is a cryptographically random UUIDv4 string and is the nonce. |
| `scope`, `body_sha256` | Workload scope is the listener's scope string, `mcp` or `upload`. Approval scope is always `mcp`. Only an upload workload token carries `body_sha256`, as 64 lowercase hex digits. |
| Approval only: `approval_id`, `approved_at` | UUID of the committed decision and integer Unix decision time in the same range, at or before `iat`. |
| Approval only: `tool`, `args_sha256` | The exact case-sensitive upstream MCP tool name and a 64-character lowercase hex argument digest. |
| Approval only: `approver`, `requester` | Each is exactly `{kind, issuer, subject}` within the signed tenant. `kind` is `slack`, `oidc` or `operator`. Issuer and subject are nonempty Unicode strings, compared exactly. The requester is the verified original invoker. The approver is the winning authenticated principal. |
| Approval only: `source_ack` | Null, or exactly `{"source_revision":"<revision>"}` containing the immutable, nonempty revision string the approver acknowledged. |

For OIDC and identity-linked Slack accounts, use the verified IdP issuer and immutable subject. For an unlinked verified Slack user use `<iss>:slack:<workspace-id>` and the authenticated Slack user ID. For an explicitly listed operator use `<iss>:operator` and the minted credential's subject. The kind always names the resolution path. Existing API authorization applies, including the explicit-users route for operators. The receiver may require human kinds (Slack or OIDC) and distinct people. For distinctness compare the verified requester and approver within the same tenant and issuer and require unequal subjects, ignoring kind. A connector that stores a preparer for the business record must also bind the requester to that preparer's immutable identity before authorizing the effect. Missing or incomparable facts fail that policy. A display name or a service identity cannot fill either person field.

### Digest at the effect boundary

For one MCP `tools/call`, hash the UTF-8 RFC 8785 canonical JSON of the entire `params.arguments` object with SHA-256, including any preparation ticket. Omitted arguments mean an empty object. At creation seal the digest of the inspected execution arguments. At redemption and execution recompute it from the received JSON before lossy conversion. Reject ambiguous protected batches, duplicate decoded object keys at any depth, invalid UTF-8 and unpaired surrogates. RFC 8785 sorts names by unsigned UTF-16 code units, preserves array order and Unicode normalization, and uses ECMAScript string escaping and shortest binary64 number serialization.

Read numbers using RFC 8259 number grammar. Reject nonfinite binary64 conversion and mathematically integral values outside ±(2^53−1), including exponent notation. For each other number require its exact decimal value to equal that of the canonical binary64 spelling. This admits `1.2500` and rejects a decimal rounded to a different value. Serialize negative zero as `0`. This profile applies to the new assertion digest. The existing grant and preparation codecs keep their own comparison rules.

For uploads hash every HTTP content octet after transfer framing is removed, including multipart boundaries and any final newline. Require identity content encoding. Both proxy and receiver spool within the configured size limit, hash, verify, then release those same bytes to the handler. The proxy ignores caller-supplied digest headers. The conformance corpus includes expected bytes, digests and refusals. [Digest vectors](../../tests/vectors/connector-proof-digests.json)

### Admission, redemption and acknowledgement

The operator sets `proof_required` per hosted connector (workload proof on all MCP and upload calls) and per MCP tool (also require human approval). A tool flag requires the connector flag. Render the same requirements at the proxy and receiver, and fail configuration if either cannot enforce them. The connector checks its own policy on direct traffic. For direct agent calls the proxy strips inbound proof headers, authenticates the original caller or upload credential, enforces admission, and obtains audience-bound workload proof from the API. It authenticates to the API with an installation-provisioned identity bound to this connector and proxy role. The API verifies the input credential, agent binding, scope and destination and caps issuance at parent expiry. A proxy unable to inspect the call, reach the signer, or obtain required proof refuses before forwarding.

At approval creation bind the exact caller, destination, operation, digest and verified requester. The winning resolve transaction stores kind, canonical identity, decision time and acknowledgement. For a live, approved human resume, register its single execution grant against that row. The proxy presents the verified matching grant and inspected digest to the API at dispatch. For this profile the API **spends the grant at redemption**. One transaction checks live resume authority and the registered tuple, consumes the grant, and persists the signed assertion bytes, nonce and expiry under a unique approval ID. An identical authorized retry by the same destination gets the original bytes while `now < exp`. Another binding or an expired redemption is refused. The proxy can retry a lost response without a separate pre-redemption spend. The 60-second window starts at redemption even if the decision takes longer than a minute. Connector replay protection covers duplicate delivery. Automation grants cannot redeem human proof.

### Preparation ticket and signer authority

A source-sensitive route requires a ticket at `granted_arguments.approval_ticket`. The wire is `cat2.<payload>.<signature>`, using ADR 0271's bounded, sorted-key, ASCII-escaped JSON and unpadded base64url encoding. Sign the ASCII bytes `cat2.<payload>` with the registered Ed25519 key. The following fields are required and exhaustive. Reject duplicate or unknown fields and use the existing ticket codec's text, identity and size bounds.

| Signed fields | Type and value |
| --- | --- |
| `version`, `purpose` | Integer `2` and literal string `approval_request`. |
| `tenant_id`, `agent_id` | Canonical UUID strings for the originating tenant and agent. |
| `connector`, `tool`, `route`, `key_id` | Nonempty strings of at most 256 UTF-8 bytes. Match the registered hosted connector name, exact upstream tool, named route and signer key ID. |
| `requester` | Exactly `{tenant_id, issuer, subject}` for the verified original requester, under ADR 0271's canonical principal rules. |
| `nonce`, `issued_at`, `expires_at` | Unpadded base64url of 32 random single-use bytes and two nonnegative signed-64-bit integer Unix times. Require `issued_at <= now < expires_at` and a lifetime of 1 to 300 seconds. |
| `arguments_sha256` | 64 lowercase hex digits from ADR 0271's execution-arguments digest, excluding only the top-level `approval_ticket`. The later approval assertion binds the complete call, ticket included. |
| `approvers` | On a provenance-only explicit-users route, exactly the empty JSON array `[]`. The API refuses a nonempty or missing array. On a dynamic selector route, 1 to 16 distinct canonical approvers in the ticket tenant. Each has `tenant_id`, `issuer`, `subject` and optional `recipient_accounts` under ADR 0271. Each supplied account has `provider`, `installation_id`, `namespace` (fields `id`, `authority`, `kind`, `key`) and `account_id`. |
| `ai_transcribed`, `source_revision` | JSON boolean and either a nonempty immutable revision string of at most 256 UTF-8 bytes when true, or JSON null when false. |

The operator configures one signing authority for each source-sensitive connector/tool pair. A dynamic route uses its existing `approver_ticket` registration and selector checks. An explicit `approvers.users` route uses a **separate** `source_ticket_signer` registration binding the connector/tool and route to a key ID and public key. The two registrations are mutually exclusive for the pair. Both creation owners enforce the same two-way route lock, verify the signed scope, requester, arguments, freshness and nonce, then snapshot the provenance. Missing, stripped, ambiguous or altered provenance refuses creation. The provenance-only path resolves through the explicit users list, including listed operators. Registering the source signer alone enables neither dynamic selection nor requester exclusion. Any independently configured separation rule still applies.

For a flagged result, Slack and console display the signed revision with an initially unchecked “Verified against the source document” control. The CLI submits the revision explicitly. Both resolution owners require equality with the snapshot before approving. Rejection needs no acknowledgement. The assertion echoes the acknowledged revision in `source_ack`. Broader operator route-rewrite locking is a follow-up.

### Hosted peer exchange

A's implementation uses its own HTTP client. At installation, provision a random 32-byte opaque bearer credential for A with only peer-exchange authority. Bind the SHA-256 digest of those bytes to A's connector URN at the API. Deliver its unpadded base64url text in a read-only, per-connector Secret file mounted only into A's implementation, named by `CURIE_CONNECTOR_PEER_CREDENTIAL_FILE`. The renderer supplies the trusted HTTPS API origin and CA, B's audience and B's proxy URLs. The verifier wheel contains no peer client.

A sends `POST /v1/connector-proofs/peer-exchange` over verified TLS, with its own credential in `Authorization: Bearer` and the incoming agent workload token in `X-Curie-Workload`. The JSON body has `aud` (B's connector URN), `scope` (`mcp` or `upload`) and, only for uploads, `body_sha256` of A's outbound bytes. The API requires an unexpired direct agent token addressed to the authenticated A and a hosted B in the same tenant. On success return HTTP 200, `Cache-Control: no-store` and exactly `{"workload_token":"<compact JWS>"}`. Its `sub` is A, `act.sub` is the originating agent, and expiry is capped by the parent. Refuse a second hop.

A presents that token in `X-Curie-Workload` to B's rendered caller-proxy Service. The MCP address is `http://<B-service>.<namespace>.svc.cluster.local:<service-port>/mcp`, with B's Service name and port from the hosted renderer. For uploads use B's configured `upload_url` on its dedicated proxy listener. B verifies audience, scope, upload digest where applicable, and its admission list against the originating agent. NetworkPolicy admits configured peer pods only on the proxy listeners and keeps B's implementation port closed to peers. B forwards admitted ungated calls. For any peer-originated call to a gated tool, B's proxy returns HTTP 403 with `peer_gated_tool` before redemption or forwarding, even if the request includes a grant or approval header. Obtaining a B-bound grant for A is outside this version.

### Keys and receiver library

Provision two random Ed25519 pairs per installation in persistent, separately referenced Helm Secrets mounted only by the API signer. Upgrades preserve them. Pin issuer, audience and the HTTPS origin plus CA bundle for `/.well-known/curie/workload/jwks.json` and `/.well-known/curie/approval/jwks.json`. Each set publishes only public `kty=OKP, crv=Ed25519, alg=EdDSA, use=sig, kid, x`. The value of `x` is the unpadded base64url 32-byte public key. Reject ambiguous or mismatched thumbprints, redirects, token-provided key URLs and keys shared across purposes. Verify TLS hostname and chain. Cache successful keysets up to 60 seconds. Coalesce unknown-key refreshes, at most one per set per 60 seconds. Fail closed without a fresh trusted matching key. Offline receivers pin purpose-specific public sets delivered with configuration. Stage new keys on all receivers before signing, allow a full cache interval, and retain retiring public keys until all tokens expire plus skew.

Publish the versioned Python distribution `curie-connector-auth` from proposed `packages/connector-auth` with each release. External connectors install the pinned wheel from the release with its published SHA-256 and import `Verifier` from `curie_connector_auth`. The public API below uses the wire records above for `Workload` and `Approval`. Headers preserve duplicates. The receiver derives the digest from its actual request. The API, proxy and receiver must each pass the shared digest vectors through their own parser. The wheel exposes `mcp_args_sha256(raw_request: bytes) -> str` for the strict parser and `upload_sha256(content: Iterable[bytes]) -> str` for the spooled body.

```python
class OnlineKeys:
    https_origin: str
    ca_pem: bytes

class PinnedKeys:
    workload_jwks: bytes
    approval_jwks: bytes

TrustedKeySets = OnlineKeys | PinnedKeys

class Policy:
    allowed_approver_kinds: frozenset[Literal["slack", "oidc", "operator"]]
    distinct_people: bool
    required_source_revision: str | None

class ReplayStore(Protocol):
    def reserve(self, issuer: str, audience: str, nonce: UUID,
                retain_until: int) -> bool: ...

class Verifier:
    def __init__(self, issuer: str, audience: str, keys: TrustedKeySets): ...
    def verify_workload(self, headers: Sequence[tuple[str, str]],
                        scope: Literal["mcp", "upload"],
                        body_sha256: str | None = None) -> Workload: ...
    def consume_approval(self, headers: Sequence[tuple[str, str]], workload: Workload,
                         tool: str, digest: str, policy: Policy,
                         replay: ReplayStore) -> Approval: ...
```

Select the profile from the operation and HTTP header name. Check its type before looking up its key, then verify signature, time bounds and call binding. Compare issuer, tenant, audience, subject, actor and scope across tokens. Apply the kind, identity and source policy before reservation. Across all replicas, atomically reserve the approval nonce through at least `exp + 6` Unix seconds (strictly past expiry plus leeway). A previous reservation returns false. Store failure refuses. Commit reservation and effect together where possible. Otherwise reserve first and reconcile an uncertain effect.

Raise `ProofRefused(code)` before handler effects. Its bounded codes are `missing`, `malformed`, `wrong_type`, `bad_signature`, `unknown_key`, `future_iat`, `expired`, `bad_lifetime`, `wrong_audience`, `binding_mismatch`, `digest_mismatch`, `identity_policy`, `source_ack_required`, `peer_gated_tool`, `replay`, `authority_unavailable`. At receiver ingress log exactly one structured `connector_proof_refused` event with code, expected profile and locally generated request ID. Return 403 for an invalid or missing proof and 503 (`authority_unavailable`) for an unavailable signer, key service or replay store. A fresh trusted set lacking the requested key yields `unknown_key`. A mismatched tool, caller, tenant, scope or grant yields `binding_mismatch`. Omit tokens, arguments, body, source and personal identifiers from logs and responses.

## Acceptance and implementation order

Each row is one implementation run after ADR acceptance. The named scenario lives under `tools/identity-e2e` and runs as `python3 tools/identity-e2e/<scenario>.py --context <disposable-context>`. Each provisions its own off-host release, connector fixture, real stores and credentials, and verifies teardown on every exit. Drive the installed public interfaces and real signer, proxy and verifier. Use the gateway's signed-request test surface for Slack interaction payloads, with no live workspace. Use an identity-linked requester for approval scenarios. Bind the CLI operator explicitly in `approvers.users`. The CLI mints the credential with `--mint-operator-principal <user>` and presents it for `--resolve <id>`.

| Run and owned files | Prerequisites | Real-install acceptance test |
| --- | --- | --- |
| 1. Keys and verifier distribution. API key router, chart API/Secret templates, `packages/connector-auth`. | None | `connector_keys.py` installs the released candidate wheel into the fixture, fetches both JWKS over pinned TLS, observes upgrade persistence and rotates one pair through overlap and retirement. A wrong CA fails. |
| 2. Workload and uploads. API exchange, proxy `server.py` and `hosting.py`, hosted renderer, static upload wiring, receiver workload verifier. | 1 and the proxy fail-closed prerequisite below | `connector_workload.py` drives `curie cluster message` and a real bundle upload. Both receivers verify agent and audience. Direct requests with **no workload token** are refused and logged on each endpoint. Changed upload bytes, an expired workload and wrong audience are refused. With the signer unavailable, no protected request reaches the handler. |
| 3. Decision facts. API approval schemas, CRUD, migration, `routers/approvals.py` and `identity/http_approval_answer.py`. | None | `connector_decision.py` creates independent gated turns and resolves through a listed CLI operator, an OIDC console session and a signed Slack action payload. The durable audit identifies the original requester and the exact authenticated resolver on each. An unlisted operator leaves the row pending. |
| 4. Approved execution. API redemption, worker claim/resume grant, proxy dispatch, receiver approval verifier and replay adapter. | 2, 3 and proxy prerequisite | `connector_approval.py` keeps a request pending over 60 seconds, resolves via `curie cluster approvals`, then observes one effect and **signed operator ID equal to the mint subject**. Repeat on separate rows and compare the signed Slack and console kinds and subjects with the authenticated actors. An identical redemption retry returns identical bytes. Direct receiver controls with genuine credentials exercise **missing assertion**, **different arguments** with fresh proof, **replay** on a second replica, expired assertion, and swapping the two token types in each direction. Require the exact refusal code and no new effect. A human-only policy refuses an operator. Distinct-person policy refuses linked accounts of the same person. |
| 5. Source acknowledgement. Preparation ticket codec and runner carry, route registration, creation and both resolve owners, Slack blocks/actions, console, CLI and fixture. | 4 | `connector_source_ack.py` returns a signed flagged preparation. Bare and wrong-revision approval attempts leave it pending. Exercise signed Slack payloads, an OIDC console session and the listed CLI operator on separate eligible rows. The operator's route has only `source_ticket_signer` and explicit users. A signed empty `approvers` array permits that resolution, while a signed nonempty array refuses creation. Verify the exact acknowledged revision at the connector. A signed unflagged preparation needs no acknowledgement. A removed or altered ticket cannot clear the flag. |
| 6. Hosted peer calls. Peer exchange, proxy ingress, renderer credential mount and NetworkPolicy and two connector fixtures. | 4 and proxy prerequisite | `connector_peer.py` drives an agent turn at A. B verifies A's subject and the originating agent on MCP and upload. Wrong audience and a second exchange hop are refused. On B's gated tool, exercise peer calls both without an approval header and with a genuine B-bound direct-agent assertion. Both return 403 `peer_gated_tool` at the proxy, with no additional redemptions or effects. |

Runs 1 and 3 can start together. Run 2 can overlap 3. Every run touching `apps/worker/src/curie_connector_proxy/server.py` follows the `task/proxy-fail-closed` change that rejects uninspectable bodies. Runs 5 and 6 can overlap with separate fixtures.

## Consequences and alternatives

A receiver can enforce the decision independently. Protected traffic now depends on the signer, trusted public keys and durable replay storage. Upload verification adds bounded buffering.

1. mTLS establishes the transport peer but carries no decision or argument digest.
2. HMAC gives every verifier the ability to mint an approval.
3. A projected Kubernetes service-account token can authenticate the proxy to the exchange. On its own it identifies neither the originating agent nor the approving person.
