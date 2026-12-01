# 297. Connectors verify the caller and the human decision

Date: 2026-12-01

Status: Draft

Amends [ADR 0271](0271-per-request-approver-sets-and-separation-of-duties.md) decisions 3, 4 and 7 for proof-required calls by binding source provenance to preparation, sealing the decision facts and delivering a signed receipt to the connector.

## Context and scope

The worker already signs caller (`cct`), upload (`ccu`) and execution grant (`ccg`) credentials. The caller proxy checks their closed claim sets and forwards identity headers and a spent grant ID over loopback. The preparing connector's ticket establishes eligibility before the decision. A receiving connector needs independently verifiable evidence of the caller and, for a protected effect, of the person who approved the actual operation.

Use two receiver-facing compact JWS profiles. Extending the existing credentials would break strict readers and expose reusable proxy admission or grant material to the implementation. Separate keysets and token types let a receiver distinguish a workload from a human decision even when issuer, caller and destination match. Remote `url:` and unhosted fallback endpoints are outside this contract and receive neither proof.

## Wire contract

Send one `X-Curie-Workload` HTTP header on each proof-required hosted MCP request or upload POST. Send one `X-Curie-Approval` only on its approved operation. Headers work for binary uploads and MCP initialization as well as tool calls. Preserve provider Authorization. Reject repeated or comma-joined proof headers. Each JWS has three unpadded base64url segments, UTF-8 JSON objects for header and payload, and a 64-byte Ed25519 signature over the first two segments joined by a period. Reject duplicate or unknown members, invalid types and malformed encodings. All members below are required unless an omission is specified.

| Member | Workload and approval profiles |
| --- | --- |
| Protected `alg`, `typ`, `kid` | Exactly three strings. Algorithm `EdDSA`. Workload type `curie-workload+jwt`, approval type `curie-approval+jwt`. `kid` is the unpadded base64url SHA-256 JWK thumbprint (RFC 7638) of the OKP public key, 43 ASCII characters. Select keys from the expected header's purpose-specific set. |
| `iss`, `tenant_id` | Issuer string `urn:curie:installation:<installation-uuid>`, pinned by receiver configuration. Tenant UUID string. All UUIDs in this contract use lowercase hyphenated text. |
| `aud` | Single string `urn:curie:connector:<tenant-uuid>:<connector-uuid>`. Allocate an immutable UUID per hosted connector registration, including distinct registrations sharing an image or name. Pin the receiver's exact audience and tenant. |
| `sub`, `act` | Direct call: `sub` is `urn:curie:agent:<tenant-uuid>:<agent-uuid>`, `act` is null. A peer call from A: `sub` is A's connector URN, `act` is exactly the object `{"sub":"<originating-agent-urn>"}`. All URN tenants equal `tenant_id`. Both proofs describe the same immediate caller and originating agent. |
| `iat`, `exp`, `jti` | `iat` and `exp` are JSON integer Unix seconds from 0 through 2^53−1. The receiver samples Unix time once. Require `iat <= floor(now) < exp + 5` and `0 < exp - iat <= 300` for workload, at most 60 for approval. Five seconds of expiry leeway only. Reject a future `iat`. `jti` is a cryptographically random UUIDv4 string and is the nonce. |
| `scope`, `body_sha256` | Scope string `mcp` or `upload`, matched to the receiver's configured listener. Only uploads carry `body_sha256` in both tokens, as 64 lowercase hex digits. |
| Approval only: `approval_id`, `approved_at` | UUID of the committed decision and integer Unix decision time in the same range, at or before `iat`. |
| Approval only: `tool`, `args_sha256` | For MCP, the exact case-sensitive upstream tool name and a 64-character lowercase hex digest. For the configured upload operation, `tool` is the literal `upload` and `args_sha256` is omitted. |
| Approval only: `approver`, `requester` | Each is exactly `{kind, issuer, subject}` within the signed tenant. `kind` is `slack`, `oidc` or `operator`. Issuer and subject are nonempty Unicode strings, compared exactly. The requester is the verified original invoker. The approver is the winning authenticated principal. |
| Approval only: `source_ack` | Null, or exactly `{"source_revision":"<revision>"}` containing the immutable, nonempty revision string the approver acknowledged. |

For OIDC and identity-linked Slack accounts, use the verified IdP issuer and immutable subject. For an unlinked verified Slack user use `<iss>:slack:<workspace-id>` and the authenticated Slack user ID. For an explicitly listed operator use `<iss>:operator` and the minted credential's subject. The kind always names the resolution path. Existing API authorization applies, including the explicit-users route for operators. The receiver may require human kinds (Slack or OIDC) and distinct people. For distinctness compare the verified requester and approver within the same tenant and issuer and require unequal subjects, ignoring kind. A connector that stores a preparer for the business record must also bind the requester to that preparer's immutable identity before authorizing the effect. Missing or incomparable facts fail that policy. A display name or a service identity cannot fill either person field.

### Digest at the effect boundary

For one MCP `tools/call`, hash the UTF-8 RFC 8785 canonical JSON of the entire `params.arguments` object with SHA-256, including any preparation ticket. Omitted arguments mean an empty object. At creation seal the digest of the inspected execution arguments. At redemption and execution recompute it from the received JSON before lossy conversion. Reject ambiguous protected batches, duplicate decoded object keys at any depth, invalid UTF-8 and unpaired surrogates. RFC 8785 sorts names by unsigned UTF-16 code units, preserves array order and Unicode normalization, and uses ECMAScript string escaping and shortest binary64 number serialization.

Read numbers using RFC 8259 number grammar. Reject nonfinite binary64 conversion and mathematically integral values outside ±(2^53−1), including exponent notation. For each other number require its exact decimal value to equal that of the canonical binary64 spelling. This admits `1.2500` and rejects a decimal rounded to a different value. Serialize negative zero as `0`. This profile applies to the new assertion digest. The existing grant and preparation codecs keep their own comparison rules.

For uploads hash every HTTP content octet after transfer framing is removed, including multipart boundaries and any final newline. Require identity content encoding. Both proxy and receiver spool within the configured size limit, hash, verify, then release those same bytes to the handler. The proxy ignores caller-supplied digest headers. The conformance corpus includes expected bytes, digests and refusals. [Digest vectors](../../tests/vectors/connector-proof-digests.json)

### Admission, redemption and acknowledgement

The operator sets `proof_required` per hosted connector (workload proof on all MCP and upload calls) and per tool or upload operation (also require human approval). An operation flag requires the connector flag. Render the same requirements at the proxy and receiver, and fail configuration if either cannot enforce them. The connector checks its own policy on direct traffic. For direct agent calls the proxy strips inbound proof headers, authenticates the original caller or upload credential, enforces admission, and obtains audience-bound workload proof from the API. It authenticates to the API with an installation-provisioned identity bound to this connector and proxy role. The API verifies the input credential, agent binding, scope and destination and caps issuance at parent expiry. A proxy unable to inspect the call, reach the signer, or obtain required proof refuses before forwarding.

At approval creation bind the exact caller, destination, operation, digest and verified requester. The winning resolve transaction stores kind, canonical identity, decision time and acknowledgement. For a live, approved human resume, register its single execution grant against that row. The proxy presents the verified matching grant and inspected digest to the API at dispatch. For this profile the API **spends the grant at redemption**. One transaction checks live resume authority and the registered tuple, consumes the grant, and persists the signed assertion bytes, nonce and expiry under a unique approval ID. An identical authorized retry by the same destination gets the original bytes while `now < exp`. Another binding or an expired redemption is refused. The proxy can retry a lost response without a separate pre-redemption spend. The 60-second window starts at redemption even if the decision takes longer than a minute. Connector replay protection covers duplicate delivery. Automation grants cannot redeem human proof.

A trusted preparing tool may return a versioned, connector-signed preparation ticket carrying `ai_transcribed` (boolean) and `source_revision` (nonempty string when true, otherwise null). Use a version 2 preparation ticket signed over `cat2.<payload>` with the registered connector key. At creation verify its requester, destination, tool, execution-argument binding, nonce and expiry. Keep ADR 0271's selection checks for dynamic routes. An explicit-users route may register a signer solely for source provenance. Its configured user list still determines who can approve. Require this version on source-sensitive routes. Missing, stripped, ambiguous or invalid provenance refuses creation. A model-supplied flag or unsigned result cannot clear it. Snapshot the signed fields. For a flagged result, Slack and console show the revision and an initially unchecked “Verified against the source document” control. The CLI submits the exact revision explicitly. Both API resolution owners require equality with the snapshot before committing an approval. Rejection needs no acknowledgement. The assertion echoes that revision in `source_ack`. Existing ADR 0271 route locks apply where configured. Broader operator route-rewrite locking is a follow-up.

For a peer call, A authenticates to the API as connector A with a connector-scoped service credential and presents the live direct workload proof addressed to A. The API validates both, preserves the originating agent in `act.sub`, and issues a workload token naming A as `sub` and B as `aud`, limited by the parent's expiry. A sends it to B's caller proxy. B checks signature, audience, scope, body digest for uploads, and its existing admission list against the originating agent. It forwards the verified token to its own implementation and redeems only a B-bound grant for B's protected tools. Reject further delegation. Render NetworkPolicy allowing configured peer pods to reach only B's proxy listener, keeping B's implementation port closed to peers. Use deployment peer selectors and ingress policy to authorize connectivity.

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

Raise `ProofRefused(code)` before handler effects. Its bounded codes are `missing`, `malformed`, `wrong_type`, `bad_signature`, `unknown_key`, `future_iat`, `expired`, `bad_lifetime`, `wrong_audience`, `binding_mismatch`, `digest_mismatch`, `identity_policy`, `source_ack_required`, `replay`, `authority_unavailable`. At receiver ingress log exactly one structured `connector_proof_refused` event with code, expected profile and locally generated request ID. Return 403 for an invalid or missing proof and 503 (`authority_unavailable`) for an unavailable signer, key service or replay store. A fresh trusted set lacking the requested key yields `unknown_key`. A mismatched tool, caller, tenant, scope or grant yields `binding_mismatch`. Omit tokens, arguments, body, source and personal identifiers from logs and responses.

## Acceptance and implementation order

Each row is one implementation run after ADR acceptance. The named scenario lives under `tools/identity-e2e` and runs as `python3 tools/identity-e2e/<scenario>.py --context <disposable-context>`. Each provisions its own off-host release, connector fixture, real stores and credentials, and verifies teardown on every exit. Drive the installed public interfaces and real signer, proxy and verifier. Use the gateway's signed-request test surface for Slack interaction payloads, with no live workspace. Use an identity-linked requester for approval scenarios. Bind the CLI operator explicitly in `approvers.users`. The CLI mints the credential with `--mint-operator-principal <user>` and presents it for `--resolve <id>`.

| Run and owned files | Prerequisites | Real-install acceptance test |
| --- | --- | --- |
| 1. Keys and verifier distribution. API key router, chart API/Secret templates, `packages/connector-auth`. | None | `connector_keys.py` installs the released candidate wheel into the fixture, fetches both JWKS over pinned TLS, observes upgrade persistence and rotates one pair through overlap and retirement. A wrong CA fails. |
| 2. Workload and uploads. API exchange, proxy `server.py` and `hosting.py`, hosted renderer, static upload wiring, receiver workload verifier. | 1 and the proxy fail-closed prerequisite below | `connector_workload.py` drives `curie cluster message` and a real bundle upload. Both receivers verify agent and audience. Direct requests with **no workload token** are refused and logged on each endpoint. Changed upload bytes, an expired workload and wrong audience are refused. With the signer unavailable, no protected request reaches the handler. |
| 3. Decision facts. API approval schemas, CRUD, migration, `routers/approvals.py` and `identity/http_approval_answer.py`. | None | `connector_decision.py` creates independent gated turns and resolves through a listed CLI operator, an OIDC console session and a signed Slack action payload. The durable audit identifies the original requester and the exact authenticated resolver on each. An unlisted operator leaves the row pending. |
| 4. Approved execution. API redemption, worker claim/resume grant, proxy dispatch, receiver approval verifier and replay adapter. | 2, 3 and proxy prerequisite | `connector_approval.py` keeps a request pending over 60 seconds, resolves via `curie cluster approvals`, then observes one effect and **signed operator ID equal to the mint subject**. Repeat on separate rows and compare the signed Slack and console kinds and subjects with the authenticated actors. An identical redemption retry returns identical bytes. Direct receiver controls with genuine credentials exercise **missing assertion**, **different arguments** with fresh proof, **replay** on a second replica, expired assertion, and swapping the two token types in each direction. Require the exact refusal code and no new effect. A human-only policy refuses an operator. Distinct-person policy refuses linked accounts of the same person. |
| 5. Source acknowledgement. Preparation ticket codec, creation and both resolve owners, Slack blocks/actions, console, CLI and fixture. | 4 | `connector_source_ack.py` returns a signed flagged preparation. Bare and wrong-revision approval attempts leave it pending. Exercise signed Slack payloads, an OIDC console session and the CLI operator on separate eligible rows. Verify the exact acknowledged revision at the connector. A signed unflagged preparation needs no acknowledgement. A removed or altered ticket cannot clear the flag. |
| 6. Hosted peer calls. Peer exchange, proxy ingress, renderer NetworkPolicy and two connector fixtures. | 4 and proxy prerequisite | `connector_peer.py` drives an agent turn at A. B verifies A's subject and the originating agent on MCP and upload. Wrong audience, a further hop and A's decision for B's protected tool are refused. A fresh decision for B yields one effect. |

Runs 1 and 3 can start together. Run 2 can overlap 3. Every run touching `apps/worker/src/curie_connector_proxy/server.py` follows the `task/proxy-fail-closed` change that rejects uninspectable bodies. Runs 5 and 6 can overlap with separate fixtures.

## Consequences and alternatives

A receiver can enforce the decision independently. Protected traffic now depends on the signer, trusted public keys and durable replay storage. Upload verification adds bounded buffering.

1. mTLS establishes the transport peer but carries no decision or argument digest.
2. HMAC gives every verifier the ability to mint an approval.
3. A projected Kubernetes service-account token can authenticate the proxy to the exchange. On its own it identifies neither the originating agent nor the approving person.
