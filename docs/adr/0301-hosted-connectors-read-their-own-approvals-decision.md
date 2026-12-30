# 301. Hosted connectors read their own approval's decision

Date: 2026-12-09

Status: Draft

Proposes to partially supersede [ADR 0271](0271-per-request-approver-sets-and-separation-of-duties.md)
alternative 5 ("Add a connector result-read API") and the decision 7 sentence that
the connector "needs no result-read endpoint, signed read purpose or nonce-result
lookup", only for reading the decision of an approval the connector's own ticket
created. [ADR 0270](0270-hosted-connectors-receive-the-verified-requester-as-a-signed-caller-claim.md)
and [ADR 0288](0288-the-runner-carries-a-connector-approval-ticket-to-its-gated-call.md)
restate that rejection and would be amended in the same scope. Who may decide,
how a grant is spent and what proves an approval at execution are unchanged.

Tracked by issue #6123. Implementation is proposed alongside this Draft for
review. It may merge only if a maintainer records explicit approval and this
status becomes Accepted under [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md);
otherwise the code is dropped and this record stays a Draft.

## Context

A hosted connector that issues approver tickets under ADR 0271 often keeps its
own durable request ledger. An access-grant connector is the typical case: it
records each request, selects the primary approver in a ticket and, when nobody
answers within some hours, wants to select a backup approver with a new ticket.

The connector learns about an approval only when an approved resume calls its
gated tool. When the approver rejects the card, or the approval expires, Curie
settles the row and tells the connector nothing, and the connector has no
authenticated way to ask. Timed escalation therefore cannot tell a request that
is still pending from one the primary approver already rejected. Escalating on
silence would send a rejected request to a backup approver who could approve
it: an approval bypass. Installs that need escalation keep it switched off.

ADR 0271 rejected a result-read API because, for proving an approval at
execution, the stored arguments, the current answer and resume checks and the
proxy-attested spent grant are sufficient. That remains true and this record
does not change it. The gap is the negative case: knowing that a request is no
longer pending, so that the connector stops waiting and never escalates it.

## Decision

### 1. A pull read on the proof API

`@spec CONNECTOR-APPROVAL-STATUS-1`

Add `POST /v1/connector-proofs/approval-status` with the JSON body
`{"nonce": "<ticket nonce>"}`. The nonce travels in the body so it stays out of
URLs and access logs. The answer is exactly
`{"status", "terminal", "resolved_at"}`:

1. `status` is `pending`, `approved`, `rejected`, `expired` or `withdrawn`. A
   connector settles `withdrawn` itself, through its withdrawal endpoint.
2. `terminal` is false only for `pending`.
3. `resolved_at` is the stored settlement time in UTC, or null.

A stored `pending` row whose `expires_at` has passed reads as `expired`,
terminal, with a null `resolved_at`, using the same comparison as the resolve
path. The read takes a share lock on the row, so it waits for an answer that
already holds the row lock: that owner checks the deadline under its lock and
may commit just after it, and an unlocked read could call such a row expired
before it commits as approved. The read writes nothing. Every answer carries
`Cache-Control: no-store`.

### 2. Scoped to the authenticated connector

`@spec CONNECTOR-APPROVAL-STATUS-2`

The endpoint uses the existing proxy authorization of
[ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md): HTTPS
only, one `X-Curie-Connector-Proxy-Auth` verified against the registration's
proxy public key, checked before any body field is validated or looked up, as
on the other proof endpoints. No new credential exists.

The lookup admits only a row whose agent is the registration's agent, whose
selection mode is `dynamic`, whose stored selection names the registration's
connector, and whose stored selection nonce equals the request's. Every other
case, including another connector of the same agent, the same connector name on
another agent and an unknown nonce, is the same 404 `approval_not_found`, so the
answer is no oracle for approvals the caller does not own.

### 3. A closed answer

`@spec CONNECTOR-APPROVAL-STATUS-3`

The answer carries no approver or requester identity, resolution note, approval
id, conversation, channel or summary. An unknown or malformed body field is
refused with 422.

### 4. The connector asks its own proxy over loopback

`@spec CONNECTOR-APPROVAL-STATUS-4`

The connector implementation never holds the proxy identity. The caller proxy
answers `POST /_curie/approval-status` with the same body, but only on its main
listener and only from a loopback peer, which in the rendered pod is the
implementation. It signs the API call with its own identity, checks that the
API answer has exactly the closed shape and returns it, or the API's
`approval_not_found` as 404. Any other API outcome becomes a bounded refusal
(`binding_mismatch` 403 or `authority_unavailable` 503). A proxy without a proof
identity answers 503. Every spelling of the path is answered by the proxy and
never forwarded to the implementation. The one exception keeps existing bundles
working: when a bundle already declared a route on that path, the route keeps
it and the read is unavailable on that connector.

### 5. A decision read is not authority

An `approved` answer is never permission to act. Execution still requires the
grant, the proxy's `X-Curie-Grant-Verified` attestation and, for proof-required
tools, the approval assertion. The read exists so a connector can close or stop
escalating its own ledger entry.

### 6. No contract or schema change

No frozen contract (`packages/aci-protocol`, `packages/plugin-format`) and no
migration changes. The lookup uses the existing unique index on
`(agent_id, selection_nonce)`.

## Consequences

1. A connector escalates only after a read answers `pending`, and closes its
   ledger entry on `rejected`, `expired` or `withdrawn`. A decision can still land between the
   read and the new ticket. The original approval stays answerable after an
   escalation, so a connector that escalates must treat the first terminal
   decision across its tickets as the outcome. Curie does not cancel or supersede
   the original approval by itself; a connector may withdraw it with
   `POST /v1/connector-proofs/approval-withdrawal`.
2. The implementation reaches its proxy at `127.0.0.1` on the caller proxy port
   the render assigns (8480, or 8481 when the server itself listens on 8480).
3. Loopback is the trust boundary. Anything sharing the pod network namespace can
   ask, which in the rendered pod is only the implementation and the proxy. A
   service mesh sidecar that forwards outside traffic from loopback would defeat
   it; Curie renders none.
4. Only ticketed (`dynamic`) approvals are readable. Ordinary approvals carry no
   nonce, and a nonce kept only in a source provenance snapshot is not looked up.
5. Static hosting without Kubernetes serves the same route on its main listener,
   reachable only when that listener accepts loopback connections.

## Alternatives considered

1. An outbound callback to the connector when a row settles. Rejected: it needs a
   listener, delivery retries and a queue, and a connector must still recover a
   lost callback, which needs a read anyway.
2. A `GET` with the nonce in the path. Rejected: the nonce would reach access logs.
3. A direct API credential for the implementation, for example its peer
   credential. Rejected: it widens what the implementation holds, and the peer
   credential is scoped to the peer exchange.
4. Lookup by approval id. Rejected: the connector knows its ticket nonce, not the
   row id, and handing it row ids widens the surface.
5. Platform-owned escalation. Rejected: ADR 0271 keeps primary and backup policy
   out of the platform.
6. Keep escalation off. Rejected as a permanent answer: it leaves unanswered
   requests waiting for a person to escalate by hand.

## Realizing code paths

1. `apps/api/src/curie_api/routers/connector_proofs.py::read_approval_status` and
   `apps/api/src/curie_api/schemas/connectors.py::ApprovalStatusResponse`.
2. `apps/worker/src/curie_connector_proxy/server.py::_approval_status` and
   `apps/worker/src/curie_connector_proxy/proof.py::read_approval_status`.
3. Evidence: `apps/api/tests/test_connector_approval_status.py` (real creation,
   real answers, the HTTP expiry owner, and a real proxy against the real API on
   its HTTPS listener) and `apps/worker/tests/test_connector_proxy_approval_status.py`.

## ADR 0045 back-links on acceptance

On acceptance, add after the status line of ADR 0271, ADR 0270 and ADR 0288 a
partial-supersession back-link naming this record and only the result-read
rejection it replaces.
