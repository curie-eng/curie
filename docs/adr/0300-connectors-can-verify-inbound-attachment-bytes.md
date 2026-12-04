# 300. Connectors can verify inbound attachment bytes

Date: 2026-12-04

Status: Accepted

Accepted by Brian Conn on 2026-12-04 under [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md)
alongside implementation.

## Context

A hosted connector can verify which agent uploaded a body and which bytes it
received under [ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md).
Some connector decisions also need to know whether those bytes match an
attachment received through the platform for the active turn. Paths and
filenames supplied by the sandbox carry no such authority. Bundles can run code
inside the sandbox, and the on demand mode in
[ADR 0244](0244-attachments-are-fetched-on-demand-through-scoped-platform-tools.md)
needs a writable local cache.

## Decision

1. Give the static sandbox a separate upload credential with a signed claim
   name for attachment verification. The API resolves the claim name against
   the worker's active delivery lease and current sandbox route. Neither the
   request body nor a caller header can select a thread or event.
2. A client requests verified provenance by sending the attachment credential
   as `X-Curie-Caller` and adding `X-Curie-Require-Attachment: 1` on a proof
   required upload listener. The body is the file's raw bytes. The proxy hashes the spooled body using the existing
   upload limit and exchanges the verified caller credential and digest with the
   API. It forwards the same spooled bytes on success.
3. The API matches the digest in the agent's attachment records for the live
   turn. Eager delivery uses the worker's ledger of downloaded and verified
   bytes and records those digests before opening the turn. On demand delivery uses the scoped catalog and the digest bound by the
   broker after retrieval. An accepted steer can advance the on demand turn's
   current event. A missing digest, expired lease, changed route or different
   digest refuses the verified upload. An unavailable authority fails closed.
4. The issued workload assertion has scope `attachment_upload`, the ordinary
   upload body digest and a direct agent subject. The receiver calls
   `Verifier.verify_workload` with `attachment_upload` and the digest it derives
   from the bytes it consumes. Ordinary `upload` assertions satisfy only
   ordinary upload policy. Peer exchange does not issue or accept
   `attachment_upload` assertions. The existing expiry and audience checks
   apply.

## Consequences

The proof attests that the receiver's bytes match an attachment the platform
recorded for the active turn. An identical copy also verifies. The proof does
not attest a filesystem path, a person's identity, or approval of an effect.
Connectors that depend on provenance require the new scope before classifying
an upload as inbound. Ordinary uploads continue to support output files,
multipart bodies and the existing workload scope. Their credentials retain
exactly `agent`, `connector` and `exp` so older API and proxy versions can still
verify them. An attachment credential is refused by those older versions.

This implementation applies to the static sandbox's proof required upload
listener. Older attachments outside the current event or the active steer's
event and lazy references without a bound digest cannot produce this proof.

## Alternatives

1. Mount attachments read only. This protects some materialized files, but
   the connector still needs evidence linking the bytes in its request to
   the platform source. Lazy fetching also needs a writable cache.
2. Send the sandbox's expected hash in a header. The sandbox could compute
   that hash for any file. The API already owns digest records that the sandbox
   cannot write.
3. Search the agent's full catalog for the hash. A live turn could then obtain
   proof using a file it had never been granted access to.

## Realizing code

`apps/worker/src/curie_worker/connector_uploads.py` mints both credentials and
`apps/worker/src/curie_worker/sandbox/static.py` stages them.
`apps/worker/src/curie_connector_proxy/server.py` binds the request to the bytes
it forwards. `apps/api/src/curie_api/routers/connector_proofs.py` enforces the
credential scope and calls `apps/api/src/curie_api/connector_attachment_uploads.py`
to check live turn authority and the stored digest before signing.
`packages/connector-auth/src/curie_connector_auth/_wire.py` enforces the signed
scope at the receiver.
