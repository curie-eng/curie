# 305. Operator installed HTTP source proof verifiers

Date: 2026-12-11

Status: Accepted

Tracked in [#6234](https://github.com/curie-eng/curie/issues/6234).

## Context

[ADR 0096](0096-port-adapters-are-deployed-services.md) puts third party
channel adapters in separate processes and reserves in-process entry points
for narrow exceptions. [ADR 0275](0275-channel-gateway-provider-boundary.md)
gives transport authentication and provider I/O to the gateway.
[ADR 0246](0246-common-admission-resolves-an-optional-http-identity-before-authorized-enqueue.md)
makes the API responsible for verifying sender evidence and applying current
policy. [ADR 0260](0260-http-identity-admits-an-email-sender-only-on-a-signed-email-receiver-proof.md)
specifies a concrete proof for email. The API needs a way to verify evidence
from additional HTTP adapters without embedding their transport integrations.

## Proposed decision

Allow one narrow exception to ADR 0096 decision 4. An operator may install a
trusted, versioned source proof verifier in the API image. The channel adapter
continues to authenticate receipt and stays in its own process. The verifier
receives the opaque proof and attests the represented issuer and subject and
the scope of the submission. The API chooses the verifier from protected
configuration using the binding named by an authenticated channel credential.
The attestation covers the binding and receiver generations, exact submitted
body and delivery ID.

The API remains responsible for validation, authority lookup, caller policy,
guarded enqueue and execution checks. A matching inactive identity can update
principal state and revoke sessions. Execution requires a matching active
human and the current invocation role plus the target binding's caller
restrictions. An external route requires an invocation filter or a migrated
role narrowed by its own caller list. Connector requester projection may use
that route after an operator opts in. Registering approval ticket authority
for an agent with an external source registration requires a separate
approval-capable receiver for that agent.

The proposed realizing code uses
`curie_api.identity.source_authenticator.load_source_authenticator`,
`curie_api.identity.http_invocation.current_http_invocation`,
`curie_api.identity.http_invocation.check_http_turn_authority`,
and `curie_worker.binding.BindingResolver.identity_binding`.
It reuses the channel and worker authority wire formats.

## Consequences

Operators who choose the port maintain a derived API image and control the
verifier's code and credentials. That code shares the API trust boundary.
The registration and its generation can be checked again before a queued
delivery executes. A missing authority or stale registration refuses execution.

## Rejected alternatives

1. Let an adapter's binding token vouch for the person. The token can be
   minted independently of source authentication and cannot establish the
   represented identity.
2. Add a remote verifier service to the admission path. This proposal limits
   the port to verification of proof bytes and uses the existing external
   identity authority for live directory facts. A second service would require
   its own credential, endpoint and failure semantics.
3. Load a module or choose a verifier from request fields. This would give
   incoming data control over executable code or source trust.
