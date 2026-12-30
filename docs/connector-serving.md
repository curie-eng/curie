# Serve a static connector container

A connector can run as a long-running container on a managed container service
without Kubernetes. The container runs the existing caller proxy and the
unchanged connector implementation in one task. Only the proxy ports are public.
Bind the implementation to task loopback. Binding it to a task-network address
or publishing its port bypasses caller and grant verification. The Linux host
waits up to thirty seconds for all configured loopback implementation listeners,
then connects to their ports on every non-loopback IPv4 and IPv6 task address
before opening either public proxy. Any successful connection refuses startup.
It enumerates addresses again and repeats this check every second, stopping the
task with a failure status on an exposed listener or an uncheckable address.
This detects later rebinding; it is not a network firewall, and a rebind can be
reachable until the next check. Configure the implementation to stay on loopback.

Build the base image from the repository root with
`docker build -f apps/worker/Connector.Dockerfile -t connector-host .`.
Use the Docker endpoint supplied by your environment. A derived image installs
the connector and its dependencies, preserving the entrypoint and non-root user:

```dockerfile
FROM connector-host
COPY --chown=65532:65532 connector/ /opt/connector/
```

The image uses `tini` as PID 1. The host starts the implementation directly from
an argument array, drains the HTTP listeners, forwards SIGTERM and SIGINT to its
process group, and waits up to ten seconds for the implementation before killing
it. Unexpected implementation exit stops the task with a failure status. Keep
the service's termination grace period above twenty seconds. The connector must
handle SIGTERM, bind its servers to loopback, and need no root privileges.

## Configuration version 1

Mount a read-only JSON file and set `CURIE_CONNECTOR_SERVE_CONFIG` to its absolute
container path. Set `CURIE_CONNECTOR_GRANT_STORE_PASSWORD` from the container
service's secret store. The host validates the complete file before starting the
implementation or opening listeners. Unknown fields, duplicate JSON keys, wrong
types, unsupported versions, invalid keys, colliding listener ports, and unsafe
route paths refuse startup. The executable schema is
`apps/worker/src/curie_connector_proxy/hosting.py::HostConfig`; its
`model_json_schema()` returns the JSON Schema for configuration tooling.

This example serves the connector named `reviewer` for `acme-dev`:

```json
{
  "version": 1,
  "connector": "reviewer",
  "listener": {
    "host": "0.0.0.0",
    "port": 8080,
    "tls": {
      "cert_file": "/run/connector/tls/cert.pem",
      "key_file": "/run/connector/tls/key.pem"
    }
  },
  "implementation": {
    "command": ["python3", "/opt/connector/server.py"],
    "port": 8000,
    "upstream_host": "127.0.0.1"
  },
  "public_keys": ["REPLACE_WITH_BASE64_ED25519_PUBLIC_KEY"],
  "admits": ["acme-dev"],
  "gated_tools": ["reviewer/write*", "reviewer/delete*"],
  "routes": [
    {"path": "/v1/review", "methods": ["POST"], "max_body_bytes": 1048576}
  ],
  "grant_store": {
    "host": "valkey.example.com",
    "port": 6379,
    "username": "reviewer",
    "ca_file": "/run/connector/valkey-ca.pem"
  },
  "upload": {
    "listener": {
      "host": "0.0.0.0",
      "port": 8081,
      "tls": {
        "cert_file": "/run/connector/tls/cert.pem",
        "key_file": "/run/connector/tls/key.pem"
      }
    },
    "upstream_port": 8001,
    "path": "/v1/upload",
    "max_body_bytes": 16777216
  }
}
```

Replace the public key placeholder with the worker's standard-base64 Ed25519
verification key. The verifier rejects encodings that are not valid Ed25519
points, including a pasted worker seed that is not a point. Point validation
cannot establish key provenance: a seed's bytes can coincidentally encode a
valid point, so obtain keys from the worker's public-key output. Rotation accepts
several public keys. The same verification
keys check callers, tool grants, declared routes, and upload capabilities. Never
give this task the worker's private caller or grant minting key. The TLS private
key belongs to the listener certificate and grants no token-minting authority.

The environment for this example is:

```text
CURIE_CONNECTOR_SERVE_CONFIG=/run/connector/serve.json
CURIE_CONNECTOR_GRANT_STORE_PASSWORD=<secret supplied by the container service>
```

`listener.host` is an IP bind address, including IPv6. TLS is required by default
on both listeners, including loopback. When a trusted ingress terminates TLS,
omit `tls` and explicitly set `insecure_http: true` on that listener. These
settings are mutually exclusive. Restrict ingress to that gateway and configure the
external endpoint with HTTPS. Direct non-loopback HTTP requires the explicit
endpoint opt-in described in [hosted connector endpoints](connector-endpoints.md).
Never expose cleartext credentials to an untrusted network.

`implementation.port` defaults to 8000. Connections always target `127.0.0.1`;
`upstream_host` controls only the forwarded Host header for implementations with
an allowed-host check. Its allowed values are `127.0.0.1`, `localhost`, and `::1`.
Public listener ports must differ from implementation ports, including the
upload upstream. An implementation may serve uploads on its MCP port by setting
`upload.upstream_port` to that port.

`gated_tools` is required, including an explicit empty list when no tools are
gated. Patterns match `reviewer/tool` and `mcp__reviewer__tool`. `admits` is an
explicit nonempty agent list. An admitted caller still needs a live grant
matching the connector, tool, agent, and canonical arguments for a gated call.
A successful spend happens once, across replicas sharing the grant store.

`routes` defaults to an empty list. Each declared route accepts only its
connector-scoped `ccr` capability, with the existing streaming body limit.
Methods are POST or PUT; paths are canonical lowercase slash-separated segments
of letters, digits, underscores, or hyphens. `/mcp` is reserved. Unknown routes
retain the existing caller-proxy behavior and one MiB body limit.

## Valkey grant spending

Portable serving always uses TLS with certificate and hostname verification.
`grant_store.ca_file` optionally supplies a private CA; otherwise the image's
trust store applies. There is no plaintext or verification-disable setting.
Provision a dedicated ACL user, with a unique password, for this connector:

```text
user reviewer on >REPLACE_WITH_SECRET ~connector-grant:reviewer:* +set
```

Disable the default user and restrict other users according to the deployment's
needs. The proxy authenticates as the configured username and uses only
`SET connector-grant:reviewer:<grant-id> 1 NX EX <ttl>` in database zero. Do not
grant read, delete, administrative, or other connector key access. Every replica
for the same connector must use the same Valkey store and key namespace. A TLS,
authentication, ACL, or availability failure refuses the gated call before it
reaches the implementation. The host requires a password even when the current
gate list is empty.

Before starting the implementation, the host must successfully SET a short-lived
probe key inside its connector namespace and receive an explicit Valkey NOPERM
refusal for a SET outside it. Broad wildcard ACLs, unavailable stores, wrong
credentials, missing SET permissions, and failed TLS verification refuse startup.
Probe keys expire after one second and require no DELETE permission. This check
detects broad namespace grants; operators must still provision the exact ACL
above, since one denied probe cannot prove every possible key is inaccessible.

Never serve the same connector through Kubernetes and static hosting at the
same time. Static hosting uses `connector-grant:<connector>:<grant-id>`; the
Kubernetes proxy uses `connector-grant:<grant-id>`. A grant could otherwise be
spent once through each layout. For a cutover, stop the old serving mode and let
all outstanding grants expire before starting the other mode.

## Upload-only listener

Omit `upload` when the connector has no upload capability. Otherwise configure
an explicit listener and one exact POST path. There is no synthesized hostname.
The worker's endpoint configuration for the example is:

```json
{
  "version": 1,
  "agents": {
    "acme-dev": {
      "reviewer": {
        "base_url": "https://connectors.example.com",
        "upload_url": "https://uploads.example.com/v1/upload"
      }
    }
  }
}
```

Route the first origin to port 8080 and the second to port 8081, preserving
paths. `upload_url` must resolve to the configured upload listener and path;
an ingress must not route it to the MCP listener. Upload clients send a signed
`ccu` capability in `X-Curie-Caller`, never a general `cct` token. The worker's
`apps/worker/src/curie_worker/caller_token.py::mint_upload` creates this
capability using its private key, agent, connector, and absolute expiry. Its
signed claims are exactly `agent`, `connector`, and `exp`. Keep expiry short and
deliver the capability only to the authorized upload client. Endpoint projection
contains URLs only.

On the static-pool substrate, the worker mints upload credentials while staging
each claim. It uses the authenticated agent's endpoint projection, the staged
bundle's hosted connector declarations and its `deploy.yaml` connector allowlist.
Only connectors with an operator-configured `upload_url` receive a token. The
worker's existing caller signing key stays on the worker; the authenticated
staging archive carries only the minted tokens. The supervisor writes a JSON
object containing upload tokens in a fresh claim directory, mode `0400`,
owned by the runner's UID (1000 in the standard image), and sets
`CURIE_CONNECTOR_UPLOAD_TOKENS_FILE` to its absolute path. Bundle upload clients
receive the file reference in shell and hook subprocesses and read this file
and the URL map in `CURIE_CONNECTOR_UPLOAD_ENDPOINTS`. Use the connector name
as the key for an ordinary upload. To verify inbound attachment bytes, use the
`attachment_upload:<connector>` key and send its token as `X-Curie-Caller`
with `X-Curie-Require-Attachment: 1` and the raw file body on a proof required
listener. See [ADR 0300](adr/0300-connectors-can-verify-inbound-attachment-bytes.md).
A missing attachment credential means verification is unavailable. With no
upload listener configured, no upload token is minted and no file is created.
At startup, the runner snapshots every token value for outbound redaction and
refuses to start if the configured file cannot be read or validated.

Tokens expire 3600 seconds after minting. There is no automatic renewal: an
upload after expiry receives HTTP 403 with `error.data.curie_caller` equal to
`expired` and an explicit expiry message. Start a fresh claim for new credentials.
This keeps the shell free of a minting key and avoids a second credential-update
protocol. The claim-end wipe removes the file. A copied token remains valid for
its agent and connector until expiry, including after its claim ends; this is
the accepted bound of the existing `ccu` wire. Kubernetes and Docker substrates
do not currently deliver upload-token files automatically; this capability
requires the static-pool substrate.

The 3600-second cap is enforced at mint time only; the listener checks expiry
only, which is safe because only the worker holds the signing key. Binding an
upload URL on Kubernetes or Docker logs one warning that token delivery is
unsupported and requires the static substrate.

The upload listener verifies the signature, expiry, admitted agent, and connector
before streaming the bounded upload to task loopback. It rejects `/mcp`, other
paths or methods, caller tokens, route tokens, tool grants, and any request with
`X-Curie-Connector-Grant`, even alongside an upload capability. The MCP listener
refuses the configured upload path and its alternate spellings, including when
the implementation serves MCP and uploads on the same port. The MCP listener
and declared routes reject `ccu`. Curie capability headers stop at the proxy; the
implementation receives the verified agent header. The upload capability is
reusable until expiry and authorizes this connector's one upload operation.

The optional per-connector audience for ordinary `cct` tokens is not implemented.
Their existing per-agent trust boundary still applies, as documented in
[hosted connector endpoints](connector-endpoints.md).

## Workload proof

[ADR 0297](adr/0297-connectors-verify-the-caller-and-the-human-decision.md)
lets the receiving connector verify who called it. Set `proof_required: true`
and a `proof` object with `issuer`, `audience`, `jwks_origin`, `exchange_url`,
`ca_file` and `proxy_identity_file`. The MCP listener then obtains a workload
token from the API exchange for every admitted request and sends it in
`X-Curie-Workload`. The implementation receives the issuer, audience, JWKS
origin and CA path as `CURIE_CONNECTOR_PROOF_*` variables and verifies each
request with `curie_connector_auth.Verifier`.

The upload listener keeps the signed `ccu` path unless `upload.proof_required`
is `true`, which also requires `proof_required: true`. With it, the proxy reads
the whole upload within `upload.max_body_bytes` before forwarding anything. It
hashes every content octet after transfer framing is removed, including
multipart boundaries and any final newline, in arrival order. It refuses any
`Content-Encoding` other than `identity` with HTTP 403 and `curie_proof`
`malformed`, and it ignores caller digest headers such as `Content-Digest`.
It then exchanges the `ccu` for an upload workload token carrying that digest
as `body_sha256`, and forwards exactly the bytes it hashed with an exact
`Content-Length`. A signer the proxy cannot reach answers HTTP 503
`authority_unavailable` and forwards nothing. The implementation receives
`CURIE_CONNECTOR_UPLOAD_PROOF_REQUIRED=true` and must spool, hash with
`upload_sha256`, and call `verify_workload` with scope `upload` and that digest
before handling the body. Bodies over one MiB spool to the proxy's temporary
directory, so the task needs writable temporary storage of that size.

The proxy identity is a private key, and the implementation must not be able to
read it. With proof configured, the host refuses to start unless it starts as
root. Grant the task only the `SETUID` and `SETGID` capabilities. Before
starting the implementation, the host runs a probe as UID 65532 that must be
refused the identity file. It then runs the implementation as UID and GID 65532
with no supplementary groups, and drops the proxy to effective UID and GID 65531
with no capabilities. Mount the identity file owned by root with mode `0400`;
without `DAC_OVERRIDE` the host can read only a file it owns. The proxy reads it, the proof CA and the listener TLS files before
dropping privileges. It opens the grant store CA on each connection, so mount
that CA readable by UID 65531. The implementation image must work as UID 65532,
which is the base image's user.

## Verify approvals on the receiver

[ADR 0297](adr/0297-connectors-verify-the-caller-and-the-human-decision.md)
defines the wire contract for the approval proof: headers, claims, lifetimes and
bindings. This section covers only what a receiver must do to use the published
`curie-connector-auth` wheel safely. It does not change the formats.

Build a `Verifier` once at startup, verify the workload proof on every request,
and call `consume_approval` for each gated tool call. `consume_approval` checks
the signature, audience, tenant, tool and argument digest against the workload,
applies your `Policy`, and then reserves the approval's nonce in the replay
store. Any failure raises `ProofRefused` with a stable `code`; refuse the call.

```python
from curie_connector_auth import (
    PinnedKeys, Policy, ProofRefused, Verifier, mcp_args_sha256,
)
from curie_connector_auth.replay import InMemoryReplayStore

verifier = Verifier(issuer, audience, PinnedKeys(workload_jwks, approval_jwks))
policy = Policy(
    allowed_approver_kinds=frozenset({"oidc"}),
    distinct_people=True,
    required_source_revision=None,
)
replay = InMemoryReplayStore()  # one process only; see the next section


def handle(headers, scope, tool, raw_request):
    workload = verifier.verify_workload(headers, scope)
    digest = mcp_args_sha256(raw_request)  # the exact tools/call body bytes
    try:
        approval = verifier.consume_approval(
            headers, workload, tool=tool, digest=digest, policy=policy, replay=replay
        )
    except ProofRefused as refusal:
        return {"error": refusal.code}
    return run_tool(raw_request, approved_by=approval.approver)
```

`headers` is the request's list of `(name, value)` pairs. In production pass
`OnlineKeys(https_origin, ca_pem)` instead of `PinnedKeys` to fetch the JWKS
from the proof origin the proxy supplies in `CURIE_CONNECTOR_PROOF_*`. The
package's own tests exercise this exact flow with generated keys
(`packages/connector-auth/tests/test_verifier.py`).

### Shared replay store

`InMemoryReplayStore` reserves nonces inside one process. A receiver with more
than one replica, or one that restarts within an approval's lifetime, must use
a shared store, or the same approval is accepted once per replica. The wheel
ships `RedisReplayStore` for a shared Redis 6.2+ or Valkey instance:

```python
import redis
from curie_connector_auth.replay import RedisReplayStore

replay = RedisReplayStore(redis.Redis(host=..., ssl=True))
```

To use another shared system, implement the `ReplayStore` protocol. `reserve`
must atomically record the `(issuer, audience, nonce)` binding until
`retain_until` (a Unix time in seconds) and return `True` only for the first
caller. Return `False` for a repeat. If the store fails, raise: the verifier
turns any exception into `authority_unavailable` and refuses the call.

```python
class SqlReplayStore:
    def reserve(self, issuer, audience, nonce, retain_until) -> bool:
        # INSERT ... ON CONFLICT DO NOTHING, and purge rows past retain_until.
        return inserted
```

### Strict certificate authority rule

`OnlineKeys` validates the JWKS origin's TLS certificate with strict X.509
(`VERIFY_X509_STRICT`) against the `ca_pem` you supply. A strict validator
rejects a CA certificate that does not declare key usage, including keys for
certificate signing. Issue the proof CA with `basicConstraints=CA:TRUE` and
`keyUsage=keyCertSign,cRLSign`; a bare self-signed certificate without them
fails with `authority_unavailable`.

### Cap the request body on the receiver

Enforce your own maximum request body size in the receiver, before parsing or
hashing the body. Do not rely on the proxy listener's `max_body_bytes`: it
protects only the path through the proxy, and a receiver reachable any other
way, or one that buffers the body before the check, has no limit at all. Refuse
an oversized body with HTTP 413 and do not read the rest of it.

### What this does not protect against

When the chart's connector reconciler (`worker.connectorReconciler.enabled`) is
on, a compromised worker can read signer keys: the reconciler's Role lists
Secrets and creates Deployments in the release namespace. A receiver therefore
trusts approval and workload proofs signed by the worker only as far as it
trusts the worker. A valid proof shows that the signer authorized the call, not
that no one with access to the worker's namespace could have produced it.

## Container acceptance check

Run `uv run pytest cli/tests/local/test_static_connector_host.py -q -s --reruns 0`
with Docker configured by the caller. The test builds this recipe, runs one
trivial connector container and one TLS Valkey container, drives HTTPS requests,
and checks implementation execution counts, upload scope, non-root execution,
and graceful SIGTERM. Resources carry one unique ownership label; cleanup removes
and verifies every owned container, network, and image. No bind mount assumes
that the Docker daemon shares the test host's filesystem.
The same image is exercised with unsafe MCP and upload bindings, later rebinding
of either implementation listener, and unsafe Valkey ACLs; each must stop with a
failure status. The ordinary caller/grant and upload proof is the live control
that the configured loopback listeners and scoped ACL still work.
