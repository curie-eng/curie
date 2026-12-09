# 302. Hosted connectors receive a signed schedule claim on scheduled turns

Date: 2026-12-09

Status: Draft

Tracked by [#6127](https://github.com/curie-eng/curie/issues/6127). This Draft
does not authorize implementation. Acceptance, under
[ADR 0085](0085-acceptance-not-implementation-authorizes-an-adr.md) as amended
by [ADR 0102](0102-accepted-alongside-implementation-with-explicit-approval.md),
is the issue's fifth acceptance item and must precede the runs below.

Partially amends
[ADR 0270](0270-hosted-connectors-receive-the-verified-requester-as-a-signed-caller-claim.md)
decision 2's closed `cct` claim set and decision 4's proxy-set header list,
adding one optional claim and one header beside `principal`. Every other ADR
0270 rule stands. Through ADR 0270 this also extends
[ADR 0178](0178-the-connector-caller-token-names-the-run-and-work-item.md)
decisions 4 and 5 (closed claims, proxy-supplied headers) by the same
additions. Builds on [ADR 0099](0099-hooks-are-bundle-declared-turns-the-system-starts.md)
(cron hooks), [ADR 0079](0079-inbound-triggers-as-a-new-event-kind.md) (a job
never steers) and
[ADR 0258](0258-a-scheduled-hook-turn-carries-its-deployment-authority-on-http-identity-bindings.md)
(an open hook run row at the active version is a fire's authority). It does
not change [ADR 0240](0240-a-hosted-connector-declares-the-routes-its-bundles-stdio-servers-call-through-the-caller-proxy.md)
`ccr` route tokens or the
[ADR 0297](0297-connectors-verify-the-caller-and-the-human-decision.md)
workload and approval proofs.

Source inspection: `origin/next` at
`195c1ffcc7afda4f32b34ab7f29c90545f068161`, fetched on 2026-12-09. Line
numbers below refer to that commit. This is source evidence, not runtime
qualification.

## Context

A hosted connector learns which agent called it, and under ADR 0270 which
verified human asked, but it cannot tell a turn the agent's own schedule
started from any other turn. A downstream deployment's ticket-triage
connector exposes poll and SLA tools that must run only on the agent's cron
hook. A live eval showed a person typing the poll trigger phrase in chat got
the model to call them. The prompt was the only guard.

Two tempting signals are not authority:

1. The absence of `X-Curie-Principal`. Requester identity is an operator
   opt-in that defaults off (ADR 0270 decision 1), and even when it is on,
   unverified senders, v1 authority answers and legacy mail turns run
   principal-less. "No principal means scheduled" is open by configuration.
2. The sender frame's `event: job`. It is prompt text the model reads, and
   it covers webhook turns as well as cron turns
   (`packages/aci-protocol/src/aci_protocol/turn.py:40`, `TurnSource.is_job`).

The facts that do establish a scheduled fire already exist, outside the
sandbox:

1. The cron loop is the only writer of `source = 'schedule'` hook run rows.
   `hook_runs` is unique on `(agent_id, name, slot_utc)` and its `source`
   column is constrained to `schedule`, `manual` or `webhook`
   (`apps/api/src/curie_api/models.py:5073`). Operator "fire now" writes
   `manual` (`apps/api/src/curie_api/routers/hook_fire.py:92`) and webhook
   wakes write `webhook`.
2. The loop enqueues a `QueuedTurn` with `source=CRON` and a `HookRunRef` of
   agent id, hook name and slot (`apps/worker/src/curie_worker/cron_loop.py:934`
   to `:944`, `turn.py:270`).
3. `HookRunRecorder.scheduled_authority` already checks that the referenced
   row is open at the agent's active deployment version
   (`apps/worker/src/curie_worker/hook_runs.py:214`). Today it only gates
   context-free cron turns on HTTP-identity bindings
   (`apps/worker/src/curie_worker/kernel/identity.py:135` and `:176`), and it
   does not check the row's `source`.
4. `HookRunRecorder.start_guard` re-reads the row under the per-hook advisory
   lock immediately before runner start (`hook_runs.py:141`,
   `kernel/hooks.py:211`).

The stream payload's `source` and `hook_run` only locate the row; the row
decides. That is the rule ADR 0258 already applies, and this decision reuses
it.

The caller token is minted per sandbox boot, not per turn
(`apps/worker/src/curie_worker/binding.py:1700` to `:1728`), and MCP headers
bind at boot. ADR 0270 decision 3 solved the same problem for requesters:
record the token's requester fact on the route, replace the sandbox when the
next turn needs a different fact (`kernel/claim.py:157` `_requester_change`,
`:176` `_boots_differently`), and defer a different requester rather than
let it steer a live turn (`claim.py:339`, `:805`). A schedule claim needs the
same treatment, because a warm hook sandbox carries its boot token into
whatever turn runs next on that thread.

The proxy verifies the `cct` signature and expiry before any header reaches
the connector (`apps/worker/src/curie_connector_proxy/caller.py:296` `_caller`,
`:379` `decide`), admits only the closed claim sets at `caller.py:59` to `:68`,
strips forged identity headers on every path (`server.py:114` to `:142`,
`_forwardable` at `:639`) and sets identity headers only after admission
(`server.py:1147` `_identity_headers`). The connector-side library
`curie-connector-auth` (`packages/connector-auth`) is the published receiver
package from ADR 0297.

## Decision

### 1. The schedule claim is minted only for a verified scheduled fire of an opted-in agent

`@spec CONNECTOR-SCHEDULE-1`

Add operator-owned agent setting `connector_schedule_claim`, default false,
with an expected-version write like `connector_requester_identity`. Agent-owned
access-filter writers cannot toggle it. It is independent of HTTP identity
mode and of `connector_requester_identity`. Malformed stored values read as
off. No plugin-format field is added.

The worker mints a `cct` carrying the schedule claim only when every one of
these holds at claim time, immediately before `boot_env`:

1. The agent's `connector_schedule_claim` reads true and the install has a
   caller signing key.
2. The delivery is not an approval resume, not an eval-stream item and not a
   factory WorkItemRun. These paths never call the schedule check.
3. `QueuedTurn.source` is `CRON`, `hook_run` is present, and
   `hook_run.agent_id` equals the resolved agent's id.
4. A new recorder read, `HookRunRecorder.schedule_attestation(ref)`, finds the
   exact row open (`outcome IS NULL`) with `source = 'schedule'` at the
   agent's active deployment version, using the same ranking as
   `scheduled_authority`. A `manual` or `webhook` row, a closed or reclaimed
   row, a row at another version, or a recorder error yields no claim.

Any failed condition mints the ordinary agent-only (or principal-bearing)
token and the turn proceeds. Absence is the safe default: a schedule-only
tool refuses. The check runs for every cron delivery of an opted-in agent,
whatever the binding's identity mode.

Human chat, mail, webhook, operator manual fire, approval resume, canary,
eval and factory turns therefore never carry the claim, whatever the
requester-identity setting, because none of them both arrives as `CRON` and
holds an open `schedule` row. A `QueuedTurn` forged onto the runs stream can
at most reference a row the cron loop already opened, and only while it is
open; write access to the runs stream is already platform-internal authority.

### 2. The claim is a closed `schedule` object in the `cct`

`@spec CONNECTOR-SCHEDULE-2`

The closed `cct` payload gains optional `schedule`, an object with exactly:

1. `hook`: the hook run row's `name`, a string of 1 to 256 UTF-8 bytes,
   compared exactly.
2. `slot_utc`: the row's slot as `YYYY-MM-DDTHH:MM:SSZ`, one spelling.

The token's existing `agent` claim names the agent. `schedule` is complete or
absent. Null, partial, empty, duplicate-key, unknown-key and incorrectly typed
forms refuse, as `principal` does. `schedule` never appears with `principal`
or with the `run`/`work_item` pair; the admitted `cct` claim sets become the
four ADR 0270 sets plus `{agent, exp, schedule}`. `ccr` and `ccu` never carry
it, so a bundled stdio server's declared route and an upload hold no schedule
authority. Adding it to `ccr` would need its own amendment of ADR 0240.

The existing worker Ed25519 key signs it. Keep the `cct` prefix, encoding and
all existing vector bytes. Add schedule-bearing and malformed cases to
`tests/vectors/connector-caller-token.json` and
`tests/vectors/connector-caller-refusal.json`. The proxy accepts the new set
before any worker mints it. An older proxy refuses the token as `invalid`,
which fails every tool on that sandbox closed, so the rollout order in the
implementation plan is mandatory.

Expiry is the fire's own execution window: at most mint time plus the turn's
runtime bound, the boot grace and the substrate claim timeout, and never more
than the existing 24-hour cap. Before runner start the kernel checks that the
turn's remaining runtime fits the token, as ADR 0270 decision 3's
`_bound_requester_turn` does, and bounds or refuses the turn otherwise. A
schedule token is never re-signed to a longer lifetime and never copied into
another fire.

### 3. A schedule-bearing route serves exactly one fire

`@spec CONNECTOR-SCHEDULE-3`

Record the token's schedule fact on the sandbox handle and durable route
record, beside the ADR 0270 requester fact, as a domain-separated digest over
the `schedule` object (`curie-cct-schedule-v1`), never the plaintext. Both
the Docker and Kubernetes substrate adapters and route serialization preserve
it. `_boots_differently` replaces a route whose recorded schedule fact differs
from the one this delivery's boot env carries, in either direction, and a
route with no recorded fact cannot prove a match. Because the slot is in the
digest, the next fire of the same hook cold-boots; a retry of the same fire
inside one delivery may reuse the route while its token covers the turn.

Treat a schedule digest as always enforced in `_requester_change`, so the
existing ADR 0270 handoff applies whatever the agent's requester setting:
while a schedule-bearing turn is live, any other input on that thread,
including a person's message, defers at the durable handoff instead of
steering, and the next turn replaces the sandbox. Jobs already never steer
(ADR 0079). Hook threads are per hook or per partition (ADR 0134), so this
rarely triggers, but the claim must not depend on that routing.

### 4. Only the proxy supplies the schedule header

`@spec CONNECTOR-SCHEDULE-4`

Add `X-Curie-Schedule` to the proxy's never-forwarded set, so every inbound
copy is dropped case-insensitively, including repetitions, on `cct`, `ccr` and
`ccu` paths. After signature, expiry and agent admission, `_identity_headers`
sets exactly one `X-Curie-Schedule` from an admitted `cct`'s verified
`schedule`, never on a route. Its value is the compact, sorted-key UTF-8 JSON
of the two-field object in unpadded base64url, the ADR 0270 encoding. A
forged signature refuses `invalid`; an expired token refuses `expired`; a
refusal never carries the schedule. Neither the token nor the header value is
logged.

The header is proxy-attested, trusted only on the connection from the
connector's own caller proxy (ADR 0178 decision 6), exactly like
`X-Curie-Principal`. Direct-Service traffic cannot establish a schedule.
Connector context owns the decoded value per HTTP request.

### 5. The connector library refuses before any side effect

`@spec CONNECTOR-SCHEDULE-5`

`curie-connector-auth` gains:

```python
@dataclass(frozen=True, slots=True)
class Schedule:
    hook: str
    slot_utc: str

def read_schedule(headers: Sequence[tuple[str, str]]) -> Schedule | None: ...
def require_schedule(headers: Sequence[tuple[str, str]],
                     hooks: frozenset[str] | None = None) -> Schedule: ...
```

`read_schedule` is the bounded strict reader: no header gives None; a
repeated header, a comma-joined value or any spelling other than the one the
proxy writes raises `ProofRefused("malformed")`. `require_schedule` raises
`ProofRefused("schedule_required")` when the header is absent, and
`ProofRefused("binding_mismatch")` when `hooks` is given and does not contain
the claimed hook. `schedule_required` joins the bounded refusal codes; the
existing 403 mapping, single `connector_proof_refused` log event and
no-identifier logging rules apply. The connector calls it first in the tool
handler, before reading arguments, touching storage or calling upstream, so a
refusal has zero side effects. The library also exports a framework-neutral
`schedule_only(hooks=None)` decorator over a handler taking the request
headers, which does the same. A shared vector file,
`tests/vectors/connector-schedule-header.json`, is read by the proxy's writer
and the library's reader.

The claim says this call came from the named fire. It carries no
entitlement, and it is not a nonce. A connector that must run a tool once per
slot dedupes on `(agent, hook, slot_utc)` itself.

## Realizing code paths

These name proposed owners, not shipped implementation.

1. API flag: `apps/api/src/curie_api/models.py::Agent`, a new Alembic
   migration, `schemas/agents.py::AgentUpdate`, `routers/agents.py::update_agent`
   and its CRUD writer, with `routers/agent_access.py::put_agent_access_policy`
   unable to change it. `cli/src/api.rs` and the agents command module expose
   operator set and JSON readback; regenerate schemas and manifests.
2. Token and proxy: `apps/worker/src/curie_worker/caller_token.py::mint`
   (new `schedule` parameter, mutual exclusion, bounds) and `unsigned_facts`;
   `apps/worker/src/curie_connector_proxy/caller.py::_caller`, `Decision`,
   `decide`, a `schedule_header_value` writer; `server.py::_NOT_FORWARDED` and
   `_identity_headers`. Update `docs/interfaces/connector-host/INTERFACE.md`.
3. Minting and routes: `apps/worker/src/curie_worker/hook_runs.py`
   (`schedule_attestation`), `kernel/lifecycle.py` at the boot-env block
   (`:1075` to `:1120`), `binding.py::BindingResolver.boot_env`,
   `kernel/claim.py::_boots_differently`, `_requester_change`,
   `_bound_requester_turn`, `sandbox/types.py::SandboxHandle` and
   `RouteRecord`, and both `sandbox/docker.py` and `sandbox/k8s.py`. The
   approval-resume path, `binding.py::_remint_requester_caller_token`,
   `claim.py::_cap_caller_token_to_deadline` and
   `eval/stream.py:813` must provably never mint or preserve a schedule claim.
4. Receiver: `packages/connector-auth/src/curie_connector_auth/` (`_wire.py`,
   `_errors.py`, `__init__.py`) and its tests.
5. End to end: a schedule-only tool on the reference hosted connector under
   `tools/identity-e2e`, and a scenario driving it.

## Required evidence at implementation

Record exact commands, candidate commit and observed outcomes.

1. Both production readers (proxy and `curie-connector-auth`) pass the shared
   positive and negative vectors, including tampering with each schedule field,
   `schedule` beside `principal` or a run pair, expired tokens, and forged or
   repeated inbound `X-Curie-Schedule` on `cct`, `ccr` and `ccu` requests.
   Each negative vector must refuse; a vector that the old reader also accepts
   fails the suite.
2. Worker tests with real Valkey and Postgres show no claim for each of:
   flag off, `manual` row, `webhook` row, closed row, row at a superseded
   version, wrong agent id, approval resume, eval item, and a human turn on a
   thread whose previous fire left a warm schedule route. That last case must
   show sandbox replacement, and a human message during a live scheduled turn
   must show deferral, not a steer.
3. The issue's end-to-end test, through real API, worker, runner, proxy and
   connector on a disposable install with the scripted runner model so the
   tool call does not depend on model behaviour: a person's chat turn that
   asks for the schedule-only tool reaches the connector without the header
   and is refused with `schedule_required` and no ledger entry; a cron fire of
   the same agent calls the same tool and succeeds, and the connector records
   the claimed hook and slot. Run on both substrate adapters. Then run the
   same pair once on the live-model tier.

## Consequences

1. A connector can gate a tool on the agent's schedule with one call and no
   prompt trust. The deployment that found this can run its triage hook in full
   mode once the claim ships and its operator sets the flag.
2. For opted-in agents every scheduled fire cold-boots its sandbox, since each
   slot needs its own token. History still rehydrates from the state store.
   Agents with the flag off keep warm hook sessions.
3. A scheduled turn that pauses for approval resumes without the claim, so a
   schedule-only tool cannot also be approval-gated. A tool reached through a
   bundled stdio route or a hosted peer call never sees the claim.
4. A copied schedule token can be replayed until its signed expiry, which is
   the fire's own window. There is no revocation store, as in ADR 0270.
5. Rollout order matters: proxies that accept the claim set and the receiver
   library ship before any worker mints. Rolling back minting makes
   schedule-only tools refuse, which is the safe direction.
6. Operator "fire now" cannot exercise a schedule-only tool. Testing one needs
   a real slot.

## Alternatives considered

1. Treat a missing principal as scheduled. Rejected: requester identity is off
   by default and many human turns are principal-less, so this is open by
   configuration.
2. Trust `TurnSource.CRON` or the `event: job` frame. Rejected: the first is
   a stream field only the row can confirm, the second is prompt text, and
   both cover webhook turns.
3. A hook-scoped token without the slot, kept on the warm sandbox for 24
   hours. Rejected: a copied bearer would authorize schedule-only tools for a
   day outside any fire, and the connector could not tie a call to a fire.
   The cold boot per fire is the price of a one-fire credential.
4. A per-turn credential delivered on the turn event and attached by the
   runner to MCP calls. Rejected: MCP headers bind at boot and ADR 0270
   alternative 2 already rejected mid-session header mutation.
5. Have the proxy look up the hook run row before forwarding. Rejected: the
   proxy has no database access, and adding one is the custody boundary ADR
   0270 alternative 3 declined.
6. Carry the claim in the ADR 0297 workload JWS. Deferred: that profile
   refuses unknown members, so it needs a versioned type and a receiver
   rollout. A later ADR can add it for proof-required connectors; the library
   helper's signature does not change.
7. A per-tool `schedule_only` flag enforced by the proxy. Deferred: the
   connector knows its tools' preconditions, and the library helper is enough
   for this issue. The proxy already parses tool names for grants, so this
   can be added later as defence in depth.
8. Mint for every scheduled fire with no opt-in. Rejected for now: it would
   cold-boot every hook fire for every agent with hosted connectors and bound
   every scheduled turn to its token window.

## Implementation plan

Each row is one agent run after acceptance. The kernel rule in
`apps/worker/CLAUDE.md` applies to run 4: one owner, adversarial review.

| Run | Scope | Depends on |
| --- | --- | --- |
| 1 | Token wire, proxy verification, strip and header, shared vectors, INTERFACE.md (paths 2) | None |
| 2 | `curie-connector-auth` `Schedule`, reader, `require_schedule`, decorator, refusal code (path 4) | 1 (vector file) |
| 3 | Operator flag, migration, API, CLI and readback (path 1) | None |
| 4 | `schedule_attestation`, minting, route fact, replacement and deferral, both adapters, never-mint paths (path 3) | 1 and 3 |
| 5 | Reference connector tool and end-to-end scenario, both adapters, then live tier (path 5) | 2 and 4 |

Runs 1 and 3 start together; 2 and 4 follow in parallel. Calendar time after
acceptance is about two to four days, set by run 4's adversarial kernel review,
CI and merge queue on `next`, and the disposable-install time for run 5. The
downstream deployment then needs a release that contains all five runs.

## ADR 0045 back-links on acceptance

Keep the prior bodies and Accepted status. Add a back-link immediately after
the status of ADR 0270 naming this partial amendment of decisions 2 and 4,
and after ADR 0178's status naming the added claim and header.

## Open questions for the maintainer

1. Should operator "fire now" (`manual` rows) carry the claim, perhaps with a
   distinguishing field? This Draft says no.
2. Is a per-agent operator flag the right opt-in, or should a cron trigger in
   the bundle declare it, which is a plugin-format change?
