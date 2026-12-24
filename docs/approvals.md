# Approvals: human-in-the-loop turns

A Curie turn does not have to end in an answer. It can end **paused**, waiting for a
person to approve or reject something, and resume later with their decision. This page
is the one prose home for that plane: how a request is raised, where the card goes, who
is allowed to resolve it, and what your skill has to do when the decision comes back.

The narrative "why" behind the shape lives in the ADRs, chiefly
[ADR-0010](adr/0010-approval-gates-and-human-in-the-loop.md) (the approval primitive)
and [ADR-0034](adr/0034-approval-authorizers-resolve-membership-in-the-api.md) (one
authorizer over swappable approver sets), extended by
[ADR-0106](adr/0106-an-approver-is-an-authenticated-principal.md) (authenticated
resolver identity and authorized self-confirmation). This page is the "how do I use it".

## The one-paragraph version

A run raises an approval. The worker persists a durable record, suspends the sandbox,
and posts one interactive card to the request route's **resolution** target. The route
may also name a **notification** target, which receives a text-only ping directing humans
to the configured approval channel without disclosing its identifier. An authenticated
principal resolves on the card, in the Console, or from the CLI; the platform derives the
person from that credential and authorizes them
**server-side**, wakes the suspended session with a platform-authored turn carrying the
decision, and the agent finishes the job it started. Nothing about the decision is
trusted from inside the sandbox, and nothing holds a worker slot while a human thinks.

## Two ways a turn pauses

Both end the turn with the same status and share the entire downstream lifecycle
(`runner/src/curie_runner/approval.py`).

**Policy gate.** When the session exposes the built-in `request_approval` tool (the SDK
name is `mcp__curie__request_approval`), the agent may use it for a step that genuinely
needs sign-off. It takes a one-line `summary` and an optional `route`. The call executes
nothing; it marks the turn. The skill should say the request is pending and end the turn.
The runner advertises this generic pager when a route is `grantableViaPolicy`, or when
the observed MCP surface has an action that may write (any tool not explicitly
`readOnlyHint=true`, including an unknown or unreachable surface) and no permission
gate already pages. An explicit `approvalPolicy` or `toolPolicy.approvalRequired` gate
is already a pager; keeping `request_approval` beside it raises a second card for the
same action (#2657). A bundle with no MCP tools, or only explicitly read-only MCP tools
and no grantable policy route, does not carry it: explain that the bundle cannot
perform the action instead of fabricating a remediation request. `readOnlyHint` is not authorization and does not change gates or
tool execution. When a live probe explicitly reports it as `true`, Curie also adds that
MCP tool's SDK-visible name to the read-only classifier: it emits no side-effect flag,
does not take the no-retry-after-side-effects path, and creates no receipt line. A
missing or `false` hint, an unknown surface, or a failed probe remains potentially
write-capable and is classified conservatively. Publication's dedicated approval flow
and the state tools remain independent.

**Permission gate.** Configuration marks a tool approval-required, and the runner denies
the call through its unscoped `PreToolUse` hook, with the SDK's `can_use_tool` callback as
the second line, before it runs. The denied call never executes. Two sources name gated
tools and they are unioned, never subtracted: the bundle manifest's `approvalPolicy`, and
the `CURIE_APPROVAL_REQUIRED_TOOLS` operator override. For the platform's own
`publish_changes` tool the in-sandbox tool body records the publication request (it
carries no publication authority) and the runner then ends the turn awaiting approval. The
CLI runs that body only after every PreToolUse hook allowed the call, so a call the
runner's precheck or any bundle hook denied records nothing: the model receives the
hook's reason and can correct the call in the same turn. A turn whose tool body ran but
recorded nothing, for example a malformed proposal never corrected, ends as a
`publication-unrecorded` classified failure rather than a clean `done`.

## Declaring routes in the bundle

A **route** is a name for a class of decision, declared in the bundle so it is versioned
with the agent. Today a route is declared as part of a gate
(`packages/plugin-format/src/plugin_format/models.py`):

```json
{
  "name": "deal-desk",
  "version": "0.2.0",
  "approvalPolicy": {
    "gates": [
      { "gate": "mcp__plugin_deal-desk_core__post_invoice", "route": "finance" }
    ]
  }
}
```

`gate` names the tool the runner intercepts; `route` names the approval route the
platform binds to a channel per deployment. Declaring a route this way means the runner
validates the model's `route` argument against it in-turn: an unknown route comes back
as a tool error naming the valid ones, so the model can retry inside the same turn
instead of burning it.

Policy gates do not grant a tool call after approval by default. Set
`"grantableViaPolicy": true` on a gate only when an approval should authorize one call to
that gate's tool on the resume turn. Grantable policy is unambiguous per route: every
grantable gate claiming one route must name the same tool. Repeating that same tool is
valid; assigning two distinct grantable tools to one route is rejected as
`approval_policy.grant_route_ambiguous`. This keeps the route-to-granted-tool mapping
single-valued rather than letting a model-selected request decide which tool receives the
one-shot allowance.

A grantable route whose tool is on a hosted connector behind the caller proxy is the
exception. The proxy forwards a gated call only with a grant bound to its exact arguments,
and a policy approval carries none, so the approved call could never run. The runner
refuses that `request_approval` in-turn, before any card, and tells the model to call the
tool directly. The permission gate then holds the call with its arguments on the card, and
the resume grant is bound to them. It is still one approval.

View what a bundle declares, offline and with no credential:

```bash
curie skill approvals
```

## Binding a route to a workspace

Declaring a route says nothing about where it goes. The binding is **operator-owned**,
per agent, and read fresh at resolve time so revoking an approver takes effect on the
next click rather than the next restart:

> **One exception, and it is the one worth knowing.** "Read fresh" holds for the
> binding itself and for `approvers.users`. Slack **user-group** membership sits
> behind a per-group TTL cache in the API (`slack_usergroups.py`, 60s by default
> via `slack_usergroup_cache_ttl_s`), because `usergroups.users.list` is a Slack
> Tier 2 method and a fetch per click would rate-limit a busy channel. So
> removing someone from a group can take up to that TTL to bite, where removing
> them from `approvers.users` bites immediately. Setting the TTL to 0 is the
> operator lever for a fetch per resolve.

```json
{
  "approval_routes": {
    "finance": {
      "resolution": {
        "kind": "slack",
        "address": "C0EXAMPLE3"
      },
      "notification": {
        "kind": "email",
        "address": "finance-approvals@example.com",
        "endpoint": "https://adapter.example.com/replies",
        "adapter": "mail"
      },
      "approvers": { "group": "S0123ABCD" }
    }
  }
}
```

Three independent axes, and keeping them separate is the point:

- **`resolution` is WHERE the one interactive card posts.** It is required and takes one of
  two forms: a fixed Slack channel, `{ "kind": "slack", "address": "C..." }`, or
  `{ "mode": "requesting_surface" }`, which shows the card in the conversation that asked,
  on whatever channel that is (see below).
- **`notification` is WHERE else humans are told.** It is optional. Its text includes the
  approval ID and directs humans to the configured approval channel without naming its
  kind or address. It has no interaction, buttons, action values, or other resolving
  affordance.
- **`approvers` is WHO may act on the resolution card.** Omit it and that Slack channel's
  members are the approvers, which is the zero-setup default. Notification recipients never
  become approvers merely by receiving the ping.

A Slack notification can use the gateway's default Slack identity. Any other notification kind
must store both `endpoint` and `adapter`; those transport details are write-only and are
redacted from API and `--list-routes` output. The target's `kind` and `address` remain visible.
A fixed resolution target stays Slack-only, and a notification never resolves anything.

### Answering where it was asked, including by email

This is
[ADR-0177](adr/0177-an-approval-is-answered-where-it-was-asked-including-by-email.md). A
route whose `resolution` is `{ "mode": "requesting_surface" }` puts its card in the
conversation that asked, the way an approval with no route already does. It cannot carry a
`notification`, since the card is already in the thread that asked. Who may answer follows
the channel the card lands on:

- **In Slack**, nothing changes: the channel's members, the route's user group, or its
  listed users, exactly as for any Slack card.
- **In an email thread**, only an address on the route's approver list may answer
  ([ADR-0177 amendment](adr/0177-an-approval-is-answered-where-it-was-asked-including-by-email.md#amendment-email-approver-lists)). The list
  is `approvers.emails`, separate from the binding's `allowed_callers`: being allowed to
  talk to the bot is not being allowed to approve what it does. A reply counts only when
  the mail adapter verified its sender (the same SPF, DKIM and DMARC check it applies to
  every message), the binding's `allowed_callers` admit that sender, and the verified
  address is on the list. The match is exact apart from case. Anyone on the list may
  answer, including the person who asked only if their own address is listed. An operator
  token, a console session and a Slack click cannot answer an email card.
- **With no list, nobody answers by email.** A routeless approval, or a route that lists
  no `emails`, raised in an email thread is escalated when it is raised instead of creating
  an approval that can only expire. So is a route that lists only Slack `users` or a
  `group`, since nobody on an email thread can prove to be one. Any other non-Slack channel
  has no approver list it can verify yet, so its approvals admit nobody.
- **The requester adds approvers** (ADR-0177 amendment A5). The request email names the route's listed addresses. If one of them is already on the thread (the person who asked, or the To or Cc of the asking message), it says they can answer. If none is, it asks the requester to reply all and add one or more of them, as many as they like. The first answer the platform accepts is final, and later answers are told it was already answered. A listed requester may approve their own request, as on Slack. The request email and the outcome are sent reply all, the requester always gets the outcome, and the bot never emails an approver who is not on the thread. The worker passes the listed addresses to the adapter as the card's `Approver` fields, for wording only.

`emails` is allowed only on a `requesting_surface` route, and may sit beside `users` or
`group`: a card shown in Slack reads only the Slack entries, and a card shown in email
reads only `emails`. A Slack card whose route lists only `emails` admits nobody. For
example, in a `--routes-from` file:

```json
{
  "confirm": {
    "resolution": { "mode": "requesting_surface" },
    "approvers": {
      "users": ["U0123ABCD"],
      "emails": ["approver@example.com", "second.approver@example.com"]
    }
  }
}
```

An adapter answers only approvals whose card went to one of its own bindings. Until a
channel's adapter renders the Approve and Reject request and reads the replies, its
approvals still only expire.

A route the bundle names but the agent never bound is **escalated to a human**, not
posted to the requesting channel. Silently widening a request to whoever happens to be
in the requesting channel is exactly the failure the gate exists to prevent, so the
platform refuses rather than guesses.

Since #2436, that same gap is also closed a step earlier, at configuration time. A route
the bundle declares with no entry in the agent's `approval_routes` now refuses the write
that would make it live: `POST /deployments` returns 422, a git push deploy or promote is
rejected with code `approval_routes.unbound`, and a bundle uploaded onto a version an
active deployment already references is refused too. The refusal names the unbound
route(s) alongside the ones that are bound. A bound route no bundle declares is still
accepted, so pre-binding ahead of a bundle bump remains supported. The check tests only
whether a binding is present, not whether it is valid; the worker's request-time
escalation above stays the backstop for a binding removed or corrupted after this check
ran. An `approval_routes` write, including `--clear-routes` or an empty routes file, that
would drop a route declared by any active deployment of the agent, in either environment,
is refused on the same terms.

Eval turns are explicitly exempt from that configuration-time check (#2447).
`POST /evals/trigger` boots a version's bundle for grading without creating a deployment,
so it does not run the declared-route binding check: a gated bundle whose route is unbound
is still accepted for an eval. This is deliberate, not an oversight: an eval is
non-interactive, so an escalation there leaves nobody waiting. The worker's request-time
escalation described above stays in place for eval turns as the backstop.

The `curie` verbs check the same join locally first, so the gap is reported before
anything is uploaded. `curie local deploy` and `curie cluster deploy` (including
`--all-targets`, `deploy-local`, and the SRE bot installer) read the routes the bundle
declares. After the agent is found or created, they refuse with exit 2 before a version
or bundle is sent, naming the unbound routes, the bound ones, and the
`curie <tier> approvals <agent> --route-resolution ...` command to run. A first deploy of
a gated bundle therefore creates the agent and stops there: bind the routes, then deploy
again. A route write (`--clear-routes`, `--route-resolution`, `--route-approvers`,
`--routes-from`) likewise refuses before the PATCH when an active deployment declares a
route it would remove. Both checks are advisory: when the CLI cannot read a manifest or a
deployment, it warns and sends the request, and the API decides.

Bind one from the CLI rather than by hand. A write REPLACES the whole map, so name
every route it should keep:

```bash
curie local approvals my-agent --routes-from approval-routes.json

curie local approvals my-agent --list-routes
```

A route's optional `expires_in_seconds` selects its decision deadline. An integer
from 1 to 315,360,000 seconds (ten years) chooses that duration; explicit JSON null
chooses no deadline. Omit the field to keep the producer's duration, including its
existing null meaning.
Session requests default to 24 hours when the route has no override. Booleans,
zero, negative values and fractional numbers are refused. The API freezes the
chosen deadline at creation, so retries and later route edits do not move it.
Publication and remediation keep their independent deadline policies.

Set route `remind_every_s` to a positive integer to receive periodic reminders
under the existing approval card. Omission or null disables reminders. The API
freezes the interval and first due time at creation; route edits affect future
approvals. Reminders and decision deadlines are independent. After an outage,
the next interval starts from the sweeper's current database time rather than
replaying missed intervals. A claimed reminder can be lost if publication fails;
a later due interval remains scheduled. Redelivery after an uncertain send can
produce another non-interactive reply.

Roll out reminders in this order:

1. Deploy compatible API readers, workers and mail adapters everywhere while
   `CURIE_APPROVAL_REMINDERS_ENABLED` remains false. Every consumer in the runs
   group must understand reminder entries before publication is enabled.
2. Configure `remind_every_s` only after all API and worker route readers are
   compatible. Older readers refuse this key. Complete pending reference
   retention as described below.
3. Enable `CURIE_APPROVAL_REMINDERS_ENABLED=true` on the API replicas. A disabled
   API neither claims nor publishes reminders. The existing approval sweeper
   interval controls how often due reminders are checked.

For rollback, disable publication on every API replica, wait for those replicas
to finish their current sweep, and drain all reminder entries through compatible
workers in the runs group, including pending deliveries. Remove the route key
before restoring incompatible API or worker readers. Keep compatible reference
owners until pending approvals settle. Do not restore old workers while reminder
entries remain available to that consumer group.

Reminders reuse the card's stored transport, endpoint, identity and thread. They
perform no eligibility lookup and contain no approval action or new email answer
reference. Email reminders reply to the original thread participants and can be
sent after the original turn has completed;
answers still use the original live reference and ordinary signed sender proof.
Missing card destinations are logged and skipped, and never create a new card.
The CLI cluster-message relay skips reminders because its bounded reply bucket
must retain capacity for the resumed answer. Use a fixed-channel or email card
for reminder delivery.

Deploy compatible API readers and workers before writing deadline keys. Complete
the [reference-retention rollout](../apps/worker/README.md#approval-deadline-and-reference-retention-rollout)
so pending cards, notices and reply-placement references survive the whole pending
lifetime. Terminal settlement starts a fresh 14-day retention window before card
delivery; failed edits keep their references within that window. A no-deadline
request still needs current answer authority. Removing its route can strand it
until the binding is restored or an operator rejects it through recovery.

The strict `--routes-from` JSON uses the complete binding shape shown above and is the only
way to declare a notification, including the `endpoint` and `adapter` required for a
non-Slack target. `--route-resolution` and `--route-approvers` can override resolution and
authority from that file; the latter takes `users:U0123ABCD,W0456DEFG` or `group:S0123ABCD`.
`--clear-routes` removes every binding, but only when no active deployment for the agent
declares one of the routes being removed; otherwise the write is refused, naming those
routes. A `--routes-from` file containing `{}` clears every binding too, the same as
`--clear-routes`, and is refused on the same terms. To clear a gated agent's routes, first
end every still-active deployment whose bundle declares one of them (`DELETE
/deployments/{id}`), then clear. Deploying a version that declares no gates is not enough:
deployments append rather than stop earlier ones, so an older active deployment still
declares the route and the preflight still refuses. The retired `--route` flag and
`channel` JSON key are not accepted. Nothing is written unless every entry parses, so a
typo cannot leave a half-written map behind.

## Per-request approver selection (ADR 0271)

Some approvals need a different set of approvers each time, chosen by the connector
that raises them rather than fixed on the route. [ADR 0271](adr/0271-per-request-approver-sets-and-separation-of-duties.md)
lets an operator register a signing key on one approval route for one connector tool.
The connector then signs a short-lived ticket naming the approvers for that request.
The platform checks the ticket when the approval is created. This section covers
registering and reading back that selector. The wire format of the ticket is in the
[connector host interface](interfaces/connector-host/INTERFACE.md#per-request-approval-tickets-adr-0271).

Answer and resume authority and separation of duties are enforced. A dynamic approval, and
a static route that enforces separation, is answered only through the HTTP identity answer
path, which accepts a Slack answer or an email reply carrying its registered receiver's
signed answer proof. The legacy approver-set resolution without that proof, and operator
principals (including the CLI's operator-principal resolution), are refused. On every such
route the answering human must have a canonical active identity at answer and again at
resume, and resume requires that same person. For a dynamic approval the answering human
must also be one of the stored selected approvers, still inside the route's registered
ceiling (the pinned approver role plus `ceiling.users`), with the registration still present
for the same connector, tool and key id. A static route that enforces separation has no
selector: any approver its existing route and role rules admit may answer, subject to the
separation rules below. A dynamic approval's selection never changes after creation:
widening the ceiling or changing the connector's source never admits
someone who was not selected, and revoking a selected person, removing the registration or
rotating the key refuses.

Requester exclusion is on by default, and omitting `separation` on a selector route excludes.
The requester is matched as the canonical human (issuer and subject), not a channel alias. A
member of the route's `exempt_group` who is the requester may answer; removal from the group
refuses, and a group that cannot be read refuses as 503 `authority_unavailable`. An explicit
operator opt-out (`separation` with `exclude_requester` false, written through the versioned,
audited route write) lets an eligible requester approve and records an
`approval_separation.changed` audit row. An agent-owned write cannot opt out: the access
policy (`PUT /agents/{id}/access-policy`) refuses a body carrying `separation` or
`approval_routes`, and the stored separation is unchanged. Operator principals are refused on
dynamic routes and on static routes
whose binding enforces separation, before any approver-set shortcut, even when the route
binds an explicit `approvers.users` list.

Refusals answer 403 `caller_not_allowed` or 503 `authority_unavailable`. Each writes an audit
row (action `denied` at answer, `resume_refused` at resume) whose evidence names a stable code
from `apps/api/src/curie_api/approval_selection.py`:

1. Route and registration: `selection_route_missing`, `selection_registration_invalid`,
   `selection_registration_changed`, `selection_key_revoked`, `separation_policy_invalid`.
2. Actor and selection: `selection_snapshot_invalid`, `selection_actor_not_canonical`,
   `selection_actor_not_selected`, `selection_actor_outside_ceiling`, `selection_actor_changed`
   (the person at resume is not the one sealed with the answer).
3. Separation: `separation_requester_unknown`, `separation_actor_unknown`,
   `separation_requester_excluded`, `separation_exemption_unavailable` (the 503 case).

A dynamic approval's card, the pending notice and the API's `display_summary` describe the
tool and arguments the platform stored at creation, including request IDs. The preview omits only
the top-level opaque `approval_ticket`. It quotes string values and escapes semicolons within
values to distinguish their content from field separators. It also escapes Unicode control
characters and line separators that could reorder text or insert a line break.
When the details exceed the preview limit, shorter fields appear first and a notice directs
approvers to the original request.
A bundle's gate summary or the model's wording never replaces the stored arguments. When an
approved call runs, the connector proxy spends its grant once and passes the grant id to the
connector as `X-Curie-Grant-Verified`, so a connector can refuse an execution call that was
not approved.

### Registering a selector

Registration is part of the route binding. Add `approver_ticket` (and optionally
`separation`) to the route in the JSON you pass to `--routes-from`:

```json
{
  "approval_routes": {
    "ledger_post": {
      "resolution": { "kind": "slack", "address": "C0EXAMPLE1" },
      "approver_ticket": {
        "connector": "ledger",
        "tool": "post_entry",
        "key_id": "ledger-selector-1",
        "public_key": "<unpadded base64url of a 32-byte Ed25519 public key>",
        "ceiling": {
          "approver_role_version": 4,
          "users": [
            { "issuer": "https://idp.example.test", "subject": "alice@example.test" }
          ]
        }
      },
      "separation": { "exclude_requester": true }
    }
  }
}
```

```bash
curie cluster approvals my-agent --routes-from routes.json
curie cluster approvals my-agent --routes-from routes.json --routes-expected-version 5
```

`ceiling.users` is optional (1 to 128 unique entries) and narrows the pinned role to
those exact people. `connector` is the declared hosted connector name, and `tool` is the
exact upstream tool name. The key is the public half only; the private key stays with the
connector.

Prerequisites, all checked on write:

1. The agent's requester identity flag (`connector_requester_identity`, ADR 0270) is on.
   Without it the write is refused `approver_ticket_requires_requester_identity`.
2. The agent has a restricted approver role in its access policy, and the write names that
   policy's current version in `ceiling.approver_role_version`. The platform copies the role
   as it stands at that version into the registration (`ceiling.approver_role`, returned on
   readback). A later change to the agent's access policy never rewrites the copy, so a role
   widened after registration does not widen the ceiling. To adopt the new role, write the
   registration again naming the new version. A stale version is refused
   `stale_role_policy_version`. An absent policy or approver role, an unrestricted role, or
   one with no entries is refused `approver_ticket_ceiling_invalid`.
3. At least one deployment is active, and every active deployment's bundle gates the exact
   connector tool on this route, so the tool name resolves to this route under the bundle's
   last-declaration-wins rule. Otherwise the write is refused `approver_ticket.bundle_gate_mismatch`
   or, with no active deployment, `approver_ticket.no_serving_bundle`. The same check runs
   when you deploy or upload a bundle, so a later deploy cannot move the gate off the route.
4. A connector and tool pair is registered on at most one route (`approver_ticket_pair_conflict`).

Once registered, the tool is locked to its route: an approval for it on any other route, or
without a route, is refused `approval_route_locked`. Both creation paths check the route map
again on the agent row they lock for their final write and hold that lock until the approval
is committed. The registration takes the same lock. A registration that lands while an
approval is being created is therefore judged by that creation, or waits for it to commit.

### The shared configuration version

Selector and separation writes and the requester identity flag compare-and-set on the same
agent value, `connector_requester_identity_version`. A route write that registers, replaces or
removes a selector, that writes or removes a `separation` on any route, or that edits a map
already holding either, must carry the version you read. With
`--routes-from`, the CLI reads the current version in the same command and sends it as
`approval_routes_expected_version`, so ordinary use needs nothing extra. Pass
`--routes-expected-version N` to pin the version you reviewed instead; if the agent has moved
on, the API refuses `approval_routes.version_conflict` and writes nothing. A write that
omits the version is refused `approval_routes.expected_version_required`. The flag can only
be turned off after every selector is removed (`requester_identity_selector_registered`),
and two writers holding the same version cannot both commit. Route writes that involve
neither a selector nor a separation are unchanged and do not bump the version.
`--routes-expected-version` is accepted only alongside a route write flag.

### Requester exclusion

`separation` decides whether the person who asked may approve their own request. It can sit
on any route, with or without a selector.

On a route that registers a selector, exclusion is the default: omitting `separation` stores
and returns `{"exclude_requester": true}`. Setting `"exclude_requester": false` is the audited
opt-out for routes where one person may legitimately do both. Only that explicit operator
write opts out; omission never does.

On a route without a selector, `separation` is stored as written. `{"exclude_requester": true}`
turns on static exclusion, so the person whose turn raised the approval cannot approve it.
Omitting `separation` keeps ordinary self-confirmation (ADR 0106).

`exempt_group` names one identity provider group, by its canonical `issuer` and stable group
`id`, whose members are exempt from the exclusion:

```json
"separation": {
  "exclude_requester": true,
  "exempt_group": { "issuer": "https://idp.example.test", "id": "finance-leads" }
}
```

It is valid only beside `"exclude_requester": true`. An exemption without exclusion is refused
422, and so is `exempt_group` anywhere other than inside `separation`. The issuer is 1 to 2048
UTF-8 bytes and the id 1 to 256, with no surrounding whitespace or control characters.

Rules, all checked on write:

1. A route map that carries a `separation` on the stored or the proposed side is a versioned
   write. It must send `approval_routes_expected_version`, and every accepted one bumps it.
2. Static exclusion and any `exempt_group` need verified requester identity: the tenant's HTTP
   identity selection, and at least one of the agent's bindings listed in an operator receiver
   registration of the running API. This is the same prerequisite as the requester identity
   flag. Without it the write is refused `approval_separation_requires_http_identity` and
   nothing is stored. The whole map being written is judged, so a write that only keeps an
   existing static exclusion or exemption is judged again. A selector route's default
   exclusion needs nothing more, because the registration already needs the requester identity
   flag.
3. `separation` cannot be set when an agent is created; `POST /agents` refuses it 422. Create
   the agent, then write it.
4. Only this operator route write changes `separation`. The agent-owned access policy writer
   has no separation field and refuses a body that carries one (422), so an agent can never
   opt out of exclusion itself.

Each route whose effective `exclude_requester` or `exempt_group` changes writes one
`approval_separation.changed` identity audit row with actor `operator`. It names the route,
the old and new `exclude_requester`, the old and new `exempt_group`, the old and new
configuration version, and on a selector route the selector's key id, connector and tool. A
selector registered with `separation` omitted records no change, because exclusion is its
default; an opt-out or an exemption at registration does. Removing a selector or a static
exclusion records the change back to self-confirmation. Each registration, replacement and
removal of a selector also writes its own `approver_ticket.registered`,
`approver_ticket.replaced` or `approver_ticket.removed` row with the route, key id, connector
and tool, the old and new configuration version, and the old and new pinned role version. The
public key bytes are never audited beyond the key id.

### Reading it back

```bash
curie cluster approvals my-agent --list-routes --json
```

The readback shows each registration with its key id, public key, ceiling (including the
pinned `approver_role` and its version) and the effective `separation`, with its
`exempt_group` when one is set. Edit that output and
feed it back through `--routes-from` to change an unrelated route: a registration identical
to the stored one, with its pinned role echoed back or omitted, keeps its existing pin and
is not judged against the current policy version.

### The creation-time ceiling rule

When the connector raises a dynamic approval, the platform proves each selected approver is
inside the pinned ceiling before storing anything. Each selected approver must be a known,
active human in the platform's identity records and must be named by exact issuer and
subject in the pinned role. When `ceiling.users` is set, the approver must also be listed
there. `ceiling.users` only narrows the pinned role; it never admits someone the role does
not name. Group entries and surface-account entries never match at creation, because the
platform cannot establish group membership or an account association for someone who is not
present in the request.

The consequence: if the pinned role names approvers only by group, with no issuer and
subject entry, every dynamic approval is refused `approval_ticket_outside_ceiling`, even
when `ceiling.users` names the selected people. Name approvers by issuer and subject in the
approver role, and optionally narrow them with `ceiling.users`, until a subject-keyed
identity lookup exists. The answer-time check will use fresh identity facts, so this limit
applies to creation only.

### The requester must be current at creation

Ordinary approval creation admits a sender named by a surface-account entry of a migrated
invocation role even when the fresh identity lookup does not resolve, finds the account
inactive, or resolves it to a different person. A dynamic approval never relies on that
exception. The fresh lookup at creation must resolve the sender to an active human whose
issuer and subject equal the requester the original invocation sealed, and the final write
rechecks that person in the same transaction. Anything else is refused
`caller_not_allowed`, and nothing is stored or spent.

### Older API versions and downgrades

Migration 0153 is an expand, so an API from before it keeps serving during a rolling upgrade
and after an application rollback. That version knows nothing of selectors, so the database
itself refuses what it could otherwise do:

1. Record the registered tool on a looser route, with no route, or as an ordinary approval,
   record another tool on the registered route, or record a ticket on a route that registers
   none.
2. Turn the requester identity flag off while a selector is registered.
3. Approve a dynamic approval. From migration 0156, storage accepts that only from a
   transaction the enforcing answer owner marked, in its final commit, after the selected
   approvers, the ceiling and separation passed. An older API never marks it, so it cannot
   approve one; rejection and expiry are unaffected.

An older version sees these as failed writes, so the action fails closed. Removing a
registration through an older API is not refused. It writes no selector audit, and the
tool becomes ordinary again.

Downgrading the database below 0153 is refused while any dynamic approval or registered
selector exists. A downgrade would drop each dynamic approval's selection and its spent
ticket nonce, so the row would read back ordinary and its ticket could be used again. Roll
the application forward instead.

## Source acknowledgement for transcribed requests (ADR 0297)

A connector whose preparation tool works from a document a model transcribed can require
the approving human to confirm they checked that document. The connector signs a `cat2`
preparation ticket that carries `ai_transcribed` and, when it is true, the exact
`source_revision` of the document. The agent passes the ticket in the gated call's
`approval_ticket` argument, as with a selector ticket.

### Registering a source signer

Add `source_ticket_signer` to a route that lists its approvers explicitly:

```json
{
  "approval_routes": {
    "records_change": {
      "resolution": { "kind": "slack", "address": "C0EXAMPLE1" },
      "approvers": { "users": ["U0EXAMPLE1", "U0EXAMPLE2"] },
      "source_ticket_signer": {
        "connector": "records",
        "tool": "post_change",
        "key_id": "records-source-1",
        "public_key": "<unpadded base64url of a 32-byte Ed25519 public key>"
      }
    }
  }
}
```

The write needs the requester identity flag on, an `approvers.users` list, and the same
bundle gate check as a selector. A connector and tool pair holds either an `approver_ticket`
or a `source_ticket_signer`, never both. Registering the signer adds no approver selection
and no requester exclusion; a `separation` rule on the route still applies. The tool is
locked to its route the same way a selector's is.

### Creating and answering

At creation the API verifies the ticket's signature, key, route, connector, tool,
requester, argument digest, freshness and single-use nonce, and requires its `approvers` to
be empty. A missing, stripped, altered or replayed ticket refuses creation. The approval
stores the signed provenance.

Approving a flagged approval needs an acknowledgement of exactly the stored revision.
Rejection never does, and an approval whose ticket says `ai_transcribed: false` needs none.

1. Slack: the card shows the revision and an unchecked "Verified against the source
   document" checkbox. Approve submits the acknowledgement only while it is checked,
   including through the note dialog.
2. CLI: `curie cluster approvals <agent> --list` shows the revision, and
   `--resolve <id> --source-revision <revision>` acknowledges it.
3. Console: the approval detail shows the revision and the same checkbox.

A missing or different acknowledgement is refused `403 source_ack_required` and the
approval stays pending. The check runs only after the resolver is admitted, so a caller who
may not answer gets its ordinary refusal. Listed operators and console sessions answer only
on a route that also names the tool in `proof_required_tools`.

### Upgrades and downgrades

Roll the channel gateway (the dispatcher image) before or together with the worker. An older
gateway refuses a card that carries a source revision, so a newer worker paired with it
cannot post the card.

Migration 0202 is an expand. The database refuses an approved flagged row without the
matching acknowledgement and turning the requester identity flag off while a signer is
registered, so an older API fails closed. Downgrading below 0202 is refused while any
flagged approval or signer registration exists; roll the application forward instead.

## Withdrawing a request from its connector

A requester can withdraw a request inside the connector that prepared it after Curie
already posted the approval card. The connector reports that withdrawal to Curie, and the
approval settles as `withdrawn`: a terminal outcome distinct from an approver's
rejection and from a deadline's expiry. It works for any approval created from a
connector ticket: a selector ticket on a dynamic route, or a `cat2` source ticket on an
explicit-users route. Reply wire 1.6 is not needed; when the approval's originating
binding is on reply wire 1.6, the withdrawal also queues one status-only `withdrawn`
update for it.

### The signed request

```http
POST /v1/connector-proofs/approval-withdrawal
X-Curie-Connector-Proxy-Auth: <the registration's proxy assertion>
Content-Type: application/json

{
  "tenant_id": "<the ticket's tenant_id>",
  "agent_id": "<the ticket's agent_id>",
  "connector": "<the ticket's connector>",
  "nonce": "<the ticket's nonce>"
}
```

The route accepts only HTTPS and only the hosted connector registration's proxy
assertion ([ADR 0297](adr/0297-connectors-verify-the-caller-and-the-human-decision.md)),
the same `X-Curie-Connector-Proxy-Auth` the exchange and redemption routes take, signed
with the key registered at `PUT /agents/{agent_id}/connectors/{connector}/proxy-key`.
Cleartext HTTP is refused `403 https_required`, and a missing, malformed, expired or
unverifiable assertion `401 invalid_proxy_auth`, before the body is read. The body is
closed: an unknown field is `422`.

### Exact correlation

The four body fields repeat claims the connector signed into its preparation ticket
before any approval or card existed. `tenant_id`, `agent_id` and `connector` must equal
the authenticated registration's own tenant, owning agent and connector name, or the
request is refused `403 binding_mismatch`. The approval is the one row of that agent
whose stored ticket nonce and connector name match: `selection_nonce` beside
`selection_connector` on a dynamic row, or the nonce and connector in the source
provenance of a source-ticket row. A nonce is single use per agent, so it names exactly
one request. Curie never selects by resource, summary text or the latest card, and a
request that matches nothing is `404 approval_not_found`. A registration cannot withdraw
another connector's or another agent's request.

### Outcomes and retries

| Response | Meaning |
| --- | --- |
| `200 {"status": "withdrawn", "resolved_at": ...}` | The request is withdrawn. |
| `409 {"detail": {"code": "approval_settled", "status": "<status>"}}` | Another outcome already won: `approved`, `rejected` or `expired`. Nothing changed. |
| `403`, `404`, `422` | Refused as above. Nothing changed. |
| `503 authority_unavailable` | Curie could not verify or write the row. Nothing changed; retry. |

Withdrawal, an approver's answer and the deadline serialize on the approval row, so
exactly one wins and a settled outcome is never overwritten. A request whose deadline
has passed reports `expired` even before the expiry sweep records it. Retrying after a
lost response is safe: an identical request for an already withdrawn approval answers
`200` with the original `resolved_at` and changes nothing. Every response carries
`Cache-Control: no-store`.

### What withdrawal does

The withdrawing transaction records the status, clears reminders, and appends one
`withdrawn` audit entry whose actor is the connector's URN. It names no resolver: the
requester is never recorded as an approver. Approval identity checks for selected
approvals are kept, and a sealed approval is resealed in the same commit.

When the approval's originating binding (the reply route stored at pause time) is on
reply wire 1.6, the same transaction queues one status-only update with
`approval_state` `withdrawn`, which the worker delivers to that route. A retry of an
already withdrawn request queues nothing more, and a binding on NULL or `"1.5"` is sent
nothing.

The card stops working at once. Approving or rejecting it, from Slack, email, the CLI or
the console, is refused `409` with "the request was withdrawn by its requester and can no
longer be resolved", and no grant can be registered or redeemed, because only an
approved request carries one. When the session resumes, the worker settles the posted
card in its withdrawn form: a Slack card is headed `Withdrawn`, loses its buttons and names
no resolver, and an email card gets one follow-up saying the requester withdrew it.

The suspended session receives one platform-authored turn that begins `[approval
withdrawn]`, tells the model not to perform the gated action, and carries no grant. It
uses the same resume event id as an answer or an expiry. The worker claims that id while
the turn runs and keeps a done marker for it for one day (`idempotency_ttl_s`), and a copy
of the event that arrives while either is held runs nothing. If the API stops between the
commit and that wake, the resume reconciler publishes it after the restart. If the API
stops after the wake reached the stream but before it was recorded, the reconciler appends
a second copy, as it does for an answer or an expiry in that window, and the worker drops
it. The reconciler publishes an owed wake only while the approval was resolved less than
`RESUME_RECONCILER_MAX_AGE_SECONDS` ago (one day by default, never more than the worker's
done marker). Past that it settles the row without a wake and logs a warning, because a
turn that already ran could no longer be told apart from one that never did. So a wake
that never reached the stream and was still owed a day later is not delivered: the
session does not resume. A connector retry never publishes a wake.

## Reporting grant status from its connector

An approved request becomes a grant inside the connector that prepared it, and that grant
later changes: the connector applies it, revokes it, lets it expire, or fails to apply
it. A channel adapter on reply wire 1.6 renders that grant state beside the approval
([ADR 0309](adr/0309-structured-approval-and-grant-status-on-reply-wire.md) decision
4.3), so the connector reports each transition to Curie. The report is display only: it
changes no approval, mints or redeems no grant, and carries no authority.

### The signed report

```http
POST /v1/connector-proofs/approval-grant-status
X-Curie-Connector-Proxy-Auth: <the registration's proxy assertion>
Content-Type: application/json

{
  "tenant_id": "<the ticket's tenant_id>",
  "agent_id": "<the ticket's agent_id>",
  "connector": "<the ticket's connector>",
  "nonce": "<the ticket's nonce>",
  "grant_state": "applied",
  "request_id": "<optional, up to 128 characters>",
  "resource": "<optional, up to 256 characters>",
  "level": "<optional, up to 64 characters>",
  "duration": "<optional, up to 64 characters>"
}
```

`grant_state` is one of `applied`, `revoked`, `expired` or `failed`. The four display
details are optional, and when present must be nonempty. Authentication and the closed
body are exactly as for a withdrawal: HTTPS only, the registration's proxy assertion, and
`422` for an unknown field or an unknown `grant_state`.

### Correlation

The report names its approval exactly as a withdrawal does. `tenant_id`, `agent_id` and
`connector` must equal the authenticated registration's own, or the report is refused
`403 binding_mismatch`, and the approval is the one row of that agent whose stored ticket
nonce and connector name match. The report is scoped strictly to the registration's
agent, tenant and connector: another tenant's, another agent's or another connector's
approval answers the same `404 approval_not_found` as a nonce that matches nothing.

### Outcomes

| Response | Meaning |
| --- | --- |
| `200 {"approval_state": "approved", "grant_state": ..., "queued": true}` | Accepted, and one status update is owed to the approval's reply wire 1.6 binding. |
| `200 {"approval_state": "approved", "grant_state": ..., "queued": false}` | Accepted; the approval's originating binding is not on reply wire 1.6, so nothing is sent. |
| `403 binding_mismatch` | The body names another tenant, agent or connector than the registration. Nothing written. |
| `404 approval_not_found` | No approval of this registration matches the nonce. Nothing written. |
| `409 {"detail": {"code": "approval_not_approved", "status": "<status>"}}` | The approval is `pending`, `rejected`, `withdrawn` or `expired`. Nothing written. |
| `422` | The body is not a valid report. Nothing written. |
| `503 authority_unavailable` | Curie could not read or write the row. Nothing written; retry. |

Each accepted report on a reply wire 1.6 binding queues one status-only update with
`approval_state` `approved`, the reported `grant_state` and details, a fresh
`delivery_id` and the approval's next `sequence`. A report identical to any earlier
report of the approval (same `grant_state`, `request_id`, `resource`, `level` and
`duration`) is recognised as already recorded and answers `200` with `queued` true and
queues nothing more, so a retry after a lost response is safe even when a later
transition was reported in between. A connector distinguishes a genuinely new transition
with the same state by its `request_id`. Grant updates carry the display name of the
approver the approving answer verified, read from the approval itself, so it is present
even when the binding moved to reply wire 1.6 after the approval; it is null when no
name resolves. Only a binding on reply wire 1.6
receives updates. The worker delivers each one to the approval's stored reply route, even
after the turn that asked for the approval has completed, retrying with the same
`delivery_id` and `sequence`. Every response carries `Cache-Control: no-store`.

## Delivering the card to the selected approver's DM (ADR 0272)

A dynamic route can send its one card to the selected approver's Slack DM instead of a
channel. [ADR 0272](adr/0272-approver-dm-delivery-uses-one-selected-recipient.md) adds a
third `resolution` form:

```json
{ "mode": "approver_dm", "identity": "default" }
```

`identity` names the Slack bot identity that posts the card (`default` is the default app,
and is stored as written). The route write refuses, with a 422 whose detail carries the code:

1. `approver_dm_static_route`: the same route registers no `approver_ticket`. Only a
   dynamic approval has one selected person to deliver to.
2. `approver_dm_notification`: the route carries a `notification`. The card goes only to the DM.
3. `approver_dm_receiver_missing`: the tenant has no active Slack identity of that name, or
   the API registers no receiver for it.

At creation the worker sends `card_channel: null`, and the API requires exactly one selected
approver with exactly one recipient account on the receiver's installation and Slack
workspace. It looks that account up through the HTTP identity provider (purpose `approval`)
and requires it to resolve to the selected person as an active human. The final write
rechecks the receiver registration, its identity, installation and namespace rows, the
provider configuration and the recipient facts, which must still be inside their freshness
window. Creation refuses `approver_dm_requires_dynamic`, `approver_dm_recipient_count`,
`approver_dm_account_missing`, `approver_dm_wrong_installation`,
`approver_dm_account_unresolved` or `approver_dm_receiver_missing`, a change between the
lookup and the write answers 503 `authority_unavailable`, and nothing is stored or spent.
The creation response carries `delivery` (mode, identity, installation and the recipient's
Slack user id). The key is present only for a DM approval, and a duplicate creation
recomputes it from the stored row.

The selected approver does not need to have messaged a bot first. When the tenant holds no
principal for them yet, the final write records one from that same verified lookup, through
the lifecycle application an invocation uses, so the issuer, subject, kind and status come
from the identity provider and never from the ticket. The lookup runs after the requester's
own check, at a lifecycle generation the write then requires unchanged. An existing principal
is left as it is: a disabled or revoked one still refuses
`approval_ticket_approver_inactive` until the person's own turn or answer observes them
active. Any later refusal, such as `approval_ticket_outside_ceiling`, rolls the new principal
back with everything else. A dynamic route that is not a DM route makes no recipient lookup,
so it still needs each selected person to have an active principal.

The worker posts one card with the recipient's user id as the channel and registers the DM
channel Slack returns through `POST /v1/internal/identity/approvals/{id}/card` (worker token
only). Registration binds the approval id, the original creation context, the bot identity
and the recipient. It stores the channel in `card_channel`, reseals the row's continuity
context (only the record digest changes) and writes one `card_registered` audit row, all in
one commit. An identical retry answers `duplicate: true`; a different channel, identity or
recipient answers 409 `approval_card_conflict`, judged against the committed registration,
not the current route. A row that already settled answers its status without writing, so the
worker settles the posted card at once. A row whose sealed record no longer matches answers
409 `approval_provenance_conflict` and is never resealed.

Until registration, `card_channel` is unset and every answer refuses; there is no fallback to
the requester's thread. After it, an answer must come from the registered DM channel, through
the recorded bot installation, by the selected person, under every ADR 0271 check. Operator
principals and email replies are refused. The requester's thread gets a non-interactive
pending notice and the outcome.

When an `approver_dm` approval originates from a restricted email binding under answer policy
version 2 ([ADR 0306](adr/0306-http-approvers-need-no-invocation-access.md)), the API resolves
the Slack approver's verified identity-provider email server-side and checks it against the
originating binding's `allowed_approvers` list at answer time and on every resume check. The
answer and resume fail closed when no verified email resolves, when that email is not listed,
or when `allowed_approvers` is empty; an open `allowed_approvers` (`null`) adds no binding
restriction. Pending version 1 approvals retain the live caller intersection unchanged. To let
a cross-channel Slack DM approver answer on a restricted email binding, migrate to answer
policy version 2, list the approver's verified email in `allowed_approvers` through
`PUT /agents/{agent_id}/channels/approvers`, cancel any stranded version 1 approval, and issue
a new request.

Rollout is readers first. API, worker, dispatcher and CLI versions from before ADR 0272
refuse the mode, so roll the release out everywhere and drain old card writers before any
operator writes an `approver_dm` route. The worker creates a DM approval only when
`CURIE_APPROVAL_PENDING_RETENTION_ENABLED` is on and the ADR 0273 decision 4 reconciliation
has completed, because a pending DM card reference must outlive the 14-day default. A
rollback first needs every DM route removed and every pending DM approval settled.

## Who may resolve

One authorizer decides, and the swappable part behind it is the approver set
(`apps/api/src/curie_api/authorizer.py`, `apps/api/src/curie_api/approvers.py`). The
precedence is fixed: `users` beats `group` beats channel membership.

| Declared | Set | Lookup | Eligible principal |
|---|---|---|---|
| nothing, and the route is bound (or the approval has no route at all) | `SlackChannelMembers` | none, the attested card channel is the proof | authenticated `chat` only |
| nothing, and the approval names a route that is **not** bound | `UnboundRoute` refuses everyone. Creation against a missing route fails with 422 and the worker escalates to a human. Only a pre-0273 row, or a binding removed after creation, reaches this set. | none, there is no set to resolve | none |
| `approvers.group: S...` | `SlackUserGroupMembers` | Slack `usergroups.users.list` | authenticated `chat` or `console` |
| `approvers.users: [U...]` | `ExplicitUsers` | none, pure config | authenticated `chat`, `console`, or `operator` |

Because `users` and `group` ignore the click channel entirely, a card can sit in a room
everyone can read while only a narrow set may act. That unfusing of *where* from *who*
is the whole subject of ADR-0034.

Clicking Approve or Reject opens a short dialog for an **optional** note before the
decision lands. Leave it blank and the decision is recorded with no note; type a reason
and it is stored on the record, stamped onto the card in the approver channel, and
carried to the requester in the resume turn below. Cancelling the dialog resolves
nothing, so a misclick is recoverable.

Once an approval ends, its card is a record of the outcome
([ADR-0179](adr/0179-a-settled-approval-card-is-a-record-and-the-thread-reads-in-order.md)).
The buttons are gone, the header reads `Approved`, `Rejected` or `Expired`, the summary
and the requester stay. An approved or rejected card names who decided and when, with
the note under it. The time is a Slack date token, so each reader sees it in their own
time zone. An expired card states that the request expired without a decision time.
A resolve from the CLI or the Console settles the card the same way a click does.
That holds when the decision lands before the card has finished posting: once the
worker registers the card it reads the approval back, and a decided or expired record
settles the card there instead of on the resume.

The dialog is not optional the way the note is: **every** approval card opens one, in
every deployment, with no toggle. That costs an approver who wants no note one extra
click, and it is deliberate. A reason is the half of a rejection the requester actually
needs, and the dialog is what makes leaving one the default rather than something you
remember to do from the CLI. If a deployment turns out to want the opt-out, it would be
operator-written config, never a bundle-declared field: an agent must not get to widen
how its own approvals are collected.

An approver is always an authenticated principal, never a name or channel supplied in the
resolve body. The API derives `resolved_by` and any channel evidence from exactly one of
three credential paths:

- **`chat`** — the dispatcher attests the Slack user, card channel, and approval ID from
  the authenticated Socket Mode interaction. The short-lived attestation is usable only
  for that approval.
- **`console`** — a single-use, subject-bound login code creates an HttpOnly same-origin
  session. The Console shows that immutable subject and never asks who is resolving.
- **`operator`** — an administrator mints a reusable, subject-bound terminal token. It
  carries no channel evidence, so it can resolve only a route whose explicit `users` list
  contains its subject. The stateless token is valid for twelve hours and has no
  per-token revocation; rotate the platform API key to invalidate it before expiry.

The shared platform API key administers principal issuance but is not a person. By itself
it cannot resolve an approval. `POST /approvals/{id}/resolve` accepts policy input only:
`decision` and optional `note`; `resolved_by` and `actor_channel` are rejected.

Four properties worth knowing before you design around this:

- **Requester equality neither grants nor denies.** The authorizer always consults the
  selected set, including when the authenticated principal also requested the turn. A
  requester who belongs may approve; one who does not remains denied. Two-person
  separation of duties requires a distinct future policy and is not implicit in an
  ordinary approval gate.
- **The buttons are visible to everyone in the channel.** Slack cannot hide a button per
  user, so authorization is enforced when the click arrives, not by hiding the control.
  A refused click gets a private, reasoned refusal.
- **Terminal principals are explicit-user only.** A Console session also carries no
  channel, but its authenticated subject may be checked by the API's Slack user-group
  lookup. Neither principal can satisfy the channel-membership set.
- **A lookup that fails denies.** A group route with no bot token, or a Slack
  outage, reports "could not verify approver group membership" and refuses. It never falls back to channel
  membership, because that would silently widen the set an operator narrowed.

Resolving a group-bound route requires an authenticated channel gateway whose
Slack bot has the `usergroups:read` scope. Reinstall the Slack app after adding
the scope. The API keeps the membership freshness policy and receives only a
per-caller gateway credential. Slack tokens belong in the gateway or dispatcher;
the API and worker refuse to start when one is present. Without gateway access,
every group-bound resolution fails closed with `could not verify approver group
membership`.

## What your skill must handle on resume

This is the part nothing in the command tree tells you. When an approval is resolved,
the platform enqueues a normal turn on the runs stream whose text it authored itself
(`apps/api/src/curie_api/resumequeue.py`):

```text
[approval resolved] The request "<summary>" was approved by <U123>. Note: <text>.
Continue the task accordingly: proceed with the approved action, or acknowledge the
rejection and stop.
```

An expiry produces the sibling `[approval expired]` turn, which states that nobody
decided and the gated action must not be performed.

**Your `SKILL.md` must have an instruction for those prefixes.** A skill that does not
recognize them will treat the resume as an unrelated user message and the verdict is
silently dropped. Give the skill a section that says what to do on each, including for
a rejection.

Where the reply lands depends on where the card went
([ADR-0179](adr/0179-a-settled-approval-card-is-a-record-and-the-thread-reads-in-order.md)).
When the card was posted into the requester's own thread, the message above it reads
only "Approval requested. See the card below.", and the resumed answer is posted as a
new message below the card, so the thread reads request, card, answer. When a Slack
requester's card goes to one approver's direct message, and that turn is workspace
Slack (its adapter is not `curie-cluster-message`, and it names no per-turn reply
endpoint), that thread gets two plain sentences. The first says what was requested in the
card's own wording, for example "Approval requested to apply grant (Duration hours:
48; Level: write)", shortened per value within about 240 characters, without nested JSON, UUIDs or id fields; the
second names the approver by Slack mention. It carries no approval id. The mention is display only. Who may decide stays the verified
recipient on the approval record
([ADR 0271](adr/0271-per-request-approver-sets-and-separation-of-duties.md) decision 8,
[ADR 0272](adr/0272-approver-dm-delivery-uses-one-selected-recipient.md)). When the card
went somewhere else (a route bound to another channel, email, the `cluster message`
relay, or a CLI stub that names its own reply endpoint), the requester's thread gets
the full `Awaiting approval (<id>): ...` notice, and the reply streams back into that
same message, because the resume turn replays the original turn's reply handle. The
CLI reads the id from the card when its stub receives one and from that full notice
otherwise.

**A rejection is final until a person asks again.** If the resumed turn requests the same
approval again (same agent, thread, route and gated tool, however the summary is worded),
the platform refuses it: no card goes out, the refusal is recorded on the rejected
approval's audit trail as `reraise_refused`, and the thread gets one message naming the
rejected approval, who rejected it and when. A person asking in the thread starts a new
turn, and that turn may raise it again.

## Driving it from the CLI

Approval records live in the platform, so these verbs answer at the `local` and
`cluster` tiers. At `skill` the tier declines with a reason rather than erroring, since
a bare runner keeps no durable store
([ADR-0077](adr/0077-skill-tier-durable-approvals-stay-unavailable.md)).

```bash
# what is pending: each record's id, summary, and the route it named
curie local approvals my-agent --list

# mint a reusable token for a subject named in the route's explicit users list
curie local approvals my-agent --mint-operator-principal U0EXAMPLE1
export CURIE_APPROVAL_PRINCIPAL_TOKEN=<one-time-output>

# settle one as the authenticated token subject
curie local approvals my-agent --resolve <id> --note "approved for Q3"

# reject instead
curie local approvals my-agent --resolve <id> --reject --note "discount too deep"

# create the Console's single-use, subject-bound login code instead
curie local approvals my-agent --mint-console-login-code U0EXAMPLE1

# mint a remediation operator principal for remediation policy writes instead
curie local approvals my-agent --mint-remediation-principal U0EXAMPLE1

# which tools are gated behind approval
curie local approvals my-agent
```

Resolution is **once-only**: the first authorized resolver wins the compare-and-set, and
a later one is told who won rather than overwriting the decision.

The CLI never asks for an actor or channel. `CURIE_APPROVAL_PRINCIPAL_TOKEN` proves the
operator subject and carries no channel, so terminal resolution works only for an explicit
`approvers.users` route. Use the authenticated Slack card for channel-membership or group
routes. When a turn parks, its resolve hint names the approval's real `card_channel` — the
route-bound resolution address when one was configured, not the requesting-channel stub —
so a human knows where that authenticated card lives. A null or empty `card_channel` is
from an older row or a direct API write that omitted the field; for that compatibility
case, the requesting channel is the card location.

The two operator mints carry different scopes and neither stands in for the other.
`--mint-operator-principal` (`POST /approvals/principals/operator`) carries
`approval.resolve` and settles approvals. `--mint-remediation-principal`
(`POST /approvals/principals/remediation-operator`) carries
`remediation.administer` and is what remediation policy, breaker and qualification
writes require as attribution (binding and arming also need the separate
remediation authority key, ADR 0231); it resolves no approval, and an approval operator token on a
remediation write is refused `operator_principal_required`. Both are sent as
`CURIE_APPROVAL_PRINCIPAL_TOKEN` (header `X-Curie-Approval-Principal`).

A single operator does not need a second person to settle a card. An authenticated
member of the approver set may approve their own request, including the person who
asked. Terminal resolution still works only for an explicit `approvers.users`
binding, because an operator principal carries no channel. A finite request that
passes its stored deadline expires and wakes the paused session on its timeout
branch. A request with no deadline stays pending until settlement.

## Operational guarantees

Publication approvals retain their 24-hour deadline. The expiry sweeper wakes
settled sessions, and the resume reconciler re-drives resolutions whose resume
turn never landed. Historical approvals with a null `expires_at` remain pending
until settlement.

An approved HTTP identity resume retries a final lifecycle-generation conflict with up to
three attempts in total (two retries), waiting 50 ms then 100 ms, with complete fresh
authority checks before any append is attempted. Exhausted pre-append refusals remain
owed to the grace-based reconciler, while uncertain appends retain #4016 recovery on
the next reconciler pass before grace; grace applies to the remaining owed wakes.
A resume that succeeds on a retry still keeps one `resume_refused` audit row for each
failed attempt on a canonical route.
An approved resume refuses and leaves the wake owed when the stored principal was
observed disabled or revoked after the approval's saved capture.

- **A paused turn holds nothing.** The queue entry is acknowledged when the turn
  suspends; the resolution arrives later as its own queued turn. No stream entry, thread
  lock, or worker slot is held across a human's lunch break.
- **A suspended sandbox is deleted, not frozen**
  ([ADR-0003](adr/0003-stateless-first-rehydrate-on-resume.md)). Resume cold-creates a
  fresh one and rehydrates from history. Never design a feature that needs in-process
  state to survive a pause.
- **Every attempt is audited.** `GET /approvals/{id}/audit` returns each resolution
  attempt with the authorizer, membership evidence, `principal_kind`, and
  `authenticated` proof state, including refusals. Historical rows remain
  `principal_kind: null` and `authenticated: false`; they are not retroactively trusted.
- **Roll the API before the dispatcher.** The identity contract intentionally has no
  assertion-compatible dual mode. During an upgrade, bring up the verifier first, then
  the attester; the reverse order is rejected rather than reopening asserted identity.
- **Console resolution requires HTTPS.** Its session cookie is `__Host-curie_console_session`:
  `Secure`, `HttpOnly`, `SameSite=Strict`, `Path=/`, and no `Domain`. A browser on a plain-HTTP
  endpoint will not retain the credential. `SameSite` does not stop another origin on the same
  site, so a cookie-authenticated resolve or recover also requires a matching `Origin` (or
  `Referer` when `Origin` is absent). The host must match; the scheme may differ because the
  UI proxy speaks HTTP to the API. Sessions minted under the old name `curie_console_session`
  stop working on upgrade. The TTL is 12 hours; exchange a new login code.

## Common failures

| Symptom | Cause and fix |
|---|---|
| `401 missing or invalid approval principal` | A platform API key alone cannot resolve. For an explicit-user route, mint an operator principal, export it as `CURIE_APPROVAL_PRINCIPAL_TOKEN`, and retry; otherwise use the authenticated Slack card or a live Console session. |
| `403 operator approval principals can resolve only routes bound to an explicit user list` | Terminal credentials carry no Slack membership evidence. Add the subject to an explicit `approvers.users` binding, or resolve through the authenticated card. |
| `403 console approval principals can resolve only routes bound to an explicit user list or verifiable user group` | The Console session carries no channel evidence. Use an explicit `approvers.users` binding, a group the API can verify, or the authenticated card. |
| Console login succeeds but session inspection or resolve returns `401` | Serve the Console over HTTPS. For a local port forward, Chrome accepts the `Secure` `__Host-` cookie on `http://localhost`; Safari requires HTTPS there too. Plain HTTP from a non-loopback host cannot retain it ([#3968](https://github.com/curie-eng/curie/issues/3968)). After an upgrade that renames the cookie to `__Host-curie_console_session`, an older session also returns 401 until the operator exchanges a new login code. |
| `403 console session origin rejected` | The console cookie was the only principal on an unsafe call, and `Origin` (or `Referer` if `Origin` was absent) was missing or named a different host. Retry from the console page itself. Header principals are not checked. |
| `403 you are not an approver` | The selected set does not admit the authenticated principal. Check the `approvers` block and current membership. Requester equality does not bypass or veto that check. |
| `403 could not verify approvers` | The declared `approvers` block is malformed and cannot be evaluated. Correct its `users` or `group` value, then replace the complete route map. |
| `403 could not verify approvers: ... route is no longer bound` | The approval named a route whose binding was cleared or rewritten while it was pending — `--clear-routes`, a `--routes-from` file that omits the route, or any `--route` write, since a write is a full replacement. A pending approval is resolvable only through its own route's binding (ADR-0123), so it fails closed rather than widening to card-channel membership. Restore the binding and the approval resolves normally; it is not lost. |
| `403 could not verify approver group membership` | Slack group membership could not be verified. This fails closed and does not name its cause. Check gateway connectivity, its Slack bot’s `usergroups:read` scope and reinstallation, and Slack availability. It never falls back to channel membership. |
| `409 already resolved by ...` | Someone else won the claim. The decision stands. |
| `410 expired` | The record passed its deadline. The session was already woken down its timeout branch. |
| Thread says "Not requesting approval again: ... was rejected by ..." | The agent re-raised an approval a person rejected in this thread, with nobody asking since (`409 approval.rejected_in_thread`). Expected. To try again, ask for it in the thread. |
| Agent says a request is pending, no card anywhere | The named route is not bound for this agent, so the turn escalated instead of posting. Since #2436 this case is now caught before deploy for a newly declared route; the escalation remains the backstop for a binding removed after deployment. Add the binding. |
| `422`, or a rejected push with code `approval_routes.unbound` | The bundle declares an approval route with no entry in this agent's `approval_routes`. Bind every route the bundle declares, then redeploy. |
| deploy or route write exits 2: "declares approval route(s) ... with no entry in this agent's approval_routes" or "this write removes approval route(s)" | The CLI's local pre-check found the same gap before sending. Run the command in the error's fix, then re-run. |
| Notification arrived, but it has no buttons | Expected: notification is visibility-only. Use its approval ID and go to the configured approval channel to find the verified Slack resolution card; the ping deliberately does not disclose that channel's identifier. |
| Card resolved, but the agent never continued | The skill has no instruction for the `[approval resolved]` prefix. |

## Break-glass recovery

An upgrade can leave an approval nobody can reach: the card is gone, or the row
predates something the resume path now needs, and the suspended session waits
forever. Recovery is the way out. It is off by default and is meant to be turned
on for the length of a recovery and turned off again.

Enable it with `api.approvalRecovery.enabled` (environment
`CURIE_APPROVAL_RECOVERY_ENABLED`).

**Read this before you enable it.** Recovery adds no credential and no new
authentication scheme. It widens what the platform API key you already have can
do. While it is enabled, anyone holding that key can administratively reject an
approval anywhere in the installation, including
approvals the ordinary approver set could have resolved perfectly well. That is
deliberate. A recovery path fenced to rows something has already classified as
unrecoverable is useless in exactly the situation nobody planned for, which is
the only situation recovery exists for.

What makes that acceptable is the audit trail. Every recovery writes its audit
row in the same database transaction as its effect, so there is no such thing as
a recovery that happened without a row explaining it. Read the rows back with
`GET /approvals/{id}/audit`; a recovery carries `authorizer=approval_recovery`
and the operator who acted.

Two routes, both requiring the platform key:

| Route | What it does |
|---|---|
| `GET /approvals/identity-report` | Facts about every pending approval, and the declaration skeleton the upgrade workflow consumes. A pure read. It makes no Slack call, excludes nothing, and never claims a row cannot be resolved. |
| `POST /approvals/{id}/recover` | Settles a stranded approval as `rejected` and wakes its session over the ordinary runs stream. `rejected` is the only disposition; there is no approve-on-behalf-of. |

`recover` requires a reason and a caller-supplied `recovery_key`, and takes the
acting identity from an operator principal (`POST /approvals/principals/operator`)
for attribution. The key is recorded in the recovery's audit row. Replaying the
same key returns the outcome that already happened and changes nothing; a key
already recorded for another approval, or a record settled some other way, is a
`409`. Cancelling an owed resume is not part of this path yet (#2829).

### Bounded operator procedure

Use recovery for one identified approval, not as a standing alternative to the
ordinary approver path. The positional agent below may be any existing agent:
the report and recovery are installation-wide, and the approval id is the
mutation's scope.

1. While recovery is still disabled, record the pending row with the read-only
   report and verify its id, route, and reply/card facts:

   ```sh
   AGENT=acme-bot
   APPROVAL_ID=00000000-0000-4000-8000-000000000001
   RECOVERY_KEY="rk-$(uuidgen)"

   curie --json cluster approvals "$AGENT" --report-identity \
     > approval-recovery-report.json
   jq -e --arg id "$APPROVAL_ID" \
     '.identity_report.approvals[] | select(.id == $id)' \
     approval-recovery-report.json
   ```

2. Through the installation's normal values and upgrade workflow, set only
   `api.approvalRecovery.enabled: true` and wait for the API rollout. Keep this
   window attended: every platform-key holder has the installation-wide reject
   grant until it is disabled again. Prepare the exact disable rollout before
   enabling, and perform it even if principal minting or recovery fails, returns
   a conflict, or is interrupted.

3. Mint an attributed operator principal without putting its returned token in
   shell history, then recover exactly the inspected id. The disposition is
   always `rejected`; this command cannot approve on anyone's behalf.

   ```sh
   export CURIE_APPROVAL_PRINCIPAL_TOKEN="$(
     curie cluster approvals "$AGENT" \
       --mint-operator-principal operator@example.com
   )"

   curie cluster approvals "$AGENT" \
     --recover "$APPROVAL_ID" \
     --reason "Retire a stale approval after verified operator review" \
     --recovery-key "$RECOVERY_KEY"
   ```

   If the client loses the response, retry the exact command with the same
   `RECOVERY_KEY`. Never invent a new key for that retry: the original key is
   what turns it into a read of the already-recorded outcome rather than a new
   administrative act.

4. Immediately set `api.approvalRecovery.enabled: false` through the same
   deployment workflow, wait for the API rollout, and remove the principal from
   the shell:

   ```sh
   unset CURIE_APPROVAL_PRINCIPAL_TOKEN
   ```

5. Read `GET /approvals/$APPROVAL_ID/audit` through the normal authenticated
   operator API path and retain the result with the incident. Confirm one row
   with `action=administratively_recovered`,
   `authorizer=approval_recovery`, the operator subject, the reason, and the
   exact recovery key.

Recovery wakes the suspended session through the ordinary runs stream, whose
worker also attempts to replace a remembered Slack card with its buttonless
rejected form. The API row is the authority: if that best-effort Slack edit
cannot find or update an old card, its buttons can no longer resolve the
already-rejected approval. Manually delete or annotate the stale Slack message
so it does not mislead people.

A report entry stating `reply_identity_unreconstructable` means neither the row
nor any binding says how that reply would be authenticated. The report does not
guess: it emits an empty declaration for you to fill in and feed back to the
upgrade, because a guessed reply route is a silent misroute.

## Where the code is

| Concern | Path |
|---|---|
| Raising a request, and the tool gate | `runner/src/curie_runner/approval.py` |
| Pausing, routing the card, suspending | `apps/worker/src/curie_worker/kernel/core.py` |
| Remembering the card so an expiry can disable it | `apps/worker/src/curie_worker/approval_cards.py` |
| Click to resolve, and rendering the verdict | `packages/channel-gateway/src/curie_channel_gateway/slack/approval_actions.py` |
| The resolve endpoint, claim, and audit | `apps/api/src/curie_api/routers/approvals.py` |
| Break-glass recovery | `apps/api/src/curie_api/routers/approval_recovery.py` |
| Who may resolve | `apps/api/src/curie_api/authorizer.py`, `apps/api/src/curie_api/approvers.py`, `apps/api/src/curie_api/slack_approvers.py` |
| The resume turn | `apps/api/src/curie_api/resumequeue.py` |
| The manifest shape | `packages/plugin-format/src/plugin_format/models.py` |
