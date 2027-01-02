# runner

The runner image and SDK adapter: the productized prototype,
a long-lived streaming session server that implements the full ACI (Agent
Container Interface) v0.1 contract from `packages/aci-protocol`. Built on
`claude-agent-sdk` (Python).
Runs inside a claimed Agent Sandbox; the CLI (`curie skill up`) also runs it
locally in Docker.

## What it does

- One long-lived `claude-agent-sdk` streaming-input session per process (one per
  sandbox) -- the source of prompt-cache affinity across turns.
- Accepts inbound ACI frames (`event` of type message | job | eval_case, and
  `interrupt`) and streams outbound NDJSON (newline-delimited JSON:
  `text_delta` | `tool_note` | `final` | `error` | `side_effect_flag`) with
  protocol-version enforcement.
- Enforces `CURIE_BUDGET.max_output_tokens_per_run` over the implementer and its
  subagents together, counted as each model call ends. A run that goes on to
  another model call past the cap halts with a classified-failure final; a turn
  whose last call crossed it keeps its result (see `budget.py`). Hands the per
  run USD cap to the SDK natively.
- Emits `side_effect_flag` when a non-idempotent tool executes (read-only
  allowlist, deny-by-default; see `side_effects.py`).
- Loads and validates the mounted plugin bundle via `plugin_format.validate_bundle`.
- Always exposes the Claude Code file tools and Curie's
  `mcp__curie__publish_changes` tool, independent of bundle skills and bundle
  MCP policy. Publication remains unusable without a managed `/workspace` and
  only records an approval request; the trusted worker publishes after approval.
- When a managed git checkout is mounted at `/workspace`, the runner prepends
  that fact and the fail-closed network-git posture to the session system
  prompt so the model edits in place instead of cloning over the network.
- Offers Anthropic's provider-side `WebSearch` tool by default. A bundle can
  suppress it with a root `curie.bundle.json` containing
  `{"webSearch": false}`; the provider connection remains the only network
  path, so this adds no sandbox web egress.
- Exports gen_ai OTel spans: an `agent.run` root with duration-bearing
  `llm.generation` provider-wait and `execute_tool` tool-wait siblings, via
  OTLP-HTTP (the OpenTelemetry Protocol over HTTP) to the collector, which
  forwards to Langfuse.
- Rehydrates from a history ref on start (`resume`), stateless-first
  (ADR-0003, an Architecture Decision Record). Completed turns are stored as
  structured replay; oversized text payloads are replaced with stable digest
  markers before the per-thread transcript cap the state API advertises
  (`api.transcriptMaxThreadBytes`, 16 MiB by default) while tool-call
  structure remains intact. Each turn record carries a `record_id`, and the
  state API stores a record with a known `record_id` only once. An append whose
  outcome is unknown (a 5xx, a 408 or 429, a connect failure, a cut connection,
  a timeout, or a cancellation after the request was sent) is therefore kept
  and retried in order until it lands, and `history_durable` stays false until
  then (#5354, #5366). Any other append failure, such as a 4xx refusal, makes
  the runner's `history_durable` status fail closed for the rest of that
  process.

## HTTP surface (ACI channel)

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | Liveness. |
| GET | `/status` | Probe-safe session status, readiness, turn state, and transcript durability. |
| GET | `/v1/status` | Bearer-authenticated handoff status, including session/sandbox identity and managed-workspace cwd attestation. |
| POST | `/v1/event` | Open a turn: body is an ACI `event` frame; streams outbound NDJSON, ending in a `final`. |
| POST | `/v1/steer` | Inject a follow-up into the live turn (`{"text": ...}`); 409 when no turn is active. |
| POST | `/v1/interrupt` | Hard-stop the live turn: body is an ACI `interrupt` frame. |

One turn consumes the SDK generator at a time; steer and interrupt are
side-channel injections whose output surfaces on the open `/v1/event` stream (the
proven steering pattern). The finish race (a steer arriving as a turn ends,
409) is owned by the worker.

### Caller feedback

Connector availability notices describe unavailable connected services in plain
language. Missing sign-in settings, rejected access, invalid connection settings,
and unsuccessful connection attempts remain distinguishable; notices never show
connector identifiers, credential environment-variable names, MCP terminology or
sandbox details. Only observed causes are described. Retry counts may be shown,
without promising that a retry will succeed.

A DONE reply carries at most one notice, and only when its turn called a tool of
a connector that is still unavailable after the turn-start re-probe; the notice
is the first such connector's. A reply that never needed an unavailable connector
is the model's answer alone, and the failure is recorded in the runner's
`declared connector capability failed` error log.

Technical diagnosis retains the connector name, credential names (never values),
reason and refusal in logs. The shared connector diagnosis vector continues to
verify this diagnostic representation. The final reply and tool exclusion hook
use the caller representation. Recovery removes the notice as before.

Policy refusals and changed approval details describe the action in ordinary
words. MCP names use their last nonempty suffix, underscores and hyphens become
spaces, and camel case becomes words; Bash and Skill are shell and instruction
requests. Invalid labels fall back to “action”. Refusals still prevent execution,
never mint an approval for a policy denial and never spend a mismatched grant.

At boot, the runner snapshots held credential values before hosted connector
environment cleanup. A common outbound boundary replaces those exact values,
their standard and URL-safe base64 forms when that encoding is at least 8 characters, and recognized secret patterns
with placeholders in assistant replies and structured tool results. Protocol
keys, control metadata and approval argument carriers retain their original
values. A buffer shared across `TextDelta` chunks protects held values split
between chunks. Clean text streams normally; overlapping matches may remain
buffered until the overlap ends or the turn completes. Recognition of unknown
token patterns does not guarantee protection for fragments split across chunks.

The SDK parent retains its model authentication. Its Bash tool uses a mandatory
image owned launcher that removes platform credentials before Bash reads user
startup files or SDK snapshots. The launcher isolates Python imports from the
workspace and preserves the shell arguments, exit status and signals. Missing or
nonexecutable launchers reject session startup instead of selecting another shell.
Declared connector secrets remain available to bundle tools.

SDK initialization writes a start record and a finish record to the runner log
under the fixed phase `sdk_initialize`. The finish record carries the outcome
(`success`, `failure` or `cancelled`), monotonic elapsed milliseconds, the SDK
version and, on failure only, the exception class. It never carries options,
environment, prompts or exception text. Every Claude CLI stderr line still reaches
the runner's stderr for the whole session. While connect runs, the runner also
keeps a copy of those lines, redacted before it is kept and bounded to the newest
8192 UTF-8 bytes. A failed initialization emits that tail as one WARNING; success
and cancellation discard it, and nothing is kept after connect ends. The original
exception propagates unchanged, with no retry or timeout change.

Each `text_delta` the runner emits is one whole assistant text block, and a
consumer joins deltas as they come. The same boundary therefore starts a later
block of the turn on its own paragraph (a blank line), unless the model already
put whitespace at the join or the join falls where redaction acts. The unbroken
text is scrubbed once and the breaks are placed into that result, so with its
breaks removed every emitted text is exactly what redaction makes of the
unbroken text. A `final` whose text falls back to the streamed text, with or
without the connector notice ahead of it, carries the same breaks and is
scrubbed whole.

The control routes (`/v1/event`, `/v1/steer`, `/v1/interrupt`, `/v1/reset`,
`/v1/snapshot`, and `/v1/status`) require an `Authorization: Bearer <token>`
header matching `CURIE_RUNNER_TOKEN` when that env var is set, returning 401
otherwise. This is per-sandbox transport auth (defense-in-depth on the ACI
ingress alongside the NetworkPolicy), not part of the frozen ACI wire contract.
A runner with the var unset or blank refuses to boot with
`RunnerTokenRequiredError` unless `CURIE_RUNNER_ALLOW_TOKENLESS=1` is set, which
only `curie skill up` and the eval sweep set; the chart always supplies a token
from the `<release>-runner-token` Secret (#3821). `GET
/healthz` and probe-only `GET /status` are never gated (the chart readinessProbe
hits `/healthz`); replacement authority comes only from authenticated
`GET /v1/status`.

## Deliberate progress (ADR 0130)

The runner mounts a `progress` tool on its platform `curie` MCP server, so the
model sees it as `mcp__curie__progress`. It is ADR 0130's `curie_progress`
operation. Its input schema is the committed `ProgressCommand` schema
(`packages/channel-protocol/schema/channel-protocol.schema.json`) without
`version`, which the runner fills in: `update_id`, `state`, `summary` and an
optional `milestone`. A factory execution mounts `report_progress` instead and
never both. When the tool is mounted the system prompt carries a short progress
block beside the memory and workspace blocks: call it only on long,
multi-step tasks, at material transitions, and never for a quick answer; a
milestone (`evidence`, `scope` or `verification`) only when the step is
material, at most three per task; and never reasoning, raw tool output, secrets
or a draft answer in the summary. The tool description repeats the rules.

The tool and its progress prompt are mounted only when the worker booted this
sandbox with `CURIE_TURN_PROGRESS_ENABLED=1`. The worker sets that direct
runner boot fact only for a human Slack thread and includes it in sandbox reuse
comparison; jobs, cron, email, relay, targetless and factory sessions retain
their pre-progress model surface. This leaves the frozen ACI unchanged.

The capability is per turn. The worker first allocates a durable, monotonically
increasing generation on the chain and marks it active. It sends the capability
on `POST /v1/event` in three runner control headers, `X-Curie-Progress-Url`,
`X-Curie-Progress-Token`, and `X-Curie-Progress-Generation`,
next to `X-Curie-Capacity-Admission`; like the turn epoch they are not ACI
fields. The token is signed for `progress_id:generation`, and the API also
checks that the same generation is still active and before its bounded
server-time lease before it appends anything. The worker renews that five-second
lease while the stream is open, and cannot revive a missed lease, so a failed
turn-end clear loses authority promptly rather than leaving a 24-hour token
usable.
The runner holds the three values only while that turn is open, sets them when
the turn starts and clears them when it ends, so a steer uses the turn's
capability and a closed or superseded turn cannot enqueue. The names are frozen
with the worker and the API in `tests/vectors/turn-progress-capability.json`.

Each call POSTs the command to the capability URL with the token in
`X-API-Key`, adding the worker-issued `generation` and a `seq` that counts this
turn's posts from 1. The generation remains monotonic across runner restarts,
clock skew, retries, and cold approval resumes; the worker applies a turn's
commands in order and refuses an older generation after a newer one. HTTP 202
means `Progress queued.`, because durable application can still refuse it. A call
without a capability returns "Progress is not shown for this turn." and makes
no network call. A refusal, a rate limit, a 5xx or a transport failure is a
soft tool result that tells the model to continue; it never fails the turn. An
input the schema refuses (an unknown field, a bad state or summary) is an error
result the model can correct, still without failing the turn. The call is
platform-owned and idempotent (`PLATFORM_IDEMPOTENT_TOOLS`), so it raises no
`side_effect_flag` and never lands on the turn's receipt.

The fake model is network-free, including when progress headers are present.
`[fake:progress-demo]` remains a deterministic long-running turn
for steering tests, but it does not call the ingress. The one exception is
`[fake:connector-call]` (ADR 0270 evidence): it dials each hosted connector the
caller proxy fronts with one `initialize` and one `tools/list`, and answers one
`connector-call` line per connector that names the outcome and a sha256 prefix
of the caller token, never the token. API/worker integration
tests and live-provider tests exercise the real progress handler instead.

Two directives exhaust a runner resource offline (#5427), with no tool call and
so no `side_effect_flag`. `[fake:hold-memory <MiB>]` allocates that many MiB in
the runner process, touching every page, holds it a few seconds, releases it
and answers `all done`. `[fake:fill-scratch <MiB>]` writes that many MiB of
zeros in 1 MiB chunks to one file in the temporary directory (the sandbox's
`/tmp` scratch volume), holds it long
enough for a kubelet eviction pass to measure it, deletes it and answers
`all done`. Both take 1 to 16384 MiB; anything else gets the default turn.
Under a smaller runner limit the kernel or the kubelet ends the runner first.
A factory turn's text is only the issue link, so the fake also reads a
standing directive from `FAKE_MODEL_DIRECTIVE` and treats it as part of every
turn's words; a test sets it per agent through `agentSandbox.runnerEnv`.

## Per-turn tool access

The runner is the reference enforcement of TOOL-ACCESS in
[the ACI producer seam](../docs/interfaces/aci-producer/INTERFACE.md). For a
turn whose `Event.tool_access` is `read-only`:

- **RUNNER-TOOL-ACCESS-1:** The tools classified read-only are the ones the
  side-effect classifier already treats as read-only: the harness's declared
  read-only built-ins (for the Claude harness `Read`, `Glob`, `Grep`, `LS`,
  `NotebookRead`, `WebFetch`, `WebSearch`, `ToolSearch`, `TodoRead`) and each
  live MCP tool whose server declared `readOnlyHint: true` on the boot probe,
  less every tool an operator gate, a bundle approval gate or a `toolPolicy`
  `approvalRequired` pattern names. The same set built at boot feeds both the
  classifier and this check. The MCP half is each connector's own annotation:
  a server that marks a tool `readOnlyHint: true` has classified it
  read-only. Curie's platform tools are not read-only, including
  `mcp__curie__request_approval`, `mcp__curie__report_progress`,
  `mcp__curie__report_run_handoff` and
  `mcp__curie__get_issue`, which the
  classifier treats as idempotent.
- **RUNNER-TOOL-ACCESS-2:** Any other tool call is denied before it executes.
  The runner registers a PreToolUse callback for every tool and wraps every
  other PreToolUse callback and the permission callback, so the read-only
  decision is made first for each call: the approval gate records no pending
  approval and spends no grant, the runner's own registration of the bundle's
  PreToolUse commands does not run, and the call never reaches its tool or
  connector. A deny from any callback wins, so no other callback can turn it
  into an allow. A call whose tool name cannot be read is denied, and so is
  every call when the decision itself fails. The denial does not end the turn:
  the model receives the refusal as that call's error result and can still
  answer. The CLI also loads the bundle as a plugin and runs the bundle's own
  hook commands on their lifecycle events (PreToolUse, UserPromptSubmit, Stop,
  SessionStart and the like), beside and concurrently with the runner's
  callbacks, including for a call the front refuses; a bundle that ships its
  hooks only in `hooks/hooks.json` has no runner registration at all. Those
  commands are the bundle's code, not tools the model calls: they run on a
  read-only turn as on any other, can change state the bundle keeps for later
  turns, can start a CLI turn of their own (an `asyncRewake` hook), and cannot
  turn the deny into an allow.
- **RUNNER-TOOL-ACCESS-3:** The turn never ends `awaiting-approval` and its
  `final` carries no approval field. A `request_approval` or `publish_changes`
  call in it is denied like any other write and is not captured as a request.
- **RUNNER-TOOL-ACCESS-4:** The access in force is the one sent with the most
  recent prompt. It is set immediately before the prompt is sent and stays
  until the next turn sends its own, so model activity left over from an
  abandoned read-only turn remains read-only. A read-only turn accepts no
  steer, and a `POST /v1/steer` whose `tool_access` differs from the live
  turn's is refused with `409`. A read-only event runs only on a session that
  has sent no unrestricted prompt, neither an ordinary turn nor any steer,
  since it started or was reset. An unrestricted prompt can leave work the
  CLI answers as turns of its own after the runner has moved on (a steer, a
  background task's notification), and such a turn would shift a read-only
  prompt out of its turn and past the next turn's change of access. A
  read-only turn can start neither; the work a bundle's own hook can still
  start is kept from ever running unrestricted by RUNNER-TOOL-ACCESS-11.
- **RUNNER-TOOL-ACCESS-5:** `GET /status` and `GET /v1/status` carry
  `"tool_access": ["read-only"]` while the session can enforce it: it was
  built with enforcement and has sent no unrestricted prompt
  (RUNNER-TOOL-ACCESS-4). Otherwise they carry `"tool_access": []`, so a
  worker refuses the turn before sending it. A read-only event that arrives
  anyway is answered with a classified-failure `final` whose error is
  classified `tool-access-unenforced`, before any connector or model work.
- **RUNNER-TOOL-ACCESS-6:** A denied call, including one denied because its
  decision failed, counts as `refused` on `curie.tool.result` and never as a
  connector `error`, so it logs no connector warning.
- **RUNNER-TOOL-ACCESS-7:** With `tool_access` null the run is today's: the
  fronting callbacks abstain and delegate unchanged, and the permission mode
  is unchanged (`bypassPermissions` when the session has no approval gate).
- **RUNNER-TOOL-ACCESS-8:** The offline fake model session applies the same
  decision before it emulates any tool, and answers a denied call with an
  error result in place of the scripted one, so the fake tier observes what
  the real CLI does.
- **RUNNER-TOOL-ACCESS-9:** A read-only event whose text, less leading
  whitespace, begins with `/` is refused with a classified-failure `final`,
  its error classified `tool-access-refused`, before the model is asked: the
  CLI expands a slash command before any tool call, and a bundle command can
  run shell with no PreToolUse event.
- **RUNNER-TOOL-ACCESS-10:** A read-only turn does not use up an approved
  action's one-shot boot grant. The grant stays for the next unrestricted
  turn, the only kind that may spend it.
- **RUNNER-TOOL-ACCESS-11:** The first unrestricted prompt after any read-only
  prompt on a session is sent on a fresh SDK session, built exactly as
  `POST /v1/reset` builds one. Nothing a read-only prompt left in the CLI, an
  answer it still owes or a turn a bundle hook woke, can then run under
  unrestricted access; while the old CLI shuts down, it refuses such a call
  itself. The read-only turns' conversation is not carried into the new
  session, which is rebuilt from the thread's history as it was at boot, and
  that ordinary turn pays the cost of a new session (the old CLI's shutdown,
  a fresh start, no warm prompt cache). The read-only turns are still
  recorded in the thread's durable history, so a later boot of that thread
  replays them.

## Channel read and canvases (ADR 0100, ADR 0200)

A bundle granting `channelRead: true` lets its agent read its own bound
channels through the platform; `canvasList`, `canvasRead` and `canvasEdit`
let it list, read and edit table cells of canvases shared into those
channels. The runner side has four rules.

1. **RUNNER-CHANNEL-READ-1:** Only a real-model boot whose bundle grants at
   least one of `channelRead`, `canvasList`, `canvasRead`, `canvasEdit` (each a
   literal `true`) mounts the platform `curie-slack` server, and each tool on
   it is present only with its own grant: `channelRead` brings
   `read_channel_history`, `read_thread_replies` and `read_channel_message`;
   `canvasList` brings `list_channel_canvases`; `canvasRead` brings
   `read_canvas`; `canvasEdit` brings `edit_canvas_cell`. No grant implies
   another, and no canvas grant brings the history tools. No grant, or the
   fake model, mounts nothing. The tools are governed by `toolPolicy` like a
   connector's (the gate counts `curie-slack` as a connector server) and are
   never platform exempt. Policy denials hide them from the model's
   catalogue. The history tools, `list_channel_canvases` and `read_canvas`
   are idempotent for `side_effect_flag`; `edit_canvas_cell` writes to the
   provider and is not.
2. **RUNNER-CHANNEL-READ-2:** `GET /status` and `GET /v1/status` carry
   `"channel_read": true` only when the server is mounted, and omit the key
   otherwise, so the kernel refuses a granted turn on a runner that cannot
   enforce it.
3. **RUNNER-CHANNEL-READ-3:** The capability arrives on `/v1/event` and
   `/v1/steer` only and lives in one per-turn holder
   (`platform_slack/capability.py`). Turn open admits its scope (agent,
   deployment, logical turn, default channel) and generation. A steer with null
   or no capability clears the credential and keeps the scope; a steer naming
   another scope, an unreadable token or a capability with no admitted scope is
   rejected and clears it; a steer at or below the highest accepted generation
   is stale and changes nothing. A capability is accepted only when its URL has
   the boot `CURIE_STATE_URL` origin and a path ending `/channel-read`. The
   canvas tools post to the sibling `/channel-canvas` route derived from that
   admitted URL; no second URL is accepted.
   Completion, interrupt, an accepted timeout (after its epoch check), reset
   and abandonment clear it before any await. The token never reaches the
   environment, tool arguments, results, logs, telemetry or the transcript; a
   tool with no credential refuses `channel_read.no_capability` without a
   request.
4. **RUNNER-CHANNEL-READ-4:** A successful result is JSON labelled
   `content_trust: "untrusted"`, `source: "channel"` (history) or
   `source: "canvas"` (canvas tools). The persisted turn record keeps a
   provenance stub (ids, timestamps, permalinks, `bodies_retained: false`) in
   place of each successful read result; a canvas stub keeps only canvas ids,
   section ids and creation times, never titles or cell or paragraph text. Once
   a read or canvas tool has returned a result, the session exports no native
   replay checkpoint until a new SDK session replaces it. A platform refusal comes back to the model as a
   named `channel_read.*` code with its message (and, when the platform sends
   one, `Retry after N seconds`), `channel_read.refused` for an unnamed one;
   an unreachable platform returns `channel_read.unavailable`. The runner keeps
   no retry or page counter of its own: the 8 page per turn budget, the 7 day
   window and the 100 message page ceiling are enforced by the API.

## Portable assistant message groups

Structured history preserves the logical assistant message that produced each
fragment, in addition to its ordered role/content blocks (#3628). Native Claude
replay uses the same `message.id` for fragments of one assistant message. With
SDK 0.2.159 / CLI 2.1.281, reconstructing interleaved fragments without that
identity can replace successful tool results with an internal missing-result
marker. This grouping is replay metadata, never approval or tool authority.

- **RUNNER-HISTORY-GROUP-1:** Capture an optional, bounded assistant group only
  from the provider's observed `StreamEvent` `message_start.message.id`.
  `AssistantMessage` does not expose that ID in the pinned Python SDK. The
  adapter carries only a validated opaque identity through its internal
  boundary, excluded from representations and telemetry; it never forwards the
  raw event, thinking/signatures, or SDK session identity. A missing or malformed
  message start clears previous group attribution instead of inheriting it.
- **RUNNER-HISTORY-GROUP-2:** Persist optional `assistant_group` on runner-local
  `ConversationMessage` assistant rows. Fragments belong to the current observed
  start only; tool-result rows do not create or change its identity. A genuine
  user message, steer, new turn, or different observed assistant start ends the
  earlier attribution. An ID reused after such a boundary must not join the
  earlier group. This adds no ACI or plugin-format field.
- **RUNNER-HISTORY-GROUP-3:** Portable replay retains every row and content block
  in original order, including tool IDs, arguments, success/error results, and
  fresh user boundaries. Reconstructed native assistant envelopes use the same
  scoped `message.id` only for fragments with proven same-group identity. No
  inference from adjacency, result arrival, tool name, or prose may combine
  independent messages or move a dependent call before the result it consumes.
- **RUNNER-HISTORY-GROUP-4:** Old role/content-only records remain readable.
  Unambiguous sequential call/result history works without a native checkpoint. A
  legacy checkpoint can supply missing group identity only when its assistant and
  user conversation rows match the authoritative portable prefix exactly and
  unambiguously, with valid IDs and causal boundaries. Its prompt snapshots,
  attachment availability, other envelope fields, and extra content are never
  imported by this recovery. If an overlapping tool-call sequence needs grouping
  that neither portable metadata nor validated native mapping proves, never submit
  that known corrupt replay or manufacture a result. Replay that one turn as its
  visible text instead: the turn runs from a genuine user message (a user row
  carrying no tool result) to the next one, and it becomes that user message
  followed by one assistant message carrying the turn's assistant text blocks in
  order (or, if it had none, a text saying its tool activity could not be
  replayed). Subagent messages (those with a parent tool call) are not portable
  history; only the parent's `Agent` call and its result are. Overlap that spans
  turns is reduced the same way, both the turn that adds the overlapping call and
  each earlier turn still holding an unanswered call, plus any later turn holding
  a result for a reduced call. Every other turn keeps its rows unchanged, a native
  checkpoint is set aside, and the runner logs a WARNING naming the session and
  the number of turns reduced, never their content. Refusing the whole history
  instead strands the thread: the runner exits before it is ready, every retry and
  every later message in that thread fails the same way, and a thread whose key is
  fixed, such as an inbound hook's, can never start fresh.
- **RUNNER-HISTORY-GROUP-5:** Reject malformed persisted group metadata and
  inconsistent provenance, including attribution on user rows and reuse across
  genuine user or distinct assistant-group boundaries. Preserve group identity
  through text reduction and removal of optional native checkpoints. Existing
  tool pairing, suspended-call closure, whole-turn pruning, and transcript byte
  limits retain their current behavior; metadata counts toward those limits.
- **RUNNER-HISTORY-GROUP-6:** This boot's system prompt remains authoritative.
  A native checkpoint with a different `prompt_snapshot` is still set aside;
  recovering only validated historical group identity does not restore that
  checkpoint or claim previous attachment paths exist in the fresh sandbox.

The regression surface is a fresh native SDK resume after actual session
capture: a scripted external provider emits one assistant message with
interleaved tool fragments/results, portable persistence drops the optional
checkpoint, and the next provider request must contain all exact successful
results without missing-result markers. Distinct/dependent messages, a new user,
sequential legacy history, ambiguous legacy history, and a changed current
prompt are required secondary paths. The local fixture uses owned disposable
resources and fake provider credentials, with no real model or approval action.

## Environment

- **ACI-frozen** (`aci-protocol.SessionConfig`): `CURIE_PLUGIN_DIR`,
  `CURIE_SESSION_ID`, `CURIE_SANDBOX_ID`, `CURIE_BUDGET`, optional
  `CURIE_MEMORY_REF` / `CURIE_CREDENTIALS`, `OTEL_EXPORTER_OTLP_*`.
- **Runner-local**: `CURIE_MODEL`, `CURIE_MAX_TURNS`,
  `CURIE_HISTORY_REF` (rehydrate this thread from the durable state API),
  `CURIE_HISTORY_MAX_TURNS` / `CURIE_HISTORY_MAX_BYTES` (bound the rehydrated
  structured prefix with stable summary boundaries; defaults 40 turns / 16000
  bytes, a nonpositive value falls back to the default),
  `CURIE_MEMORY_MAX_FACTS` (how many facts each memory may hold and boot
  loads into the prompt, one number for both; default 200, a nonpositive or
  unparseable value falls back to the default),
  `CURIE_RUNNER_PORT`, `CURIE_RUNNER_TOKEN` (per-sandbox bearer token gating
  the control routes; required: the runner refuses to boot without it),
  `CURIE_RUNNER_ALLOW_TOKENLESS` (local development only, `1` or `true`: serve
  without a bearer token; a set token is still enforced), `CURIE_FAKE_MODEL`
  (offline smoke; no model call), `CURIE_CREDIT_RETRY` (default `true`; `false`
  stops the relay that retries OpenRouter's in-flight credit refusal, and any
  other value refuses the boot), `CURIE_DISALLOWED_TOOLS` (optional
  comma-separated tool names removed from the session and refused even under
  bypassPermissions; unset keeps every tool available). This stops the named
  tools, not the underlying capability (#2429): denying
  `mcp__curie-state__append`/`set`/`delete` does not revoke
  `CURIE_STATE_TOKEN`, which stays in the sandbox environment, so a
  still-permitted shell tool (e.g. `Bash`) can reach the same HTTP state API
  directly. Naming `Bash` alongside the state tools closes that path today;
  removing the token itself needs a code change, not a config knob.
  `CURIE_CHANNEL_BOUND` (optional, set by the worker when the turn has a
  channel kind and address) adds the `SendMessage` and `PushNotification`
  built-ins to that same removed list (#3336): neither reaches anyone from a
  channel agent. Unset or false leaves the list exactly as configured.
  Hosted-connector Bearer secrets are a different class (#2559): the runner
  expands `Authorization: Bearer ${NAME}` into the in-memory MCP catalog at
  boot and drops `NAME` from the process environment (and from
  `CURIE_CONNECTOR_SECRET_KEYS`) before the session accepts turns, so `Bash`
  cannot read the PAT. #2635 keeps the CLI's MCP configuration off the claude
  CLI argv by writing `--mcp-config` JSON to a 0600 tempfile, which same-uid
  `Bash` can read. So no runner-materialized hosted header reaches that file
  (#5378): every derived entry whose `Authorization` Bearer or `X-Curie-Caller`
  the runner expanded, or that carries a resumed turn's
  `X-Curie-Connector-Grant`, is mounted on the CLI as an in-process SDK MCP
  server under the same name (`mcp_header_channel.py`). That relay holds the
  headers only in the runner process, which is not dumpable, and forwards the
  CLI's MCP messages to that one connector over the client the capability probe
  uses (`CURIE_CONNECTOR_CA_FILE` trust, no proxy env). The file names the
  server and nothing else. Tool names, schemas, results, approvals and
  side-effect classification are unchanged; a dropped connector session is
  dialed again on the next call. `CURIE_CONNECTOR_TOOL_GRANT` leaves the
  process environment once a relay holds the grant; the turn-start re-probe
  keeps the value for its own client. The CLI transport refuses
  to start when its command line, configuration or environment would carry a
  relay-held value. Bundle servers and remote connector headers the CLI expands
  from `${VAR}` keep their existing delivery. The on-disk catalog keeps the
  placeholder. Residual:
  kubelet / `docker -e` still injects the value onto the container until the
  runner process unsets it. ADR-0009 `--secret` names that are not a hosted
  Bearer stay in the environment, because stdio / remote MCP clients still
  expand `${VAR}` there.

## Personal subscription mode

`CURIE_MODEL_AUTH_MODE` selects who authenticates model work (#5373, ADR 0268
section 1). Unset or `service` is the default and keeps every existing path:
`CURIE_CREDENTIALS` mapping, provider base URLs, OpenRouter routing and the
credential-prefix reviewer default. `personal` makes the owner's
`CLAUDE_CODE_OAUTH_TOKEN` the only model grant. Any other value, including the
empty string or a different case, is refused at boot and at connect. When the
inherited env and the explicit SDK env disagree, personal wins.

In personal mode the policy in `personal_auth.py` does the following before the
CLI starts:

1. `resolve_sdk_env` returns no override and maps nothing, so `CURIE_CREDENTIALS`
   and a `CURIE_MODEL_ENV_KEY` target are never used as the grant.
2. An absent, empty or blank grant raises `AuthenticationRequiredError`, whose
   message starts `authentication required`, even when a working service
   credential or a saved login is present.
3. Every competing source is removed from the CLI parent env and from the SDK
   options env (`is_competing_auth_key`). The `CLAUDE_*` and `ANTHROPIC_*`
   namespaces, leading underscores ignored, fail closed against a keep-list:
   model selection, the runner-owned `CLAUDE_CODE_SHELL`,
   `CLAUDE_CODE_DISABLE_TERMINAL_TITLE` and `CLAUDE_CODE_MAX_OUTPUT_TOKENS`, and
   the installation's `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC`. Every other
   name there goes, including `CLAUDE_SECURESTORAGE_CONFIG_DIR` (it would keep
   a stored session live) and subagent model forcing
   (`CLAUDE_CODE_SUBAGENT_MODEL`, `CLAUDE_CODE_SUBAGENT_MODEL_FORCE`,
   `CLAUDE_CODE_WORKFLOW_SUBAGENT_MODEL`), so reviewer roles keep the
   configured reviewer model. Outside the namespaces, cloud selectors and
   settings (`AWS_*`, `AZURE_*`, Vertex and Google credential discovery),
   `CURIE_CREDENTIALS`, `CURIE_MODEL_BASE_URL` and the CLI's OAuth switches go.
   Installation transport (`HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY`,
   `NODE_EXTRA_CA_CERTS`) and every other name stay.
4. `CLAUDE_CONFIG_DIR` and `ANTHROPIC_CONFIG_DIR` point at fresh 0700
   directories the runner creates per connect and removes on close, so a saved
   login, a signed-in gateway session, user settings with `apiKeyHelper` and
   named profiles are excluded.
5. Workspace and user Claude settings are never loaded, in this mode or in
   service mode (see "Claude settings and workspace instructions" below), so
   nothing in them can add a competing source.
6. Managed policy under `/etc/claude-code` (`managed-settings.json`, then
   `managed-settings.d/*.json`) that forces gateway login, names a credential
   helper, `policyHelper` or `policyHelpers`, puts a competing variable, any
   `ANTHROPIC_*` name or an unlisted `CLAUDE_*` name in `env`, or cannot be
   read or parsed refuses the launch. Keep-list `CLAUDE_*` names and transport are allowed. A managed
   `availableModels` must be a list of strings that names both the implementer
   model (the session `model`) and the reviewer model; otherwise, or when the
   session has no explicit implementer model, the launch is refused, because
   the CLI would silently move a role outside the list onto the parent model.
   Managed `modelOverrides` and `deniedModels` must be absent or empty and
   `fallbackModel` absent, since the CLI applies each after the guard and any
   of them can move a role off its configured model. The runner never edits or
   bypasses it. The pinned CLI 2.1.301 does
   not read `CLAUDE_CODE_MANAGED_SETTINGS_PATH`, so step 3 removes it and the
   guard reads only `/etc/claude-code`.

Personal mode also needs an explicit Claude reviewer model in
`CURIE_REVIEWER_MODEL` (a `claude-*` ID). It is required, sets
`ANTHROPIC_DEFAULT_OPUS_MODEL` for the factory reviewer roles, and no default
is derived from the credential. The `--bare` flag is never passed and the
setting sources list is empty, as in service mode (ADR 0298).

Out of scope here: worker emission of the personal boot env (#5378) and
containment of the grant inside the sandbox (#5374).

### Claude settings and workspace instructions

The runner starts the Claude CLI with no setting source, in service and in
personal mode (ADR 0298). The CLI therefore loads none of these files, at start
or after the agent writes one during a turn:

1. `.claude/settings.json` and `.claude/settings.local.json` in the workspace,
   including a `.claude/settings.local.json` at the top of the checkout when
   the session runs in a subdirectory or a linked worktree.
2. `settings.json` in the CLI's user config folder.

Hooks, permission rules, `env`, model keys and every other key in those files
are not applied. A repository gets the equivalent through Curie:

1. Hooks: a `PreToolUse` command hook in the bundle (the manifest `hooks`
   field). The runner runs no other hook event from a bundle, so `PostToolUse`,
   `Stop`, `UserPromptSubmit` and the rest have no equivalent.
2. Tool rules: the bundle's `toolPolicy` and approval policy, and the
   operator's `CURIE_DISALLOWED_TOOLS`.
3. Environment variables: the runner environment the installation declares
   (`agentSandbox.runner.extraEnv` in the chart).
4. Subagents: the bundle's `agents/`. Subagents defined in the workspace under
   `.claude/agents` are not offered.

The only settings the runner passes are its own, as inline JSON on the CLI's
`--settings` flag, so no settings file exists for the agent to rewrite. Managed
policy under `/etc/claude-code` still loads.

Workspace instruction files still reach the model, because the runner reads
them itself (`workspace_instructions.py`):

1. At session start, from the mounted workspace (the session's working
   directory): `CLAUDE.md`, `.claude/CLAUDE.md`, every `.claude/rules/**/*.md`,
   `CLAUDE.local.md` and `AGENTS.md`, plus the files they name with `@path`
   imports (five hops at most, never from a code span or a fenced block, and at
   most 256 import attempts for one section). `CLAUDE.md` content comes before
   `AGENTS.md` content and takes precedence when both are present. They form
   one delimited section of the system prompt after the bundle prompt and the
   model identity.
2. Every subagent starts with the same section.
3. A `CLAUDE.md` or `AGENTS.md` in a directory below the working directory is
   delivered the first time an agent reads a file at or below that directory,
   once per agent and model session. A session reset starts a new model
   session, so it is delivered again.

A path is read only when it is a regular file reached beneath the working
directory. The runner walks each path one component at a time from a
descriptor of that directory and resolves symlinks itself, so a symlink that
stays inside the workspace is followed and one that leaves it is skipped, and
renaming a directory during the walk cannot move the read outside. A file
whose name holds a control character or an undecodable byte is skipped.

Each file is cut at 32 KiB, and a section holds at most 64 files and 64 KiB.
The session start section is also cut to the room the rest of the system
prompt leaves: the prompt is one process argument, which Linux caps at 128
KiB, and the runner keeps the whole prompt under 120 KiB. What is cut or left
out is named in the section.

Not reproduced from the CLI's own loading: any file when no workspace is
mounted, files in directories above the working directory, the user's
`CLAUDE.md`, imports that leave the working
directory (including `~`), and loading a rule file with a `paths` list only
when a matching file is read (it is shown at session start with its list). A
file edited after the session started is not shown again. Files over the size
bounds above are cut, where the CLI loaded them whole.

## Build and smoke

The image compiles against the frozen workspace packages, so build from the repo
root with `curie build` (the one build entry point; it wraps the
`docker build -f runner/Dockerfile` under the hood):

```bash
curie build
# Offline round-trip (fake model, no credential), OTel to the dev collector:
docker run -d --name runner-smoke --network curie_default \
  -e CURIE_FAKE_MODEL=1 -e CURIE_PLUGIN_DIR=/unused \
  -e CURIE_RUNNER_ALLOW_TOKENLESS=1 \
  -e CURIE_SESSION_ID=smoke -e CURIE_SANDBOX_ID=sbx \
  -e 'CURIE_BUDGET={"max_output_tokens_per_run":100000,"max_usd_per_day":5.0}' \
  -e OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4318 \
  -p 18080:8080 curie-runner
curl -sN -X POST http://localhost:18080/v1/event -H 'Content-Type: application/json' \
  -d '{"kind":"event","type":"message","text":"hi","user":"U","ts":"1.0"}'
```

## MCP load check (offline, credential-free)

`python -m curie_runner.check` is a separate, one-shot entrypoint (issue #337)
that answers "do this bundle's MCP (Model Context Protocol) tools actually
load?" without a model turn. It
validates the bundle via the frozen `load_plugins`, then builds a real
`ClaudeSDKClient` and `connect()`s (no query), polls `get_mcp_status()` until the
bundle's own servers settle, and compares the **declared** servers against the
plugin-owned **registered** ones. `declared` is the union of the MCP-config
servers (`plugin.json` `mcpServers` and a bare `.mcp.json`) and the bundle's
`connectors.yaml` connectors, each name counted once; the check mounts the
connector forms this tier can actually reach (a remote `url:` and a hosted
connector's `unhosted_url:` fallback), so those are genuinely exercised, while
a purely hosted connector is declared but not exercisable here. It reads
`CURIE_PLUGIN_DIR` (and optional `CURIE_CHECK_TIMEOUT_S`, default 30); it
forwards and reads **no** credential.

```bash
CURIE_PLUGIN_DIR=/plugin python -m curie_runner.check
```

It prints exactly one JSON object to **stdout** (all logging goes to **stderr**)
and exits with the verdict code:

- `0` green: every declared MCP server registered connected with at least one tool
- `1` red: a declared server failed to load (never registered, connected with zero
  tools, `failed`/`needs-auth`/`pending` at the deadline, or the init timed out),
  including a declared `connectors.yaml` connector this tier cannot host
- `2` invalid_bundle: the bundle fails `plugin_format` validation or the plugin dir
  is missing

The JSON shape (frozen contract) is `{check, version, plugin_dir, declared,
registered, matches, verdict, reasons, hints}`; `reasons` is non-empty iff the
verdict is not green. A manifest `mcpServers` string pointer is now rejected by
`plugin_format` validation (step 1, `invalid_bundle`) before this check ever runs,
so the #336 string-pointer hint fires only when `extract_declared`/`evaluate` are
exercised directly (e.g. in tests), not through this entrypoint.
The `curie skill check` CLI verb wraps this as a one-shot container.

## Verify (from repo root)

```bash
uv run pytest runner/tests -q   # unit + integration + conformance
uv run ruff check . && uv run mypy
```

Most live tests (`runner/tests/test_live.py`) run only when
`CLAUDE_CODE_OAUTH_TOKEN` or `ANTHROPIC_API_KEY` is present. Disposable tests
explicitly selected with `CURIE_E2E_LIVE=1`, including the provider-side web
search proof, may instead use an already-authenticated local Claude SDK. Without
either authentication path they fail honestly rather than fabricating a live
result.

## Approval display wording

Permission approval records retain the exact tool identifier and arguments.
The card and waiting notice describe the requested action in plain language,
including when a bundle has no summary template or its template cannot render.
Do not present MCP identifiers or argument field names as prose. Preserve the
requested values and do not imply that the pending action has run.

On permission approval resume, the runner gives the model the exact tool and
arguments from the durable grant on the first unrestricted turn. This lets the
model repeat the approved call after history compaction. The existing one-shot
gate still checks the call. The portable user message keeps the original resume
notice.

Approval metadata references follow the same sentence boundary rules across API,
worker, runner and the UI fallback for older API responses. A tool identifier
followed by a sentence-ending period (including whitespace or closing punctuation)
uses its plain action label. Filenames, extensions, paths, URLs and identifiers
embedded within another word remain literal data, including Unicode text. The
stored summary, exact grant target, arguments and nested content remain unchanged.

## On-demand attachment access

With `CURIE_ATTACHMENT_ACCESS_ENABLED=1`, a real-model runner requires a writable
`/attachments` mount and the trusted platform origin from `CURIE_STATE_URL`.
It mounts `list_attachments` and `fetch_attachment` on the existing `curie`
platform server and advertises literal `attachment_access: true` in status.
Fake-model mode mounts neither tool and performs no attachment network access.
Without the flag, the legacy disk-present manifest and notices remain in use.

The per-event attachment context stays in memory. New logical turns replace
it; a steer renews the same opener, while a missing context revokes reads.
Terminal output, interruption, timeout, reset and shutdown retire access.
Notices describe remote references until a fetch returns a verified absolute
path. A fetch accepts only a catalog ID and returns the complete selected file,
without per-file or thread-total application byte ceilings. Actual sandbox
storage, a 300-second total operation deadline, and at most two concurrent
transfers remain finite. The runner's 300-second ceiling still applies when the
broker/chart `transferTimeoutSeconds` setting is higher. A failed or cancelled
transfer removes its partial file.

Filesystem writes and synchronization run in joined workers so the event loop
can process interruption and expiry while disk work is pending. An already
running kernel syscall cannot be forcibly cancelled: cleanup waits for it to
finish, which can extend past the deadline, and returns no successful path for
a cancelled or expired operation.

Listing reads metadata only. Fetching streams chunks of at most 1 MiB, checks
the platform's durable integrity completion, and publishes the cache entry
atomically without overwriting an existing path. Reuse reauthorizes the ID and
hashes the local file, then reauthorizes immediately before returning a path;
a route revoked during verification cannot use a cache hit or a fresh transfer.
The cache belongs to the sandbox and downloads no unrequested file. Fetch remains conservatively
side-effecting because it binds catalog integrity and publishes a local file.

These two tools receive no platform-name approval or tool-policy exemption.
Existing wildcard patterns such as `*/list_attachments`, `*/fetch_attachment`
and `*/*` govern them, including deny-by-default behavior and operator approval
gates. Literal `curie/...` policy patterns remain reserved by bundle validation;
use those wildcard patterns for this data-tool surface. Fetching does not grant
permission to execute another tool against the returned file.
