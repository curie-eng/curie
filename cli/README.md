# cli

The `curie` CLI is the main tool for interacting with the Curie platform,
for a human or a coding agent alike. It scaffolds a plugin bundle -- an
agent's backend -- and lets you deploy, test, and manage it across the
`skill`, `local`, and `cluster` tiers. For contributors to the Curie
project itself, it also provides the utilities to build, verify, and
extend the platform's own code.

## Table of contents

- [Interactive mode](#interactive-mode)
- [CLI output](#cli-output)
- [Agent driven CLI](#agent-driven-cli)
- [For users](#for-users)
  - [Scaffolding an agent plugin](#scaffolding-an-agent-plugin)
    - [`init --from-spec` spec shape](#init---from-spec-spec-shape)
  - [Using different tiers](#using-different-tiers)
    - [`skill` target](#skill-target)
    - [`local` target](#local-target)
    - [`cluster` target](#cluster-target)
    - [Bundle packing exclusions](#bundle-packing-exclusions)
    - [Artifact resolution](#artifact-resolution)
  - [Managing secrets](#managing-secrets)
  - [Installing Software Factory skills](#installing-software-factory-skills)
  - [Read a factory pull request](#read-a-factory-pull-request)
- [For contributors](#for-contributors)
  - [`curie install`](#curie-install)
  - [`curie dev`](#curie-dev)
  - [Building the runner image from source](#building-the-runner-image-from-source)
  - [Prototyping agents in a source checkout](#prototyping-agents-in-a-source-checkout)
  - [Verify](#verify)

## Installing Software Factory skills

Install all bundled Software Factory workflows into your coding agent with one command:

```bash
curie factory skills install --agent codex
```

Source builds from this branch also accept `curie software` as an alias for
`curie factory`, including `curie software quickstart`. Keep using the
`factory` spelling with a released CLI until the alias is included in a release.
For single-user local development without Kubernetes, pass `--local` to
`curie factory quickstart` (GitHub only; optional `--observability` and `--build`)
to seed the GitHub App key into Docker, start `curie local up --minimal`, set the
agent's deadline, budget and automatic publication, deploy the factory bundle, and
bind each `github=<owner/repo>` surface. The settings are saved per compose project
in `<config dir>/local/<project>.factory.json` (default `~/.config/curie`, mode
0600, no secret inside), so `curie local up`, `local rebuild` and `local comms`
keep the factory on with no flag. The App key itself stays in the project's
`curie_bundles` volume, where only the API's user can read it. Another run adds its
repositories and its agent to the same factory; one stack serves one GitHub App, and
another `--app-id` is refused. An error puts the earlier settings and key back, so a
factory that works keeps working. `CURIE_API_URL` must name the local stack or be
unset. `curie local down --wipe` removes the settings and the
key.

Choose `codex`, `claude-code`, `copilot`, `gemini` (Gemini CLI), or `cursor`.
By default the skills are installed in the current repository root; outside Git,
the current directory is used. `--dir DIR` selects exactly an existing directory.
`--global` installs in your personal skill directory and conflicts with `--dir`.
`--dry-run` checks and reports the destination without writing; `--json` emits one
result object containing one receipt per skill. This installs `prepare-factory-ticket`,
`review-pr`, `factory-environment-setup`, and `factory-environment-maintenance`.
All destinations are checked before any writes; a conflict
in any skill refuses the operation. Identical copies are retained and unrelated
skills are preserved. An exact, unmodified copy of a previously shipped skill
is upgraded when the embedded skill changes. Locally edited or extended skill
folders still conflict; review and move those aside before upgrading.

Installation uses the CLI's embedded files and needs no network, Python, Docker
or Curie deployment. The result prints invocation and refresh instructions;
client settings and activation consent still apply. See the
[preparation guide](../docs/guides/factory-preparation.md) for client paths,
manual installation, specification review, publication and factory selection.

To upgrade, install the desired Curie CLI release and rerun the install command.
The CLI upgrades only exact previously shipped skill trees. If you edited a
skill or added files inside its folder, move that folder to a backup location
outside the client's skill directories, rerun the command, then review and
reapply your customizations. Keep the backup until you have verified the new
skill in your coding agent. Repository version pins remain deferred.

The skills remain separate workflows after installation: use
`$prepare-factory-ticket <issue-url>`, `$review-pr <pr-url>`,
`$factory-environment-setup <binding>`, or
`$factory-environment-maintenance <factory>` in Codex. Claude Code uses the
same names with `/`. The
[PR review guide](../docs/guides/factory-pr-review.md) covers walkthroughs,
local tests, approved factory feedback and merging. The
[repository environment guide](../docs/guides/factory-environments.md) covers
the two admin skills. No second installation command is needed. Installation
grants no tracker or factory authority.

## Read a factory pull request

`curie factory explain` reads the pull requests a factory published for one GitHub issue. Pass `owner/repo#number` or a github.com issue URL.

```bash
curie factory explain curie-eng/curie#120
curie factory explain https://github.com/curie-eng/curie/issues/120 --json
```

The command uses your forge login in this order: `GH_TOKEN`, then `GITHUB_TOKEN`, then `gh auth token`. It does not read the Curie platform key and it does not call the Curie API. `--api-url` selects the GitHub API root. The default is `https://api.github.com`. Any other host is passed to `gh auth token --hostname`.

Human output and the `--json` object name the issue, then each matching pull request, newest first. Each record includes the pull request summary, the parsed `## Decisions` entries, the verification checkbox counts, the `## Reviews` text, the latest forge review state for each reviewer, and the check totals for the head commit. Zero matches print `no factory pull request` and exit 0. A pull request with no `## Decisions` heading reports `not recorded`. The exact line `None: the change follows directly from the acceptance criteria.` reports `none`. A heading whose lines are not entries reports `unparsed` and reprints those lines.

Exit 2 means the reference is not a GitHub issue, including a pull request URL or another tracker. Exit 1 means the token is missing, the forge refused it, or the issue does not exist. Exit 3 means the forge could not be reached, returned a server error, or rate limited the call.

## Interactive mode

`curie interactive` is a menu-driven way to run the same commands documented
in this file, without memorizing flags. Move through actions with the keys
below; when a command needs a value (message text, a channel id, which tier),
it prompts you inline, then runs the exact command shown in the preview.

```bash
curie
curie interactive
curie ui
curie tui
```

Keyboard:

| Key | Action |
|---|---|
| `Up`/`Down` or `k`/`j` | Move through actions |
| `Tab` / `Left` / `Right` | Switch target filters |
| `Enter` or `r` | Prompt for fields and run the selected command |
| `q` or `Esc` | Exit |

It currently covers the common commands: `skill up/message/eval`, an
**Explore examples** picker with live agent chat, `secrets set/list/unset`,
`local up/message/status`, `cluster status/message`, `install`, and
`dev contracts`.

**Explore examples** opens a dialog for GitHub issues, Text stats engine, or
Weather. After selection, Curie checks that example's credentials, starts its
bundle once, and opens a persistent conversation. Type a message, read the
reply, and continue for as many turns as needed. Leaving chat stops the runner
and returns to Curie.

## CLI output

| Flag | What it does |
|---|---|
| `--debug` | Show the verbose plumbing (helm/kubectl/compose command lines and their output), dimmed. |
| `-q` / `--quiet` | Print the payload only, suppressing all progress and diagnostics. |
| `--color <auto\|always\|never>` | Control ANSI color (default `auto`). |

The payload (reply tokens, resolved URLs, status/eval results, JSON output)
always goes to **stdout**; every diagnostic (progress, spinners, helm/kubectl/
compose chatter) always goes to **stderr** -- so piping or redirecting the
payload never picks up progress noise.

For `local message` and `cluster message`, interim answer text and tool context
are transient progress on stderr. Only the finalized reply is the stdout
result. In JSON mode, stdout remains exactly one JSON object.

On an interactive terminal, progress renders as spinners and a live checklist;
it degrades automatically to plain, colorless status lines on a non-TTY, in
CI, or when `NO_COLOR`/`TERM=dumb` are set.

## Agent driven CLI

The CLI's primary consumer is a coding agent (ADR-0021, an Architecture
Decision Record), so its output and control flow are machine-first.

Run `curie guide` to print a self-contained primer for a coding agent
driving the harness end to end, to stdout. `--json` emits the same content
as a structured variant.

**`--json`** (global) makes every agent-facing verb emit a single
machine-readable JSON object on **stdout**: the read/query verbs
(`versions`, `memory`, `approvals`, `hooks`, `observability`), the lifecycle result
verbs (`kill`, `resume`, `budget`, `overrides`, `reset-thread`, `delete`), and every
verb's `--dry-run` plan (uniform shape `{"dry_run": true, "plan":
[<lines>]}`).

The `message` verbs keep their own, more specific shapes: `curie local
message` and `curie cluster message` emit one structured line per terminal
state on stdout --

- a completed turn emits `{"reply": ..., "thread": ..., "finalized": ...}`
  (the model's reply, which is null on a no-edit completion, plus the thread
  the turn ran under);
- a failed runner turn emits `{"reply": ..., "thread": ..., "finalized":
  false, "failed": true, "failure_class": ...}` and exits 1. When the worker
  wrote the marker, `reply` starts with `curie-turn-failure: <failure_class>`.
  Over the local Slack stub the worker delivers what a person sees, one of its
  plain failure sentences, and the class is `unclassified`;
- a turn parked on a human approval gate emits `{"reply": ..., "thread":
  ..., "finalized": false, "awaiting_approval": true}` (the worker posted an
  approval card rather than finalizing, and `reply` is the card's placeholder
  text if seen);
- deliberate progress (a progress card or milestone, ADR-0130) is never
  `reply` in any of these states: the Slack stub tells it by the block ids
  frozen in `tests/vectors/progress-blocks.json`, the cluster relay by its
  `progress` field, and both show it as a status line at most;
- a **timeout** emits `{"reply": null, "finalized": false,
  "timed_out": true}` before exiting 3 (transient);
- a turn **enqueued** onto the real Valkey stream in connected transport mode
  emits `{"status": "enqueued", "channel": ..., "thread": ...}` -- the CLI
  does not wait for the reply, so this is a terminal state of the command,
  not of the turn; and
- `--json --dry-run` emits a planned-action descriptor `{"dry_run": true,
  "target": "local"|"cluster", "stream": ..., "channel": ...,
  "reply_endpoint": ...}` (`channel` is null when it would be resolved from
  the sole bound `(agent, Slack channel)` pair).

The six shapes are the `oneOf` in `cli/schema/message.schema.json`. Two
exceptions still print human text instead of JSON on success (tracked in
#485): `curie skill message`, and the operator verbs (`up`, `down`,
`status`, `comms`, `deploy`). On generic failure under `--json`, the error is
emitted to stdout as `{"error": "<message>", "fix": "<hint>"|null}` and follows
`cli/schema/error.schema.json`, so an agent can recover without parsing prose.
The exception is `curie cluster deploy --all-targets`, whose reconciliation
failures follow `cli/schema/deploy.schema.json`.

**Versioned result schemas.** Every agent-facing `--json` result maps to a
committed JSON Schema under `cli/schema/`, with an explicit version in its
`$id`; `cli/schema/index.json` inventories every result family. The schemas
ship inside the release binary, so `curie schema-index` (or `curie
schema-index kill`, say) works with no source checkout. CI enforces that
every result has a schema and matches it. Under the compatibility policy, every
closed-schema shape change gets a new identifier: additive optional changes bump
the minor version, while incompatible changes bump the major version. See
[ADR-0101](../docs/adr/0101-schema-compatibility-for-closed-schemas.md).

**Semantic exit codes** let an agent branch on *why* a command failed without
parsing output:

| Code | Class     | Meaning                                                                 |
|------|-----------|-------------------------------------------------------------------------|
| 0    | success   | The command did what was asked.                                         |
| 1    | failure   | A genuine runtime failure (well-formed request, operation did not succeed). Do not retry blindly. |
| 2    | usage     | A deterministic input error (missing `--yes`, a malformed flag/value, no bundle). Retrying the same argv fails identically -- fix the input. |
| 3    | transient | A retryable condition (the endpoint was unreachable or timed out). The same argv may succeed once the dependency is up. |
| 4    | unsupported | The verb was understood, but the concept it inspects does not exist at this tier by construction (`curie skill versions`, `curie skill memory`). No input and no retry changes that -- the same argv never succeeds here; the `fix` hint names the tier that does answer it. |
| 5    | conflict  | A compare-and-set write was refused because the state moved since the version it was based on (a stale write); nothing was written. The same argv fails again. Reread, decide, and retry against the current version, which the command's own `--json` result names. Today only `factory-autonomy` uses it. |

**Non-interactive by default.** Every mutating command has a non-interactive
path (`--yes` on `cluster down`/`rollback`/`upgrade`/`kill`/`delete`/`reset-thread`,
`local reset-thread`, and `local down --wipe`); none block on stdin. A confirmation
prompt that would otherwise read stdin refuses
with a usage error (exit 2) when the session is not a terminal, rather than
hanging.

(`curie local status` and `curie cluster status` proxy raw
`docker compose`/`helm`/`kubectl` output and do not yet support `--json`; use
`curie skill status` for a machine-readable runner status today.)

## For users

### Scaffolding an agent plugin

| Command | What it does |
|---|---|
| `curie init <name>` | Scaffold a plugin bundle (Claude Code plugin shape: `.claude-plugin/plugin.json`, `skills/<name>/SKILL.md`, `.mcp.json`) plus an `evals/cases.json` seed, a root `AGENTS.md`, and an installable `.claude/skills/using-curie/SKILL.md` harness primer. |
| `curie init --from-spec <path>` | Scaffold **non-interactively** from an agent-authored spec file (JSON). The bundle name comes from the spec, not a positional argument. A coding agent interviews the human, writes the spec, then this command lays down the same plugin-format shape deterministically -- zero prompts. See the spec shape below. |
| `curie init --adopt <dir>` | Adopt an existing non-plugin directory: scaffold the same plugin skeleton **into** it, alongside your code and never overwriting an existing file, with the bundle name derived from the directory unless a `<name>` is given. The on-ramp for a pre-plugin (`agent-ss-template`) bundle; you still need to manually port its logic into the new skeleton afterward -- see `docs/adopting-a-bundle.md`. |

#### `init --from-spec` spec shape

The spec is a JSON object an agent writes after interviewing the human:

- `name` is the kebab-case bundle name.
- Every `skills[].name` is kebab-case and unique.
- `connectors` (optional) is the raw `.mcp.json` `mcpServers` map (each
  server must define `command` or `url` as a string).
- `secrets` (optional) is a list of connector-secret NAMES (env-var-shaped,
  no values, per ADR-0009) written to the manifest's `secrets`.
- `approvalPolicy` (optional) declares approval `gates` (`{gate, route}`)
  where an `mcp__` gate must be a fully-namespaced live tool name
  `mcp__plugin_<bundle>_<server>__<tool>` for a declared connector (a
  built-in like `Bash` needs no prefix) — so a spec can express a gated,
  authed agent without hand-editing `plugin.json`.
- `evals` reuses the frozen eval-case shape so the scaffolded
  `evals/cases.json` loads unchanged through `curie skill eval`.

An unknown TOP-LEVEL field is a hard error, so a typo in the spec fails
loud. Unknown keys inside an eval case are silently ignored instead,
matching the platform's own grading behavior -- intentional parity, not an
oversight.

```json
{
  "name": "deal-desk",
  "description": "Prices and reviews deal desk requests.",
  "skills": [
    {
      "name": "deal-desk",
      "description": "Invoke when a rep submits a pricing exception request.",
      "allowed_tools": ["WebSearch", "WebFetch"],
      "instructions": "Price the exception against the guardrails, then summarize the decision.\n"
    }
  ],
  "connectors": {
    "crm": { "command": "crm-mcp", "args": ["--stdio"] }
  },
  "secrets": ["CRM_API_TOKEN"],
  "approvalPolicy": {
    "gates": [
      { "gate": "mcp__plugin_deal-desk_crm__create_deal", "route": "default" }
    ]
  },
  "evals": [
    {
      "id": "prices-a-deal",
      "input": "Quote 20% off for Acme",
      "grader": { "kind": "contains", "expected": "approved", "case_sensitive": false }
    }
  ]
}
```

```bash
curie init --from-spec agent-spec.json   # bundle name (deal-desk) comes from the spec
```

### Using different tiers

Every environment command takes a **target noun** in the middle: `skill`,
`local`, or `cluster`. Pick the lightest one that answers your question.
`curie init` is the exception, a top-level verb that scaffolds a bundle on
disk and targets no environment.

Personal Claude subscription mode (`CURIE_MODEL_AUTH_MODE=personal` or
`FACTORY_MODEL_AUTH_MODE=personal` in the CLI's own environment) runs only on
Kubernetes. `skill up`, `skill eval`, `local up` and `local rebuild` refuse it
before any Docker call, including under `--dry-run`, with
`personal_mode_requires_kubernetes` and exit code 2; unset the variable or use
`curie cluster ...`.

A cluster selects the mode with
`curie cluster factory --model-auth-mode personal` (or `service`). The chart
renders `factory.modelAuthMode` as `FACTORY_MODEL_AUTH_MODE` into both the API
and the worker. Given with no other intake option, the flag is a mode-only
change: it skips App registration, preflight and the intake checks, reads the
recorded release (a missing release is an error), and applies a values file
holding only `factory.modelAuthMode` with `--reuse-values`, so intake, its
forges (GitHub, GitLab or Jira) and `factory.enabled` stay as recorded. Its
`--json` result is `{"factory_model_auth_mode": "<mode>"}`. Given with other
intake options, the usual intake configuration runs and also writes the mode.
Omitting the flag keeps the recorded mode. Personal mode needs the Kubernetes
sandbox substrate: the command refuses, before any Helm write, a release whose
`worker.extraEnv` sets `CURIE_SANDBOX_SUBSTRATE` to anything but the literal
`kubernetes` (whitespace trimmed, case ignored), including a `valueFrom` entry
or an empty value. A mode only change runs no kubectl rollout: the upgrade
changes the API and worker pod templates, so Helm rolls those pods, and a
release without an API Deployment (`api.deploy=false`) is fine. Changing the
mode governs new admissions; an execution request already created keeps the
mode it recorded.
`curie cluster status` prints `factory model auth mode: <mode>`, and its JSON
carries `factory_model_auth_mode`. A release upgraded with retained values from
a chart without the key shows the literal of a retained `FACTORY_MODEL_AUTH_MODE`
extraEnv entry, else `service`; the value is null only when the computed
release values are unavailable (or that retained literal is invalid).

| Target | What runs | Slack | Kubernetes | Verbs | Reach for it to |
|---|---|---|---|---|---|
| `skill` | Just the runner container on the host Docker daemon. No platform, no queue, no API, no Slack. Fully offline. | none | none | `up` `check` `down` `status` `message` `eval` | Iterate a plugin/skill against a local runner, the fastest loop. |
| `local` | The full platform via docker compose (Postgres + Valkey + Langfuse + API + worker). | stub by default, optional real Slack with `--slack` | none | `up` `down` `status` `comms` `message` `eval` `deploy` `overrides` `reset-thread` `delete` | Exercise the real queue -> worker -> sandbox -> reply product loop with zero Slack and zero Kubernetes. Its API is published on host port `28000`. |
| `cluster` | The platform on Kubernetes (a Helm release). | optional | yes | `up` `upgrade` `down` `status` `comms` `message` `eval` `deploy` `kill` `resume` `budget` `overrides` `reset-thread` `delete` | Operate and drive a deployed cluster release, and control its agents' lifecycle. |

`eval` is on all three, running the SAME `evals/cases.json` with the SAME
grader at each tier. A text matcher case (`exact`, `contains`, or `regex`)
that passes at `skill` is checked the same way at `local` and `cluster`.
At `skill`, a `tool_called` grader reads runner tool frames directly. The
legacy local and cluster reply path cannot observe those frames. Cross tier
tool observation uses the trajectory sidecar and platform path below.

For sequence scoring, add `evals/trajectory.json` beside `cases.json`. The
sidecar is owned by the run layer, so it does not change the frozen eval case
schema. Author the file in this shape:

```json
{
  "specs": [
    {
      "case_id": "reports-a-temperature",
      "expected": ["WebSearch", "WebFetch"],
      "mode": "in_order",
      "threshold": 1.0
    }
  ]
}
```

`mode` accepts `exact`, `in_order`, `any_order`, `precision`, or `recall`.
When the sidecar exists, every case is trajectory scored. A case without a
matching spec fails closed and prints `no trajectory spec for case ...`.
The case file and sidecar are packaged in the same immutable deployed bundle.
The deploy receipt's `bundle_sha256` identifies the exact bundle used for
local and cluster parity.

Local and cluster deploy receipts list every cron declaration with its name,
schedule, zone (default `UTC`), and target (`targetless` when absent). They also
list every webhook whose `wake` field is boolean true and that has a name.
Each wake receipt has `name`, `path`, and `mode`. The path is
`/hooks/{agent id}/{name}/wake`. The mode is `targetless`. An omitted wake, a
false wake, a non-boolean wake, a cron row, or a row without a name is not a
wake receipt. No wake declarations emit an empty `wake_triggers` array. The
receipt carries no credential. An explicit cron target that does not resolve
to one bound channel produces a warning after a successful deploy; deploy still
exits 0. With `--json`, deploy schema v1.3 always includes `cron_triggers`,
`wake_triggers`, and `warnings` arrays, including empty arrays, and an absent
cron target is `null`. `wake_triggers` stays off the parent required list, the
same way `cron_triggers` does. Each result from `cluster deploy --all-targets`
carries the same fields.

Run the same authored suite at each tier:

```bash
curie skill eval --json
curie local eval --json
curie cluster eval --json
```

Live-model grading defaults to one sample per case, majority aggregation, and
always reports `samples`, `passes`, and `policy` in `--json` so a stochastic
miss is labeled as one draw rather than unexplained tier drift. Raise N with
`--samples 3` (or `CURIE_EVAL_SAMPLES`) on skill, local, and cluster; choose
`--aggregation majority` or `--aggregation pass_at_k` with `--pass-at-k K`.
Each sample starts a fresh conversation. A `--model` sweep on local/cluster
refuses `--samples > 1` because the frozen EvalJob cannot carry N; set
`CURIE_EVAL_SAMPLES` on the worker for the production eval path.

Each case in `--json` also carries `trials`, the raw record of every sample
the CLI drove: `index`, its own `outcome` and `passed`, `seconds`, the `reply`
it judged, `tool_calls`, and the terminal `status`. The skill tier reads tool
calls from the runner's tool frames (names only; arguments do not cross the
runner wire). Local and cluster see only the delivered reply, so their
`tool_calls` is null, meaning not observable rather than none. A trajectory
eval on local/cluster runs on the platform eval plane and omits `trials`. The
bundle under test is `bundle_digest` at the skill tier and `bundle_revision`
(the agent bound to the exact Slack route the turns are sent on, its in-force
deployment, version, commit, bundle sha256) on the in-CLI local/cluster path. `bundle_revision` is read once before the first sample and
once after the last, and reported only when both agree: it is the revision in
force at the start and at the end, unchanged, not proof that every sample ran
on it. It is null when the reads disagree, when a lookup fails or exceeds its
10 second budget, and on a local/cluster trajectory eval.

The skill tier scores the runner tool frames directly. The local and cluster
tiers trigger the deployed bundle through the platform eval plane, then poll
the matrix for the exact triggered stream and scorer. Deploy the changed
bundle before those platform runs. An explicit `--cases` is refused for a
local or cluster trajectory run because it cannot replace files inside the
deployed bundle.

`--case-id <ID>` (repeatable) is the case SELECTOR, distinct from `--cases`,
which names the suite FILE. Omitting it runs the whole suite. The exit code is
the gate: **1** at least one selected case failed, **2** the selector matched no
cases, **3** the runner or platform API was unreachable or timed out
(transient), **4** the selector does not apply to this eval plane (a
local/cluster `--model` sweep, or a local/cluster trajectory run, both of
which grade the deployed suite server-side from a suite NAME alone), **0** no
case failed -- not the same as a pass, since an all `plumbing_ok` (ungraded)
run also exits 0. A skill-tier
`--model` sweep boots a transient local runner per model and grades in-CLI, so
`--case-id` IS honored there. Exit 2 fires per value, so
`--case-id greets-the-user --case-id greets-the-usr` fails and names only the
typo rather than silently dropping it.

The distinction that matters: `skill` is the **runner-only** loop, talking
straight to a runner container's ACI (Agent Container Interface) HTTP
surface with no platform in front; `local` and `cluster` put the **full
platform** (queue, worker, sandbox) in front of the identical runner and
ACI, so a `message` walks the same path a real Slack mention would.

#### `skill` target

Boots just the runner container on the host Docker daemon and speaks its ACI
HTTP surface directly. No platform, no queue, no API, no Slack, no cluster.

| Command | What it does |
|---|---|
| `curie skill up` | Boot the local runner image in Docker with the ACI boot env (runner/README.md recipe), wait for health, print the boxed env summary.<br>• `--fake-model` runs offline.<br>• `--network`/`--otel-endpoint` join the compose stack for traces.<br>• `--model <id>` forwards `CURIE_MODEL` (omit for the SDK default).<br>• `--local-model [<id>]` runs a real model through a local Ollama sidecar (default `qwen3:4b`). Its assets are never downloaded implicitly: `up` refuses when the pinned `ollama/ollama` image (~8.9 GB) or the model is not already cached, naming what is missing and its size. `--pull-model` accepts the download for that run (ADR 0093, #1183).<br>• `--secret <NAME>` forwards bundle MCP secrets by name (Curie private storage when the env var isn't exported).<br>• `--env-file <PATH>` reads the model credential from a bundle `.env` as a last resort (precedence: shell env > stored secret > file; only `CURIE_CREDENTIALS`/`CLAUDE_CODE_OAUTH_TOKEN`/`ANTHROPIC_API_KEY`), so a bundle boots live with no `source` step (#749).<br>• Hosted connectors must report healthy via their Docker healthcheck when one is supplied, or stay continuously running for 2 seconds when one is absent. Set `CURIE_CONNECTOR_START_TIMEOUT_SECONDS` to a positive whole number of seconds to change the connector startup budget; the default is 60 seconds. The readiness deadline starts at the first readiness check, after staging and starting the connectors. A connector readiness failure exits nonzero, names the full declared connector key, and releases startup resources including the bundle snapshot. This proves process and health readiness, not tool or MCP discovery.<br>• A leftover container of the same name fails the boot with a clear fix instead of a raw Docker conflict error; `--replace` removes it and boots fresh. |
| `curie skill check` | Run an offline, credential free MCP load check and report declared servers, matches, and verdict. Declared cron triggers produce one warning here because the skill tier has no scheduler. Local and cluster installs fire cron triggers; deploy warns when an explicit target does not resolve to one bound channel. Malformed declarations remain validation errors. |
| `curie skill approvals` | View the bundle's declared `approvalPolicy` gates, read straight from `.claude-plugin/plugin.json` (or `plugin.json`); no docker, no network.<br>• `--gate <TOOL>` (repeatable) or `--clear` mutate nothing -- they print the `CURIE_APPROVAL_REQUIRED_TOOLS=...` assignment to export, then re-run your original `skill up` invocation with `--secret CURIE_APPROVAL_REQUIRED_TOOLS` added, since the runner only resolves that env once at container boot. |
| `curie skill versions` | Not available at this tier (exit 4): `skill up` runs a local snapshot of the bundle on disk (its digest is on `skill status`), and nothing is deployed, so no version is assigned. Use `curie local versions <agent>` or `curie cluster versions <agent>`. |
| `curie skill memory` | Not available at this tier (exit 4): this tier configures no memory namespace. Use `curie local memory <agent>` or `curie cluster memory <agent>`. |
| `curie skill message "..."` | Send a synthetic Slack event: POST an ACI `event` frame to the local runner and stream the NDJSON reply (text deltas, tool notes, side effect flags, final). Abort a live turn with Ctrl-C. |
| `curie skill eval` | Run `evals/cases.json` through the runner as `eval_case` events. When `evals/trajectory.json` exists, score the observed tool frames against its case keyed specs. Prints a per case result table plus a pass or fail rollup, with nonzero exit on failure.<br>• `--case-id ID` (repeatable) runs only the named cases; omit it for the whole suite. A value matching no case in the suite exits **2** (usage) and names the typo, so a mistyped selector fails the gate instead of greening an empty run. Also narrows a `--model` sweep: the sweep boots a transient local runner per model and grades in-CLI, so models are compared on exactly the selected cases.<br>• `--samples N` (default 1, env `CURIE_EVAL_SAMPLES`) runs each case N independent times and reduces by `--aggregation majority` or `pass_at_k` (`--pass-at-k K`). `--json` always includes `samples`, `passes`, and `policy`. |
| `curie skill status` | Show the local runner's session status. |
| `curie skill down` | Stop and remove the local runner container. With no `.curie/runner.json` it falls back to container identity, so an orphaned runner is still clearable; `--name <NAME>` targets a container other than `curie-runner-local`. |

`skill up` records the container in the bundle's `.curie/runner.json`
(gitignored by the scaffold); `skill message` / `skill eval` / `skill status` /
`skill down` run from the bundle directory and resolve the runner from it, or
accept `--url`. Setting `skill up --model <id>` makes token usage attributable
in Langfuse traces.

`skill up` also packs the bundle into a content-addressed snapshot under
`<bundle>/.curie/snapshots/<digest>/`, copies it through the Docker API into a
private named volume, and mounts the volume read only, matching the immutable
bundle behavior of the local and cluster tiers. So editing a bundle file
on the host does not reach the running runner: re-run `curie skill up` and
confirm the new `bundle_digest` in `curie skill status --json`. A verified
same-directory runner is replaced automatically; `--replace` still forces a
restart of an unchanged snapshot or a leftover name. `evals/cases.json` and its
optional `evals/trajectory.json` sidecar are the exceptions. `skill eval` reads
them live from source, so an eval edit needs no restart. `skill down` and a
replacement `up` release the snapshot along with the container.

`skill check`, `skill up`, `skill eval --model`, and `curie try` always copy
snapshot bytes through the Docker API into private named volumes, for local and
remote daemons alike. The client workspace and `TMPDIR` need no matching paths
on the daemon host. `skill down`, replacement, and failed startup release the
owned volumes.

Set `DOCKER_PUBLISHED_HOST` to the hostname or IP where published ports are
reachable, without a URL scheme or port. Runner requests use that address,
including IPv6 addresses; the default is `localhost`. This setting only selects
the published endpoint. Docker connection settings such as `DOCKER_HOST` select
the daemon independently.

Hosted connectors support `secret_files` with local and remote Docker. At
startup, the CLI streams credentials from memory into a private named volume
for each connector and run. Each file has mode `0400`, belongs to UID/GID
`65532:65532`, and is mounted read only through a volume subpath at its exact
declared destination. Credential values are not written to client staging files
or passed in Docker argv. Connector teardown and failed startup release owned
credential volumes. Environment secrets and connectors using a remote `url` or
`unhosted_url` remain supported. That subpath mount needs Docker Engine 26.0
or later (Engine API 1.45) and, on the local tier, Docker Compose v2.26.0 or
later. `curie skill up` and `curie local up` connector bring-up refuse before
creating any volume or container when a hosted connector declares
`secret_files` on an older Docker, and bundles without `secret_files` are not
checked.

#### `local` target

Wraps `compose.dev.yaml` via Docker Compose, so a `message` walks the real
queue -> worker -> sandboxed runner -> reply path on one machine, no Slack and
no Kubernetes. `curie local up` uses the `core` and `ui` compose profiles by
default (skipping ClickHouse, Langfuse, and the OTel Collector). Pass
`--minimal` to omit `curie-ui` and `--observability` to add ClickHouse,
Langfuse, and the OTel Collector (both flags compose freely). The compose API is
published on host port `28000`. Add `curie local up --slack` to also start
the optional Slack dispatcher. A bundle whose hosted connector declares
`secret_files` needs Docker Engine 26.0 or later (Engine API 1.45) and Docker
Compose v2.26.0 or later on this tier, as the `secret_files` note under the
skill target explains; the local connector bring-up refuses on older versions.

The Docker worker fetches and validates bundle, workspace, and attachment inputs,
then copies them through the Docker API into claim-owned named volumes. Bundle
and attachment mounts are read only; the workspace is writable by UID `1000`.
No shared staging directory or daemon-visible client workspace is required.
The dev collector config travels in a small Docker build context, while the
generated release Compose uses inline content configs. The worker's Docker
socket mount refers to the daemon host's socket.

| Command | What it does |
|---|---|
| `curie local up` | Bring the compose stack up (`--profile core --profile ui` by default; `--minimal` omits `ui`; `--observability` adds `observability`; both compose cleanly) and print URLs.<br>• `--project` / `COMPOSE_PROJECT_NAME` and repeated `-f` / `COMPOSE_FILE` select an isolated stack; a custom project requires ordered files (candidate compose.dev.yaml then override) and matching host endpoints, otherwise usage exit 2 (#2780).<br>• `--observability` starts RustFS, ClickHouse, Langfuse, and the OTel Collector.<br>• Agent bundles live on a local volume. A stack whose only bundles are in RustFS (every stack from v0.18 or earlier) keeps them there and also starts RustFS (`--profile storage`); `CURIE_OBJECT_STORE=s3` or `filesystem` overrides the choice.<br>• A Software Factory set up with `curie factory quickstart --local` comes back on every start. A shell that sets `CURIE_FORGES` configures the factory itself and replaces it for that start.<br>• `--slack` appends `--profile slack`.<br>• `--build` builds the stack's images from the source checkout as `:dev` and runs those instead of the published ones; it needs a compose file that substitutes the image tags, so a release-channel `curie` must pass `-f compose.dev.yaml` or it refuses before building anything (#1926).<br>• `--local-model [<id>]` adds the `local-model` profile and routes runners at the compose Ollama (default `qwen3:4b`). Same pre-provisioning rule as `skill up`: the ~8.9 GB image and the model must already be cached or `up` refuses before starting anything; `--pull-model` accepts the download for that run (ADR 0093, #1183).<br>• `--env-file <PATH>` reads the model credential from a bundle `.env` as a last resort (precedence: shell env > file; only `CURIE_CREDENTIALS`/`CLAUDE_CODE_OAUTH_TOKEN`/`ANTHROPIC_API_KEY`, and the value never reaches argv or logs), so the stack boots live with no `set -a; source .env` step (#749). |
| `curie local down` | Stop the compose stack (`docker compose down`), keeping volumes. |
| `curie local status` | Show the compose stack's service status (`docker compose ps`). |
| `curie local observability` | Print the local platform's observability surfaces: Curie Console, Langfuse UI (traces / cost / evals), and the Curie API base. URLs are printed only; pass `--open` to also open the browsable ones (Console, Langfuse) in a browser. Langfuse runs only after `curie local up --observability`. `--json` never opens a browser. |
| `curie local observability runs` | List newest-first trace rows through the local Curie API. `--limit` defaults to 20 and accepts 1 through 100; `--agent-id <id>` restricts the list. |
| `curie local observability run <trace-id>` | Read one complete trace tree previously returned by `runs` (or reported by a completed turn). |
| `curie local observability metrics` | Read the metrics summary, or a series with `--metric runs\|latency_p95_ms\|tokens\|cost_usd\|error_rate`. Series `--granularity hour\|day\|week` defaults to `day`; all metrics queries accept the API's independent `--start`, `--end`, `--environment`, and `--agent` filters. Series results are capped at 1,000 points. |
| `curie local comms --slack` | Connect or disconnect a real Slack workspace for the compose stack.<br>• Resolves `SLACK_APP_TOKEN` and `SLACK_BOT_TOKEN` with precedence `--app-token`/`--bot-token` flag > env var > a value persisted with `curie secrets set` (so tokens saved once need no per-session re-export, #749).<br>• Masks them in dry run output.<br>• Starts or stops the dispatcher, and switches the gateway between real Slack and the local stub.<br>• Exactly one Curie release may connect to a given Slack app. |
| `curie local message "..."` | Drive the local compose stack end to end with zero Slack. Enqueues straight to the compose Valkey and lets the containerized worker answer. |
| `curie local eval` | Run the deployed bundle's eval suite through the compose platform. Without a trajectory sidecar, it uses the enqueue, worker, sandbox, and reply path with the shared grader, isolating each case from ambient durable agent memory so the gate is the immutable bundle plus committed cases (#1909). With `evals/trajectory.json`, it triggers the worker eval plane and reads each structured trajectory verdict from the exact matrix stream. Prints the same per case table and rollup, with nonzero exit on failure.<br>• `--cases` overrides the file only for a text graded run. It is refused for a trajectory run because the platform grades the deployed bundle.<br>• `--case-id ID` (repeatable) selects which cases run; omit it for the whole suite. A value matching no case exits **2** (usage) naming the typo, so a mistyped selector fails the gate rather than greening an empty run. Refused with exit 4 on a `--model` sweep and on a trajectory run, both of which grade the deployed suite server-side.<br>• `--samples N` / `--aggregation` / `--pass-at-k` match `skill eval`. A `--model` sweep refuses `--samples > 1`.<br>• `--dry-run` prints the plan.<br>• `--concurrency` defaults to 1. Values above 1 are refused for now (#709).<br>• `--agent <NAME>` sends as that agent's Slack binding, taking the channel and identity from it; pair it with `--channel` when the agent answers on several. A binding under a named identity can be driven through the reply stub (`local message`, `local eval`) and through the cluster message relay (`cluster eval`, and `cluster message` on a release without a dispatcher), which names the identity on the turn. A connected Slack transport posts its placeholder as the default bot and refuses it. |
| `curie local deploy` | Package the bundle as tar.gz and push it to the compose platform API (`--api-url`, default `http://localhost:28000`). Auth via `--api-key` or `CURIE_API_KEY`.<br>• Refuses locally (exit 2) when the bundle declares an approval route the agent does not bind, after the agent is found or created and before any version or bundle is sent; the error names the unbound and bound routes and the `curie local approvals` command to run. Advisory: an unreadable manifest only warns, and the API still refuses.<br>• The API deployment is activated before hosted connectors start and is not rolled back if connector startup fails. A connector must report healthy via its Docker healthcheck when supplied, or stay continuously running for 2 seconds when absent. Compose uses the configured `CURIE_CONNECTOR_START_TIMEOUT_SECONDS` readiness value, defaulting to 60 seconds, plus fixed five second client, ten second connector ID resolution, and five second diagnostic windows. The default total is 80 seconds. A failed Compose wait remains failure even if later state looks ready. Readiness proves process and health, not tool or MCP discovery.<br>• `--identity <NAME>` names the bot the Slack binding speaks through (ADR-0168 decision 8), overriding the target's `identity`; the default identity is written exactly as before. A named identity needs a channel, and the platform's refusal of an undeclared or not-yet-storable identity is reported as a usage error. A `--target` with `connectors:` starts only those connectors locally. |
| `curie local memory <agent>` | List the retained memory log plus individual facts from agent memory and every bound channel. Each fact shows its id, statement, author and stated date. A malformed fact fails the listing with an error naming its id; `--delete` can remove that fact. Listing and deletion remain available when memory writes are disabled. `--json` preserves `agent` and `entries` and adds `facts` with `scope`, `channel` and the full `stated_at` timestamp. The CLI always emits `facts`, including an empty array; the field is optional in memory schema v2.2. |
| `curie local memory acme-bot --channel slack=C0EXAMPLE1` | List only the selected channel's facts, with `entries: []` in JSON. `--channel KIND=ADDRESS` must name an exact pair bound to the agent. It conflicts with `--add` and all guidance flags. |
| `curie local memory acme-bot --delete fact-0123456789abcdef0123456789abcdef` | Delete one fact from agent memory. To delete it from a channel, add `--channel slack=C0EXAMPLE1`. A fact id must be `fact-` followed by exactly 32 lowercase hexadecimal characters. Deletion checks the stored version; a version conflict leaves the updated fact intact. List and review it again before retrying. `--delete` conflicts with `--add` and all guidance flags. `--dry-run` prints the read and delete plan. |
| `curie local memory <agent> --add <content>` | Append an operator-authored memory record (`POST /agents/{id}/memory`). The API stamps operator provenance. A new `curie local message` without `--continue` is required before the entry is injected at boot. `--dry-run` prints the plan. |
| `curie local memory <agent> --guidance` / `--guidance-from <file>` / `--reset-guidance` | Show, replace or remove the guidance the agent gets beside its memory tools (`GET`/`PUT`/`DELETE /agents/{id}/memory/guidance`).<br>• `--guidance` prints the effective text and its source: `default` (the platform text) or `operator`.<br>• `--guidance-from` sends the file's text verbatim; an empty or whitespace-only file is refused before any request.<br>• `--reset-guidance` restores the platform default. `--guidance-from` and `--reset-guidance` conflict, and none of the three combines with `--add`, `--delete` or `--channel`.<br>• A new `curie local message` without `--continue` picks up the change. `--dry-run` prints the plan. |
| `curie local schedules [--agent <agent>]` | List cron hooks, their paused state, and separate latest scheduled and manual histories. A manual fire does not replace the scheduled result. Use `--agent <agent> --pause <hook>` or `--agent <agent> --resume <hook>` to control one named hook without redeploying. Resume applies the scheduler's bounded catch up rule. |
| `curie local hook record <agent> <name> <id>` | Print the persisted run. With `--json`, includes its `source` (`schedule`, `manual`, or `webhook`) and its `trigger` (a wake reports `webhook`). A found record exits 0 even for a non-`ran` or in-flight outcome; it does not wait. Use the run id from a hook fire timeout to inspect its current state. |
| `curie local hook wake-key <agent> <name>` | Read the targetless wake key. Human output prints the secret, then `generation N`. `curie local hook wake-key rotate <agent> <name>` prints only the new generation and does not print the secret. With `--json`, the read returns `agent_id`, `hook`, `generation`, and `secret`; the rotation omits `secret`. `--dry-run` names the route, says redacted, and makes no request. |
| `curie local hooks show <agent>` | Read the agent's `hook_partitions` and `source_bindings` through the local platform API. Accepts an agent name or id. With `--json`, returns `id`, `agent`, `hook_partitions`, and `source_bindings`. |
| `curie local hooks configure <agent> --file <PATH>` | Read a JSON object with `hook_partitions`, `source_bindings`, or both, then send only the supplied maps to `PATCH /agents/{id}`. Each supplied map replaces that whole map; `{}` clears it. An omitted map stays unchanged. Invalid file structure is rejected before an API request. With `--json`, returns the same configuration shape as `show`. |
| `curie local hooks secret <agent>` | Deliberately read and print the derived hook signing secret. Human output prints the secret on stdout; `--json` returns only `{"secret":"..."}`. `--dry-run` makes no API request and redacts the secret. Use `--api-url` to select a local API and `CURIE_API_KEY` to authenticate without putting the key in command arguments. |
| `curie local approvals <agent>` | Inspect or configure approval gates and route bindings, list pending records with each card's real bound channel, mint subject-bound resolver credentials, or resolve one record.<br>• `--mint-operator-principal <SUBJECT>` administratively mints a reusable token whose one-time output is exported as `CURIE_APPROVAL_PRINCIPAL_TOKEN`; the token carries no Slack channel and may resolve only an explicit-user route containing that subject.<br>• `--mint-remediation-principal <SUBJECT>` mints a reusable `remediation.administer` token for remediation policy, breaker, and qualification writes; export it as `CURIE_APPROVAL_PRINCIPAL_TOKEN`. It cannot resolve approvals.<br>• `--mint-console-login-code <SUBJECT>` creates a single-use code that exchanges for an HttpOnly, subject-bound Console session.<br>• `--resolve <ID>` approves by default; add `--reject` to reject and `--note` for an optional reason. It sends only decision/note, derives the actor from `CURIE_APPROVAL_PRINCIPAL_TOKEN`, and has no `--as` or `--actor-channel` assertion flags.<br>• Requester equality neither grants nor vetoes: the authenticated requester may self-confirm only when the selected approver set admits that same subject. A distinct-person requirement is a separate policy, not an ordinary gate default.<br>• `--requester-identity <MODE>` (`show`, `on` or `off`) reads or sets whether the agent's hosted connector calls carry the verified human requester (ADR 0270). `on` and `off` are compare-and-set writes on the reported version: pass `--expected-version <N>` from `show`, or omit it to use the version read just before the write. `on` requires the tenant's HTTP identity selection and an operator receiver registration that lists one of the agent's bindings. It is experimental in this release: keep it off outside test installs. When on, the agent's hosted connector caller tokens carry the verified human requester. On a cluster install the connector proxy verifies it and passes it to hosted connectors as `X-Curie-Principal`; the local tier runs no caller proxy, so its connectors never receive the requester. The worker replaces a sandbox before serving a different requester; a different person's message that arrives during a live turn waits for that turn to end, for up to the capacity wait budget (24 hours by default), and a message still waiting then ends without running. As a precondition, the api, the worker and the agent's connector proxies must all run this release (redeploy the agent if its connector proxies are older); during a partial rollout the agent's HTTP turns or connector calls are refused. The flag combines with no other approvals flag.<br>• A route write (`--clear-routes`, `--route-resolution`, `--route-approvers`, `--routes-from`) first reads the agent's active deployments and refuses locally (exit 2, nothing sent) when one declares a route the write would remove. If that read fails it warns and sends the write, and the API decides. `--dry-run` stays offline. |
| `curie local overrides <agent> [--model V\|--clear-model] [--thinking V\|--clear-thinking] [--execution-deadline SECONDS\|--clear-execution-deadline] [--runner-resources JSON\|--clear-runner-resources] [--memory-writes on\|off]` | Read or change the agent's nullable operator overrides via the compose platform API (`PATCH /agents/{id}`).<br>• With no change flags it INSPECTS and writes nothing.<br>• `--clear-<field>` sends explicit JSON null, restoring the platform default; an omitted field is left alone, which is a different request the API tells apart with `model_fields_set`.<br>• A blank value is refused rather than forwarded: an empty override skips the platform default instead of restoring it.<br>• `--execution-deadline` pins the agent's run deadline (`execution_deadline_seconds`, a JSON number) and is refused client-side outside 60-43200 seconds or for a non-integer value; the platform default is 1800s.<br>• `--runner-resources` pins cpu, memory, and ephemeral-storage requests and limits as one JSON object. Null means the chart block. The API refuses a value that cannot fit the sandbox quota.<br>• `--memory-writes on\|off` turns the agent's remember/update/forget memory tools on or off (`memory_writes`, a JSON boolean) from the next sandbox boot. Any other value is refused. The result always reports it (`memory_writes` in `--json`, `memory writes on\|off` in text), inspect included. |
| `curie local factory-progress <agent> [--slack-channel CHANNEL_ID\|--no-slack-channel]` | Read or set the Slack channel the agent's factory runs post progress to via the compose platform API (`factory_slack_channel` on `PATCH /agents/{id}`).<br>• With neither flag it INSPECTS and writes nothing; the result names the channel or says none.<br>• `--slack-channel` sets it. The id is checked client side against the API's `^[CG][A-Z0-9]{6,}$` and refused as a usage error otherwise, before any request.<br>• `--no-slack-channel` clears it by sending explicit JSON null; the two flags conflict.<br>• The agent must already hold exactly one Slack binding with an identity for that channel. Otherwise the command fails and names the fix: with no binding, `curie local surfaces <agent> --add slack=CHANNEL_ID`, or, when another agent already holds the default Slack identity on that channel, `curie local surfaces <agent> --add slack=CHANNEL_ID --adapter <identity>` under a free declared identity; with the channel bound under several Slack identities, list them with `curie local surfaces <agent>` and remove the extra with `curie local surfaces <agent> --remove slack=CHANNEL_ID --adapter <identity>`. The printed commands name the agent by id, so a name that starts with `-` cannot break them. Run each fix, and then `factory-progress` again, against the same target as the failed command. It never creates the binding itself, because a binding also makes the agent answer in that channel.<br>• Clearing stops every thread the progress lane rooted for the channel: no new roots, and no further replies or card edits in existing configured threads. A thread started by a Slack kickoff keeps its own progress either way (see Factory Slack kickoff in `docs/operations.md`).<br>• `--dry-run` prints the plan. This is a per-agent setting, so it is not a flag on `curie cluster factory`, which configures release-wide intake. |
| `curie local factory-autonomy --agent <id> [--default LEVEL\|--override LEVEL\|--enroll]` | Read or change one factory's autonomy policy via the compose platform API (`/agents/{id}/factory-autonomy`, ADR 0299).<br>• With no change flag it READS: the factory default, each enrolled CI workflow with its effective level and whether it is inherited or an explicit override, who changed each and when, and what every level means. `--agent` takes the id; a name is resolved through the agent list.<br>• `--default LEVEL` sets the factory default. LEVEL is `off`, `supervised`, `guided`, `trusted`, `autonomous`, or `0` to `4`; anything else, including `5`, is a usage error before any request.<br>• `--override LEVEL` sets one enrolled workflow's override and also accepts `inherit`. It needs `--workflow-id N` and the repository identity `--repository-kind`, `--repository-host` and `--repository-id` (the forge project id; the path never decides identity).<br>• `--enroll` enrolls the factory's one pilot CI workflow with the same flags plus `--repository-path OWNER/NAME`; it starts at the pilot override. Enrolling it again changes nothing; a second workflow, or a repository no forges binding lists, is refused with the reason.<br>• Exactly one change per invocation; conflicting or partial flags are usage errors (exit 2).<br>• Each write is a compare-and-set on the policy version. `--expected-version N` sends that version; without it the command reads first and sends the version it read. A stale write changes nothing, prints the current version and value and the command to retry, and exits 5 (conflict).<br>• `--dry-run` reads the current policy and prints the request it would send without writing. `--json` emits one object (`cli/schema/factory-autonomy.schema.json`) for the read, the dry run, the write and the conflict. |
| `curie local callers <agent> --surface KIND=ADDRESS [--set ID,ID...\|--clear] [--adapter NAME]` | Show, set or clear who may talk to the bot through one surface via the compose platform API (`PUT /agents/{id}/channels/callers`, ADR 0175).<br>• With neither `--set` nor `--clear` it SHOWS the list and writes nothing; `allowed_callers` is `null` when everyone may talk to the bot.<br>• `--set` replaces the whole list with exact ids: Slack user or bot ids (`U`, `W`, `B`) for a Slack surface, bare email addresses for an email one. The API checks them against the surface's kind and refuses an empty list.<br>• `--clear` sends an explicit JSON null, so everyone may talk to the bot again.<br>• Anyone not on a list gets no reply at all. Editing the list does not bump the binding generation, so the surface's adapter token keeps working. |
| `curie local reset-thread <agent> --thread-key <key> --yes` | Force a stuck thread's sandbox to be released via the compose platform API (`POST /agents/{id}/threads/{thread_key}/reset`, #737).<br>• The worker's next maintenance tick releases the thread's claim and route, so its next message cold-creates a fresh sandbox; conversation history is not deleted.<br>• Waits for the worker to drain the request. When the key matched no route (a named bot's key carries its identity as its own segment, `kind:identity:channel:conversation`), nothing was released: the command says so and exits 2 instead of reporting `released`; `--json` adds `route_existed` when the API reported the outcome.<br>• Interrupts a live turn on the thread first, so it refuses without `--yes`. |
| `curie local delete <agent> --yes` | End every active deployment, then delete the agent through the compose platform API. Destructive and irreversible: refuses without `--yes`.<br>• If the final agent deletion fails, the agent remains present but any deployments already ended stay ended. |

##### `curie local message`: the same roundtrip against the compose stack

`local message` drives the local compose stack (`curie local up`) instead of a
Kubernetes release, so the whole loop is one machine with no cluster:

```bash
curie local up
curie local deploy --plugin-dir <dir> --slack-channel C0123ABCD --api-url http://localhost:28000
curie local message "what changed in the last deploy?"
```

Local mode drops every cluster-specific step -- no kubectl, no `helm upgrade`
wiring, no port-forwards, no dispatcher guard -- and answers by claiming a
runner container on the host Docker daemon instead of a Kubernetes sandbox.
Channel comes from `--channel` or, when omitted, the sole deployed agent
looked up on the compose API. `local message` composes with `--channel`,
`--thread`, and `--timeout-secs`, and rejects the cluster-only flags
(`--namespace`, `--release`, ...) with a clear error. `--agent <NAME>` sends
as that agent's Slack binding, taking the channel and identity from it; pair
it with `--channel` when the agent answers on several. A binding under a
named identity can be driven through the reply stub (`local message`,
`local eval`) and through the cluster message relay (`cluster eval`, and
`cluster message` on a release without a dispatcher), which names the
identity on the turn. A connected Slack transport posts its placeholder as
the default bot and refuses it. A named relay turn that parks on an approval
is not followed through its resume, because the resume does not yet carry the
identity (#3683).

The compose worker runs the fake model by default (a canned reply, no
credentials). Export a credential in your shell, or use `--env-file` (see
the table above), and `local up`/`local comms` go live automatically. Set
`CURIE_FAKE_MODEL=1` to force the fake model regardless of a credential
being present.

Use `curie local comms --slack` to point the same compose stack at a real
Slack workspace (see the table above for token precedence and masking); it
resolves the model the same way as `local up` (live when a credential is
present, fake otherwise). `--disconnect` stops the dispatcher and restores
the local stub; `--dry-run` prints the compose command only.

`--continue` works the same way here as it does for
[`cluster message`](#curie-cluster-message-drive-the-deployed-cluster):
it reuses the last successful `local message` context from
`.curie/last-turn.json` in the current working directory, so only the new text
is required, explicit flags override the saved channel/thread/transport
settings, and the same replay exclusions apply.

#### `cluster` target

Wraps the umbrella Helm chart and the deployed release, the way `linkerd` or
`cilium` wrap theirs. Every operator verb takes `--dry-run`. Full runbook in
[`docs/operations.md`](../docs/operations.md).

Every `curie cluster` verb resolves namespace and release independently. An
explicit command line value wins, including an explicit `curie`. For namespace,
`CURIE_NAMESPACE` is next. The `install` block in `curie.yaml` follows, then the
built in `curie` default. A present `curie.yaml` that cannot be read or validated
refuses the command before it calls cluster tools when either target field needs
the file. Supplying both fields explicitly, with `CURIE_NAMESPACE` counting as
explicit for namespace, bypasses an unreadable file.

`curie cluster message --continue` is the other bypass. Its saved turn supplies
every omitted target field ahead of the current directory's `curie.yaml`, so
even a malformed current file does not block continuation. An explicit target
flag, or `CURIE_NAMESPACE` for namespace, still overrides the saved field.

| Command | What it does |
|---|---|
| `curie cluster lint-values -f values.yaml [-f more.yaml] --namespace curie --release curie` | Read the release's stored user values and report paths whose values differ from a file based Helm upgrade. Files merge in order. Output contains paths and counts only, including false, null, empty map, and empty list paths. Supply the same files, order, and target as the planned upgrade. |
| `curie cluster up` | Establish ownership of the primary install namespace before installing or upgrading the release (`helm upgrade --install`), then wait up to five minutes for the target workload images, observed generations and replica counts to converge. The capacity preflight sums requests from the final chart render and warns when projected CPU or memory requests exceed 80% of eligible nodes' allocatable capacity; it never blocks installation. If nodes or pods cannot be listed, it prints a skip note and proceeds.<br>• An absent namespace is atomically created with the release and install-namespace ownership labels; an unlabeled primary namespace is adopted only after a point-in-time inventory proves it is empty apart from the default ServiceAccount and `kube-root-ca.crt` ConfigMap. The Namespace UID/resource-version check guards metadata replacement, but does not serialize namespaced-object creation, so keep an unowned namespace unused by other writers during adoption. An unavailable remote APIService registration or unreadable APIService availability blocks adoption. A pre-existing unlabeled namespace containing other objects, a terminating namespace, or a foreign, partially owned, or conflicting namespace refuses before Helm with a reason. The shared `agent-sandbox-system` namespace keeps create-only behavior. A failed rollout returns nonzero with redacted failure reasons.<br>• Exposes the UI and Langfuse on node ports; `--no-expose` keeps them ClusterIP-only.<br>• `--no-observability` skips deploying Langfuse, ClickHouse, and the OpenTelemetry Collector (`langfuse.deploy=false`, `langfuse.disabled=true`, `clickhouse.deploy=false`, `otelCollector.deploy=false`, `otelCollector.telemetryDisabled=true`) for a lighter cluster footprint. On a single-node k3s or k3d cluster, pair it with `-f charts/curie/values-k3s-light.yaml` (import local images with `scripts/k3s-import-images.sh` on k3s or `k3d image import` on k3d); see `docs/operations.md`.<br>• Set `CURIE_CREDENTIALS` (deprecated alias `CURIE_MODEL_CREDENTIALS`) for a real model, or install sealed with canned replies.<br>• `--local-model` installs in-cluster inference; a following plain `up` re-supplies that inference configuration so the local model stays the source. `CURIE_CREDENTIALS` or an operator `--set` still replaces it (#2510).<br>• A shell `CURIE_MODEL` defaults the sandbox runner model (`agentSandbox.runner.model`) for cross-tier parity with `local up`, unless an explicit `--set agentSandbox.runner.model=` is passed; a shell `CURIE_MODEL` that disagrees with such an explicit `--set` fails loud.<br>• `--github-token` (or `CURIE_GITHUB_TOKEN`) supplies the API's GitHub credential for private-repo git-flow clones; the CLI passes it to helm through a private 0600 values file rather than as a command-line argument, so it does not appear in the helm command, the printed plan, or that plan's JSON.<br>• Prefer the `CURIE_GITHUB_TOKEN` environment variable: a token typed after the flag sits in `curie`'s own argv, so it still lands in your shell history and in `ps`.<br>• Omitting both preserves whatever the release already recorded, and `--clear-github-token` removes it. Passing the token alongside `--set api.githubToken=` fails loud.<br>• `--dev` keeps the chart's published credential defaults, but still re-supplies Slack tokens recorded by `cluster comms`, a previously generated sealing key, and the GitHub App values a sibling verb recorded. A later `--dev` is a full Helm upgrade and does not restore those empty chart defaults (#1134).<br>• `--forward-only` applies contract or irreversible schema migrations. The default refuses them before mutation so a patch rollback window stays intact (#2300).<br>• Retained empty strings and nulls pass to Helm with its normal semantics; null suppresses a chart default. Retained empty lists and maps refuse before mutation and name the retained key unless an explicit operator override covers it. |
| `curie cluster down` | Uninstall the release, remove its release-labeled Helm hook Jobs, and sweep only namespaces bearing the release ownership pair (`helm uninstall` + `kubectl delete job` + `kubectl delete namespace`); prompts unless `--yes`. Hook cleanup runs even when Helm uninstall fails, the namespace is retained, or the namespace is terminating. Foreign or nonempty unlabeled namespaces, the pre-existing shared controller namespace, and Agent Sandbox CRDs are retained with a warning. |
| `curie cluster rollback` | Roll the release back to a known good Helm revision (`helm rollback`); prompts unless `--yes`.<br>With no `--revision`, the newest `deployed` revision is serving. If the newest history row is above it with a status other than `deployed` or `superseded` (except `pending-rollback`, below), select the serving revision to clear the unfinished revision. Otherwise select the newest prior `deployed` or `superseded` revision, using the highest revision as current when none is deployed. Report ineligible revisions skipped between current and target.<br>A newest `pending-rollback` row whose `Rollback to <N>` target is in history below it, `deployed` or `superseded`, and on the same chart is resumed toward N (`--json` field `resumed_interrupted_rollback: true`, otherwise `false`); if N cannot be confirmed the verb exits 1 and names `--revision <serving>`, plus `--revision <N>` when N is a revision in history.<br>`--dry-run` reads Helm history and resolves the same target, then prints its revision, status, chart, source revision and skipped revisions. `--json` carries the same plan lines. History and selection failures exit nonzero; the live-schema probe and rollback do not run, though the probe remains listed in the plan.<br>`--revision <n>` targets an exact revision instead; one that is not `deployed`/`superseded` is refused unless `--allow-failed-revision` is also passed (requires `--revision`).<br>After that status filter, the verb also refuses a target whose declared schema range does not include the live database revision, before Helm mutates the release (#2296). The refusal names the newest safe fail-forward application version.<br>When the API pod cannot be probed, `--live-schema-revision <rev>` asserts that live revision so the schema-window check still runs without a healthy API (#2558). It does not skip the window. |
| `curie cluster upgrade --to <version> [--take-over <holder>]` | Resumable upgrade lifecycle: plan, validate, drain_preflight (confirm the worker workload is reachable; the drain gate itself is the chart's pre-upgrade Helm hook, observed at convergence), checkpoint, migrate, apply, exact convergence, canary, known-good commit. The operator does not pass Helm merge flags. Success requires exact convergence against the requested chart and a target-version canary. A same-version known-good rerun remains a no-op only when the requested chart renders the installed container images; different pins refuse with their installed and requested references. Publish a distinct chart version to apply changed pins. A failure leaves the previous known-good version serving or returns one fail-forward command.<br>1. After confirmation, the command claims the namespaced upgrade checkpoint before reading release snapshots or running Helm. A concurrent upgrade reports the holder and target action and refuses. Checkpoint writes and ordinary release compare that holder and the last Kubernetes `resourceVersion`.<br>2. Any interruption after acquisition, including Ctrl C, SIGINT, and SIGTERM, leaves the holder. An ownership release CAS failure can also leave it. After verifying that its CLI and Helm action have stopped, rerun with `--take-over <holder>`. The CLI tests the exact holder and resource version, preserves the record, and refuses while a release hook Job is running or its Job list cannot be read. There is no expiry, heartbeat, or automatic takeover. The operations guide retains the conditional manual patch as a fallback; never delete the checkpoint.<br>3. A plain run refuses a pending newest revision and names the serving revision and rollback command. A takeover rolls an orphaned `pending-upgrade` back to the serving revision before snapshots, then resumes. `pending-install`, `pending-rollback`, or a pending history with no deployed revision refuse without automated recovery.<br>4. `--dry-run` reads ownership without creating or patching it, requires a matching takeover for a held checkpoint, reports the serving revision's version, and plans recovery before the upgrade.<br>5. Current `curie cluster up`, `curie cluster rollback`, and `curie cluster down`, older CLIs, raw Helm commands, direct Kubernetes writes, and administrators remain outside this cooperative guarantee. Upgrade effects are not transactional or exactly once. If the namespace is absent, run `curie cluster up` first. |
| `curie cluster status` | Report release health, exact target-image convergence, pod readiness, access URLs, completion-delivery health, the current upgrade phase, the last known-good version, and the factory model auth mode (`factory.modelAuthMode`) (read-only). Returns exit 1 when the target has not converged, including an old ready replica beside a failed replacement. `--json` retains the status payload and lists redacted rollout reasons in `pods.unhealthy`. Tagged images reported under a sibling alias require read access to the serving Pod's Node: the requested tag and reported alias must uniquely bind to the same manifest digest as the Ready container's image ID. A shorter kubelet alias of that digest is accepted, including when kubelet lists the tag, alias, and digest as separate Node.status.images entries of one repository. A missing name, two digests for the same name, or a digest that does not match the Ready image ID fails closed. A digest-pinned chart request is accepted from the Ready image ID even when Node.status.images omits the name (the k3s 50-image cap). Warnings that could not be diagnosed never affect `healthy`. This verifies loaded-image binding, not mutable-tag freshness. |
| `curie cluster access [--ui-port N] [--langfuse-port N]` | Open loopback `kubectl port-forward` sessions to the Console and Langfuse of a release whose services are `ClusterIP` (`cluster up --no-expose`, which `factory quickstart` uses), and print the URLs. Runs in the foreground: the forwards are bound to loopback (`--address localhost`), exist only while it runs, and are stopped on Ctrl-C or SIGTERM or when either one dies (a SIGKILL cannot run that cleanup and leaves them running). A service that is missing is reported and skipped. The Console's local port defaults to the one `cluster status` names for a ClusterIP service (18080), and Langfuse's to 23000, the origin the chart's `langfuse.nextauthUrl` signs in at (a running `curie local up` stack also uses 23000: pass `--langfuse-port` then). `--dry-run` prints the commands. `--json` emits the open forwards once, then keeps running; a later failure is the usual `--json` error object. Passing `--langfuse-port` other than 23000 warns that Langfuse still signs in at `localhost:23000`. |
| `curie cluster observability` | Report the release's observability surfaces (Curie Console, Langfuse UI, Curie API base), using the same NodePort discovery as `cluster status`.<br>• The Curie API row resolves the UI `/api` proxy NodePort first, then the `api` Service's own NodePort, then a port-forward hint, the same order `curie doctor` uses to discover the API (#1130).<br>• Degrades a missing, ClusterIP, or unresolvable surface to a note instead of failing.<br>• URLs are printed only; pass `--open` to also open the browsable ones (Console, Langfuse) in a browser. `--json` never opens a browser.<br>• `--dry-run` prints the read-only discovery commands. |
| `curie cluster observability runs\|run\|metrics` | The same read-only query grammar and results as local observability. Omit `--api-url` to self-plumb a loopback port-forward to the API selected by the shared cluster namespace and release rule above; omit `--api-key` there to read the release Secret. A direct `--api-url` requires its matching `--api-key`, so a discovered release key is never sent to an arbitrary endpoint. |
| `curie cluster comms --slack` | Connect or disconnect a real Slack workspace with a thin `helm upgrade --reuse-values`; env-backed tokens are masked in dry-run output. Exactly one Curie release may connect to a given Slack app. |
| `curie cluster message "..."` | Drive the deployed release end to end. With a connected dispatcher, it posts a placeholder and routes the reply to the agent's bound Slack channel. Without a dispatcher, it uses the terminal reply stub and waits for the reply.<br>• Auto-discovers the release-generated API key and Valkey password from `<release>-secrets` when `--api-key` / `--valkey-password` (or their env vars) are omitted, so a default strong-secrets install needs no hand-exported credentials (#786). |
| `curie cluster eval` | Run the deployed bundle's eval suite through the Kubernetes platform. Without a trajectory sidecar, it grades through the same `curie-cluster-message` relay as disconnected `cluster message`, with the shared grader, isolating each case from ambient durable agent memory so the gate is the immutable bundle plus committed cases (#1909). With `evals/trajectory.json`, it triggers the worker eval plane and reads each structured trajectory verdict from the exact matrix stream. Prints the same per case table and rollup, with nonzero exit on failure.<br>• `--cases` overrides the file only for a text graded run. It is refused for a trajectory run because the platform grades the deployed bundle.<br>• `--case-id ID` (repeatable) selects which cases run; omit it for the whole suite. A value matching no case exits **2** (usage) naming the typo, so a mistyped selector fails the gate rather than greening an empty run. Refused with exit 4 on a `--model` sweep and on a trajectory run, both of which grade the deployed suite server-side.<br>• `--samples N` / `--aggregation` / `--pass-at-k` match `skill eval`. A `--model` sweep refuses `--samples > 1`.<br>• `--dry-run` prints the plan.<br>• `--concurrency` defaults to 1. Values above 1 are refused for now (#709).<br>• Auto discovers the release generated API key and Valkey password from `<release>-secrets` when `--api-key` or `--valkey-password`, and their environment variables, are omitted. A default strong secrets install needs no hand exported credentials (#790).<br>• `--agent <NAME>` sends as that agent's Slack binding, taking the channel and identity from it; pair it with `--channel` when the agent answers on several. A binding under a named identity can be driven through the reply stub (`local message`, `local eval`) and through the cluster message relay (`cluster eval`, and `cluster message` on a release without a dispatcher), which names the identity on the turn. A connected Slack transport posts its placeholder as the default bot and refuses it. |
| `curie cluster deploy` | Package the bundle as tar.gz and push it to the platform API.<br>• Refuses locally (exit 2) when the bundle declares an approval route the agent does not bind, after the agent is found or created and before any version or bundle is sent; the error names the unbound and bound routes and the `curie cluster approvals` command to run. Advisory: an unreadable manifest only warns, and the API still refuses.<br>• When `--api-url` is omitted, self-plumbs a `kubectl port-forward` (loopback tunnel) to the release API service and auto-discovers the release-generated key from `<release>-secrets`, so the strong key never crosses the cleartext UI proxy (ADR-0057). `--api-local-port` picks the local end of that tunnel; default `0` lets the kernel assign an ephemeral port, matching `cluster message` and `cluster eval`, so concurrent deploys cannot collide on a fixed port.<br>• Before posting, verifies the self-plumbed tunnel's unauthenticated `GET /health` really answers the Curie API (`{"status": "ok"}`); refuses a 404, an HTML 200, a non-`ok` JSON 200, or a redirect, since a squatted local port or a misresolved Service are both TCP-alive and would pass the port-forward's own readiness check. This verification does not run against an explicit `--api-url`.<br>• Pass `--api-url` / `CURIE_API_URL` to direct-dial a URL instead (no tunnel); an explicit `--api-key` / `CURIE_API_KEY` still wins over discovery. |
| `curie cluster kill <agent> --yes` | Kill an agent (stop its runs) via the platform API (`POST /agents/{id}/kill`). Destructive: refuses without `--yes`. |
| `curie cluster resume <agent>` | Resume a killed agent via the platform API (`POST /agents/{id}/resume`). |
| `curie cluster budget <agent> [--limit <n>] [--output-tokens <n>]` | Set the most USD one run may spend with `--limit`, the most output tokens one run may produce with `--output-tokens` (the implementer and its reviewers together), or both. At least one flag is required. Sends only the limits you give, so every other limit keeps its value, also one that another person changes at the same time. Every start of a run counts from zero: a new ticket, a CI fix or a follow-up message. The USD limit (`BudgetConfig.max_usd_per_run`; `max_usd_per_day` is its deprecated name) uses the SDK cost estimate. A limit that is not set shows the platform default, with its amount when the API knows it. `local budget` has the same flag surface. |
| `curie cluster schedules [--agent <agent>]` | List cron hooks, their paused state, and separate latest scheduled and manual histories. A manual fire does not replace the scheduled result. Use `--agent <agent> --pause <hook>` or `--agent <agent> --resume <hook>` to control one named hook without redeploying. Resume applies the scheduler's bounded catch up rule. |
| `curie cluster work-items [ID] [--agent <agent>]` | List factory work item outcomes, or read one with its live CI (`GET /work-items`, `GET /work-items/{id}`). `--agent` scopes the list or lookup to one agent. |
| `curie cluster work-items <ID> --rerun --request-id <UUID> --expected-version <N> --reason <text> [--yes] [--dry-run]` | Operator retry of the work item's failed request (`POST /work-items/{id}/retry`). The API admits only what automatic recovery would admit now, or names why it refuses. `--request-id` is the idempotency key: replaying it returns the stored result with `replayed` true. `--expected-version` is the version you read, and a moved version is refused as `stale_version` for a new request id (the same id with another version is `idempotency_conflict`). `--reason` is 1 to 500 characters. A real call needs `--yes`, and without it the command exits 2 before any request. `--dry-run` asks the API for the exact plan and writes nothing. `--agent` conflicts with `--rerun`, and the other `--rerun` flags are usage errors without it. A refusal (409) or an unknown work item (404) exits 1 and names the API code and a fix. The local tier stays read only. |
| `curie cluster hook record <agent> <name> <id>` | Print the persisted run. With `--json`, includes its `source` (`schedule`, `manual`, or `webhook`) and its `trigger` (a wake reports `webhook`). A found record exits 0 even for a non-`ran` or in-flight outcome; it does not wait. Use the run id from a hook fire timeout to inspect its current state. |
| `curie cluster hook wake-key <agent> <name>` | Read the targetless wake key. Human output prints the secret, then `generation N`. `curie cluster hook wake-key rotate <agent> <name>` prints only the new generation and does not print the secret. With `--json`, the read returns `agent_id`, `hook`, `generation`, and `secret`; the rotation omits `secret`. `--dry-run` names the route, says redacted, and makes no request. |
| `curie cluster approvals <agent>` | The deployed equivalent of `local approvals`: inspect/configure gates and routes, list pending records, administratively mint an operator principal, a remediation operator principal, or Console login code, and resolve using an authenticated principal.<br>• A platform API key can mint credentials but cannot itself resolve. `--resolve <ID>` reads `CURIE_APPROVAL_PRINCIPAL_TOKEN`; its subject must be in the route's explicit users list because a terminal principal carries no Slack channel/group evidence.<br>• `--list` reports `card_channel`, and a parked-turn hint names that route-bound authenticated-card channel rather than the requesting-channel stub. Use the Slack card for channel-membership or group routes.<br>• `--requester-identity <MODE>` (`show`, `on` or `off`) reads or sets whether the agent's hosted connector calls carry the verified human requester (ADR 0270). `on` and `off` are compare-and-set writes on the reported version: pass `--expected-version <N>` from `show`, or omit it to use the version read just before the write. `on` requires the tenant's HTTP identity selection and an operator receiver registration that lists one of the agent's bindings. It is experimental in this release: keep it off outside test installs. When on, the agent's hosted connector caller tokens carry the verified human requester. On a cluster install the connector proxy verifies it and passes it to hosted connectors as `X-Curie-Principal`; the local tier runs no caller proxy, so its connectors never receive the requester. The worker replaces a sandbox before serving a different requester; a different person's message that arrives during a live turn waits for that turn to end, for up to the capacity wait budget (24 hours by default), and a message still waiting then ends without running. As a precondition, the api, the worker and the agent's connector proxies must all run this release (redeploy the agent if its connector proxies are older); during a partial rollout the agent's HTTP turns or connector calls are refused. The flag combines with no other approvals flag.<br>• A route write (`--clear-routes`, `--route-resolution`, `--route-approvers`, `--routes-from`) first reads the agent's active deployments and refuses locally (exit 2, nothing sent) when one declares a route the write would remove. If that read fails it warns and sends the write, and the API decides. `--dry-run` stays offline. |
| `curie cluster hooks show <agent>` | Read the agent's hook maps from the release API. With `--json`, returns `id`, `agent`, `hook_partitions`, and `source_bindings`. |
| `curie cluster hooks configure <agent> --file <PATH>` | Replace only the hook maps present in the JSON file through `PATCH /agents/{id}`. An empty `{}` map clears that map; omitting a map preserves it. With `--json`, returns the updated configuration. |
| `curie cluster hooks secret <agent>` | Deliberately print the derived signing secret on stdout. With `--json`, returns only `{"secret":"..."}`. `--dry-run` makes no API request and redacts the secret. All three cluster hook commands use the cluster API connection behavior described below. |
| `curie cluster overrides <agent> [--model V\|--clear-model] [--thinking V\|--clear-thinking] [--execution-deadline SECONDS\|--clear-execution-deadline] [--runner-resources JSON\|--clear-runner-resources] [--memory-writes on\|off] [--memory-rule-proposals on\|off]` | Read or change the agent's nullable operator overrides via the platform API (`PATCH /agents/{id}`).<br>• With no change flags it INSPECTS and writes nothing.<br>• `--clear-<field>` sends explicit JSON null, restoring the platform default; an omitted field is left alone, which is a different request the API tells apart with `model_fields_set`.<br>• A blank value is refused rather than forwarded: an empty override skips the platform default instead of restoring it.<br>• `--execution-deadline` pins the agent's run deadline (`execution_deadline_seconds`, a JSON number) and is refused client-side outside 60-43200 seconds or for a non-integer value; the platform default is 1800s.<br>• `--runner-resources` pins cpu, memory, and ephemeral-storage requests and limits as one JSON object. Null means the chart block. The API refuses a value that cannot fit the sandbox quota.<br>• `--memory-writes on\|off` turns the agent's remember/update/forget memory tools on or off (`memory_writes`, a JSON boolean) from the next sandbox boot. Any other value is refused. The result always reports it (`memory_writes` in `--json`, `memory writes on\|off` in text), inspect included.<br>• `--memory-rule-proposals on\|off` lets the agent propose memory rules (`memory_rule_proposals`, a JSON boolean) from the next request's completion contract; a person still accepts any proposed rule. Reported as `memory_rule_proposals` in `--json` and `memory rule proposals on\|off` in text. inspect included. |
| `curie cluster factory-progress <agent> [--slack-channel CHANNEL_ID\|--no-slack-channel]` | Read or set the Slack channel the agent's factory runs post progress to via the platform API (`factory_slack_channel` on `PATCH /agents/{id}`).<br>• With neither flag it INSPECTS and writes nothing; the result names the channel or says none.<br>• `--slack-channel` sets it. The id is checked client side against the API's `^[CG][A-Z0-9]{6,}$` and refused as a usage error otherwise, before any request.<br>• `--no-slack-channel` clears it by sending explicit JSON null; the two flags conflict.<br>• The agent must already hold exactly one Slack binding with an identity for that channel. Otherwise the command fails and names the fix: with no binding, `curie cluster surfaces <agent> --add slack=CHANNEL_ID`, or, when another agent already holds the default Slack identity on that channel, `curie cluster surfaces <agent> --add slack=CHANNEL_ID --adapter <identity>` under a free declared identity; with the channel bound under several Slack identities, list them with `curie cluster surfaces <agent>` and remove the extra with `curie cluster surfaces <agent> --remove slack=CHANNEL_ID --adapter <identity>`. The printed commands name the agent by id, so a name that starts with `-` cannot break them. Run each fix, and then `factory-progress` again, against the same target as the failed command. It never creates the binding itself, because a binding also makes the agent answer in that channel.<br>• Clearing stops every thread the progress lane rooted for the channel: no new roots, and no further replies or card edits in existing configured threads. A thread started by a Slack kickoff keeps its own progress either way (see Factory Slack kickoff in `docs/operations.md`).<br>• `--dry-run` prints the plan. This is a per-agent setting, so it is not a flag on `curie cluster factory`, which configures release-wide intake. |
| `curie cluster factory-autonomy --agent <id> [--default LEVEL\|--override LEVEL\|--enroll]` | Read or change one factory's autonomy policy via the platform API (`/agents/{id}/factory-autonomy`, ADR 0299).<br>• With no change flag it READS: the factory default, each enrolled CI workflow with its effective level and whether it is inherited or an explicit override, who changed each and when, and what every level means. `--agent` takes the id; a name is resolved through the agent list.<br>• `--default LEVEL` sets the factory default. LEVEL is `off`, `supervised`, `guided`, `trusted`, `autonomous`, or `0` to `4`; anything else, including `5`, is a usage error before any request.<br>• `--override LEVEL` sets one enrolled workflow's override and also accepts `inherit`. It needs `--workflow-id N` and the repository identity `--repository-kind`, `--repository-host` and `--repository-id` (the forge project id; the path never decides identity).<br>• `--enroll` enrolls the factory's one pilot CI workflow with the same flags plus `--repository-path OWNER/NAME`; it starts at the pilot override. Enrolling it again changes nothing; a second workflow, or a repository no forges binding lists, is refused with the reason.<br>• Exactly one change per invocation; conflicting or partial flags are usage errors (exit 2).<br>• Each write is a compare-and-set on the policy version. `--expected-version N` sends that version; without it the command reads first and sends the version it read. A stale write changes nothing, prints the current version and value and the command to retry, and exits 5 (conflict).<br>• `--dry-run` reads the current policy and prints the request it would send without writing. `--json` emits one object (`cli/schema/factory-autonomy.schema.json`) for the read, the dry run, the write and the conflict. |
| `curie cluster callers <agent> --surface KIND=ADDRESS [--set ID,ID...\|--clear] [--adapter NAME]` | Show, set or clear who may talk to the bot through one surface via the platform API (`PUT /agents/{id}/channels/callers`, ADR 0175).<br>• With neither `--set` nor `--clear` it SHOWS the list and writes nothing; `allowed_callers` is `null` when everyone may talk to the bot.<br>• `--set` replaces the whole list with exact ids: Slack user or bot ids (`U`, `W`, `B`) for a Slack surface, bare email addresses for an email one. The API checks them against the surface's kind and refuses an empty list.<br>• `--clear` sends an explicit JSON null, so everyone may talk to the bot again.<br>• Anyone not on a list gets no reply at all. Editing the list does not bump the binding generation, so the surface's adapter token keeps working. |
| `curie cluster access-policy <agent> [--invocation-team TEAM_ID\|--clear-invocation-team] [--approver-team TEAM_ID\|--clear-approver-team]` | Show or change which IdP teams may invoke the agent and approve for it via the platform API (`GET`/`PUT /agents/{id}/access-policy`, ADR 0220).<br>• With no team flag it SHOWS the policy and writes nothing; version 0 means none was set.<br>• A team is named by its id, as `GET /teams` lists it, and must be an IdP group team of the agent's tenant; the API refuses any other.<br>• A role left unmentioned keeps its team. `--clear-*` sends an explicit JSON null, so that role keeps today's behavior.<br>• The write sends back the version it just read as `expected_version`, so a concurrent change is refused (409) rather than overwritten.<br>• Nothing enforces the policy yet. |
| `curie cluster account-links [--unlink LINK_ID] [--tenant TENANT_ID]` | Show the active Slack and GitHub links of each person, or remove one, via the platform API (`GET /identity/admin/{tenant}/links`, `POST /identity/admin/{tenant}/links/{id}/revoke`, ADR 0322).<br>• Links of one person share the `PERSON` id. `--json` returns `links`, each with `person_id`, `provider`, `account_id`, `name`, `source` and `link_id` (`cli/schema/account-links.schema.json`).<br>• `--unlink` ends one link. It stops counting at the person's next message, and the person can link the account again.<br>• The command cannot create a link: a person links their own accounts from the private message a factory thread sends them. |
| `curie cluster channel-token <agent> --kind email --address <inbox> [--ttl 7d]` | Mint a scoped channel token (`POST /channels/token`), write it into the Secret the mail adapter actually reads (the chart Secret, or `mailAdapter.channelTokenExistingSecret` when that is set), roll the adapter, and print `exp`. Never prints the token and never writes it through helm values, so `helm get values` cannot undo the rotation. `--show-exp` is read-only: it reports the installed token's `exp` and whether the platform still accepts it, the same observation `curie doctor` uses. |
| `curie cluster reset-thread <agent> --thread-key <key> --yes` | Force a stuck thread's sandbox to be released via the platform API (`POST /agents/{id}/threads/{thread_key}/reset`, #737).<br>• The worker's next maintenance tick releases the thread's claim and route, so its next message cold-creates a fresh sandbox; conversation history is not deleted.<br>• Waits for the worker to drain the request. When the key matched no route (a named bot's key carries its identity as its own segment, `kind:identity:channel:conversation`), nothing was released: the command says so and exits 2 instead of reporting `released`; `--json` adds `route_existed` when the API reported the outcome.<br>• Interrupts a live turn on the thread first, so it refuses without `--yes`. |
| `curie cluster delete <agent> --yes` | End every active deployment, then delete the agent through the platform API. Destructive and irreversible: refuses without `--yes`.<br>• If the final agent deletion fails, the agent remains present but any deployments already ended stay ended. |

`curie cluster upgrade` rebuilds catalog-only repository runners whose recorded
base differs from the effective pinned target platform runner. It builds and
probes both platforms, reads back every receipt, then validates all updated
receipts in a final Helm render before the single Helm upgrade. A build,
readback or final-render failure runs no Helm upgrade and leaves installed
values unchanged. Same-base receipts are preserved without rebuilding.

The target combines chart defaults with retained and operator values. Repository
runners require a valid literal `agentSandbox.runner.digest`; an unknown,
malformed or tag-only target is refused during Validate, including dry runs.
If the installed values retain an old explicit digest, supply the new platform
digest through `--values-file <values-file>` when upgrading. Keeping the old
pin keeps that platform runner as the effective target even when chart defaults
change.

Custom Dockerfile receipts remain unchanged. After upgrading, rebuild and rebind
them with `curie cluster --context <context> factory --repo-runner
acme-corp/acme-bot=runner.yaml --registry registry.example.com/acme --namespace
<namespace> --release <release>`, using a spec containing the retained tools,
probes and Dockerfile declaration from its own directory. The upgrade plan
provides the repository and release scope. Until rebuilt on the installed
pinned platform runner, a mismatched receipt is refused by the worker as
`stale_base`. An unpinned installation must pin its platform runner first.

##### Console login

Administrators can mint a Console login code without selecting an agent:

```bash
curie local console login --subject operator@example.com
curie cluster --context <context> console login --subject operator@example.com
```

`--subject` is required and must not be blank. The administrator selects the
identity; the code exchanges once for a Console session bound to that subject.
Both commands use the existing platform API login code endpoint.

Local login uses the stored installation credential for the selected Compose
project (`COMPOSE_PROJECT_NAME`, default `curie`) when reaching a loopback API.
Cluster login discovers the selected release credential and defaults to a
loopback tunnel to its API. Select that release with `--namespace` and `--release`, using
the cluster targeting rules above. Either tier accepts `--api-url` or
`CURIE_API_URL`; a direct cluster endpoint must use HTTPS unless it is loopback.
Neither command accepts `--api-key`, and both ignore `CURIE_API_KEY`.

Human stdout contains only the code followed by a newline; the subject and
expiry note goes to stderr. With `--json`, stdout is one object containing
`console_login_code` with `code`, `subject`, and `expires_at` fields.

Add `--dry-run` to print an offline request plan without reading credentials,
opening a tunnel, or making an API request. With `--json --dry-run`, the output
uses the existing `{"dry_run": true, "plan": ["..."]}` shape:

```bash
curie --json local console login --subject operator@example.com --dry-run
curie --json cluster --context <context> console login --subject operator@example.com --dry-run
```

##### Personal Claude subscription

A person enrolls, replaces, reconnects or disconnects their own personal Claude
grant. The command acts as that person, authenticated only by their Console
session, so it needs no platform key and does not read one:

```bash
curie cluster --context <context> subscription status --session-file session.txt
curie cluster --context <context> subscription enroll --session-file session.txt --token-file token.txt
curie cluster --context <context> subscription replace --session-file session.txt --token-file token.txt
curie cluster --context <context> subscription disconnect --session-file session.txt
curie cluster --context <context> subscription reconnect --session-file session.txt --token-file token.txt
```

Run `claude setup-token` yourself, unmodified, and save the token it prints to a
file with mode 0600; Curie never asks for a password or a saved profile. `--session-file` holds only the value of your
`__Host-curie_console_session` cookie. `--token-file` holds only the token. Each
file must be a regular file that only its owner can read or write (mode 0600
or 0400), and one trailing newline is ignored. Nothing is read from stdin, and
the token and cookie never appear in argv, output, `--debug`, errors or a dry
run. A token is 1 to 4096 printable ASCII characters with no spaces; its shape
says nothing about whether it is valid or expired.

| Command | What it does |
|---|---|
| `status` | Show the enrollment `state` (`absent`, `active` or `inactive`), `generation`, `version` and pending teardown. An absent enrollment is a normal answer. |
| `enroll` | Create the enrollment at generation 1. Refused when one exists. |
| `replace` | Replace the active grant. Generation and version advance by one, and runtimes using the old grant are stopped without cancelling their work items. |
| `reconnect` | Give a disconnected enrollment a new grant. Generation and version advance by one. |
| `disconnect` | Make the enrollment inactive and stop its runtimes. Generation and version advance by one; repeating it at the inactive version changes nothing. It does not revoke the grant at the provider or reverse billed usage. |

`--expected-version <N>` is optional for `replace`, `reconnect` and `disconnect`.
When supplied, the CLI sends that version with the compare-and-set write. When
omitted, it first reads the owner's enrollment and sends the returned version
with the write. If that read finds no enrollment, the command exits 1 with an
instruction to enroll first and sends no write. A concurrent change produces
a conflict (HTTP 409) and exits 1; run `status` and retry with its version.
Direct API callers must supply `expected_version` in the PUT body for replace
or reconnect, or in the DELETE query for disconnect.

Without `--api-url` the command reaches the release API over a loopback
port-forward selected by `--namespace` and `--release`. A direct `--api-url`
must use HTTPS unless it is loopback, and must name the same host and port as
the Console that issued the session, because writes send that origin. With
`--json`, stdout is one object (`cli/schema/subscription.schema.json`): the
enrollment for `status`, the enrollment plus `action`, `previous_version` and
`changed` for a write, or the dry run plan. Exit codes: 1 for a refused session, a rejected
origin, an absent enrollment, a conflict or unconfigured custody (each with its
own fix); 2 for a bad file, a bad token or a request the API refuses as
invalid; 3 when the API is unreachable or custody is briefly unavailable.
`--dry-run` checks both files and prints the plan without a request or a
tunnel.

##### `curie local|cluster observability`: API-backed queries

The bare commands above remain URL/surface reports. Queries are read-only and
non-interactive; they use only the Curie API proxy and its existing DTOs, never
Langfuse or backend credentials. `--open` is available only on the bare surface
report and is rejected with a query; `cluster observability --dry-run` likewise
applies only to bare discovery. There is deliberately no `--latest`: use the
trace id emitted by a completed turn, then inspect it with `run`.

For either `<tier>` (`local` or `cluster`), the grammar is `curie <tier>
observability runs [--limit 1..100] [--agent-id <id>]`, `curie <tier>
observability run <trace-id>`, or `curie <tier> observability metrics
[--metric <enum> [--granularity <enum>]] [--start <ISO-8601>] [--end
<ISO-8601>] [--environment <name>] [--agent <name>]`.

```bash
curie --json local observability runs --limit 20 --agent-id acme-agent
curie --json local observability run trace_abc
curie --json local observability metrics --metric tokens --granularity hour \
  --start 2026-08-23T00:00:00Z --end 2026-08-24T00:00:00Z \
  --environment development --agent acme-bot
curie --json cluster observability --namespace curie --release curie runs --limit 20
```

`runs` returns the bounded wrapper `{"limit", "count", "runs"}` (schema
`https://schemas.curietech.ai/cli/observability-runs/v1.json`); `run` returns
the complete `TraceTree` DTO (`trace`, `tree`, `sandbox_id`, and
`approval_decision`; schema
`https://schemas.curietech.ai/cli/observability-run/v1.json`). `metrics` returns
the direct summary DTO when `--metric` is omitted, or the direct series DTO
when it is present (schema
`https://schemas.curietech.ai/cli/observability-metrics/v1.json`). The metrics
filter is deliberately `--agent`, while the runs filter is `--agent-id`,
matching their API routes.

With `--json`, each successful query writes exactly one typed object to stdout;
human guidance and progress stay on stderr (and respect `--quiet`). An unknown,
well-formed trace id writes `{"error","fix"}` and exits 1; an unavailable API
writes a distinct `{"error","fix"}` and exits 3. Invalid input, including a
limit outside 1 through 100 or `--granularity` without `--metric`, exits 2.

| `curie cluster memory <agent>` | List the retained memory log plus individual facts from agent memory and every bound channel. Each fact shows its id, statement, author and stated date. A malformed fact fails the listing with an error naming its id; `--delete` can remove that fact. Listing and deletion remain available when memory writes are disabled. `--json` preserves `agent` and `entries` and adds `facts` with `scope`, `channel` and the full `stated_at` timestamp. The CLI always emits `facts`, including an empty array; the field is optional in memory schema v2.2. |
| `curie cluster memory acme-bot --channel slack=C0EXAMPLE1` | List only the selected channel's facts, with `entries: []` in JSON. `--channel KIND=ADDRESS` must name an exact pair bound to the agent. It conflicts with `--add` and all guidance flags. |
| `curie cluster memory acme-bot --delete fact-0123456789abcdef0123456789abcdef` | Delete one fact from agent memory. To delete it from a channel, add `--channel slack=C0EXAMPLE1`. A fact id must be `fact-` followed by exactly 32 lowercase hexadecimal characters. Deletion checks the stored version; a version conflict leaves the updated fact intact. List and review it again before retrying. `--delete` conflicts with `--add` and all guidance flags. `--dry-run` prints the read and delete plan. |
| `curie cluster memory <agent> --add <content>` | Append an operator-authored memory record (`POST /agents/{id}/memory`). The API stamps operator provenance. A new `curie cluster message` without `--continue` is required before the entry is injected at boot. `--dry-run` prints the plan. |
| `curie cluster memory <agent> --guidance` / `--guidance-from <file>` / `--reset-guidance` | Show, replace or remove the guidance the agent gets beside its memory tools (`GET`/`PUT`/`DELETE /agents/{id}/memory/guidance`).<br>• `--guidance` prints the effective text and its source: `default` (the platform text) or `operator`.<br>• `--guidance-from` sends the file's text verbatim; an empty or whitespace-only file is refused before any request.<br>• `--reset-guidance` restores the platform default. `--guidance-from` and `--reset-guidance` conflict, and none of the three combines with `--add`, `--delete` or `--channel`.<br>• A new `curie cluster message` without `--continue` picks up the change. `--dry-run` prints the plan. |

All authenticated cluster API verbs (`versions`, `memory`, `approvals`, `hooks`, `kill`,
`resume`, `budget`, `overrides`, `reset-thread`, and `delete`) act on a deployed
release through the same platform API. When `--api-url` is omitted, they
self plumb a loopback tunnel to the release API service and discover the
release key. An explicit nonloopback `http://` `--api-url` refuses a
discovered key. Pass `--api-key` explicitly as the opt in, use HTTPS, or
omit `--api-url` to use the loopback tunnel. The agent target verbs resolve
`<agent>` (a name or id) to its API id with the same lookup `deploy` uses. Each
takes `--dry-run` (prints the plan, makes no request); the destructive
`kill`/`reset-thread`/`delete` also require `--yes`.

The approval resolve call is the deliberate identity-bound exception: the discovered or
explicit platform key can list/configure approvals and mint a principal, but it is never
sent as resolver identity. `--resolve` instead sends `CURIE_APPROVAL_PRINCIPAL_TOKEN` in the
approval-principal header and a body containing only `decision` plus optional `note`.

##### `curie cluster message`: drive the deployed cluster

`cluster message` targets a **deployed** Helm release and manages its own
port-forwards. A connected dispatcher sends the placeholder and reply through
the agent's bound Slack channel. On a disconnected release, the CLI enqueues
the turn once and reads its reply through the API Service.

```bash
curie cluster message "summarize the latest deploy"
curie cluster message --channel CSIM123 "another question"
```

If the API pod is replaced and the CLI's API port-forward exits while waiting
for a reply, the CLI opens a new forward to the same Service. It continues
from the last applied cursor for that turn within the original timeout.

- **Picks a channel.** With no `--channel`, it looks up the sole deployed
  agent's channel via the API; zero or multiple agents is an error requiring
  `--channel` explicitly (the worker binds a channel to an agent by exact
  equality, so guessing would route nowhere).
- **Enqueues the event.** In connected mode, follow the placeholder and reply in
  the agent's bound Slack channel. In disconnected mode, it waits for the
  terminal reply and prints a continuation context. A timeout prints stream
  diagnostics and exits nonzero.

`--dry-run` prints the kubectl port-forward details and enqueue description
without executing anything.

`--continue` reuses the last successful `cluster message` context from
`.curie/last-turn.json` in the current working directory, so only the new text
is required. Explicit flags override the saved channel, thread, and transport
settings, the verb must match, and the API key is re-read from
`$CURIE_API_KEY` because the value is never stored. `--continue` does not
replay `--stream`, `--listen-port`, `--valkey-local-port`, `--api-local-port`,
or `--user`, so pass any of those again explicitly if the original turn used a
non-default value.

For namespace and release, a continued cluster message uses the saved turn
target ahead of the current directory's `curie.yaml`, and does not read even a
malformed current file for those omitted fields. An explicit namespace or
release flag still overrides its saved field, and `CURIE_NAMESPACE` overrides
the saved namespace.

The worker binds a channel to an agent by exact equality on the channel
address stored in `agent_channels`, so a random synthetic channel can never
reach a deployed agent. Use `--channel <id>` to target a specific channel: pass the
same value you gave `cluster deploy --slack-channel` and the worker routes the
turn to that agent. Two identities can share a channel, so `--agent <NAME>`
names the agent when `--channel` alone cannot.

```bash
curie cluster deploy --slack-channel CSIM123 ...
curie cluster message --channel CSIM123 "first question"
```

In disconnected mode, each turn mints a fresh thread ts by default. On
completion `cluster message` prints a `continue this conversation: ...` line.
Every cluster continuation hint includes both `--namespace` and `--release`,
including when both values are `curie`, so copying a fallback hint from a
directory with another `curie.yaml` cannot retarget it. Local message hints keep
their existing form. Copy the cluster hint, or pass `--thread <ts>` yourself,
to send the next turn into the same thread:

```bash
curie cluster message --channel CSIM123 --thread 1720000000.000100 "follow up question"
```

Against a **connected** Slack workspace the CLI posts a real placeholder to the
agent's bound channel and routes the reply there. Follow the placeholder in
Slack for the conversation. A thread ts passed with `--thread <ts>` must name a
real message in that channel; a thread ts from a disconnected stub run is not
valid in Slack.

To connect a real workspace so replies route through Slack, use:

```bash
SLACK_APP_TOKEN=xapp-... \
SLACK_BOT_TOKEN=xoxb-... \
curie cluster comms --slack

curie cluster comms --slack --disconnect

SLACK_APP_TOKEN=xapp-... \
SLACK_BOT_TOKEN=xoxb-... \
curie cluster comms --slack --dry-run
```

#### Bundle packing exclusions

`local deploy` and `cluster deploy` never pack `.curieignore`, `.curie`,
`.git`, `.venv`, `venv`, `node_modules`, `__pycache__`, `.mypy_cache`, or
`.pytest_cache`, matched by name at any depth. An optional `.curieignore`
at the bundle root adds more patterns, one per line (`#` comments and blank
lines skipped, surrounding whitespace and a trailing `/` stripped):

```
# .curieignore
scratch
notebooks/drafts
```

A bare name matches that entry at any depth; a path containing `/` matches
only that bundle-root-relative path and its subtree. There is no glob
support (`*.log` never matches), and a pattern reaching outside the bundle
(absolute, or containing a `.` or `..` path segment) is dropped. Symlinks
are still a packing error unless excluded, by design: the packer never
dereferences a link to upload host files from outside the bundle root.

#### Artifact resolution

Release builds resolve default artifacts from the binary version: `curie local
up` fetches the self-contained `compose.release.yaml` release asset, so it
works with no checkout, `curie cluster up` uses the pinned chart release
asset, and runner sessions (`curie skill up`) use the pinned runner image
from GHCR (GitHub Container Registry). Fetched artifacts cache under
`${XDG_CACHE_HOME:-$HOME/.cache}/curie/<version>/`, so repeated
`curie cluster up` and `curie local up` reuse the cache.

Dev builds use the local `compose.dev.yaml`, `charts/curie`, and
`curie-runner` when present. A dev binary run with no local artifact errors,
telling you to pass `-f <compose>`, `--chart <path>`, or `--image <ref>` (or use
a released binary); those same flags override the defaults. `--dry-run` prints
the resolved argv without fetching.

`curie cluster message` is not yet wired through this resolver: it still defaults
`--chart` to the repo-relative `charts/curie`, so a no-checkout binary must
pass `--chart <path-or-tgz>` explicitly for now.

### Managing secrets

Local secrets are stored in `~/.config/curie/credentials.json` with mode 0600,
not in the repo, shell history, command argv, `.env`, or Curie state files.
Curie keeps a separate non-secret index so secret names can be listed without
opening values.

```bash
curie secrets set GITHUB_PERSONAL_ACCESS_TOKEN
curie secrets set ANTHROPIC_API_KEY
curie secrets list
curie secrets unset GITHUB_PERSONAL_ACCESS_TOKEN
```

For CI or other non-interactive setup, read from an existing environment
variable instead of prompting:

```bash
curie secrets set GITHUB_PERSONAL_ACCESS_TOKEN --from-env GITHUB_PAT
```

Connector secrets that `curie cluster deploy` writes into a target namespace
must be scoped to that cluster identity, Helm release, and namespace. A name
saved for one cluster is refused on another instead of being silently reused.
`curie secrets list` prints the scope and version, never the value. Replacing a
scoped value requires `--expected-version` from that listing.

```bash
CURIE_CLUSTER_ID="ca:$(kubectl config view --minify --raw -o json | jq -r '.clusters[0].cluster | ((.server // "") + "\\n" + (."certificate-authority-data" // ."certificate-authority" // ""))' | sha256sum | awk '{print $1}')"
curie secrets set K8S_KUBECONFIG --from-env K8S_KUBECONFIG \
  --cluster-identity "$CURIE_CLUSTER_ID" --release curie --namespace curie-test
curie secrets set K8S_KUBECONFIG --from-env K8S_KUBECONFIG \
  --cluster-identity ca:0123abcd --release curie --namespace curie-test \
  --expected-version 1
```

Unscoped names remain for skill/local credentials (model keys, Slack tokens).
During cluster deploy, Curie resolves owned connector keys against the target
scope, prints the names it is about to write, and warns when it is replacing a
non-empty key in the live Secret. Process environment is a first-run fallback
only when the store has no entry for that name. Issue #440 tracks the future
per agent delivery path.

`curie skill up --secret <NAME>` first uses a real environment variable when
one is already set. If it is missing, the CLI tries the Curie secret store and
hydrates the process environment just long enough for Docker to forward `-e
<NAME>` into the runner. The same lookup applies to saved model credentials
(`CURIE_CREDENTIALS`, `ANTHROPIC_API_KEY`, or `CLAUDE_CODE_OAUTH_TOKEN`) for
live `skill up` runs.

## For contributors

### `curie install`

Contributor bootstrap/update for a source checkout: install dependencies and
build, but **start nothing**. Run it after cloning; rerun `./get-curie.sh` later
to refresh an existing checkout without reinstalling already-present artifacts.
Then `curie local up` brings the stack up. From the repo root (found by
walking up to `runner/Dockerfile`) it runs, in order and each idempotent,
streaming output:

1. Copy `.env.example` to `.env` if `.env` is missing (otherwise left untouched).
2. `uv sync` at the repo root (needs `uv`).
3. `pnpm install` in `apps/ui` (needs `pnpm`).
4. `cargo build` in `cli` (needs `cargo`).
5. Build the runner image via `curie build` (needs `docker`).

`curie install --update` is the rerun path used by `./get-curie.sh` (in its
source-checkout mode) when an installed CLI already exists. It still refreshes
dependencies and local builds, but skips rebuilding the `curie-runner` image
if that image is already present. `./get-curie.sh` always rebuilds and
reinstalls the CLI itself (`cargo install --path cli --force`) rather than
guessing from file mtimes -- a branch switch changes the sources without
reliably bumping mtimes, so a stale binary could otherwise survive; cargo's own
caching keeps this to a few seconds when nothing changed.

Each required tool is checked first; a missing one prints a pointer (e.g. `uv is
not installed - https://docs.astral.sh/uv/`) and stops. Run outside a source
checkout it errors clearly -- a release binary has nothing to install.

### `curie dev`

Thin wrappers over the repo's dev scripts, so contributors get one unified
`curie <command>` surface while the scripts stay the implementation. Most find
the repo root, confirm one script exists, shell `bash <script>` from the root,
stream its output, and propagate its exit code. `curie dev chart-check` instead
discovers every direct executable chart assertion under `charts/curie/ci`, runs
all of them, reports each result, and returns aggregate failure after every
script finishes. Run outside a source checkout they error clearly because a
release binary has no dev scripts.

| Command | What it does |
|---|---|
| `curie dev contracts` | `bash scripts/check-contracts.sh` -- check the frozen contracts. |
| `curie dev chart-check` | Discover the executable assertion scripts under `charts/curie/ci`, the same set helm-ci runs, run every one, report each result, and return aggregate failure after all scripts finish. |
| `curie dev test-env run [--profile PROFILE] -- COMMAND` | Run a command with private backing services, discovered endpoints, and verified cleanup. |
| `curie dev verify-fix-pin <CHANGE> <SELECTOR>` | Prove that a fix makes the selected test fail when only its product files are reversed. |
| `curie dev e2e` | `bash cli/scripts/e2e.sh` -- the scripted CLI end-to-end test. |
| `curie dev e2e-ladder` | `bash cli/scripts/e2e-ladder.sh` -- the cold-start parity ladder (skill, local, cluster rungs). |
| `curie dev field-parity` | `bash cli/scripts/check-field-parity.sh` -- assert CLI `api.rs` mirror structs cover their platform API model fields (#691), and CLI `commands/`/`spec.rs` mirror structs cover the frozen `packages/plugin-format` schema's fields (#701). |
| `curie dev emit-parity` | `bash cli/scripts/check-emit-parity.sh` -- assert a `CliOutput::to_json` that hand-projects a mirror struct into a `json!` literal covers that struct's fields, one hop downstream of `field-parity` (#699). |
| `curie dev wire-tolerance` | `bash scripts/check-wire-tolerance.sh` -- assert every direct `ClassName.model_validate*(...)` call on an `_AciModel` subclass threads `READER_CONTEXT` or is a declared exception (#625). |
| `curie dev restore-drill` | `bash cli/scripts/restore-drill.sh` -- bounded synthetic restore of postgres, bundles, mail SQLite, and Valkey from a disposable compose install onto a distinct target (#2427). `--check-backup` is the completeness guard; `--negative` omits a required component and expects refusal. Not an RPO/RTO claim or a production backup product. |
| `curie dev upgrade-drill` | `bash cli/scripts/upgrade-drill.sh` -- isolated retained-upgrade drill (#2426): published v0.8.6 CLI/chart/images on a task-owned kind install, candidate CLI upgrade, drain/apply interrupt recovery, leftover-hook non-quiesce, compatible rollback that serves a new turn, and incompatible 0.8.4 schema rollback refused before Helm mutates. `--also-predecessor` adds the published v0.8.7 happy path. Refuses the permanent soak. Live provider/channel rows fail closed when credential references are absent. |
| `curie dev release-accept` | Read-only evaluator for the seven-day / 200-canary release gate (#2430). `--self-test` proves a synthetic qualifying ledger passes and that independently missing each criterion fails closed. `--ledger PATH` evaluates a private evidence file as a live result; fixture or source proof cannot qualify. Does not start a campaign, rotate credentials, or mutate the soak. |

`curie dev test-env run --profile core|full -- COMMAND` creates a unique Compose
project. The default `core` starts Postgres, Valkey, and RustFS and initializes
the S3 buckets. `full` adds ClickHouse, Langfuse web and worker, and the OTel
Collector, waiting for readiness. Neither starts application services or runs
application database migrations. The child runs from the caller's directory.

The caller's Docker endpoint is preserved. Ports bind to loopback on the Docker
host; `CURIE_TEST_ENV_HOST` (default `127.0.0.1`) selects the reachable host used
in endpoint URLs. Actual mapped ports populate `DATABASE_URL`/`TEST_DATABASE_URL`,
`VALKEY_*`/`TEST_VALKEY_*`, and `S3_ENDPOINT_URL`/`TEST_S3_ENDPOINT_URL` directly
in the child's environment, alongside the private Compose files, project, and
runner network. `full` also supplies private Langfuse and OTel endpoints;
`core` clears those endpoints.

With `--json`, stdout contains one final report with the project, ports,
networks, `child_exit_code`, and `cleanup_verified`; service logs and child
stdout/stderr go to stderr. A child exit of 42 is recorded as
`child_exit_code: 42` and returns CLI exit 1. Success, child failure, SIGINT,
and SIGTERM all trigger child process group cleanup and verified removal of
the run's containers, networks, and volumes. Cleanup failure returns CLI exit 3.

Use `curie dev verify-fix-pin <CHANGE> <SELECTOR>` from a source checkout to
verify a fix commit or pull request. `<CHANGE>` accepts a committed change
resolvable by Git or a pull request number or URL. The selector must be one of
these forms:

1. `apps/.../tests/test_x.py::test_y`, `packages/.../tests/test_x.py::test_y`,
   or `runner/tests/test_x.py::test_y` for a Python test.
2. `cli/tests/local/test_x.py::test_y` for a local Python test.
3. `cli/tests/name.rs::test_name` for a Rust integration test.
4. `charts/curie/ci/name.sh` or `charts/curie/ci/runtime/name.sh` for a chart
   check script.

The command runs the selector at the current `HEAD`, reverses only the change's
non test files in a disposable worktree, then runs the selector again. It prints
`PINNED` and exits successfully only when the changed selected test node owns the
failure after a clean reversal. For Python, the selected pytest testcase must
carry the sole JUnit failure element. For Rust, the exact selected test must fail
at runtime, or a compile error must point inside the changed selected function.
Chart checks must return nonzero. It prints `UNPINNED` and exits nonzero when the
selector remains green.

It refuses invalid commit or pull request references, root commits, changes
without classified test files or product files, selectors outside the supported
forms or not changed by the reference, a red baseline, and reverse patch
conflicts. It also refuses unrelated collection, import, compile, setup, and
teardown failures. Inline tests in product files are not inferred.

A local Python selector starts the actual isolated local services the test
owns. The verifier invokes it twice in separate pytest processes, once for the
baseline and once for the reversed change. Each invocation must start from
fresh state, register cleanup before startup, and verify cleanup before it
finishes. Unavailable Docker, required ports, required binaries, or required
services must produce errors, never skips or green results. Put prerequisite
checks, service startup, and cleanup verification in pytest fixture setup or
teardown so environmental failures are errors, which the verifier refuses.
Only product behavior assertions belong in the test body.

### Building the runner image from source

| Command | What it does |
|---|---|
| `curie build` | Build the runner image locally from `runner/Dockerfile` at the repo root. Default tag is `curie-runner`; the same image is also tagged `ghcr.io/curie-eng/curie-runner:dev` so a `curie local up --build` stack sees it. `--tag` overrides the primary tag (a custom tag is not also applied as `:dev`). Prints a clear error if Docker is not installed or if run outside a source checkout -- a release binary pulls the pinned runner image from GHCR automatically and never needs to build. |
| `curie build --repo-runner <PATH> --registry <REF> [--runner-image <REF>]` | Build, probe and push a repository runner image (ADR 0216). Works from a release binary; no source checkout needed. |

#### Repository runner images

`curie build --repo-runner runner.yaml --registry ghcr.io/acme-corp` builds the
image a factory binding runs a repository's work in. The input file is YAML or
JSON with three optional keys:

```yaml
tools: [uv, rust]              # catalog v1: uv, rust, pnpm, build-essential, docker-cli
dockerfile: ci/Dockerfile.runner
probes:
  - name: terraform
    command: [terraform, version]
```

`tools` selects pinned catalog entries (`cli/src/tool_catalog_v1.json`).
`dockerfile` is a path inside the input file's directory, which is also its
build context; its first `FROM` must be `${CURIE_RUNNER_IMAGE}`, which resolves
to the platform runner with the catalog tools already layered on. `probes` adds
version checks for tools the Dockerfile installs. Unknown keys and tools,
duplicates, and a Dockerfile outside the directory are refused before anything
builds.

The platform runner (`--runner-image`, default the runner `curie skill up`
uses) is resolved to a digest first. One `docker buildx bake` then builds
`linux/amd64` and `linux/arm64`, runs every catalog and declared probe inside
the image as its own user, and writes the results to
`/etc/curie/tool-manifest.json`. A missing tool, a nonzero exit or a probe with
no output fails the build and names the probe. The image is pushed as
`<REF>/curie-repo-runner:r-<16 hex>`, where the tag is a convenience name
derived from the inputs; the pushed index digest is the identity the binding
records. The command prints the `runner` block (`tools`, `image`, `base`,
`platformDigests`, plus `dockerfile` and `probes` when set) to paste under
`factory.bindings[].repos[].runner` in the Helm values; `--json` emits it with
the platform runner reference, catalog version and manifest path.

The two-platform push needs a docker-container builder. Create one with
`docker buildx create --driver docker-container --use`, or point
`BUILDX_BUILDER` at an existing one. Docker's default driver refuses the push.

#### Configure an installed factory repository

Run `curie cluster --context <CONTEXT> factory --namespace <NAMESPACE>
--release <RELEASE> --repo-runner acme-corp/acme-bot=runner.yaml --registry
ghcr.io/acme-corp` to build that toolset on the installation's serving platform
runner and deploy it to an already bound repository. Repeat `--repo-runner` for
other bound repositories. Each input uses the same tools, Dockerfile and probes
as `curie build --repo-runner`. All inputs and targets are validated before
building; every build must succeed before the binding values are applied.

The command records the image index digest, platform runner base digest and
both platform digests, preserving other binding fields and repositories. This
mode preserves the factory's intake state, code hosts and trackers. Configure
intake separately. Optional App credentials and `--repo` select repositories
for toolchain discovery; they leave the intake allowlist unchanged in this mode.

Add `--repo-docker acme-corp/acme-bot` to enable Docker for that repository, or
use it alone to update an existing runner binding. Its tool list must select
`docker-cli`; a custom Docker probe does not satisfy that requirement. The
installation must already configure a digest-pinned `factory.docker.daemonImage`
and a deployed worker. Replacing a Docker-enabled runner with a toolset lacking
`docker-cli` is refused before building.

Toolchain warnings compare repository declarations with the selected pinned
image's `/etc/curie/tool-manifest.json`. Language executables must be observed
by a probe: `uv` and `pnpm` alone do not establish Python or Node versions.
Inventory reads use anonymous registry access. A private registry, an absent
manifest, an unsupported layer encoding or a read limit produces an explicit
unknown-inventory warning. It never substitutes a fixed toolchain list.

`--dry-run` validates local inputs and prints the build and binding plan with
placeholders for digests; it performs no registry or cluster reads.

### Prototyping agents in a source checkout

Two shortcuts for working with the repo's own `agents/` scratch directory:

| Command | What it does |
|---|---|
| `curie list-agents` | List the plugin bundles under `agents/`, a personal, gitignored directory (sibling of `examples/`, source checkout only) for in-progress agent projects. Empty, not an error, when the directory doesn't exist. |
| `curie deploy-local <folder>` | Deploy `agents/<folder>` to the local platform by name -- shorthand for `curie local deploy --plugin-dir agents/<folder>` (identical operation, same flags minus `--plugin-dir`). Local tier only; use `curie cluster deploy --plugin-dir agents/<folder>` for the cluster tier. The interactive "How to deploy to Slack" workflow offers the same `agents/` bundles as a picker. |

### Verify

```bash
cd cli && cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
```

The scripted E2E (real runner container, fake model by default, offline):

```bash
bash cli/scripts/e2e.sh
```

Requires a `curie-runner` image (`docker build -f runner/Dockerfile -t
curie-runner .` from the repo root) and a cargo toolchain, unless
`CURIE_BIN` points at a prebuilt binary (skips the `cargo build --release`).
`CURIE_E2E_LIVE=1` drops `--fake-model` and runs the skill rung against a
real model, failing fast if no model credential (`ANTHROPIC_API_KEY`,
`CLAUDE_CODE_OAUTH_TOKEN`, or `CURIE_CREDENTIALS`) is present.

The cold-start parity ladder (`curie dev e2e-ladder`, `cli/scripts/e2e-ladder.sh`)
runs rung 1 as the skill-tier script against the same bundle every other rung
drives, then adds a local rung (`local up
--minimal` -> `local deploy` -> `local message` with the reply asserted ->
`local down`, against `compose.dev.yaml`) and a cluster rung (`cluster deploy`
then `cluster message`, a real round trip with no manual port-forward) against
a pre-installed release. It asserts one bundle identity, one eval suite, and
one model mode across every rung and fails on divergence.

The local observability failure control uses the actual runner SDK against a
run-owned HTTP provider on the private runner network. The provider returns a
synthetic authentication rejection with `x-should-retry: false`, so SDK retries
cannot consume the delivery budget before the failure is observed. The control
requires an actual provider request, a new correlated worker/runner ERROR trace
and log, and a `classified_failure` metric delta, then restores the ordinary
model configuration and proves a fresh healthy turn. The provider records only
a request count, never request bodies or headers, and teardown removes it by its
unique run identity. Delivery budgets and failure/recovery assertions remain
unchanged.

A `local-release` rung repeats the local rung's exact round trip against the
generated `compose.release.yaml` instead -- the artifact a release binary's
`curie local up` actually runs -- so the CI config-only check on that file
(`compose/generate_release_compose.py` + `docker compose config`) is not the
only coverage it gets. It needs the release-pinned
`ghcr.io/curie-eng/curie-api` and `-worker-local` images already built and
tagged locally (it preflights and fails with a fix hint otherwise).

Five env knobs configure it:

- `CURIE_E2E_TIERS` -- which rungs to run. Defaults to `skill,local`
  (credential-free, CI-safe); `all` runs `skill,local,cluster`. A tier named
  explicitly is required, and its absence fails the run; a tier not named is
  skipped. `local-release` is a fourth tier, named explicitly (e.g.
  `skill,local,local-release`) -- it is not folded into `all` since it needs
  the extra images built first.
- `CURIE_E2E_LIVE` -- unset or `0` runs the fake model (credential-free, the
  default); `1` runs the live-credential variant for pre-release manual passes
  and fails fast if no model credential is present. It governs every named
  rung, including the skill rung: `e2e.sh` reads the same env var itself.
- `CURIE_E2E_LISTEN_HOST` -- cluster rung only. Forwarded verbatim to `cluster
  message --listen-host` (the host the in-cluster worker posts its reply back
  to). Leave it unset for a cluster whose kubeconfig points at a routable API
  server: `cluster message` then auto-detects the local IP the kernel would use
  to reach it. Set it only where auto-detection cannot yield a pod-reachable
  host -- notably a kind/minikube cluster whose API server binds loopback, where
  the auto-detected `127.0.0.1` is unreachable from a pod. CI's kind cluster job
  sets it to the kind Docker network gateway.
- `CURIE_NAMESPACE` -- Kubernetes namespace the cluster rung targets. Defaults
  to `curie` when unset. Forwarded as `--namespace` on every cluster verb.
  Product observability still requires an explicit non-default value.
- `CURIE_RELEASE` -- Helm release the cluster rung targets. Defaults to
  `curie` when unset. Forwarded as `--release` on every cluster verb. Product
  observability still requires an explicit non-default value.

`CURIE_E2E_BUNDLE` is not a ladder knob: the ladder hardcodes `examples/weather`
as its bundle source and sets the var itself when it invokes `cli/scripts/e2e.sh`
for rung 1, so every rung drives the same bundle. It is a knob of `e2e.sh` --
set it standalone to drive `e2e.sh` against a named bundle instead of
scaffolding its own `deal-desk` one; leave it unset and `e2e.sh` keeps that
scaffold. Exporting it before a ladder run has no effect on the ladder's rungs.

The one-command pre-release gate:

```bash
CURIE_E2E_TIERS=all curie dev e2e-ladder
```

### Human turn progress

Tool progress and possible-change warnings on stderr describe actions in plain
language. MCP identifiers use the action suffix as a readable label; missing or
malformed identifiers use `action`. Generated identifiers in progress text and
warning details receive the same treatment. Answer text, error diagnostics,
wire events, JSON results and eval trajectories keep their original content.
A possible-change warning does not claim that a call succeeded or that its
result was committed. Quiet mode continues to suppress progress notes.

Receipt and CLI progress metadata use the same reference-boundary vector as
approval displays. Closing code quotes end a sentence reference just as closing
parentheses, brackets and ordinary quotes do; requested filenames and paths stay
literal. This wording changes neither answers nor stored actions.

### Ordered cluster values files

`CLUSTER-VALUES-FILES c1`: `cluster up` and `cluster upgrade` accept repeatable
`-f FILE` / `--values-file FILE`. Files merge in caller order: maps merge
recursively, while lists, scalars and explicit nulls replace earlier values.
Existing explicit command flags keep their precedence. Without files, retained
configuration and command behavior remain unchanged.

`CLUSTER-VALUES-FILES c2`: read and parse the complete file set before cluster
mutation. Missing, unreadable, malformed or non-map input fails closed without
printing file contents. Snapshot parsed values so edits to an original file
cannot change a later Helm application. Values remain typed, including numeric
strings, dotted mapping keys and empty lists/maps.

`CLUSTER-VALUES-FILES c3`: file values override retained operator configuration;
existing credential, provider, namespace, controller, gVisor, configuration and
schema admission checks validate the final effective overlay. On upgrade, any
derived stock runner layer rebind or stale binding removal becomes part of that
final snapshot before schema compatibility and timeout metadata are rendered.
All preflight renders use that overlay and the same existing generated/inferred
overrides. During Apply, rebuilt repository receipts enter a cloned overlay;
a final Helm render admits that complete candidate and supplies its timeout
before the same candidate is applied. A file may not bypass a guard.

`CLUSTER-VALUES-FILES c4`: file credentials use the existing private values-file
lifecycle and stay out of previews, JSON plans, diagnostic contents and argument
values. Regenerate the command manifests for the new flags. This feature does
not change release versions or authorize contract migrations.

Tracked by [#4319](https://github.com/curie-eng/curie/issues/4319).

HTTP identity operators can adopt, inspect, replace and retire an external
provider with `curie cluster identity-authority`, and manage issuer group
role filters with `curie cluster role-filter`. See the
[operator runbook](../docs/http-identity-operator.md) for protected credential
registration, versioned requests and refusal recovery.

### Protected process migration

Stop the protected worker, then run
`curie migrate-protected-process --runtime-dir /private/acme/runtime --gateway-config /private/acme/gateway.json`.
The gateway file contains the v2 `channel_gateway` object described in the
[channel gateway upgrade guide](../packages/channel-gateway/README.md#protected-worker-process-files).
The command validates both inputs, removes raw Slack credentials, and atomically
replaces `process.json` with mode `0600`. It refuses already migrated or invalid
files without changing them. `--json` emits one result object; errors include a
fix and never include configuration values. Restart the worker after success.
