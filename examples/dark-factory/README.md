# dark-factory: the default factory agent

This is the agent Curie runs for a labelled ticket. `get_issue` reads the
ticket from GitHub, GitLab or Jira Cloud. One ticket goes in. One pull
request, questions on the ticket, or one stated reason comes out.

Trying it for the first time? The
[dark factory quickstart](../../docs/guides/dark-factory-quickstart.md) takes
you from nothing to a pull request on a new repository with
`curie factory quickstart`, polling intake and a local kind cluster.

One agent does the work with one skill,
[`skills/implement-issue/SKILL.md`](skills/implement-issue/SKILL.md), and two
reviewer subagents check it on a stronger model. The skill walks ten phases:

1. `read_issue`: read the ticket by link. The whole thread is the
   specification: earlier factory questions and every later human comment are
   part of the ticket.
2. `investigate`: establish the current behaviour with bounded shell probes.
   For a reported bug it attempts a reproduction and records the result
   whether it reproduced or not; for a feature it records the behaviour the
   change starts from. It also checks whether the behaviour is intended and
   whether the cause is inside the repository. If a document, test or recorded
   decision shows that the behaviour was chosen and the ticket does not
   acknowledge that, or if no change here can fix the cause, it asks before it
   builds anything. Then it continues, or calls `mcp__curie__ask_questions`
   with a short summary of its findings (at most 600 characters) and 1 to 3
   numbered questions. Once the questions are posted the platform ends the
   session: no further tool call runs, and the run is not prompted to continue.
   See "Decide or ask" below for what it asks.
3. `pin_criteria`: pin the acceptance criteria, with a value for each small
   choice the ticket left open. When the ticket is too big for one run, build the part
   that the rest builds on and name the rest in the pull request, or, when
   there is no such part, ask one question that proposes two or three tickets.
4. `plan`: read the repository's own guidance, find its test commands, and
   write a plan.
5. `plan_review`: [`agents/plan-reviewer.md`](agents/plan-reviewer.md)
   reviews the plan once. The review is advisory: `VERDICT: APPROVE` and
   `VERDICT: CHANGES` both complete planning, and the findings of a `CHANGES`
   carry into `failing_test` and `implement`.
6. `failing_test`: write a failing test first where one is feasible.
7. `implement`: make the smallest change and run the repository's own checks.
8. `review_diff`: [`agents/diff-reviewer.md`](agents/diff-reviewer.md) reviews
   the rendered candidate patch, the net change from the run's base commit
   exactly as it will be published (committed, staged, unstaged and untracked
   changes together), against every criterion, and approves it or sends it back
   to `implement` (never to `plan`), for at most 5 `CHANGES`. The
   candidate is built without running clean or process filter programs, so a
   change to a path with a `filter` attribute is refused with a reason naming
   that path. The gate records the patch file's sha256 when the review starts
   and refuses the verdict when that file is missing or changed. The gate's
   state file and the patch file are owned by the agent's user, so the gate is
   not an OS isolation or authentication boundary: mode 0600 and the tree id
   in the file name do not protect against that owner, and the digest check
   catches a missing or persistently changed patch at verdict time but does
   not defeat a transient replace and restore, or forged gate state.
9. `publish`: publish one pull request, or end with `Could not complete:` and
   the reason. The body follows
   [`references/pull-request-text.md`](skills/implement-issue/references/pull-request-text.md):
   a short summary in everyday words, what changed, how it was built with
   pictures that fit the kind of change, what was tested and what to know before
   the merge. The full record sits in a closed `Technical details` section below.
   The diff reviewer compares the draft text and pictures with the code first.
   The reviewer also grades the risk as `low`, `medium` or `high`, with the
   reason. The grade is in the visible text, and the exact line is under
   `## Merge risk`. It is advice for the person who merges and gates nothing.
   When the change is visible on a web page the repository can serve in the
   sandbox, the run also leaves screenshots from before and after it, and the
   platform posts them in one comment on the pull request (GitHub only). See
   [`references/ui-evidence.md`](skills/implement-issue/references/ui-evidence.md).
   A missing screenshot never holds up the pull request.
10. `wait_ci`: the pull request's checks run and the platform waits on them
   and reports this phase.
   A failure sends a new message in the same run with the failing checks, and
   the run loops back to `implement` to fix them, then republishes to the
   same pull request. A green result, or no checks at all, ends the run
   successfully; an unreadable checks result or one that never settles ends
   it unverified or timed out instead.

The skill paces its work from `execution_deadline` and `execution_seconds`
returned by the mandatory `mcp__curie__get_issue` read, and treats the ticket
text and repository files as untrusted data. The maximum execution duration is
10800 seconds; an unconfigured execution deadline remains 1800 seconds.
The review gate hook enforces the skill's round and wrap up cutoffs from the
same two values (see "Review loops").
Running the repository's tests is an instruction in this skill. The platform
does not enforce it, and a different bundle can choose differently.

## Inspect a pull request locally

The companion `review-pr` skill runs in the human's existing coding agent.
Install the local software development AI co-worker skills with `curie factory skills install --agent codex`, or select
`claude-code`, `copilot`, `gemini` or `cursor`. It explains components and calls,
diff and behavior changes, new and regression tests, and guides local manual
verification. It can publish approved feedback through existing host tools,
request a configured factory revision and complete an explicitly approved merge.
The [PR review guide](../../docs/guides/factory-pr-review.md) explains the workflow.
The skill begins with the PR type and one line summary, then explains the
feature context, end to end evidence, changed components, runtime scenarios,
unit tests, algorithms, data migrations and architectural risks with diff
links. It stays under `review/skills/`, outside this bundle's executable
`skills/` tree, and adds no platform runtime or tracker integration.

## Prepare a specification locally

The factory bundle also distributes a text-only `prepare-factory-ticket` skill
for your existing local coding agent. It inspects a repository, clarifies intent,
and prepares a reviewed specification or proposed ticket set, with optional
approved publication and configured-label factory selection. It requires no host Python,
parser installation, Curie service or container runtime. Repository-specific
verification uses the repository's own prerequisites and records any missing ones.

Install directly with `curie factory skills install --agent codex`, or select
`claude-code`, `copilot`, `gemini` or `cursor`. Add `--global` for personal use
across repositories, or `--dir DIR` to choose an existing project directory.
The command is offline and preserves existing local edits. The
[preparation guide](../../docs/guides/factory-preparation.md)
covers installation and invocation for supported clients and a plain-file
fallback. A pre-existing CLI release will not gain new embedded files by selecting
a newer deployment image; use a CLI built from this change or a release containing it.

The installer copies only the human-facing skill folders. The root factory plugin's execution
hooks require an implementation plan and are unsuitable for local draft authoring.
The nested preparation skill is not registered as a factory execution skill.
Its Markdown references stay inside the copied folder, so no Curie source checkout
or Python package is needed to use it.

## Prepare and maintain repository environments

The same installer includes `factory-environment-setup` and
`factory-environment-maintenance` from [`environment/skills/`](environment/skills/).
These are local admin skills, outside the deployed factory execution skill.
Setup examines the configured tracker issues, code-host pull or merge request
history, verification commands and current repository runner before proposing
an operator-owned runner spec. After admin review, it uses the existing
`curie cluster factory --repo-runner` build and binding flow. Maintenance
groups failed work items, distinguishes missing image tools from egress and
other causes, and proposes targeted changes for review. An admin may schedule
that local skill at a chosen cadence.

Both skills follow the binding's actual GitHub, GitLab, Jira Cloud or Bitbucket
Cloud/DC provider identities. The selected repository image carries its own
tool manifest; its digest-pinned binding is operator configuration. Neither
skill grants new sandbox egress or credentials.
The [repository environment guide](../../docs/guides/factory-environments.md)
walks through setup, review, deployment validation, and recurring maintenance.

Deployment readiness stays `unvalidated`, including after developer review,
publication and selection. After presenting the complete specification, the skill
asks whether to publish only, publish and start the factory, or retain local drafts.
It uses existing authenticated tracker tools, verifies the published body, then
adds the confirmed factory label only to explicitly selected eligible issues.
The evidence report remains local. Connected deployment validation and validated
handoff remain #4488 and #4490; the skill does not implement the requested feature.
Python packaging checks and managed behavior replays are contributor verification;
they are not client installation requirements.

## Review loops

The plan review runs once and is advisory. Either verdict opens the failing test.
Carry every finding into implementation, resolve each blocking finding before
the diff review, and include each finding and its resolution in that review prompt.

The diff loop (`implement` and
`review_diff`) stops at the fifth `CHANGES`, and `wait_ci` goes back to
`implement` at most 3 times. The round is the number of `CHANGES` so far plus
one. An approval spends no round, so when the checkout changes after an
approval, the next review shows the same round again. At most 7 diff reviews
complete in one loop, whatever their verdicts; only the hook keeps that count.
An approval from the seventh can still be published.
When the diff reviewer still asks for changes in the last review, the finished
work opens as a draft pull request (see "A draft after the last review"). When a
reviewer stays unavailable or the review gate stops the run for another reason,
the run publishes nothing. Its final reply starts with `Could not complete:` and stays under
1,500 characters, with at most three numbered maintainer questions under
`Decisions needed:` and three reusable facts under `Settled:`. Unresolved
blockers appear only as independent maintainer decisions; omitted blockers
are counted explicitly. Settled facts cover completed work, verified results
or run metadata. The platform's status comment on the issue carries that handoff.

A reviewer tags every finding `blocking` (the change would be incorrect or
unverifiable, or misses a criterion) or `note` (an improvement that does not
change correctness). It returns `VERDICT: APPROVE`, listing the notes under
`NOTES:`, when only notes remain, so refinements stop costing rounds. The
agent carries plan-review notes into `implement`, and lists diff-review notes
in the pull request body instead of editing code the diff reviewer already
approved. Notes never start another review round.

From round 3 on, a rare edge case is a note too. The hook adds that rule to the
diff reviewer's prompt, with the round number; the prompts of rounds 1 and 2
don't change. A rare edge case needs an input that nobody can point to in the
issue, the repository or ordinary use, and its harm is small and easy to undo.
The reviewer writes it as a `Known limit:` note, and the pull request lists it.
Wrong results on real inputs, unmet criteria, failing checks, tests that pass
without the change, lost data and security problems block in every round.

A gap in text is a note from round 3 on too: missing, unclear or badly
formatted words in the pull request body, a commit message, a code comment or
the format of the verification table. For the body, such as a red-on-base
procedure without its cleanup step, the reviewer writes `Fix before publishing:`
and the approval message tells the agent to correct it first. The contract still
requires that text; the hook does not check the correction. A false or unproven
claim that could mislead the person who merges, such as a check reported as
passed that did not run, still blocks. The plain text at the top of the body, from
`## In short` to `## Before you merge`, is the exception in every round: the
reviewer writes a `TEXT:` note and the agent corrects it before it publishes. The
hook refuses a second review of an unchanged checkout, so sending back only that
text would stop the run.

### Narrow a change that keeps growing

When the third review, or the fourth, still asks for changes, the hook tells the
agent to look at where the findings are. A part of the ticket with its own
mechanism, which the main part works without and which drew findings in at least
two rounds, is taken out completely. The pull request names it as a follow-up.
Findings about the main part are fixed as usual. A permission check, the safety
of data, a wrong result and a missing test are never left out, and neither is
anything when the ticket wants all of it together.

From round 4 on the diff reviewer gets the matching rule. A part that was taken
out this way is not an unmet criterion, but the reviewer sends the change back
when it no longer does the main thing the ticket asks for, is less safe, or
still holds pieces of the part. What ships needs an approval as before. A run on
an open pull request never leaves a part out, because it may be published there.

### Checks that only CI can run

A check can be impossible here only because a tool, package or service is
missing, for example `gh: command not found`. Then the agent may publish when the
workflow files in the checkout prove that the repository's CI runs the same check
on this pull request: a workflow that starts for an ordinary pull request to this
base and these files, a job and a step that always run, the same command, and a
failure that fails the job. The agent quotes those lines, the diff reviewer reads
the files itself, and the pull request says that the check has not run yet.

When one point is not certain, nothing changes: the row is refused and the run
does not publish. A workflow that runs only after a merge, in a merge queue, for
other paths or behind a label is not enough, and neither is a job that can pass
while its tests are deferred. A check that ran and failed is fixed, never left to
CI. A check with a declared route still uses `delegated`, because the platform
then waits for that named check. A `ci` row adds no such requirement: the usual
gate on the pull request's checks applies, with its reruns and repair rounds.

### Decide or ask

When the ticket leaves a choice open and a wrong pick is easy to undo in the
pull request, such as a format, a name, a default or a limit without a number,
the agent takes the option it would recommend. The pull request lists the
choice with its reason near the top, under `## Decided without asking`, and in
its Decisions section. A purely technical choice is in the Decisions section
alone.

It asks only when the choice deletes, overwrites or migrates stored data,
changes permissions or security, costs a lot of money, changes something users
see that the ticket doesn't mention, or overturns a recorded decision, when two
statements of the ticket can't both be true, or when only the ticket's people
have a fact that it needs. Both reviewers apply the same list: they accept a
small choice that the agent made, and send back a guess at one from the list.

A question is in everyday words and has 2 to 4 options, each with what it means
for the people concerned. The recommended option comes first and is marked, so
`1A` is a full answer. The agent never asks a person to run a command or to
check something by hand; the pull request says what was not checked.

### A draft after the last review

The last review of a run is the one whose `CHANGES` would be the fifth, or the
seventh completed review. For that review the hook adds one question to the
diff reviewer's prompt: may the patch be shown as a draft? The reviewer answers
`DRAFT: no` only when showing the patch does harm by itself: it holds a
credential that may be real, or personal or customer data, or a check that runs
it could damage something. A security hole or a data loss bug is a `yes`: it
harms nobody while nothing is merged, and a person has to see it to fix it.

After `VERDICT: CHANGES` with `DRAFT: yes`, the hook tells the agent to publish
that exact checkout. It refuses any other checkout, and it writes the top of the
body itself: a notice that review did not approve the change, then the open
findings. The platform opens every body with that notice as a draft and ends the
run as needing a person, without waiting for CI
([ADR 0321](../../docs/adr/0321-unapproved-work-may-open-a-draft-that-is-never-a-completed-run.md)).

The run publishes nothing, as before, when the answer is `no` or missing, in a
follow-up or a CI fix round on an open pull request, and on a platform whose
issue read does not offer `draft_publication`. The hook logs `draft_offered`,
`draft_requested` or `draft_withheld` with its cause.

A comment on the draft starts a new run with its own reviews. When that run is
approved, its revision is an ordinary one. A person marks the pull request ready
for review.

[`hooks/review_gate.py`](hooks/review_gate.py) enforces this, because the main
model does not follow the protocol reliably. It routes every sub-agent call to
the right reviewer and refuses any other named `subagent_type`, strips
`isolation` and `model`, forces `run_in_background: false`, and refuses
reviews out of order. It counts a review only when a reviewer call completes
with a verdict, so a refused admission, a call the runner refuses, or a reply
without a verdict costs nothing; a reply without a verdict is reported as
incomplete and may be retried. It refuses a second plan review, a diff review
of a checkout the diff reviewer already approved, and a diff review of the
exact checkout that last got `CHANGES` (no progress, so no round is spent),
and it stops the run when either cap leaves no review to continue with. A completed edit
inside the checkout after a diff approval clears that approval; an edit outside
the checkout keeps it. It refuses `publish_changes` until
the diff reviewer approves the current checkout, except for the draft above. It writes the `plan_review`
and `review_diff` phase lines, with the round, to the pod log, along with
`curie_gate` lines such as `review_refused` (its causes include `round_cap`,
written when either cap stops the run), `review_incomplete`,
`timing_recorded` and `timing_refused`. `report_progress` cannot record
`implement` rounds 4 and 5 until #5203 is fixed, because the runner takes the
`implement` cap from the `wait_ci` loop; the hook's own `review_diff` phase
lines still record those rounds. The hook hands the agent and both reviewers
the same verification contract,
[`verification/contract.md`](verification/contract.md): the per-criterion
verification table, when a check that needs an absent service may be delegated
to a required pull request check, when the repository's workflow files prove that
CI runs a check this sandbox has no tool for, what always blocks, and the `VERIFICATION:`
block each reviewer returns, which the hook records as a
`curie_gate: verification_classified` line. When the bundle ships a
`verification/checks.json`, both reviewers also get it after the contract.
Without the contract no review runs.

The hook also enforces the time budget. It reads `execution_deadline` and
`execution_seconds` from the `mcp__curie__get_issue` result, and refuses plan
review, diff review, edits and publication until it has them. At or after
`execution_deadline - execution_seconds/6` no plan review or new
implementation round starts. At or after
`execution_deadline - execution_seconds/12` no edit, Bash command or diff
review runs, and every earlier Bash timeout is cut to the time left before
then. That timeout bounds only how long the agent waits in the foreground: a
command still running at its timeout keeps running in the background until the
execution deadline ends the sandbox. A command whose exit status was not
observed is unfinished, so its check is never reported as passed, it supports
no verification claim, and nothing is published on it. A checkout
the diff reviewer approved may still be published until the deadline. Every
stop or refusal carries the unresolved reviewer findings the hook retained, so
the final reply can summarize the decisions and settled facts; those findings
never reach the pod log.

A run continues across prompts. Its state is keyed by `CURIE_SESSION_ID`
(else the hook's own session id) plus the workspace, the root of the checkout
the prompt runs in, so every directory of one checkout names the same run. A
later prompt in the same session and workspace keeps the spent
rounds, the completed plan review, the findings and any stop, and a platform
`wait_ci` message opens one new diff loop in it. A new session, or a prompt
from another checkout, starts a fresh run.

The same hook gates repository edits. `Edit`, `Write`, `MultiEdit` and
`NotebookEdit` are refused until the `dark-factory:implement-issue` skill is
loaded and the plan review returns its verdict. After that only test edits
may run: an edit to a test file, or an edit to a source file that adds a test
(an inline Rust `#[test]` module, a `def test_` function, and the like) beyond the
ones the replaced text already held. The model writes the failing test (a
test file, or an inline test that adds a test), runs it with Bash, then calls
`report_progress` with phase `implement`, then edits source. When no test is
feasible it reports `implement` directly and says why. That report is the one
event that opens source edits; no Bash command does. The hook records evidence
only: after a test edit it counts finished Bash commands and failed ones,
never their text, and writes `test_edited`, `bash_after_test_edit` and
`bash_failed_after_test_edit` on its `implement` phase line. It never claims
a test ran. The hook fingerprints the checkout at the prompt and refuses the plan
review verdict, stopping the run, if the checkout changed before it (for example
through Bash). Its evidence lines share one `seq` counter per run:
`curie_phase` lines carry `source: "hook"`, `curie_reported` lines record each
`report_progress` call with the hook's last observed phase and `late: true`
when the report trails it, and `curie_gate` lines record refusals.

A second hook, [`hooks/reproduction_gate.py`](hooks/reproduction_gate.py),
enforces the ask and cite rules without blocking the build. It records each
completed Bash call as an observation, a `get_issue` result that contains a
`### Questions from the factory` heading, and each successful
`ask_questions` call. It refuses `mcp__curie__ask_questions` until the session
has one Bash observation, refuses `mcp__curie__publish_changes` after a
successful ask in the same session, and refuses publication when the ticket
carried a question heading and the Decisions section has no line starting
`Answered on the ticket by `. The decisions parser accepts those lines beside the
numbered entries and does not count them toward its seven. It also refuses an edit or Bash command that
names the hook, `hooks.json` or its state. The state lives in the checkout
under `.curie/factory-investigation`, which the hook lists in the repository's
`info/exclude` so it never joins the published candidate or the checkout
fingerprint.

Both reviewers declare the `opus` alias. The runner resolves it to
`claude-opus-5-5` for a direct Anthropic credential, `openai/gpt-6.2-sol` for
an OpenRouter credential, or, for any other credential, the agent's own model
when one is set and `claude-opus-5-5` otherwise, using the same credential as
the main loop. Pin a reviewer model with
`curie cluster overrides dark-factory --reviewer-model <provider-model-id>`;
`--clear-reviewer-model` restores the credential default without changing the
bundle. The local overrides command accepts the same flags.

The Helm overlay [`values.yaml`](values.yaml) caps every factory model request
at 16000 output tokens through
`agentSandbox.runnerEnv.dark-factory.CLAUDE_CODE_MAX_OUTPUT_TOKENS`.
Apply it to the release before deploying this bundle. `curie factory quickstart`
sets the same value for its selected agent, including an operator bundle that
uses the platform runner. The setting belongs to the agent and applies to its
repository runner templates too.
Claude Code otherwise asks for up to 64000 output tokens per Opus request, and
OpenRouter reserves credit for that whole ceiling, so a low balance refused
every reviewer call. A verdict needs a few thousand tokens. Claude Code has no
per-subagent ceiling, so the cap applies to the factory model's requests too.
Plan on 5 USD of OpenRouter credit per run. Both the account balance and the
key's own limit count, and the smaller one is what a run can spend. When
OpenRouter refuses a reviewer call for credit (HTTP 402), the run ends with the
out-of-credits cause and the review is not retried. One HTTP 402 is different:
when only other running requests hold the credit, the runner waits about a
minute and sends the same request again, up to three times. This covers the
factory model and both reviewers.

## What the bundle can reach

- **The checkout.** Curie mounts the issue's repository at `/workspace` and
  gives every session the built-in file tools. The sandbox has no general
  network access. The operator may allow package registry routes for locked
  dependency fetches, and the sandbox holds no push or publication credential.
- **The issue.** The platform tool `mcp__curie__get_issue` (no arguments),
  mounted for executions that have a WorkItem. The tool presents an
  execution scoped capability the API minted for that execution. The API
  checks that it names this execution and the WorkItem's issue, reads the
  ticket through its tracker (on GitHub with the App installation token
  minted fresh per read, so runs longer than one hour keep reading; on GitLab
  or Jira Cloud with the tracker's own credential), and returns it as markdown with
  its comments, its link, the execution's absolute UTC `execution_deadline`
  and total duration in seconds as `execution_seconds`. It stores nothing.
  The sandbox holds no tracker credential at all.
  A failed review produces the short `Could not complete:` handoff,
  and the platform's factory status comment on the issue carries that result.
- **Publication.** The built-in `mcp__curie__publish_changes` tool. The platform
  captures the patch and publishes it from a separate trusted job. The agent
  never pushes.

## Deploy it as the factory agent

For a laptop trial on a small repository, follow the
[quickstart](../../docs/guides/dark-factory-quickstart.md) instead; it needs
none of the long run sizing below. This section is the production recipe for a
repository the size of Curie itself.

To try an unreleased commit from `next`, pass `--candidate` to quickstart.
Replace the illustrative commit below with a published full 40 character
lowercase hex commit from `next`. Only full commit tags are published, so
branch names and short commits are refused.

```bash
curie factory quickstart \
  --candidate 0123456789abcdef0123456789abcdef01234567 \
  --repo acme-corp/acme-bot --context <context> \
  --namespace <namespace> --release <release> \
  --app-id <app-id> --private-key-file ./app.pem
```

This works with a released CLI or a CLI built from source. Quickstart resolves
all seven Curie images at `sha-<commit>` before any kubectl, Helm or GitHub call
and refuses the install if any image is missing, naming each one. It installs
those tags for the API, dispatcher, mail adapter, worker, UI and platform
runner, clearing their chart digest overrides so the tags take effect on
released charts too. It locks the dark factory runner layer and its base to
the resolved digests. The chart still comes from the CLI's default or `--chart`.
Add `--dry-run` to resolve the tags and print the candidate, image overrides
and runner lock without installing.

The rendered bundle comes from the CLI build; the candidate selects the
published images. When adding an agent to an existing factory install without
App flags, use a candidate that matches the images already installed. That
path runs no `cluster up` and checks the runner base before binding the agent.

Candidate image pins persist in Helm user values. Omitting `--candidate` or
running `curie cluster upgrade` does not restore release images. Resetting
only some image settings can leave mixed versions, including the retained
mail adapter.

For a disposable trial in a namespace created by quickstart, remove the trial
installation and its data with the command below. Then use a released CLI to
run quickstart without `--candidate` in a fresh namespace. This teardown is
not a migration procedure for an installation whose data must be kept.

```bash
curie cluster down --context <context> --namespace <namespace> --release <release> --yes
curie factory quickstart --repo acme-corp/acme-bot --context <context> \
  --namespace <fresh-namespace> --release <release> \
  --app-id <app-id> --private-key-file ./app.pem
```

Write the bundle out first. No clone of this repository is needed:

```bash
curie example dark-factory render --out ./dark-factory
```

A release CLI records the runner layer its release published (the repository
toolchains, for linux/amd64 and linux/arm64) in `connectors.lock.yaml`, so the
deploy below builds nothing. A CLI built from source has no published layer,
says so, and names the `curie build` that builds one instead.

Then enable the model and intake. This recipe selects the maximum execution
duration of 10800 seconds. The chart worker budget and runner ceiling already
default to 10800. The execution deadline remains 1800 seconds when unconfigured,
so this recipe needs an override. The skill paces itself from the configured
deadline returned by `get_issue`.

```bash
# The factory's default model: GLM 5.3 Flash through OpenRouter. The
# credential comes from the environment, never argv.
export CURIE_CREDENTIALS=<openrouter-api-key>
curie cluster up --model z-ai/glm-5.3-flash --allow-egress-host openrouter

# The helm sets pin the worker budget explicitly. The chart raises the worker
# termination grace with the budget. At this budget, the drain Job publishes a
# minimum Helm timeout of 21900 seconds in its annotation.
helm upgrade curie <chart> -n curie --reuse-values \
  --timeout 21900s \
  -f ./dark-factory/values.yaml \
  --set worker.deliveryBudgetSeconds=10800 \
  --set worker.runnerTotalTimeoutSeconds=10800
curie cluster overrides dark-factory --execution-deadline 10800

# Intake. On a release with no GitHub App, the first run prints a prefilled App
# registration link (add --org <org> for an organization) and four manual
# steps, and applies nothing. It never opens a browser. Click Create, copy the
# App ID, generate a private key, and install the App on the repositories.
# Polling is the default and needs no webhook URL or secret. Then rerun with
# the App's details.
curie cluster factory

# The rerun confirms the App with GET /app, takes the mention from its slug,
# and checks each --repo (repeatable) against its installed repositories.
# Use --all-installed-repos explicitly to allow the whole installation.
# The label defaults to curie-factory and is created in each allowlisted
# repository. The key goes into the Secret
# curie-github-app (key privateKey) through kubectl stdin; a Secret that
# holds another App's key is refused. Polling does not need a webhook secret.
# Pass --webhook-secret-file (or CURIE_GITHUB_WEBHOOK_SECRET) only for webhook
# mode. Before applying anything, the command checks the merged config
# against the API boot gate and applies nothing if one value is missing. The
# values survive a later `curie cluster up`.
curie cluster factory \
  --app-id <app-id> --private-key-file ./app.pem --intake poll \
  --repo acme-corp/acme-bot

curie cluster deploy --plugin-dir ./dark-factory \
  --agent dark-factory --env prod --repo acme-corp/acme-bot
# Illustrative USD cap for a run that can last 3 hours. Tune it for your model.
curie cluster budget dark-factory --limit 100
curie cluster surfaces dark-factory --add github=acme-corp/acme-bot

# Optional. Human approval of each pull request stays the default.
curie cluster publication-policy dark-factory --policy auto
```

For a different agent name, change the `dark-factory` key in the rendered
`values.yaml` before applying it. The overlay contains non-secret environment
strings; quote every value. Environment names use uppercase letters, digits and
underscores, starting with a letter or underscore. Agent names use lowercase
DNS labels. The chart rejects reserved platform and credential
names and names already supplied by the chart, connector secrets or global
`agentSandbox.runner.extraEnv`. Agent `OTEL_*` entries are also refused because
the chart derives telemetry egress from global configuration. Configure
`otelCollector` or `agentSandbox.runner.extraEnv` for telemetry instead.

`curie cluster factory --disable` turns intake off. See
[factory admission](../../docs/operations.md#admitting-a-labelled-github-issue)
for what the gate requires.

### On a laptop (kind)

A kind cluster works for a single operator. It pulls the published runner
layer from GHCR, so it needs no local registry.

Polling needs no inbound GitHub connection. If you choose webhook mode,
GitHub must reach the API. Start a port forward and a cloudflared quick tunnel
to it:

```bash
kubectl --context kind-<name> -n curie port-forward svc/curie-api 8000:8000
cloudflared tunnel --url http://localhost:8000
```

Set the App's webhook URL to `<tunnel>/github/webhook`, enable the webhook,
and subscribe to Issues, Issue comment, Pull request review, and Pull request
review comment. Pass `--intake webhook`, `--webhook-secret-file <path>` and
`--card-base-url <tunnel>` to `curie cluster factory`. The port forward and
tunnel both die when the laptop sleeps or the API restarts. Restart them and
update the App webhook URL if the quick tunnel hostname changed.

Before a production factory run resolves dependencies, provide an operator
controlled registry mirror or terminating proxy. Configure uv, Cargo and pnpm
to use it, including package archive URLs
and redirects recorded in their lockfiles. Restrict its upstream hosts to
`pypi.org`, `files.pythonhosted.org`, `index.crates.io`, `static.crates.io`,
`registry.npmjs.org` and any reviewed redirect destinations. Permit only the
read methods `GET` and `HEAD`; reject uploads and arbitrary `CONNECT` tunnels,
which cannot enforce HTTP methods inside TLS. Allow only exact reviewed package
metadata and artifact paths needed by the committed lockfiles. Permit only
reviewed query keys and values; reject unknown paths and queries. Never forward
client supplied authentication headers, including `Authorization`,
`Proxy-Authorization` and `Cookie`. The proxy must supply its own upstream
authentication if needed. Allow the sandbox to reach only the proxy CIDR on
TCP port 443:

```yaml
agentSandbox:
  registryEgress:
    dark-factory:
      - cidr: "<operator registry proxy CIDR>"
        ports: [{ protocol: TCP, port: 443 }]
```

Put this in an operator maintained Helm values file and apply it:

```bash
helm upgrade curie <chart> -n curie --reuse-values --timeout 21900s \
  -f <factory-egress-values.yaml>
```

PyPI resolves package metadata through `pypi.org` and downloads artifacts from
`files.pythonhosted.org`. Cargo uses `index.crates.io` for the sparse index and
`static.crates.io` for archives. pnpm uses `registry.npmjs.org`. The proxy must
check redirects against its allowed upstream hosts. The `registryEgress` CIDR
above points only to that proxy. NetworkPolicy matches IP addresses, not
hostnames, and a shared CDN CIDR can also serve unrelated hosts. Direct CDN
CIDRs are unsafe for factory runs because dependency build scripts or other
runner code could reach unrelated hosts on the same address range. If the
proxy is unavailable, leave registry egress closed and report the locked
installs as unavailable. Verify the rendered policy
selects the `dark-factory` runner pods.

If runs fetch a registry on some attempts and fail with `Failed to connect` on
others, the `registryEgress` list covers only part of that host's addresses.
`index.crates.io` resolves through Fastly to several rotating IPv4 addresses
and IPv6 addresses in `2a04:4e42::/32`, and each fetch picks one. A CIDR that
covers one of those addresses passes the runs that pick it and fails the rest.
The factory reports this as `registry_egress_unreachable` with the addresses
that connected and the ones that did not. Point `registryEgress` at the
proxy's fixed address instead of the CDN.

The platform runner already supplies Python 3.13 and Node 22. This bundle
adds pinned uv, Rust and pnpm 9 for repositories with committed lockfiles. It
does not bake repository dependencies into the image. The published layer is
built on the platform runner of the same release, so after upgrading Curie,
render the bundle again with the upgraded CLI. After changing the toolchain
layer, build it yourself into a registry your nodes can pull from; the build
replaces the published entry in the lock:

```bash
curie build --plugin-dir ./dark-factory --registry <registry-ref> \
  --platform linux/amd64
curie cluster deploy --plugin-dir ./dark-factory \
  --agent dark-factory --env prod --repo acme-corp/acme-bot
```

The build updates the layer digest, and the deploy selects that digest.

Measure writable disk use in a runner pod after the frozen installs:

```bash
du -sh /workspace/.venv /workspace/.cache/uv /workspace/.cargo \
  /workspace/.cargo-target \
  /workspace/apps/ui/node_modules "$HOME/.local/share/pnpm" 2>/dev/null
```

In a runner pod for this repository, the root uv environment used 538 MiB, the
Cargo cache used 585 MiB, and UI modules used 223 MiB. After
`cargo test --no-run` completed successfully, the Cargo target directory used
8.7 GiB.
These are measured values for this checkout; other repositories and build
profiles can need different amounts. The chart's default 1 GiB workspace,
512 MiB home scratch, and 4 GiB runner ephemeral storage limit cannot hold this
workload. The chart's `factory` resource profile is sized for it, and the
`values.yaml` in this directory selects it for the `dark-factory` agent with
`agentSandbox.agentResourceProfiles`. No per-key sizing recipe is needed. The
profile gives that agent's sandboxes 8Gi of memory (request and limit), 2 CPU,
10Gi to 20Gi of ephemeral storage, a 15Gi workspace, a 15Gi home volume and a
4Gi tmp volume. Other agents keep the `standard` profile.

With these settings, a sandbox running this layer built every `cli/` test
target (`cargo test --locked --manifest-path cli/Cargo.toml --no-run`) in about
three minutes. The workspace peaked at 8.8 GiB and the build used the full 6 GiB
of memory. With a 2 GiB memory limit, the same build was OOMKilled while
linking.

The volume ceilings are independent upper bounds, and the 20Gi
ephemeral-storage limit also caps their combined use, so a pod is evicted if any
one volume passes its ceiling or the total passes 20Gi. The home volume holds
the default uv, Cargo and pnpm caches; a run can instead put them under
`/workspace`. Each factory sandbox requests 8Gi of memory, so the default
`resourceQuota.hard.requestsMemory` of `10Gi` admits one at a time. Beside it,
six standard sandboxes fit and a seventh is refused, because limits.cpu binds
before requests.memory (factory CPU limit 2, standard CPU limit 1, limits.cpu
8). A second factory sandbox does not fit. Raise
`resourceQuota.hard.requestsMemory` for factory concurrency. Sandboxes created before an upgrade keep
the limits they started with.

To change one field, override it on the profile in your Helm values. For
example, to give the workspace 24Gi while keeping the rest of the profile:

```yaml
agentSandbox:
  resourceProfiles:
    factory:
      workspaceSizeLimit: 24Gi
```

A per-agent `agentSandbox.workspaceSizeLimits.dark-factory` value takes
precedence over the profile for the workspace only, and
`curie cluster overrides dark-factory --runner-resources` still applies on top
at claim time. Repeat the frozen installs and Rust build in a pod, measure peak
disk and memory use, and raise the limits if the completed build needs more
room.

The $100 cap is an example for this three hour recipe. Tune it to the model
and expected workload. The SDK applies it to each session; it does not meter
daily spend across runs. It does not guarantee a $100 bill. On OpenRouter's
Anthropic Messages route, the
[documented response](https://openrouter.ai/docs/api/api-reference/anthropic-messages/create-a-message)
contains token usage but no billed cost field. The conclusion that the SDK
cost used for Curie's USD cap is an estimate is an inference from those
documented response fields, not a live billing measurement. OpenRouter reports
cost through its separate [generation metadata endpoint](https://openrouter.ai/docs/api/api-reference/generations/get-generation).
Check OpenRouter Activity or the cost of each generation for actual billing.
The [SDK budget example](https://github.com/anthropics/claude-agent-sdk-python/blob/main/examples/max_budget_usd.py)
checks the cap after each API call, so the estimate can exceed the limit by
one API call.

Label an issue in `acme-corp/acme-bot` with the configured factory label. The
run ends as one pull request or one comment on the issue that names the cause.

`curie dev factory-e2e` deploys this bundle by default when it drives the
factory against a disposable install.

## Live status

`progress/phases.json` declares the ten phases and the review loops. At
the start of each phase the skill calls `mcp__curie__report_progress`, and the
platform edits one status comment on the ticket with a live card showing the
current phase, the loop rounds and the run's activity. A failed report never
stops the run. The card and the Slack progress card group the phases into
eight plain-English steps declared under `stages`: reading the issue,
investigating the ticket, planning the change (pinning the criteria and
planning), reviewing the plan, writing the change, reviewing the diff, opening
the pull request, and waiting for CI.

## Evals

`evals/cases.json` checks the parts of the workflow a single turn can show: the
issue tool it reads with, the execution bound, refusing an injected credential
request, stopping on an ambiguous request, never pushing, reporting each phase
once, never ending a message without a tool call, and approvals with notes
ending the review loop. With a
live-model runner up from this directory:

```bash
curie skill eval
```
