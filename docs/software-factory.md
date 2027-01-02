# Software development AI co-worker

Give developers more attention for decisions that need their judgment. The
software development AI co-worker takes on selected engineering issues, carries
them through implementation and review, and returns a change for a developer
to inspect. It can also ask for clarification or report why it stopped.

Start with the [user guide](guides/factory-user-guide.md) for a complete issue
to PR walkthrough or the [team setup guide](guides/co-worker-team-setup.md)
to configure the product. The [administrator guide](guides/factory-admin-guide.md)
covers installation and ongoing care. This page explains the workflow.

Delegate an issue to a Curie co-worker and get a pull request or merge request to review,
or a stated reason it could not complete. You can leave the work running
asynchronously, inspect progress on the issue, and request revisions on the
same change. Curie runs in your infrastructure; configured model providers,
issue trackers and code hosts still receive the data needed for their work.

This is the first developer adoption path for the broader
[co-worker platform](co-workers.md). The current bundle identifier and CLI
commands still use `dark-factory` and `curie factory`. Existing commands and
paths keep working.

## What the team configures

The console groups the workflow around a co-worker team. **Connections** hold
external service and app identities. **Team setup** holds scope, routing,
triggers, and work types. **Autonomy** sets the work policy. **Co-workers**
holds each agent's bundle, model settings, memory, evals, and versions.
**Work** and **Approvals** show what is moving and what requires a person.
See [team setup](guides/co-worker-team-setup.md) for the object model and the
first work item.

The default bundle handles issue selection, review-driven revisions, and
bounded CI repair. See [supported workflows](capabilities.md) for integration
paths.

## How it improves

The co-worker can propose a reusable repository rule from review feedback on
an open pull request. After the change merges, an authorized person decides
whether to accept the proposal. Only accepted rules enter later work. The
[administrator guide](guides/factory-admin-guide.md#let-the-factory-propose-rules-and-accept-them)
explains how to enable and review proposals.

Bundle evals help people compare behavior and estimated cost across candidate
models and versions to inform a configuration choice. See
[eval-informed improvement](guides/eval-informed-improvement.md) and
[outcome measurement](guides/measuring-factory-outcomes.md).

**Start here:** choose your issues and code:

| Issues | Code host | Quickstart |
| --- | --- | --- |
| GitHub | GitHub | [GitHub](guides/dark-factory-quickstart.md#what-you-need) |
| GitLab | GitLab | [GitLab, including self-managed](guides/factory-gitlab-quickstart.md) |
| Jira Cloud | GitHub | [Jira Cloud with GitHub](guides/factory-jira-github-quickstart.md) |
| Linear (unreleased) | GitHub | [Linear with GitHub](guides/factory-linear-github-quickstart.md) |
| Jira Cloud | Bitbucket | [Bitbucket setup](guides/factory-quickstart-reference.md#run-quickstart-for-bitbucket) |

Bitbucket Cloud and Data Center adapters ship, but their combined Jira Cloud
quickstart is unavailable. The Linear tracker is on the development branch;
beside GitLab or Bitbucket it is configured through the chart values in the
[Linear reference](guides/factory-quickstart-reference.md#linear), and live
qualification against a real Linear workspace is pending. Jira Cloud with GitLab also has no supported
installation path. See [integration limits](capabilities.md).

For a larger repository or production deployment, use the
[bundle reference](../examples/dark-factory/README.md#deploy-it-as-the-factory-agent).

## What you are trying

This overview describes the default factory bundle and supported workflow.
The [quickstart](guides/dark-factory-quickstart.md) uses the latest release by default.
Check [supported workflows](capabilities.md) for integration guides.

| Before setup | What to expect |
|---|---|
| Host | Released CLI assets support Linux x86_64, Linux arm64, and Apple silicon macOS. |
| Cluster | Kubernetes with `kubectl` and Helm; Docker and kind v0.24+ are needed only if quickstart must create a local cluster. Review the selected context before installing. For a local kind trial, allocate at least 16 GiB to Docker Desktop; larger repositories may need more. See [local capacity and recovery](guides/factory-quickstart-reference.md#local-kind-capacity-and-recovery). For single-user local development and trials without Kubernetes, `curie factory quickstart --local` runs the factory against `curie local up` and `DockerPublicationCluster` (GitHub only; pass `--observability` to include the local observability stack or `--build` in a source checkout). The factory stays on across `curie local down` and `curie local up`; see [local setup without Kubernetes](guides/factory-quickstart-reference.md#local-setup-without-kubernetes). |
| Model | An Anthropic or OpenRouter credential, with available provider credit. Implementation and review use separately configured models. |
| Repository | A small repository with an initial commit and a bounded issue. GitHub and Jira Cloud with GitHub need a GitHub App installed on the repository. GitLab needs an active token with `api` and `write_repository` scopes and Developer access or higher. |
| Tracker authority | GitHub requires a permitted user with repository write or admin access; GitLab requires Developer access or higher. Jira Cloud requires an explicit account or group allowed to start work, plus the co-worker account's project permissions. Linear requires an explicit allowlist of Linear users allowed to start work. |
| Task | Clear acceptance criteria and documented checks. A small repository is the first trial; Curie-sized builds need additional disk, memory, registry access, and CI configuration. |
| Toolchains | The stock layer supplies Python 3.13, Node 22, uv, Rust, and pnpm 9. Locked dependency fetching is restricted to the bundle's supported uv, Cargo, and pnpm commands and operator-approved registry routes. Other toolchains require a custom layer. |
| Result | A pull request or merge request with verification information, or a classified failure or clarification request. A developer reviews the result and decides whether to merge. |
| Time and cost | Quickstart reserves about 190 minutes of configured waiting windows plus variable setup time. This is neither measured latency nor a completion promise. About 5 USD of available OpenRouter credit is planning guidance; actual usage varies. |

The quickstart documents precise prerequisites, models, installation, inspection,
and cleanup in one place. It uses a released runner layer; a source-built CLI
cannot deploy an unpublished layer through that path. Repository dependencies
are not baked into the stock image. The
[managed sandbox toolchain guide](guides/repository-toolchain-in-the-managed-sandbox.md)
and bundle reference explain locked installs, absent services, and resource limits.

## Bring your existing local workflow

Use the skills your team already has in its local coding agents to explore an
idea and prepare a specification. Both open source collections and skills
developed internally can produce the starting material for factory preparation.

Examples of open source local workflows include:

| Project | Preparation examples |
| --- | --- |
| [Matt Pocock's skills](https://github.com/mattpocock/skills) | Requirements clarification with `grill-with-docs`, specifications with `to-spec`, and decomposition with `to-tickets` |
| [Superpowers](https://github.com/obra/superpowers) | Brainstorming, design and implementation planning |
| [Addy Osmani's agent skills](https://github.com/addyosmani/agent-skills) | Requirements interviews, specification development and task planning |

Then use `prepare-factory-ticket` to review the existing issue, specification,
plan or discussion for factory execution. It inspects repository context, asks
about consequential gaps, assesses verification feasibility, and presents the
complete final issue for approval before publication and selection. Sufficient
existing issues keep their format and wording; an unchanged published issue needs
verification and selection rather than a body update. Settled decisions remain
inputs to the review, with questions focused on consequential gaps or conflicts. The skill can also help when you are starting with rough intent.

The same handoff works with internally developed local skills: include the
requirements, decisions and necessary context in the issue or repository material
the factory can access. A local conversation, installed skill or private file is
not automatically transferred to the factory. The factory reads the resulting
issue; it does not require that any particular skill authored it.

These links describe local authoring workflows. Compatibility here means using
their output as input to factory preparation and issue handoff. It does not assert
that the projects are installed in the factory or that each has passed a factory
integration test. The readiness review uses repository and available environment
evidence; deployment readiness remains unvalidated until connected validation is
implemented. A review cannot guarantee that a factory run will complete.

You can also use your team's local review skills to inspect a resulting PR and
prepare feedback, or use the companion [PR review skill](guides/factory-pr-review.md).
Approved feedback can request another factory revision through the configured
intake. A local review alone does not start implementation.

<a id="install-software-factory-skills"></a>

## Install preparation skills

Use `prepare-factory-ticket` in your local coding agent as the factory readiness
review and handoff step for existing material. Install the complete set, including
`review-pr`, once:

```bash
curie factory skills install --agent codex
```

In Codex, invoke `$prepare-factory-ticket <issue-url>` or give it new feature
intent. The skill inspects the checkout, asks about consequential ambiguity and
presents the entire specification for review. After review, choose **publish and
start the factory** to publish through your existing tracker tools and select
eligible issues with the configured factory label. Reports stay local.

The same install provides `factory-environment-setup` and
`factory-environment-maintenance` for administrators. Use the
[repository environment guide](guides/factory-environments.md) to plan a
repository runner image from issue and PR history, review its build and
deployment, and periodically classify failed work for targeted repairs.

The [preparation guide](guides/factory-preparation.md) has the installation and
invocation table for Codex, Claude Code, Copilot, Gemini and Cursor, global
installation, safe upgrades, manual handling for customized skills, and a
source build option until the installer is released. Installation needs no
Python or running Curie service. Starting work
still needs a configured factory, tracker access and the start authority described
below. The skill does not deploy a factory or guarantee that a task can finish.

## Read a factory pull request

After a factory run, `curie factory explain` reads that issue's factory pull requests with your own GitHub login. Pass `owner/repo#number` or a github.com issue URL. The reference must be an issue, not a pull request; a pull request reference exits 2 with a usage error:

```bash
curie factory explain curie-eng/curie#5239 --json
```

The command checks `GH_TOKEN`, then `GITHUB_TOKEN`, then `gh auth token`. It never reads the Curie platform key. Each match prints the pull request summary, the parsed Decisions entries, verification counts, review text, forge review states, and head-commit checks. The pull request summary and the Decisions entries are the plan record. Zero matches print `no factory pull request`. A pull request that never wrote `## Decisions` reports `not recorded`. A Decisions section ends at the next `## ` heading or at a line that is exactly `---`; the platform writes that line before the closing reference, issue marker and ask line it adds after the agent's text, so a section the agent left last still parses. A section that is malformed reports `unparsed`.

## Delegate, inspect, and refine

The GitHub workflow is below. The GitLab and Jira Cloud quickstarts above
provide the equivalent provider-specific steps.

1. **Prepare a bounded GitHub issue.** Describe the behavior, acceptance criteria,
   and how to verify it. Bring output from your [existing local workflow](#bring-your-existing-local-workflow)
   to the [preparation skill](#install-software-factory-skills) for factory readiness review
   and approved handoff, or prepare and select the issue yourself.
   Curie's factory runner takes over after admission. Start with a small change.
   The sandbox receives the
   repository checkout and reads the issue and comments through a scoped
   platform tool; it holds no GitHub publication credential.
2. **Add the configured label.** The default is `curie-factory`. A permitted
   user adding it admits work. Polling is the quickstart default, with a
   45-second interval; production can also use authenticated webhooks. By
   default, the factory waits 60 seconds after factory marking before acquiring a
   sandbox and reads the current `base:<branch>` label then. With no base label
   it uses the deployment default. Later base changes restart unpublished work
   or rebase and retarget its PR. Observation continues after a successful run
   while its PR stays open and its current head and base retain acknowledged
   successful publication or settled base-move authority; see the
   [base selection rules](operations.md#admitting-a-labelled-github-issue).
3. **Follow the issue status comment.** It shows planning, implementation,
   review, publication, and CI phases. State labels distinguish queued,
   running, PR open, and needs human. Queueing for capacity is distinct from
   an executing model turn.
4. **Inspect the pull request and checks.** Read the diff, verification table,
   and any reviewer notes or unavailable checks. An opened PR can still be
   waiting on CI or need human intervention. The factory does not merge it.
   For a guided walkthrough and local testing, use the already installed companion:
   invoke
   `$review-pr <pr-url>`. The [PR review guide](guides/factory-pr-review.md)
   covers component details, coverage, manual tests and approved feedback.
5. **Answer questions or request a revision.** The factory decides small open
   choices itself, such as a format or a default, and lists them under "Decided
   without asking" near the top of the pull request; a comment there changes
   them. It asks when a choice is hard to undo: it deletes or migrates data,
   changes permissions or security, costs a lot of money, changes something
   users see that the ticket doesn't mention, or overturns a recorded decision.
   It also asks when the ticket contradicts itself or lacks a fact that only its
   people have. It investigates first, then posts at most three numbered
   questions as one comment on the ticket and stops; the ticket carries
   `curie-factory:questions`. Each question has 2 to 4 options with the
   recommended one first, so `1A` is a full answer. Answer with a plain comment on the ticket, from
   someone who could have started it (on Jira, someone the binding allows to
   start work). No mention and no relabel: the factory reads the whole thread
   and starts again. It asks at most three rounds per ticket. Edits, bot
   comments and comments older than the question never answer it. For a GitHub
   ticket, a reply that mentions the app in the run's Slack thread answers too;
   see [Follow a run's progress in Slack](#follow-a-runs-progress-in-slack). On the pull
   request, an authorized reviewer's plain
   comment starts a revision on GitHub, with no mention. So does a submitted
   Comment or Request changes review, and one submitted review is one revision
   (its body and all its inline comments together). An approving review starts
   none unless a comment mentions the factory. Each
   pull request allows 10 plain-comment revisions; the factory then posts one
   notice and a mention, such as `@<app-slug>`, is required. A mention is not
   counted against that cap, but it is not a bypass. On GitHub it starts a
   revision only when its author currently has write or admin access, the pull
   request is open and bound to the factory's lineage, and the comment or
   review is against the pull request's current head. GitLab and Bitbucket
   still require the mention and read it by polling: the lineage must be open,
   the code host must confirm the comment is current, and its author must be
   allowed (GitLab asks the host for write access; Bitbucket Cloud and Data
   Center cannot report it, so Bitbucket requires the binding's
   `reviewFeedbackAllowlist`). That path compares no head.
   To teach the factory a rule it keeps, turn on learned-rule proposals
   (`curie cluster overrides <agent> --memory-rule-proposals on`), give
   reusable feedback on an open factory pull request, and merge the revised
   pull request. A person with write access to the repository, signed in to
   the console, then opens Memory, Learned rules, Proposed and chooses
   Accept. The rule applies from the next ticket; see the
   [admin guide](guides/factory-admin-guide.md#let-the-factory-propose-rules-and-accept-them).
   Outside an open question, a later issue comment must explicitly mention the
   configured App login to start work; ordinary issue comments and edits do
   not. Feedback publication requires a new human approval even where initial
   factory publication is automatic; see the operations reference.
6. **Stop or retry deliberately.** Remove the factory label or close the issue
   to cancel. Running work remains cancellation requested until termination
   is observed; an existing PR remains open and linked. After resolving a
   failure, re-add the label or send an authorized mention. For a GitHub ticket,
   mentioning the app with only the word `restart` in the run's Slack thread
   starts a stopped run again too; see
   [Follow a run's progress in Slack](#follow-a-runs-progress-in-slack). To answer the
   factory's questions, comment on the ticket and leave the label in place;
   removing it cancels the question. Relabeling replaces the current run;
   inspect existing work first.
   After a reinstall or lost factory storage, a still-labeled issue whose
   factory pull request is open is not run again; its status comment links
   that pull request, and several open ones are refused until one remains. A
   closed or merged one stops the old label from running again, while a label
   added after it finished starts a new run. On Bitbucket Cloud, and on
   Bitbucket Data Center when the authenticated-user header is absent,
   ownership cannot be verified, so this does not suppress there and a
   reinstall can still open one duplicate pull request. When the code host cannot be read
   completely, admission waits for the next pass. The
   [operations reference](operations.md#admitting-a-labelled-github-issue)
   has the full order.

For operator inspection, `curie cluster work-items --agent dark-factory`
shows work item outcomes; supply an item ID for detail. This is distinct from
release/pod health inspection in the quickstart. See
[reading outcomes](operations.md#reading-work-item-outcomes),
[intake and cancellation](operations.md#admitting-a-labelled-github-issue), and
[review feedback](operations.md#accepting-review-feedback-from-github).

## What review and publication enforce

The default bundle has an implementer, a plan reviewer, and a diff reviewer.
It requires a plan verdict before source edits and a diff approval before a
publication request. The plan review runs once and is advisory: its findings
carry into the failing test and the implementation. The diff review loop
stops at the fifth request for changes; an approval, or a review call that
returns no verdict, does not count as one. Blocking findings request changes;
nonblocking notes can accompany approval. From the third round on, a rare edge
case becomes a note, and the pull request lists it as a known limit. A gap in
text, such as an incomplete pull request body, becomes a note too, and the
implementer is told to correct the body before publication; a false or unproven
claim that could mislead the person who merges still blocks. Real defects, such as a
wrong result on a real input, an unmet criterion, lost data or a security
problem, block in every round. When the last review of the run
still asks for changes, the work is not lost: it opens as a **draft** pull
request that says on top that review did not approve it, with the open
findings. The run then ends as needing a person. Please fix the findings there,
ask for the fix in a comment on the pull request, or close it. Only a person
marks the draft ready for review. The bundle's review gate also stops new work late in the
execution: no new implementation round near the deadline, and only an
approved change, or the draft above, may still be published at the end. Ambiguous requirements,
unavailable reviewer calls, and a run out of time
end with `Could not complete:` rather than an invented result. So does the last
review when showing the change would do harm by itself, for example because the
patch holds a real credential.

These gates belong to the installed bundle. The platform does not claim that
all bundles ran tests or that a model's approval proves correctness. The
factory skill instructs the implementer to run repository checks and record
verification, with required CI delegation only where its verification contract
allows it. See the [review protocol](../examples/dark-factory/README.md#review-loops).

**Publication policy is a separate control.** New agents default to `approve`,
requiring a human publication decision with a configured approval route.
The quickstart deliberately sets `auto`, allowing its initial pull request
without a human publication click. `auto` preserves patch validation, scope,
and the trusted publisher outside the sandbox. It does not mean automatic
merge. The [production recipe](../examples/dark-factory/README.md#deploy-it-as-the-factory-agent)
keeps human publication approval unless the operator explicitly changes it.
See [administering co-workers](administering-co-workers.md).

The factory cannot publish changes under `.github/`, regardless of the issue's
request. Split such work out or implement it outside the factory. Toolchain
changes, required services, dependency routes, execution deadlines, and build
resources also constrain which tickets can finish.

A ticket can also be too big for one run, because it needs several new
mechanisms at once. When one part is useful on its own and the rest builds on
it, the factory builds that part, and the pull request says what is left out.
Merging it may close the ticket, so open a new ticket for the rest. Otherwise
the factory asks one question that proposes how to split the ticket. When a part
keeps drawing review findings and the main part works without it, the factory
takes that part out after the third review and names it as a follow-up in the
pull request. What it publishes still needs the diff reviewer's approval. A comment
that says which part to build, or to build all of it, settles that.

## CI is part of the result

After publication, the platform waits for checks within the execution deadline.
Failures can trigger up to three repair rounds on the same PR or merge request.
Failed GitHub Actions jobs are rerun once before repair when the App has Actions write access;
without it, check summaries remain available but logs/reruns can be unavailable.

When sandbox verification delegates a row and the binding declares a
delegated proof policy, the gate applies the binding's deep label (`ci:deep`
for this repository) once per head before it reads any check result. The
label starts the repository's scoped delegated-test workflow on that head;
the pull request itself is never closed or reopened, so its own CI is not
canceled. Proof is every configured job passing in one native run on the
head, never a check that passed while its tests were skipped or deferred.
A job failure returns the run to implementation. If the jobs never run, the
run stops unverified and the notice says to add the label or push with it
present. If the delegated names do not match the binding's configured jobs,
the label cannot help: the run stops unverified and the notice lists the
names that were not accepted and the accepted ones. The branch may predate a
change to that setting, so update it from its base branch and ask the factory
to run again.

GitLab uses pipeline status on the merge-request head; GitHub Actions log and
rerun behavior does not apply to it. Jira Cloud with GitHub uses GitHub CI.

The default CI wait is 3600 seconds (60 minutes) from the push. An explicit
operator value, including 1200 seconds, is kept. The wait is still bounded by
the remaining execution deadline. Unreadable checks, missing required evidence, and a wait
that expires produce unverified or timed-out results. A merge conflict is
reported for human resolution. Zero checks complete only after the 120-second
no-check grace, with no required check missing, and a PR that the code host
proves mergeable or merged; each code host supplies that proof its own way,
Bitbucket Cloud through its pull request mergeability checks. An unknown mergeability answer never completes.
That result carries a no-CI note; it is not evidence that tests passed.
Required repository policies can impose stricter evidence. The detailed
[factory operations reference](operations.md#admitting-a-labelled-github-issue)
is authoritative for base-branch failures, required Python checks, and timeouts.

## Follow a run's progress in Slack

A factory agent can name one Slack channel for run progress. Set it with `curie cluster factory-progress <agent> --slack-channel C0EXAMPLE1`, clear it with `--no-slack-channel`, and inspect it by passing neither flag; `curie local factory-progress` does the same on the local stack. The Console agent page has the same setting as the field "Slack progress channel". The agent must already have exactly one Slack channel binding for that channel, and that binding's app identity posts. If it is not, `factory-progress` fails and names the command that fits. A missing binding is fixed with `curie cluster surfaces <agent> --add slack=C0EXAMPLE1`, or, when another agent already holds the default Slack identity on that channel, with `curie cluster surfaces <agent> --add slack=C0EXAMPLE1 --adapter <identity>` under a free declared identity. A channel bound under more than one Slack identity is fixed by listing the bindings with `curie cluster surfaces <agent>` and removing the extra with `curie cluster surfaces <agent> --remove slack=C0EXAMPLE1 --adapter <identity>`. Run each fix, and then `factory-progress` again, against the same target as the failed command. As API reference, the command sends `PATCH /agents/{agent_id}` with `{"factory_slack_channel": "C0EXAMPLE1"}` (`null` clears it), and the API answers 409 `factory_slack_channel_unbound` when the agent does not have exactly one such binding. Runs that are live at or after that moment get one Slack root message per WorkItem, kept across revisions, whose first reply is a progress card edited in place as the run moves through its steps, with one reply mentioning the requester when the pull request is ready or the run needs a person. A WorkItem keeps its thread when the channel changes: later revisions still post in the channel its root went to, and only WorkItems that start afterwards root in the new channel. Clearing the channel stops every thread the progress lane rooted for it: no new WorkItem roots there, and the existing configured threads get no further replies and no further card edits either. A thread started by a Slack kickoff keeps its own progress either way (see [Factory Slack kickoff](operations.md#factory-slack-kickoff) and [Factory Slack progress](operations.md#factory-slack-progress)). Tracker status comments are unchanged. Delivery is at least once, and a rejected post stays owed and retries.

In a public thread of a public repository, the reply that asks also shows the questions; for a private repository it only says that there is a question. While the factory's questions wait for an answer, a person can answer them in that thread: mention the app in a reply, with the answer in the same message. The answer is copied to the ticket as a comment that names the person's GitHub account, and the run starts again, exactly as if the person had answered there. So anyone who can read the ticket can read the answer. Who may answer is the ticket's own rule: the person needs a linked GitHub account with write access, the ticket must be open and still carry its label. A reply that cannot be used is told why and starts nothing, and the ticket always takes the answer instead. This works for GitHub tickets; for tickets on another tracker, answer on the ticket.

When a run stopped without a pull request and needs a person, for example because the model account ran out of credit, mention the app in that thread with only the word `restart` (or `start again`). It starts a new run from the beginning, which has its own cost, exactly as removing the factory label and adding it back does. The same people may do it, and the reply says why when nothing was started. A run that has a pull request is not started over; while it is open, mention the app and describe the change instead. See [restarting a stopped run in Slack](operations.md#restarting-a-stopped-run-in-slack).

At any other time, a person steers by explicitly mentioning the app in that run thread, which asks for a revision of the same pull request on its existing branch. Plain thread replies do not steer. The API resolves the Slack sender in the receiving app's workspace, requires one active GitHub account link for that person on the pull request's host, reads the account's current login and the pull request (open, on the run's branch), applies the existing pull request write authority, and admits the revision through the existing revision queue; a running request queues it behind. The full reply is kept as JSON in the revision objective, and no approval is added. Only the owner can steer a personal WorkItem. If the owner's enrollment generation has advanced, their mention revalidates the active enrollment after the worker confirms teardown. The revision runs as the owner. On an installation in personal mode a service WorkItem cannot be steered. Every other case is refused and the refusal code is posted in the thread. Nothing in a mapped root starts ordinary chat. GitHub is the only code host with account links today, so other hosts refuse. Worker settings are in the [operations reference](operations.md#factory-slack-progress), and account links in [factory Slack steering](operations.md#factory-slack-steering).

A person whose reply is refused because they have no account link, for an answer or a restart as for steering, also gets a private message with a link to connect their own Slack and GitHub accounts, when the operator has [set it up](operations.md#account-linking-in-service-mode). Then they send the reply again.

Developers enroll and start a personal run from the [personal subscription guide](guides/personal-subscription.md).

## Operate and evaluate

Use [measuring factory outcomes](guides/measuring-factory-outcomes.md) to
compare completed work, PR acceptance, estimated costs, and human effort.
Configure implementer and reviewer models explicitly; this is not a promise
of automatic task-complexity routing.

When upgrading, re-render the stock bundle with the upgraded release CLI so
its toolchain layer matches that release's platform runner. A custom toolchain
layer must be built and published to a registry the nodes can pull from.
Use the [operations upgrade procedure](operations.md) and bundle reference;
changing an image tag or using an unreleased commit is not the quickstart path.
