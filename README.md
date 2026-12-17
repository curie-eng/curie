# Curie

[![CI](https://github.com/curie-eng/curie/actions/workflows/ci.yaml/badge.svg)](https://github.com/curie-eng/curie/actions/workflows/ci.yaml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![Latest release](https://img.shields.io/github/v/release/curie-eng/curie)](https://github.com/curie-eng/curie/releases)
[![Docs](https://img.shields.io/badge/Docs-index-blue.svg)](docs/README.md)

**Give developers more attention for the work that needs their judgment.**

Engineering teams spend time triaging recurring issues, recovering broken CI,
following up on review comments, and checking changes that look finished but
are not. Curie lets teams configure AI co-workers to take on bounded work while
developers keep control of priorities, approvals, and the changes they accept.

Start with a software development co-worker. Connect an issue tracker and code
host, decide which work it may take on, and let it investigate, implement, and
revise a change. Developers follow the work in their existing tools and review
the resulting pull request or merge request. Curie runs in your infrastructure;
configured model providers and external services receive the data needed for
their work.

## See a co-worker handle an issue

1. A permitted person selects a bounded issue in GitHub, GitLab, or Jira Cloud.
2. Curie records the work, applies its configured admission and autonomy rules,
   and starts the assigned co-worker.
3. The co-worker plans, implements, checks, and proposes a change. It may ask a
   question or report that it could not complete the task.
4. A developer reviews the change and can request a revision on the same pull
   request. Curie follows CI and reports the outcome; the team decides whether
   to merge.

[Watch the GitHub issue to pull request demo](https://vimeo.com/1231115133/eadc6eb936)
or read the [software development workflow](docs/software-factory.md).
The [capability reference](docs/capabilities.md) lists supported tracker and
code host pairings.

## Configure the work and the people around it

| In the console | What your team decides |
| --- | --- |
| **Team setup** | Which signals and work types belong to the co-worker team, and how trackers and code hosts route work to it. |
| **Autonomy** | What work starts, where people must approve or answer, and when publication is allowed. |
| **Co-workers** | Which agents take on the work, which bundle and models they use, and what memory and evals belong to each one. |
| **Work and approvals** | What is moving, what needs human input, and what a person must decide. |
| **Connections** | Which external services and app identities the installation uses. |

Use the [co-worker team setup guide](docs/guides/co-worker-team-setup.md) to
configure these pieces. The software development bundle supports issue work,
review feedback, and bounded CI repair. Teams can define other work types;
the [capability reference](docs/capabilities.md) distinguishes configured
policy from a verified end-to-end workflow.

## Improve a co-worker with human judgment

Review feedback can teach a software development co-worker a reusable rule.
With proposals enabled, a review-driven revision may propose a repository
rule after its pull request is merged. An authorized person decides whether
to accept it. Curie pins accepted rules when it admits later work, so a rule
change does not silently alter a running ticket. See
[learned rules](docs/guides/factory-admin-guide.md#let-the-factory-propose-rules-and-accept-them).

Bundle evals let developers check behavior and compare results and estimated
model cost across versions and models. A person interprets those results and
chooses what to change. Curie does not currently choose a model by work type or
optimize context from eval results. See
[evaluating and improving a co-worker](docs/guides/eval-informed-improvement.md).

## Try Curie

Choose the environment that fits your trial. These are different ways to run
the software development workflow, not stages an agent must pass through.

| Path | First result | Start here |
| --- | --- | --- |
| **Laptop trial** | Select a small issue and inspect a pull request or merge request. The tested path creates a local kind cluster and needs at least 16 GiB of Docker memory. | [Laptop quickstart](docs/guides/dark-factory-quickstart.md) |
| **Cloud trial** | Run the same workflow against an explicitly selected remote Kubernetes context, with resources and credentials you control. | [Remote cluster trial](docs/guides/cloud-trial.md) |
| **Organizational Kubernetes deployment** | Configure repositories, co-workers, controls, and operations for your team. | [Administrator guide](docs/guides/factory-admin-guide.md) and [operations](docs/operations.md) |

The released CLI command is `curie factory quickstart`. Source builds from
this branch also accept `curie software quickstart`; the alias will be usable
in a released binary after it ships. The guides use **software development
co-worker** as the product name while retaining the released command.

Already have an agent? [Bring its supported skills and tools into
Curie](docs/bring-your-agent.md). To build a bundle from scratch, use the
[bundle quickstart](QUICKSTART.md). The [SRE co-worker example](examples/sre-bot/README.md)
shows another use of the same platform.

## What is under the hood

- **Governed memory.** Co-workers can keep agent and channel facts under
  operator guidance. Learned engineering rules have separate proposal,
  acceptance, scope, and provenance. The exact accepted rule set is pinned to
  new work. Read [how memory works](docs/governed-memory.md) for its selection
  and pinning algorithm.
- **Policy-bound autonomy.** Work admission and publication use team and work
  type policy as well as the authority of the incoming signal. The sandbox
  does not hold the code host publication credential. Read the
  [team and work type design](docs/adr/0307-coworker-teams-and-work-types.md)
  and [execution architecture](ARCHITECTURE.md#factory-work-items-and-publication).
- **Eval-informed changes.** Run the bundle's cases against candidate models
  and versions, inspect outcomes and cost, and make an explicit configuration
  decision. Automated context optimization and model routing remain future
  work. Read the [eval guide](docs/guides/eval-informed-improvement.md).

Curie's platform is Apache 2.0 and runs in infrastructure you control. Use
[outcome measurement](docs/guides/measuring-factory-outcomes.md) to assess
accepted work, developer review effort, and estimated model spend in your own
trial. An opened pull request alone does not measure attention saved.

## Documentation and contribution

The [documentation index](docs/README.md) separates product guides, operations,
capability status, and architecture. See [CONTRIBUTING.md](CONTRIBUTING.md)
and [AGENTS.md](AGENTS.md) to work on Curie. Join the
[Curie Discord community](https://discord.gg/YZASub2d5B).

Curie is released under the [Apache License 2.0](LICENSE). See
[NOTICE](NOTICE) and [TRADEMARKS.md](TRADEMARKS.md). If Curie is useful to
you, a link back to [the project](https://github.com/curie-eng/curie) is
welcome and is not required by the license.
