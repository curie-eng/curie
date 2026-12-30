# Curie

[![CI](https://github.com/curie-eng/curie/actions/workflows/ci.yaml/badge.svg)](https://github.com/curie-eng/curie/actions/workflows/ci.yaml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![Latest release](https://img.shields.io/github/v/release/curie-eng/curie)](https://github.com/curie-eng/curie/releases)

**Curie keeps engineering work moving so developers can spend their attention
where their judgment matters.**

Configure which issues and CI failures a software development AI co-worker may
take on. Curie picks up eligible work, investigates it, makes a change, follows
CI, and brings back a pull request for review. When it needs a decision, it
asks a focused question on the issue and resumes when an authorized person
answers. It can also revise the same pull request after review feedback.

![Curie autonomy controls showing which software decisions a co-worker makes and which require a person](docs/images/autonomy-boundaries.jpg)

*Set a decision boundary for the team, then tune it for each work type.*

## Where Curie works

| Surface | Supported path |
| --- | --- |
| **Communication** | Slack channels and threads; a separately deployed Discord text adapter. |
| **Engineering work** | GitHub Issues with GitHub, GitLab Issues with GitLab, or Jira Cloud with GitHub or Bitbucket. |
| **Deployment** | Kubernetes: kind for the guided laptop trial, or an existing cluster selected by context. |

See the [supported workflows](docs/capabilities.md) for setup guides and
[planned improvements](docs/roadmap.md) for what comes next.

## See the work, set the boundaries

The console groups work around a **co-worker team**:

| View | What you control or inspect |
| --- | --- |
| **Team setup** | Connections between trackers, code hosts, triggers, work types, and assigned co-workers. |
| **Autonomy** | Choose what co-workers can do on their own and when they need you. |
| **Work and approvals** | Progress, blocked work, reviewable results, and decisions that need human input. |
| **Co-workers** | Deployed agent logic, models, memory, evals, communication, and versions. |

![Curie work types showing the objective and acceptable result for CI repair and selected issues](docs/images/work-types.jpg)

*Define the result each kind of work should produce.*

The [work type setup guide](docs/guides/co-worker-team-setup.md#configure-work-types)
shows how to define the work, connect a trigger, and set its autonomy.

Developers keep using their tracker and code host: a configured trigger admits
eligible work, Curie handles the workflow, and the team reviews and merges an
acceptable pull request or merge request. Read the
[user guide](docs/guides/factory-user-guide.md) for the issue-to-review flow.

![Curie work board showing issue 6340 in the Working column](docs/images/work-board-running.jpg)

*Follow active work from the team board.*

![GitHub issue 6340 with Curie's Details expanded and its progress through eight stages](docs/images/github-issue-progress.jpg)

*The issue itself shows what Curie is doing, with its current stage and completed steps.*

## Improve with human judgment

Human judgment guides how Curie improves from completed work and evaluations.

- **Rules from review feedback:** Review feedback may become a proposed
  repository rule. An authorized person accepts it before it affects later work;
  Curie pins accepted rules to each new work item. See [governed memory](docs/governed-memory.md).
- **Eval-informed choices:** Bundle evals let people compare behavior and
  estimated cost across versions and models, then decide what to deploy. See
  [eval-informed improvement](docs/guides/eval-informed-improvement.md).

![Evaluation cases stored with the deployed co-worker definition](docs/images/eval-cases.jpg)

*Inspect versioned evaluation cases alongside the deployed co-worker definition.*

## Try Curie

| Path | Start here |
| --- | --- |
| **Laptop:** run a full issue-to-PR trial in a local kind cluster. Allow at least 16 GiB of Docker memory. | [Laptop quickstart](docs/guides/dark-factory-quickstart.md) |
| **Remote cluster:** run the same trial against an explicit Kubernetes context. | [Cloud trial](docs/guides/cloud-trial.md) |
| **Organizational install:** configure repositories, co-workers, and operations for your team. | [Administrator guide](docs/guides/factory-admin-guide.md) |

The released CLI command is `curie factory quickstart`. Start with a small
repository and a bounded issue. The [team setup guide](docs/guides/co-worker-team-setup.md)
explains the console's connections, routing, work types, and autonomy.

## Under the hood

- **Controlled learning:** repository rules have human acceptance, provenance,
  bounded selection, and a snapshot pinned to each work item.
- **Policy-bound autonomy:** team and work type policy governs admission and
  publication; the agent sandbox does not hold the code host push credential.
- **Evidence for improvement:** evals compare candidate models and bundle
  versions. The software development bundle uses separate implementation and
  review roles with bounded verification and CI repair.

Read the [architecture](ARCHITECTURE.md), [supported workflows](docs/capabilities.md),
and [documentation index](docs/README.md) for details. To assess developer
attention saved, measure accepted work and human effort alongside model spend
using the [outcome guide](docs/guides/measuring-factory-outcomes.md). An opened
pull request alone is not a measure of time saved.

Curie is [Apache 2.0](LICENSE) and runs in infrastructure you control. You
can also [bring a supported agent](docs/bring-your-agent.md) or explore the
[SRE co-worker example](examples/sre-bot/README.md). To contribute, see
[CONTRIBUTING.md](CONTRIBUTING.md) and [repository instructions](AGENTS.md).
