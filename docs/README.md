# Curie documentation

Curie helps engineering teams give developers more attention for work that
needs their judgment. Configure a team of AI co-workers around the work they
may take on, the systems they use, and the decisions people retain. Start with
the [software development workflow](software-factory.md) or check
[capabilities and release status](capabilities.md) for supported integrations.

## Try a software development co-worker

| Where | Guide | First result |
| --- | --- | --- |
| Laptop | [Laptop quickstart](guides/dark-factory-quickstart.md) | A small issue becomes a reviewable pull request or merge request on a local kind installation. |
| Cloud machine with a remote Kubernetes context | [Cloud trial](guides/cloud-trial.md) | The same workflow runs on an explicitly selected remote cluster. |
| Organizational Kubernetes installation | [Administrator guide](guides/factory-admin-guide.md) | An installed co-worker handles work from a configured repository. |

The laptop quickstart needs at least 16 GiB of Docker memory. The released
command still uses `curie factory quickstart`. A standalone cloud VM without
Kubernetes does not currently have a separate supported quickstart.

## Configure and use the product

- [Co-worker team setup](guides/co-worker-team-setup.md): connections, routing,
  triggers, work types, autonomy, assigned co-workers, and the first work item.
- [Software development workflow](software-factory.md): what happens from
  issue selection through review, CI, and outcome.
- [User guide](guides/factory-user-guide.md): prepare an issue, follow work,
  answer questions, and review the resulting change.
- [Review and revision](guides/factory-pr-review.md): inspect a change and
  send feedback.
- [Eval-informed improvement](guides/eval-informed-improvement.md): compare
  bundle versions and models, make a human decision, and inspect the result.
- [Outcome measurement](guides/measuring-factory-outcomes.md): count accepted
  work, estimated spend, and human review effort in a trial.

## Set up and administer

- [Software development administrator guide](guides/factory-admin-guide.md):
  install the workflow, prepare the runner, and manage learned rules.
- [Setup reference](guides/factory-quickstart-reference.md): provider flags,
  remote context selection, recovery, and cleanup.
- [Repository environments](guides/factory-environments.md): review and
  maintain the runner image for a repository.
- [Co-worker administration](administering-co-workers.md): credentials,
  approvals, models, budgets, memory, and stop controls.
- [Operations](operations.md): installation, backing services, egress,
  upgrades, and recovery.
- [Approvals](approvals.md), [memory](interfaces/memory/INTERFACE.md),
  and [thinking and model costs](thinking.md): detailed control references.
- [How memory works](governed-memory.md): fact scopes and the learned rule
  selection, acceptance, and pinning algorithm.
- [Personal Claude subscription](guides/personal-subscription.md): use an
  eligible personal plan for work on a Kubernetes installation.

## Build another co-worker

- [Bundle quickstart](../QUICKSTART.md): create and test a minimal bundle.
- [Bring your agent](bring-your-agent.md): reuse supported skills and tools.
- [Co-worker platform](co-workers.md): collaboration, memory, and approvals.
- [SRE example](../examples/sre-bot/README.md): investigate Kubernetes
  workloads with configured approvals.
- [First Slack agent](your-first-slack-agent.md), [behavior packs](behavior-packs.md),
  [local models](local-model.md), and [bundle format](../packages/plugin-format/README.md).
- [Repository toolchain](guides/repository-toolchain-in-the-managed-sandbox.md)
  and [reversible connectors](writing-a-reversible-connector.md).

## Technical reference

- [Capabilities and release status](capabilities.md): supported paths and
  their limits.
- [Platform boundaries](platform-capabilities.md) and
  [technical evaluation](evaluating-curie.md): system behavior and evidence.
- [Architecture](../ARCHITECTURE.md), [interface catalog](interfaces.md),
  [diagrams](diagrams/), and [ADRs](adr/): implementation and decisions.
- [CLI reference](../cli/README.md) and [agent verification contract](agents.md):
  exact commands and checks.
- [Ticket preparation](guides/factory-preparation.md) and
  [specification contract](guides/factory-specification.md): prepare bounded
  work for the software development co-worker.
- [Provider setup](guides/factory-gitlab-quickstart.md) for GitLab and
  [Jira with GitHub](guides/factory-jira-github-quickstart.md). The
  [Linear guide](guides/factory-linear-github-quickstart.md) describes an
  unreleased path; check its status before use.

## Contribute to Curie

Use [contributor onboarding](onboarding.md), [CONTRIBUTING.md](../CONTRIBUTING.md),
and [repository rules](../AGENTS.md). See the [architecture vision](architecture-vision.md),
[project vision](vision.md), and [pillars](pillars.md) for contributor context.
The [release verification guide](release-verification.md) explains published
CLI checksums, signatures, provenance, and SBOMs. Forward-looking work lives
in [GitHub issues](https://github.com/curie-eng/curie/issues).
