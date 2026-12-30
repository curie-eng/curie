# Supported Curie workflows

Curie runs AI co-workers in infrastructure you control. Start with the
[software development AI co-worker](software-factory.md),
[bring a supported agent bundle](bring-your-agent.md), or
[configure a co-worker team](guides/co-worker-team-setup.md).
The [work type guide](guides/co-worker-team-setup.md#configure-work-types)
shows how a team maps incoming signals to its co-workers.

<a id="reading-the-status"></a>

This page lists documented paths. The linked guides describe the setup for each
one; [release notes](https://github.com/curie-eng/curie/releases) identify what
ships in a particular version.

## Workspaces and integrations

| Surface | What Curie does | Start here |
| --- | --- | --- |
| Slack | Receives mentions and replies in configured channels and threads. | [First Slack agent](your-first-slack-agent.md) |
| GitHub Issues and GitHub | Takes a selected issue through implementation, review, CI, and a pull request. | [Laptop quickstart](guides/dark-factory-quickstart.md) |
| GitLab Issues and GitLab | Takes a selected issue through the same workflow and opens a merge request. | [GitLab guide](guides/factory-gitlab-quickstart.md) |
| Jira Cloud and GitHub | Reads and updates the Jira issue, then proposes the change on GitHub. | [Jira Cloud guide](guides/factory-jira-github-quickstart.md) |
| Linear (unreleased) | Takes a selected issue through the same workflow on GitHub. Only the GitHub pairing is exercised end to end, start authority is an allowlist of Linear user ids, and live qualification against a real Linear workspace is pending. | [Linear and GitHub walkthrough](guides/factory-linear-github-quickstart.md) |
| Jira Cloud and Bitbucket | Reads and updates the Jira issue, then proposes the change on Bitbucket. | [Bitbucket setup](guides/factory-quickstart-reference.md#run-quickstart-for-bitbucket) |
| Discord | Receives text mentions and replies through its separately deployed adapter. | [Discord adapter](../adapters/discord/README.md) |

## Existing agents and models

Curie can package supported instructions, skills, and MCP tools in a versioned
bundle. The [bring-your-agent guide](bring-your-agent.md) and
[bundle format](../packages/plugin-format/README.md) show the supported shape.
The current harness can use Anthropic, OpenRouter, compatible provider endpoints,
and opt-in local Ollama. See [model configuration](administering-co-workers.md#configure-model-roles-and-bounded-runs)
and [local models](local-model.md).

## Memory, approvals, and cost controls

Co-workers can use [scoped agent and channel memory](interfaces/memory/INTERFACE.md),
[human approval routes](approvals.md), and versioned bundles with rollback.
Software development runs record usage and estimated model cost; the
[outcome guide](guides/measuring-factory-outcomes.md) shows how to assess
accepted work alongside human review effort.

## Deployment ownership

Deploy the workflow to an operator-owned [Kubernetes cluster](operations.md).
The guided laptop issue-to-pull-request trial creates
[kind](guides/dark-factory-quickstart.md); an existing cluster can be selected
with an explicit Kubernetes context. Curie runs its platform and backing stores
in your infrastructure; configured model providers and external work services
remain connected services.

For planned improvements, see the [roadmap](roadmap.md). For component and
runtime details, see the [architecture](../ARCHITECTURE.md).
