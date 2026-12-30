# Software development AI co-worker administrator guide

Install a software development AI co-worker, connect it to a co-worker team,
prepare its repository runner, and improve it from observed outcomes.
Start with the [team setup guide](co-worker-team-setup.md) for the console's
connections, routing, work types, autonomy, and co-worker assignment.
Developers then use the [user guide](factory-user-guide.md).

```mermaid
flowchart LR
    A["Install and bind"] --> B["Run trial issue"]
    B --> C["Review outcomes"]
    C --> D{"Environment gap?"}
    D -- Yes --> E["Repair and verify"]
    E --> B
    D -- No --> F["Keep observing"]
    F --> C
```

<a id="set-up-the-factory"></a>

## Set up the co-worker

Choose a [supported issue tracker and code host](dark-factory-quickstart.md#choose-your-tracker-and-code-host).
For a laptop trial, follow the [local quickstart](dark-factory-quickstart.md).
It creates an isolated kind cluster and needs at least 16 GiB of Docker memory.

For an organizational install, choose the repository and an **existing**
Kubernetes context. Complete the quickstart's [CLI installation and model-key
steps](dark-factory-quickstart.md#install-curie), then keep your normal
kubeconfig. Check the context before installing:

```bash
kubectl config get-contexts
read -r -p "Curie Kubernetes context: " CURIE_CONTEXT
kubectl --context "$CURIE_CONTEXT" cluster-info
read -r -p "Code repository path: " CURIE_REPO
CURIE_NAMESPACE=curie
CURIE_RELEASE=curie
```

Use your existing namespace and release names if Curie is already installed.
Follow the matching provider commands in the [quickstart](dark-factory-quickstart.md#start-the-factory),
but skip its isolated kubeconfig and kind-name block. Replace `--kind-name`
with `--context "$CURIE_CONTEXT"` on the first pass, keep `--context` on
later passes, and add
`--namespace "$CURIE_NAMESPACE" --release "$CURIE_RELEASE"` to every pass.
The [existing-cluster example](factory-quickstart-reference.md#choose-the-target-and-run-the-command)
shows both GitHub App passes. Jira Cloud also needs its own account and token;
GitLab needs a project token. The provider sections give their exact flags.

Confirm the setup names the intended context, repository, label, and runner:

```bash
curie cluster status --context "$CURIE_CONTEXT" \
  --namespace "$CURIE_NAMESPACE" --release "$CURIE_RELEASE"
```

Run one small issue with an authorized labeler. Read its final status and linked
PR or merge request before onboarding more repositories.

To let people answer and steer the co-worker from Slack, set up
[account linking](../operations.md#account-linking-in-service-mode). Each person
then links their own Slack and GitHub accounts once.

Use [operations](../operations.md) and the
[co-worker bundle reference](../../examples/dark-factory/README.md#deploy-it-as-the-factory-agent)
for production settings.

## Prepare a repository runner

Install the local skills in the repository checkout:

```bash
curie factory skills install --agent codex
```

Replace `codex` with `claude-code`, `copilot`, `gemini`, or `cursor`
for your client. If `skills` is unrecognized, use the
[source checkout instructions](factory-preparation.md#install-from-a-source-checkout).
Then ask for a proposal:

```text
Review the runner environment for <repository binding> and propose
any changes needed for this co-worker's work.
```

This should select the installed `factory-environment-setup` skill. It
compares repository checks and recent work with the runner image.
Review its tool versions, checks, access needs, and rollback digest. Approve
a concrete change, then verify the new digest and run checks in a sandbox
claim. Restore the old binding if checks fail. See
[runner setup details](factory-environments.md#review-the-setup-proposal).

## Improve it from outcomes

```bash
curie cluster work-items --agent dark-factory
```

```text
Review failed work for <co-worker> over the last 30 days and
propose repairs.
```

This should select the installed `factory-environment-maintenance` skill.
Review grouped failures and a proposed repair. Image tools belong in the
runner; network, credentials, CI, capacity, and instructions have other
owners. Compare outcomes in a later window. The maintenance skill neither
changes bindings nor retries old issues. See [maintenance details](factory-environments.md#review-failures-over-time)
and [outcome measurement](measuring-factory-outcomes.md).

<a id="let-the-factory-propose-rules-and-accept-them"></a>

## Let the co-worker propose rules, and accept them

The co-worker can propose a one-line rule for the repository, such as a
convention reviewers corrected. A proposal exists when proposals are enabled
and a review-driven revision of its open pull request offers a rule. Proposals
are off by default. Turn them on for the co-worker:

```bash
curie cluster overrides dark-factory --memory-rule-proposals on \
  --context "$CURIE_CONTEXT" --namespace "$CURIE_NAMESPACE" \
  --release "$CURIE_RELEASE"
```

The setting takes effect for the next request. While a pull request is open,
a reviewer's reusable feedback starts a revision, and that revision may
propose one rule. The rule stays hidden as a candidate until the pull request
is merged; closing the pull request discards it. A proposed rule does nothing
until a person accepts it: sign in to the console, select the co-worker, and
open its **Memory** tab. Choose the repository, and under **Learned rules** open
**Proposed** and accept or dismiss the rule. Later you can remove an accepted
rule. The person needs a console login linked to a
GitHub account with write access to that repository; the platform
administrator creates that link (see
[learned rules](../operations.md#learned-rules)). Each repository holds at most
16 accepted rules. An accepted rule applies from the next ticket Curie admits
for this co-worker; a request already running keeps the rules it started with.
Removing a rule stops it applying to later tickets. A rule cannot add tools, credentials
or budget, change acceptance criteria, or skip review and publication gates.

For approvals, models, budgets, and stop controls, use the
[co-worker administrator guide](../administering-co-workers.md).
