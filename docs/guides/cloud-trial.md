# Try a software development AI co-worker on a remote cluster

Use this path when a laptop cannot host the current kind trial or when you
want to inspect Curie on a cloud machine. The supported quickstart installs
Curie into an explicitly selected Kubernetes context. A cloud VM by itself,
without Kubernetes, is not a separate supported software development
quickstart today.

## Prepare the environment

Choose a Kubernetes cluster that you administer, whether on cloud VMs or a
managed service. Install `kubectl`, Helm, and the released Curie CLI on the
machine from which you will run setup. Supply a reachable model provider and
one [supported tracker and code host pairing](../capabilities.md#workspaces-and-integrations).
Use a small trial repository and a dedicated namespace and release.

Read the [quickstart prerequisites](dark-factory-quickstart.md#what-you-need)
and the [existing or remote cluster procedure](factory-quickstart-reference.md#choose-the-target-and-run-the-command).
The reference shows how to select a context explicitly for every quickstart
pass. Confirm that context, namespace, and release before allowing the install.

## Run and inspect the trial

Follow the provider-specific commands in the
[software development quickstart](dark-factory-quickstart.md#start-the-factory),
using the remote context procedure above instead of its isolated kind setup.
The [administrator guide](factory-admin-guide.md#set-up-the-factory) shows the
same path for an existing cluster and explains how to inspect the installation.

Select one bounded issue, follow its status comment and the **Work** view,
then review the linked pull request or merge request. Use the
[co-worker team setup guide](co-worker-team-setup.md) to inspect connections,
routing, work types, autonomy, and the assigned co-worker. Follow
[trial cleanup](factory-quickstart-reference.md#clean-up) when finished. For a
lasting organizational deployment, use [operations](../operations.md) to plan
credentials, egress, capacity, backups, upgrades, and recovery.
