# Set up a co-worker team

A co-worker team is the product home for the people, AI co-workers, work types,
and controls involved in a body of work. It is distinct from an IdP team, which
Curie uses to decide who may invoke agents or approve actions. Start with a
[supported tracker and code host pairing](../capabilities.md#workspaces-and-integrations)
and the [software development workflow](../software-factory.md).

## Connect the systems

Install the tracker and code host credentials through the supported
[quickstart](dark-factory-quickstart.md) or
[administrator path](factory-admin-guide.md#set-up-the-factory). A connection
holds an external service or app identity. The team's routing determines which
tracker and code host combination delivers work to which co-worker. Keep the
bot app identity in Connections; use Team setup for the work route.

For a first trial, choose one repository, a small issue, and a supported
pairing. Confirm the installed app or token has only the permissions the
integration requires. Provider setup, token rotation, and recovery remain in
the [setup reference](factory-quickstart-reference.md).

## Define the team's work

In **Team setup**, inspect the team's scope, routing, triggers, and work types.
A trigger describes how an external signal becomes eligible work. A work type
names the objective and the admission and autonomy policy for work matching
that trigger. Configure which co-worker handles it. The current runtime uses
the work type's admission mode and effective autonomy. Its stored objective,
acceptable result, and question policy are useful setup descriptions, but
the runner does not yet consume all of them as executable instructions. See
the [team and work type design](../adr/0307-coworker-teams-and-work-types.md)
for the exact enforcement boundary.

The default software development workflow admits selected issues and handles
review feedback and bounded CI repair. Additional work types can describe
other categories of work. Check the [capability reference](../capabilities.md)
before treating a configured category as a supported automated workflow.

## Set autonomy and assign co-workers

Use **Autonomy** to choose how much work may proceed and where a person makes a
decision. An effective autonomy level of **Off** prevents new admission for
that work type. Publication still follows its own approval policy; the
[administrator guide](../administering-co-workers.md#separate-approval-authority-tool-policy-and-service-permissions)
explains the distinct tool, approval, and external service permissions.

In **Co-workers**, assign the agent that will perform the work. Its detail
view holds agent logic and the deployed bundle, models, evals, memory,
communication settings, and versions. Team routing and work policy belong at
the team level; a co-worker's bundle and memory belong to that co-worker.

## Inspect a first work item

Select one small issue using the configured trigger. Watch it in **Work** and
on its source tracker. Use **Approvals** for decisions that require a person.
Review the resulting pull request or merge request, its checks, and its final
status. A published change is ready for review, not automatically accepted or
merged. The [user guide](factory-user-guide.md) walks through a trial issue,
feedback, and revision. The [outcome guide](measuring-factory-outcomes.md)
explains how to count accepted work and human effort.
