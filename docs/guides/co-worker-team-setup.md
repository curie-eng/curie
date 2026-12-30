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

## Configure work types

A work type describes a kind of work; a trigger says which incoming signal
creates it. The deployed co-worker bundle supplies the instructions and tools
for the actual task. Curie seeds **Selected issue** and **CI repair** work
types for the software development workflow. You can edit them or add a type
for another supported signal.

1. In **Team setup → Scope**, add the repository and tracker to the team,
   assign a co-worker, and route the work source to that co-worker. A work type
   belongs to the team; routing chooses the co-worker that receives its source.
2. Open **Team setup → Work types** and choose **Add work type**. Give it a
   readable name and a lowercase slug, then write its objective, acceptable
   result, and admission-rule description. The slug is fixed after creation.
   The new type can be saved before it has a trigger.
3. Open **Team setup → Triggers**, edit that type, and enable the signal that
   should create its work. **Label** uses the existing issue trigger label on
   the co-worker's tracker binding; **Slack kickoff** uses the configured Slack
   entry point; **Manual API** uses explicit admissions. For **CI workflow**,
   enter the repository kind, host, path, project ID, and workflow ID already
   used by the installed code host. The [scheduled CI setup](../operations.md#scheduled-ci-failures)
   configures the CI observation that supplies this signal.
4. Set **Allow matching signals** or **Deny** and save. The admission mode and
   enabled trigger govern intake; the admission-rule text explains the intent
   to operators. In **Autonomy**, keep the team default or set an override for
   this type. **Off** stops new work of that type.
5. Select a small matching issue or CI event, then inspect its work type,
   source, and progress in **Work**.

Label, Slack kickoff, and Manual API each map to one enabled work type per
team. Separate CI workflows can map to separate types; each type has one
enabled CI workflow trigger. This lets a team distinguish a selected issue
from CI repair while preserving an unambiguous route for each signal. The
objective, acceptable result, admission-rule text, and question-policy text
are stored descriptions; intake enforces the trigger, admission mode, and
effective autonomy. See the [work type design](../adr/0307-coworker-teams-and-work-types.md)
for the runtime contract and the [roadmap](../roadmap.md#1-keep-engineering-work-moving)
for further trigger and policy work.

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
