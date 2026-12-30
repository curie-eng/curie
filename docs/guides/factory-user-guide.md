# Use a software development AI co-worker

Select a bounded issue for a software development AI co-worker. Curie implements
it and returns a pull request or merge request. You verify the result and
decide whether to merge it. Configure the team first with the
[team setup guide](co-worker-team-setup.md).

```mermaid
flowchart LR
    A["Prepare issue"] --> B["Review and publish"]
    B --> C["Add factory label"]
    C --> D["Factory runs"]
    D --> E["Review change"]
    E --> F{"Ready?"}
    F -- Yes --> G["Merge"]
    F -- Changes needed --> H["Send feedback"]
    H --> D
```

Start with a [configured factory](factory-admin-guide.md), a repository
checkout, permission to select an issue, and access to review the resulting
change. The same flow applies to each [supported pairing](../capabilities.md#workspaces-and-integrations).

## Try a small issue

1. **Install the local skills** from your repository checkout:

   ```bash
   curie factory skills install --agent codex
   ```

   Replace `codex` with `claude-code`, `copilot`, `gemini`, or `cursor`
   for your client. If `skills` is unrecognized, use the
   [source checkout instructions](factory-preparation.md#install-from-a-source-checkout).
   Installation does not deploy the factory.

2. **Prepare the issue** in your coding agent:

   ```text
   Prepare this change for the software development AI co-worker: add greeting.md with exactly
   "# Hello, factory" and a final newline. Include this verification command:
   `printf '# Hello, factory\n' | cmp - greeting.md`
   ```

   This should select the installed `prepare-factory-ticket` skill. Review
   the full issue. For existing work, provide the issue URL.
   See [ticket preparation](factory-preparation.md).

3. **Start the factory.** Choose **publish and start the factory** after
   approving the issue. Confirm the repository and configured trigger label;
   `curie-factory` is the usual default. If your agent cannot publish, post
   the approved issue and add the label yourself. A label means selected for
   intake. The factory's status comment confirms admission.

4. **Answer the factory's questions.** If the ticket gains the
   `curie-factory:questions` label and a numbered list of questions, answer
   them in a plain comment on the same ticket. No mention and no relabel is
   needed, and the label stays. The factory reads the whole thread and starts
   again; it asks at most three rounds. Only someone who could have started the
   ticket can answer, and an edited comment never counts.

5. **Watch the issue.** State labels and the factory's status comment show
   progress. Follow its link to the pull request or merge request. Read the
   final `Status:` line after CI; an open change alone is not completion.

6. **Verify the change.** Open its link and ask your coding agent:

   ```text
   Walk me through this pull request or merge request and help me test it
   locally: <change-url>
   ```

   This should select the installed `review-pr` skill when your client supports
   it. Compare the diff with the issue, inspect CI, and run local checks. For
   the example, run the `cmp` command in the change checkout. See
   [guided PR review](factory-pr-review.md).

7. **Finish or revise.** Approve the feedback your coding agent proposes.
   To request a factory revision on GitHub, post it as a plain comment or as a
   submitted Comment or Request changes review on the pull request; no mention
   is needed, and an approving review starts none. On GitLab and
   Bitbucket, mention the factory identity as that provider requires.
   Review the new change head. When satisfied, explicitly ask your agent to
   merge or use your team's merge process. Curie does not merge its own change.

To cancel, remove the label or close the issue. Inspect existing work before
adding the label again. See [retry rules](../software-factory.md#delegate-inspect-and-refine).
