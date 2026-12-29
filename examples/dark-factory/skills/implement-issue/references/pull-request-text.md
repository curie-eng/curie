# Pull request text

This file defines the body of every factory pull request and each later
revision. Section 9 of `SKILL.md` points here.

## The visible top

Every pull request starts with five short parts in this order. Each part starts
with its name in bold, not as a heading.

1. `**Background.**` One or two sentences: what the product is and what this
   part of it does.
2. `**The problem.**` A small story: one made-up person, what they try to do,
   and what goes wrong.
3. `**The fix.**` One or two sentences on what changed.
4. `**Before and after.**` What that same person sees before and after. When
   screenshots were taken, say that they are in a comment on the pull request.
   When nobody can see a difference, say so in one sentence.
5. `**Before you merge.**` First the risk: `Risk: low.`, `Risk: medium.` or
   `Risk: high.`, with the reason in everyday words. Then say what was not
   tested, and any new behavior that could surprise a user.

## Writing rules for the top

Write for someone on their first day who has never seen the product. Use short
sentences. Explain a product word the first time or do not use it. Do not use
file names, commands, code words or ticket numbers. Keep the text before the
closing reference to at most 170 words. The person may be made up. Facts,
results and numbers may not: state only what the ticket, the diff or a check
shows.

## Risk

Take the grade from the `RISK:` line of the approving diff review. Do not
change it. Write it in the visible top as `Risk: low.`, `Risk: medium.` or
`Risk: high.`, with the reason in everyday words. Without that line, write
`Risk: not graded.` in the top. Keep the reviewer's exact `RISK:` line under
`## Merge risk` in the closed section, or `Not graded.` when there is no line.

## Closing reference

On GitHub, put `Closes #<number>` on its own visible line after the top. For
GitLab and Jira Cloud the platform adds the ticket reference.

## Closed technical section

The closed section comes last in the body. Use exactly this shape: a line
`<details>`, a line `<summary>Technical details</summary>`, a blank line, the
content, a blank line, then `</details>`.

It holds these `##` sections in this order:

1. `## Acceptance criteria`: the acceptance checklist that maps each criterion
   to its evidence.
2. `## Decisions`: the section defined in "Decision record" in `SKILL.md`.
3. `## Reviews`: the plan review verdict and each finding's resolution, then
   each completed diff review round's verdict and the resolution of its
   findings. Include reviewer `NOTES:` you did not address, and anything else
   you did not verify or deliberately declined.
4. `## Merge risk`: the approving diff review's exact `RISK:` line, or
   `Not graded.` when it has no `RISK:` line.
5. `## Checks`: each command you ran, with its exit status and result, and the
   verification table with every delegated or blocked check, its cause and the
   evidence the verification contract requires. The evidence must match the
   acceptance criteria.

Nothing that the body holds today is dropped. The short summary of the change
becomes the visible top, the closing reference stays visible, and the decision
record, acceptance checklist, checks, verification table, reviews and merge
risk all move into the closed sections above.

`## Decisions` must not be the first section inside the closed section.
`fold_decisions_section` in `apps/api/src/curie_api/factory_decisions_section.py`
renames the summary line of a `<details>` that starts right above `## Decisions`.
With `## Acceptance criteria` first, that fold works correctly. Do not change
that function, the Decisions grammar or the publish hook.

## Repository rules

The repository's own rules still win. Sections and lines that a repository pull
request template or checks need go into the closed section, each on its own
line with exact wording, for example `Fix pin: <selector>`. When the repository
says something must be visible, it stays visible.

## Later rounds

A CI repair or a revision keeps this format and updates the visible top when
the behavior, the risk or the untested parts changed.

## Full example

Copy the shape of this example, using its layout with synthetic content.

```markdown
**Background.** A small team uses a shared task board to track support requests. The board groups requests into columns by hand.

**The problem.** Mia runs the team. Every morning she moves each new request into the right column by hand, and a request that waits too long can be missed.

**The fix.** New requests now move into a waiting column by themselves, and the board shows how long each one has waited.

**Before and after.** Before, a new request sat at the top of the list until someone noticed it. After, it appears in the waiting column with a timer beside it.

**Before you merge.** Risk: low. The change only adds a new column and a timer; existing requests are not moved or deleted. The timer was not tested with more than a few hundred requests. A request can stay in the waiting column longer than a person expects if nobody opens the board.

Closes #123

<details>
<summary>Technical details</summary>

## Acceptance criteria

1. New requests start in the waiting column with a timer. Checked by `uv run pytest -q examples/tests/test_board_waiting.py`.
2. Existing requests keep their column and order. Checked by the same command.

## Decisions

1. Keep the timer in the board view. Rejected: a separate report, because people already look at the board. (plan) Evidence: the plan review saw the board layout.
2. Store the waiting start time on the request. Rejected: compute it from the newest event, because a request can be moved by hand. (diff review) Evidence: the board test moves a request twice.

## Reviews

Plan review: APPROVE.
Diff review round 1: APPROVE.
Notes not addressed: none.

## Merge risk

RISK: low - the change adds a column and a timer without moving or deleting existing requests.

## Checks

- `uv run pytest -q examples/tests/test_board_waiting.py` - exit 0, 2 passed.
- `uv run ruff check examples/board` - exit 0, no findings.

| Criterion | Check | Location | Evidence | Delegation |
| --- | --- | --- | --- | --- |
| AC1 | `uv run pytest -q examples/tests/test_board_waiting.py` | sandbox | exit 0, 2 passed | none |
| AC2 | `uv run pytest -q examples/tests/test_board_waiting.py` | sandbox | exit 0, 2 passed | none |

</details>
```
