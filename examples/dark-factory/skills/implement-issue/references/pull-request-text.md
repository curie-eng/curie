# How to write the pull request text

Adapted from Sentry's `pr-writer` skill (https://github.com/getsentry/skills, Apache-2.0), with a plain summary, pictures and a plain list of tests added. Write it as a cover note for the person who must approve. They have not read the code and should not need to. It is not a changelog, a log of checks or a list of files.

## Order

1. **Title.** What is different for a person now. When the repository has title rules, those win.
2. `## In short`, at most 110 words, for someone on their first day who has never seen the product:
   - One sentence: what the product is and what this part of it does.
   - `Example:` and one made-up person: what they try to do and what went wrong. The person is made up. What the product does is not.
   - What is different now, and the one thing the approver must know.
   Use everyday words. No code words, file names or ticket numbers. Explain a product word the first time.
3. `## Decided without asking`, only when the ticket left a choice open that you settled yourself ("Decide or ask" in `SKILL.md`). One line for each choice whose result a person can notice, the most important first: the choice in bold, then the reason in everyday words. Under the lines, one sentence says that a comment on the pull request changes any of them. A purely technical choice stays in the Decisions section alone.
4. `## What changed`. The changed behavior and its effect first, then the reason. Say what stays the same when a reader could expect it to change.
5. `## How it was built`, for an engineer who wants to understand the change without opening the code. Use real part names (route, function, table, file) and explain each one in a few words. Start with the kind of change in bold, for example **Bug fix.**, **New feature.**, **Part of a feature.**, **Security fix.**, **Speed.**, **Cleanup.**, **Tests only.** or **Documentation.** Then say in one or two sentences what was added, changed and not touched.
   - Small change (one or two parts): two or three sentences on what caused the problem and how the code solves it now.
   - Bigger change (three or more parts; tests are not a part): the pictures, then a table `Part | Role | Change` with at most 6 rows. Then, when the record supports it, one line each: why this design, its cost, and what to check in review.
   - When a stored table, an API or a setting changed: a table `Name | Before | After | Who is affected`.
   End `How it was built` with a bold line `See it in the code` and a list of 1 to 8 references. Each says in plain words what the code does, and points to the few lines that do it: `[The reminder is sent only once](code:src/reminders.py#L40-L52)`. The platform turns them into links.

   - Cover every box or claim that a reviewer would want to confirm, in the order of the text or the picture. Add `(not changed)` when the lines were there before.
   - Write them after the last code change. Take the line numbers from the finished files, not from the diff, and open every reference once to see that those lines do what the words say.
   - Use only this form. Never write a full link to code yourself: the commit does not exist yet.
   - When you rewrite the text later, write all references again. Do not copy old links.
6. `## What was tested`. A table `What we tried | What should happen | Result` with at most 8 rows, the most important first. One row for each behavior, not for each command. No code words, commands or test names.
   - The result is `Passed`, `Failed` or `Not run`. Use `Passed` only when a check of exactly this ran on this code and passed. A check left to CI is `Not run`, with a few words of reason.
   - Under the table, one line that starts with `Real use:` and says if anyone tried it on a real, running system. Automatic tests with stand-ins are not real use.
7. `## What it looks like now`, only when a screen or a message that people see changed. For a screen, say which before and after screenshots the platform posts in a comment on the pull request. When one is missing, say so with the reason. For a message, quote the old and the new words. Never draw an imitation of the screen as proof.
8. `## Before you merge`:
   - `Risk: low.`, `Risk: medium.` or `Risk: high.` with the reason. Without a grade, `Risk: not graded.`
   - What was not checked. Do not repeat the table of tests.
   - What changes for someone who relied on the old behavior.
   - When the change does not apply.
   - Follow-up work that closing the ticket would hide.
   Leave out a line only when there is nothing to say.
9. The closing reference on its own line.
10. The closed `Technical details` section with the full record.

Parts 2 to 8 stay visible. Together they have at most 400 words for a small change and 700 for a bigger one. Words inside a diagram do not count. An important fact is never only in the closed section.

## Pictures

The kind of change decides the pictures. A change of two kinds gets both.

| Kind of change | Picture |
|---|---|
| Screen | Real screenshots, before and after |
| Small bug fix | Usually none |
| New feature across several parts | Architecture, and one request step by step |
| Logic, rule or query | How the logic works |
| Stored data | The tables, before and after |
| Security or access | Who can reach what, before and after |
| Speed | A small chart of measured numbers. No measurement, no chart |
| Documentation, tests, cleanup | None |

Draw everything except screenshots as a `mermaid` code block in `## How it was built`:

- Architecture: `flowchart TD`, one `subgraph` for each layer, at most 9 boxes. Mark each box `NEW:`, `CHANGED:` or `(exists)`.
- One request, step by step: `sequenceDiagram`, at most 5 actors and 10 arrows. Say what is sent, and show the most important failure with `alt`.
- How the logic works: `flowchart TD`, at most 8 boxes, with the special cases.
- Who can reach what: two `flowchart TD` blocks, first before, then now, at most 6 boxes each: who asks, the check, and what they get.
- Stored data: two small `erDiagram` blocks, or one table when only a column changed.

Every box, arrow and label must be true in the code. Leave out a picture that you cannot prove, and say so.

## Last check

Write `In short` last. Then read every sentence, table cell, box and arrow again:

1. Find where it comes from: the diff, the code, a test result or the ticket. Correct or delete what has no source.
2. The ticket is the plan, not proof of what was built. For a claim about behavior, follow the code from the first check to the end, in the real order.
3. A cause that nobody traced is written as likely, in the title too.
4. Do not say more than the source. "Fixes this case" is not "fixes all cases". Name the exceptions. What was planned did not happen yet, and a pending check has not passed.
5. When two parts disagree, find out which one is wrong and correct it.

## Draft for the diff reviewer

Before each diff review, write the draft title and parts 2 to 8, with their
`mermaid` blocks, and put them in the diff reviewer's prompt. Leave out what
does not exist yet: the risk grade and the result of the `after` screenshots.

The reviewer compares the draft with the code and reports each problem as a
`NOTES:` line that starts with `TEXT:`. Correct every one before you publish,
and remove a picture that you can't correct. The text is not part of the
change, so correcting it keeps the approval valid.

## Risk

Take the grade from the `RISK:` line of the approving diff review and never
change it. Write the reason in everyday words in `## Before you merge`, and keep
the reviewer's exact line under `## Merge risk`.

## Technical details

The closed section comes last. Use exactly this shape: a line `<details>`, a
line `<summary>Technical details</summary>`, a blank line, the content, a blank
line, and `</details>`. It holds these sections in this order:

1. `## Acceptance criteria`: a checklist that maps each criterion to its
   evidence.
2. `## Decisions`: the section that "Decision record" in `SKILL.md` defines.
   Never put it first. The platform renames the summary line right above it, and
   the whole closed section would then have the wrong name.
3. `## Reviews`: the plan review verdict and each finding's resolution, then
   each completed diff review round's verdict and the resolution of its
   findings. Add the reviewer `NOTES:` you did not address, and anything else you
   did not verify or deliberately declined.
4. `## Merge risk`: the exact `RISK:` line of the approving diff review, or
   `Not graded.`
5. `## Checks`: the commands you ran with their results, then the verification
   table with every delegated or blocked check, its cause and the evidence the
   verification contract requires.

## The repository's own rules

They win. A line that the repository's pull request template or checks need goes
into the closed section, once, with the exact wording. A script reads it, so it
is plain text that starts at the beginning of its own line, with a blank line
before and after. No list marker, no backticks, no bold, no quote mark and no
code block around it, also when the lines next to it are a list. Between two
other parts of the body it looks like this:

```text
- `uv run pytest -q api/tests/test_export.py`: exit 0, 4 passed.

Fix pin: apps/api/tests/test_export.py::test_export_limit

| Criterion | Check | Location | Evidence | Delegation |
```

Check this line before you publish, and don't count on a CI repair to correct
it. What the repository wants visible stays visible. The title still ends with
the issue reference.

Do not link to the diff: the pull request has no number yet when you write the
text. Use the references under `See it in the code`.

## Later rounds

A CI repair or a revision keeps this format. The visible part always describes
everything built so far, not only the last commit. Update the pictures too when
the code behind them changed.

When the pull request already exists and you publish new code, add `## This commit` as the last section inside the closed section, after `## Checks`. Write one paragraph of 1 to 3 sentences, at most 60 words, in everyday words:

- What is different now, compared with the commit before it. Not what the whole pull request does.
- Why: a reviewer asked for it, a check failed, or something else you can name.
- If it changes only tests or documents, say so.

Compare the finished files with the last commit of the pull request, new files included, and check every sentence against that difference. Do not write it from memory. Use no code words, lists, links or headings. The platform posts it as a comment on the pull request. Leave this section out of the first pull request.

## Full example

Everything in it is made up. Copy the layout, not the content. The
`Release note:` line stands for a line that this repository's checks need. Its
title is `Download the open questions as one file (#123)`.

````markdown
## In short

Deskline is a website where a small team answers questions from its customers. One page lists every open question.

Example: Mia leads the team and wants to plan the week in a spreadsheet. She had to copy each question by hand, and she missed two.

Now a **Download** button on that page gives her the whole list as one file. The one thing to know: the file contains customers' email addresses, and everyone on the team can download it.

## Decided without asking

- **A file holds at most 10,000 questions.** The ticket names no limit, and a longer list could slow the page down for everyone.

Please comment on this pull request to change it.

## What changed

- A team member can download the open questions as a spreadsheet file. The file has the same questions and the same order as the page.
- Someone who is not on the team gets an error and no file.
- A file holds at most 10,000 questions. For a longer list, the page asks the person to filter it first.

The page itself, its filters and its order stay the same.

## How it was built

**New feature.** It adds a button, one address on the server and one function that writes the file. The existing search is used again and did not change.

```mermaid
flowchart TD
  subgraph Browser
    A["NEW: DownloadButton"]
  end
  subgraph Server
    B["NEW: GET /questions/export"]
    C["is_team_member (exists)"]
    D["find_questions (exists)"]
    E["NEW: write_csv"]
  end
  subgraph Database
    F["questions table (exists)"]
  end
  A -->|"current filters"| B
  B -->|"who is asking?"| C
  B -->|"same filters as the page"| D
  D --> F
  B -->|"rows"| E
```

One download, step by step:

```mermaid
sequenceDiagram
  actor M as Team member
  participant P as DownloadButton
  participant R as GET /questions/export
  participant S as find_questions
  participant W as write_csv
  M->>P: clicks Download
  P->>R: sends the current filters
  alt not on the team
    R-->>P: error 403, no file
  else on the team
    R->>S: asks for the open questions
    S-->>R: returns the rows
    R->>W: passes the rows
    W-->>R: returns the file
    R-->>P: sends questions.csv
  end
```

| Part | Role | Change |
|---|---|---|
| `DownloadButton` in `web/src/DownloadButton.tsx` | The button on the page | New. Sends the filters the person already set |
| `GET /questions/export` in `api/routes/questions.py` | The address the button calls | New. Checks the person first, then reads the list |
| `write_csv` in `api/export.py` | Writes the file | New. Puts a quote mark before text that a spreadsheet would run as a formula |

Why this design: using the same search as the page keeps the file and the page the same.
Its cost: the server holds the whole file in memory, so there is a limit of 10,000 questions.
What to check in review: whether everyone on the team may have the email addresses.

| Name | Before | After | Who is affected |
|---|---|---|---|
| `GET /questions/export` | Did not exist | Returns the filtered list as a file | Team members |

**See it in the code**

- [The button sends the filters the person already set](code:web/src/DownloadButton.tsx#L12-L20)
- [The export address checks the person before reading the list](code:api/routes/questions.py#L30-L42)
- [The file writer marks text that a spreadsheet would run as a formula](code:api/export.py#L18-L26)

## What was tested

| What we tried | What should happen | Result |
|---|---|---|
| Download a filtered list | The file has the same questions and order as the page | Passed |
| Download when not on the team | An error and no file | Passed |
| Download more than 10,000 questions | No file, and a message that asks for a filter | Passed |
| A question that starts with a formula | The file marks it as plain text | Passed |
| Open the file in a real spreadsheet program | Accents and line breaks look right | Not run: no such program here |

Real use: nobody has tried it on a running site with real questions yet.

## What it looks like now

The platform posts two screenshots in a comment on this pull request: the question list before, and the same list with the new button.

## Before you merge

- Risk: medium. The file takes customers' email addresses out of the website, and the site can't take a downloaded file back.
- Not checked: how long a file with close to 10,000 questions takes.
- Nothing changes for someone who does not use the button.
- It does not cover closed questions.
- Follow-up: there is no record yet of who downloaded a file.

Closes #123

<details>
<summary>Technical details</summary>

## Acceptance criteria

- [x] AC1: the file matches the filtered page. `test_export_matches_the_page`.
- [x] AC2: only team members get a file. `test_export_refuses_other_people`.
- [x] AC3: more than 10,000 rows are refused with a message. `test_export_limit`.
- [x] AC4: formulas are written as text. `test_export_escapes_formulas`.

## Decisions

1. Reuse `find_questions` for the export. Rejected: a separate query, because the file and the page could then differ. (plan) Evidence: the page already calls `find_questions` in `api/routes/questions.py`.
2. Refuse lists over 10,000 rows. Rejected: cutting the list off, because a person would not notice the missing rows. (plan review) Evidence: `test_export_limit` passes.

## Reviews

- Plan review: `VERDICT: CHANGES`. Finding 1: no limit on the file size. Resolved with decision 2.
- Diff review round 1: `VERDICT: CHANGES`. Finding 1: a question that starts with `=` ran as a formula. Resolved in `write_csv`.
- Diff review round 2: `VERDICT: APPROVE`. `TEXT:` the draft said that everyone gets a file. Corrected. No other notes.

## Merge risk

RISK: medium - the export hands customers' email addresses to every team member, and a downloaded file cannot be recalled.

## Checks

- `uv run pytest -q api/tests/test_export.py`: exit 0, 4 passed.
- `pnpm --dir web test`: exit 0, 31 passed.

Release note: The open questions can be downloaded as a file.

| Criterion | Check | Location | Evidence | Delegation |
|---|---|---|---|---|
| AC1 | `uv run pytest -q api/tests/test_export.py -k matches_the_page` | sandbox | exit 0, 1 passed | none |
| AC2 | `uv run pytest -q api/tests/test_export.py -k refuses_other_people` | sandbox | exit 0, 1 passed | none |
| AC3 | `uv run pytest -q api/tests/test_export.py -k limit` | sandbox | exit 0, 1 passed | none |
| AC4 | `uv run pytest -q api/tests/test_export.py -k escapes_formulas` | sandbox | exit 0, 1 passed | none |

</details>
````
