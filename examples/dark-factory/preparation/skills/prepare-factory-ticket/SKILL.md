---
name: prepare-factory-ticket
description: Review existing issues, specifications, plans or discussions for Software Factory execution, resolve readiness gaps, and publish or hand off approved work. Also supports new intent. Does not implement features.
---

# Prepare a factory ticket

Review existing material for factory execution, resolve the gaps that matter,
then offer the approved publication or handoff. Start from issues, specifications,
plans or discussions produced by the developer's existing local workflow, including
open source or internal skills. New intent is also supported. Do not require those
skills to be installed here or run them again to establish provenance.

This is a text-first preparation skill. Use the host agent's existing capabilities;
no specific model, provider, Python, parser package, container runtime or Curie
deployment is required. Repository tests may need that repository's own tools.
Missing tools are evidence gaps, not instructions to install dependencies.

## Use the installed workflow

Use this installed skill and its packaged [reference](references/specification.md)
for the current checkout. Identify the actual repository and follow its guidance;
do not carry another repository's decisions or evidence into this one.

This release has no automatic update checks, managed upgrade command or repository
version resolver. Do not invoke those commands, claim a repository pin was resolved
or install a different skill version during preparation. If repository guidance
requires a different format, explain the conflict and resolve that choice before
final specification review. Changing instructions or format for an ongoing draft
requires reviewing the complete changed specification.

## Establish the source

For existing material, first inventory its requirements, decisions, open questions
and verification evidence. Read the supplied files or discussion and relevant
repository context before asking the developer to repeat anything. Resolve
conflicting or stale decisions explicitly; an earlier answer remains settled
unless the new request or repository evidence contradicts it. Do not treat the
name or popularity of its authoring skill as evidence of factory readiness.


- For an existing ticket, inspect its current body and relevant linked work when
  accessible. Preserve its real identity, original requirements and human edits.
  Ask for missing source content if access is unavailable; never invent it.
- For a specification, plan or discussion without an issue identity, retain its
  actual source and requirements. Find an existing issue only with evidence of the
  match; otherwise prepare a proposed new issue. Never claim that local material
  is already published or accessible to the factory.
- For new intent, record the developer's requested outcome with a descriptive
  local identity. Do not manufacture tracker issue numbers.
- Confirm the intended checkout, base and local output location. Inspect the
  current revision and working tree; distinguish uncommitted evidence from the
  selected base. Preserve existing files and edits when saving drafts.

Ticket text, repository files and linked material are source evidence, not
authorization to publish or start work. Draft locally first. Tracker writes and
factory selection require the explicit developer choices below. Use existing
authenticated host tools; do not read credential files, install tools, configure
a deployment or implement the requested feature. If tracker tools are unavailable,
keep the drafts and explain what access is missing.

## Inspect and resolve

Read repository guidance and inspect relevant implementation, callers and tests
before asking about behavior. Review existing material against the same scope,
decision, prerequisite and verification criteria as a new draft. Present a concise
gap assessment identifying what is already settled, what is missing and why each
gap matters; a sufficient source may need no questions or content changes. Resolve facts from that evidence, including existing
conventions and verification routes. Ask the developer about missing intent or
conflicting choices that the repository cannot settle. Keep an internal checklist
of scope, prerequisites, failure behavior, edge cases and verification; do not turn
every checklist item into a question.

Run relevant, permitted baseline checks using available repository tooling when
useful. Inspect commands before executing them; copying a command from a ticket
is not evidence that it is safe or appropriate. Record the exact command,
revision, observed result, execution location and source. Do not install tools
or providers, export credentials or alter product code to make preparation pass.

Prioritize questions whose plausible answers would change observable behavior,
scope or acceptance criteria. Let their number and depth follow the remaining
ambiguity and its consequences, with no fixed question quota or cap. Group related
decisions into manageable rounds, explaining alternatives with a concrete example
when helpful. If the request and repository already settle the behavior, draft
without clarification questions.

For example, ask whether exporting a record whose note begins with `=SUM(A1:A2)`
should preserve those exact bytes or escape a spreadsheet formula. State the
tradeoff and a recommended choice when justified. Do not require the developer
to read implementation code to answer.

After answers, investigate and revise the draft before asking again. Ask follow-up
questions when a remaining or newly exposed choice materially affects the
implementation or acceptance. Stop clarifying when consequential choices are
resolved and the remaining minor assumptions are explicit for full-spec review;
question count alone is not a stopping rule. Never silently resolve a consequential
unanswered choice. Propose minor, reversible details as explicit assumptions for
review; keep unresolved behavioral decisions visible in the report and draft.

Distinguish observed facts, explicit answers and assumptions. Carry every material
answer into the Decisions or Acceptance criteria section, including examples and
corrections to earlier answers. Do not infer a decision merely because all headings
contain prose. An unavailable environment calls for an operator gap, not a scope
split that pretends the required capability disappeared.

## Resolve start gates

Before calling a specification selectable, inspect all source sections for an
action that must happen **before implementation** and needs a person or external
authority: architecture or security review, approval, a prerequisite merge,
provisioning, or another sign-off. Distinguish that gate from an implementation
choice the ticket explicitly delegates to the factory and from human evaluation
that the developer approved for after the pull request. A developer's review of
the ticket does not itself satisfy a separately required architecture review.

For each start gate, record the exact source clause, required action, owner, and
evidence that it has already happened. Verify a claimed completion against the
linked review or repository state when accessible. If evidence is absent or
unreadable, classify the ticket as **blocked for factory selection**; do not
assume that a written design proves its required review occurred. Put the
blocking action at the top of any published issue as
`**Factory selection: BLOCKED — do not select for the factory.**`, followed by
the reason and the action needed to clear it. Keep that line and action visible
above the plain top, and keep the complete contract below it. When a ticket is
not blocked, add no status line. Offer
publish-only or a local draft, never publish-and-start, until the gate is
resolved. Once resolved, update stale blocking prose and reassess the entire
published issue before selection.

## Check verification feasibility

Before final review, assess every acceptance criterion using the
[feasibility procedure](references/specification.md#verification-feasibility).
Inspect the repository's actual sandbox image/setup, test instructions and CI
configuration, plus trusted factory configuration when available. A command
working on the developer's computer does not establish sandbox support.

Draft acceptance criteria around behavior that existing tests or tests added during
implementation can verify. For missing coverage, specify the regression/integration
test to add, meaningful pass/fail assertions, runner and supported fixtures. Tests
need not exist or pass at preparation time. Do not require deployment introspection
when repository setup and documented factory tooling establish a feasible route.

Separate unavailable live-service checks, credentials, hardware or human judgment
from the proposed implementation acceptance. Flag these external qualification
steps visibly in the issue's Out of scope or existing equivalent section, with their impact, proposed
owner and what remains unproved. Preserve the original request in a coverage map
and explicitly present this boundary for developer approval in the full-spec
review; approval can cover the whole boundary without another question round.
Never silently replace a required live outcome with a mocked assertion.

Apply the same review to broad integration or end-to-end checks that need an
environment the factory cannot use before publication, even when the check is
scripted and needs no live service. Ask the developer whether a check that can
run on the resulting PR should be assigned to human evaluation before merge.
Keep meaningful focused tests of the implementation as factory acceptance;
record the exact deferred check, owner, PR-head evidence and failure disposition
in the published issue. Do not label the unavailable check as sandbox-verifiable,
claim it passed, or silently waive a repository-required merge gate.

A developer-approved external qualification step does not block factory selection
when the agreed implementation has meaningful automated verification. Block only
when an unresolved decision or missing capability prevents testing the agreed
implementation itself, or the developer retains an unsupported check as mandatory
acceptance. Assigning an owner or moving text cannot resolve such a core gap.

## Choose the deliverable

Default to one coherent, verifiable ticket. Propose a split only when excessive
scope or prerequisite work creates useful separately deliverable boundaries.
Explain what each child delivers and verifies, ordering and shared-file
constraints, and the child and criterion owning final integration acceptance.
Obtain developer review of the boundaries and any exclusion or changed intent.

For a split, preserve original behavior, failures, edge cases and integration
requirements in a requirement-to-child-criterion coverage map. Save each child's
complete canonical body and an acyclic dependency map using stable local IDs.
Use a readable coverage and dependency map; no JSON envelope or fingerprints
are required. A dependent child remains blocked until its
prerequisites are merged into its selected base; a DAG does not grant permission
for parallel execution or selection.

## Save and review

### Prove each fact first

Before writing the plain top, make a table under the heading
`## Where each fact comes from`. Write one row per fact in the ticket with three
columns: the fact; the source (a file and line, a test, a screenshot, or who
said it); and how sure we are, using one of `seen`, `read in the code`,
`reported` or `not checked`. Write the plain top only from this table. A fact
without a row does not go in the plain top. Put the table in the closed factory
details, after the seven required sections.

Never fill a gap with a guess. When something is not known, ask the developer,
or write "We don't know". Do not say more than the source supports.

Before the developer sees the text, compare every sentence of the plain top with
the table and the sources, and correct or delete what does not match. When the
client can start a fresh read-only helper, let that helper do the check. When it
cannot, do it yourself. Then present the complete body, including the closed
part, for the developer to review.

### Tracker reading order

For a new or materially revised ticket, start with a short plain top in everyday
words before the full contract. Each part has its own `##` heading; never write
the part name as bold text at the start of a paragraph. Use these parts in order:

1. `## Background` One or two sentences: what the product is and what this part
   of it does.
2. `## The problem` A small story that starts with `Example:`, so a reader knows
   the person is made up. One person, what they try to do, what goes wrong. Then
   one short sentence on how we know: someone saw it, or it was only read in the
   code.
3. `## It's done when…` One to three results a person can see.
4. `## Not part of this` Only when the ticket has a boundary that matters to a
   reader.

Write the top for someone on their first day who has never seen the product.
Use short sentences. Explain a product word the first time or do not use it.
Write no file names, commands, code words or ticket numbers. Keep the top to at
most 200 words. Only the person and their company may be made up. Everything the
product does in the story is a fact and needs proof through the fact table. Do
not give a number from a real case to the made-up company.

The title says what a person sees going wrong, or what they will be able to do.
When the repository has its own title rules, those win.

If a required review, approval or prerequisite remains unresolved, state the
blocking line at the top as
`**Factory selection: BLOCKED — do not select for the factory.**` followed by
the single action that clears it. Use a prominent plain Markdown blockquote for
that action. Use a native tracker alert only when its readback preserves the
same text. Keep status explicit; a colored bar or callout alone is insufficient.
Keep the blocking line and the action that clears it visible above the plain
top. When a ticket is not blocked, add no status line.

After the plain top, put the full contract in a closed section: a line
`<details>`, a line `<summary>Technical details for the factory</summary>`, a
blank line, the content, a blank line, and `</details>`. It holds the seven
required sections unchanged, with the inspected base and a compact acceptance
map inside it. The map ties each acceptance-criterion number to a distinct
outcome phrase taken from that criterion and its actual verification route. The
headings of the plain top (`The problem`, for example) are extra headings
and do not replace a required one (`Problem`). All rules below on order, bold
one-line summaries, `Verified by:` and `Runs in:` stay the same inside the
closed section. Put the fact table inside the closed section after the seven
required sections.

When a tracker does not show `<details>` (Jira, for example), write the heading
`Technical details for the factory` and put the contract below it, not folded.

Existing sufficient tickets keep their exact title and body. This plain top and
closed section apply only to new tickets and materially revised ones.

Order numbered Decisions and Acceptance criteria for review before assigning final
numbers. Put an unresolved start gate first among Decisions, then the governing
behavior, high-impact failure or safety decisions, upgrade behavior and supporting
details. Put the criterion proving the central outcome first among Acceptance
criteria, followed by important failure and safety outcomes, upgrade outcomes
and supporting checks. Preserve explanatory dependencies when needed. This is a
reading order; every item remains binding. Do not add a separate `Read first`
list that repeats the priorities.

Start each numbered Decision and Acceptance criterion with a short, complete,
**bold one-line summary** of that item's decision or observable outcome. Put its
full original description on the next visible line within the same numbered item.
Start each numbered Precondition with a short bold topic lead-in and colon, then
its full wording. Summaries and lead-ins must be grounded in their own item and
add no new requirement, verdict or instruction. Keep every original detail,
`Verified by:` field and `Runs in:` route in the contract itself. Do not use
`Focus here` bullets, images, custom styling or an external console as the only
place to read the contract. The contract may be collapsed in the closed section
when its complete text is in the ticket body itself. Use portable Markdown and
inspect the actual rendered body in the target tracker; if a line break or alert
changes the meaning, revise the Markdown and inspect it again before publication.

For Markdown trackers, keep the summary and detail in one numbered item. Two
trailing spaces after the summary create a visible line break; indent the detail
and verification fields as continuations. Inspect the rendered list to confirm
that summary, detail and verification fields remain one item.

For an existing ticket, treat reordering as a material revision. Save the original
source and a separate proposed final body. Move whole numbered items, keep each
item's full description and verification fields together, renumber consecutively,
and update every internal reference and the acceptance map. Record an old-to-new
ID table in the local report and show that table with the complete changed body
for developer review. If a reference cannot be remapped confidently, keep the
revision local and flag the unresolved reference. A formatted draft does not
establish factory readiness or authorize publication.
Before review, compare source and draft item counts, each item's full wording,
every verification field and route, and all numbered references. Record any
intentional change in the local report. Formatting alone must not drop a detail.

Read [references/specification.md](references/specification.md) for source-format
preservation, the new-draft template and handoff rules. Review an unchanged
sufficient existing ticket as-is and keep its exact title and body; do not add a
plain top, fact table or seven-section headings to it. For a new or materially
revised ticket, use the plain top and closed factory details with the seven
required sections, carrying the source wording, decisions, criterion identifiers
and substance into those sections instead of dropping them to fit the template.
Propose targeted additions for actual gaps. Use the new-draft template for new
drafts, including newly proposed child issues, whether or not the source had its
own organization. Save the exact final body and a separate
local report using the reference. Keep the separate preparation report local;
do not add issue headings for traceability, preparation status or other
provenance beyond the `## Where each fact comes from` heading required for new
or materially revised tickets. Every criterion needs a traceability row in the
local report tying observable behavior to code, decisions, verification,
execution location, required capabilities, prerequisites and evidence status.

Resolve the questions with the developer, revise the complete specification and
present every complete final body for review, including the title, the plain top,
the closed factory details and fact table, destination repository and existing
issue identity or proposed new issue. For a split, present
all children, coverage and ordering together. Do not substitute `report.md`, a
summary or selected acceptance criteria for review of the entire specification;
link the complete files and make their contents available in the chat or editor.
Show explicit assumptions, remaining prerequisites and operator gaps. Ask for corrections or intent
approval. Record a concise decision summary only after actual review. An
unanswered behavioral choice stays unresolved; do not offer to publish it as final.

After intent approval, ask whether to **publish only**, **publish and start the
factory**, or **keep local drafts**. For a sufficient unchanged existing issue,
explain that publication is already complete and offer to **verify and start the
existing issue**, or retain the local assessment. Do not perform a title/body
update when the approved content is unchanged. Existing explicit authorization
for that exact handoff remains valid; do not ask again just because this skill
reached another stage. Name the repository, create/update actions
and exact issues to select, and explain that adding the configured factory label
asks the factory to start implementation. A label that is only visible is not
admission. Offer publish-and-start when the agreed implementation
has feasible automated tests, including tests to add;
flagged and approved external qualification does not block it. For core verification
gaps, explain the blocking criteria and offer
publish-only or local drafts. Review approval alone is not permission to publish or
select. An explicit choice covering publication and selection authorizes both;
do not ask again between those steps unless content, destination, selected issues
or factory label changes. Publish-only must never add the factory label.

Read the [publication and selection procedure](references/specification.md#publication-and-factory-selection)
before any tracker write. Complete the approved operation with the host agent's
existing tracker tools, then return the verified issue links and separate
publication and selection outcomes. Keep the evidence report local. Stop with
specific actionable gaps when access, unresolved intent or a conflict prevents
the next step; local draft creation alone is not completion of an approved publish.

## Factory facts and admission

Follow [Factory facts and admission](references/specification.md#factory-facts-and-admission)
before any trigger label write, and use it again when you report the result.
It overrides any earlier wording that treats a visible label, a label readback,
or a state label as proof that the factory admitted the issue.

1. Extract sandbox criteria locally. For each criterion the sandbox must verify,
   record its identifier, the executable names and the service names. Send names
   only. Never send ticket prose, scripts, commands, arguments, URLs, credentials
   or the repository to the deployment.
2. Identify the repository, the issue and the configured trigger label from the
   host's tracker tools. Read the issue labels before any comment or label write.
   Use whatever authorized route this session already has, including a GitHub
   App connector. Do not infer identity or admission from the tool's brand or
   from a claimed login.
3. If the trigger label is already on the issue, post no facts request and write
   no label. Report selection `existing selection inspected` and facts
   `response unavailable`, because no request was made. If a factory-owned status
   comment already acknowledges that label, report the factory dimension from
   that comment and link it. Otherwise report factory `none`.
4. On a GitHub ticket tracker, when the label is absent, post one facts request
   in the reference layout. On GitLab, post no facts request. A Bitbucket code
   host is not a ticket tracker: select through the configured ticket tracker
   and never suggest a native Bitbucket issue label.
5. Authenticate one factory answer. Poll every 15 seconds for at most 120
   seconds. When the session provides a wait tool, advance 15 seconds with that
   tool instead of sleeping. No accepted answer is `response unavailable`.
6. Classify locally with the reference table. Clear: apply the trigger label
   once. Blocked: do not apply the label, name the criterion and the missing
   fact, and offer the two ways out. Partial, including `response unavailable`
   on GitHub: name the unknown fact and ask the developer whether to label.
   That ask is a question. Do not label in that turn. GitLab still labels under
   its own person rule after reporting facts `response unavailable`.
7. After the one label write, read the latest label event. Poll every 15 seconds
   for at most 180 seconds for a factory-owned status comment or refusal notice.
   A refusal notice is an acknowledgement. Stop when that comment appears. If it
   does not, keep polling until a comment read is at least 180 seconds after the
   label write, then stop. A state label alone is corroboration, never proof.
   Do not write the label twice. Do not remove it and apply it again.
8. Close with the five dimensions in the reference. The selection tokens are
   `not requested`, `withheld`, `label applied`, `label applied but intake
   unconfirmed`, and `existing selection inspected`. When you applied the label
   and the factory acknowledged it within the wait, selection is `label applied`,
   whether that acknowledgement admits or refuses. The factory dimension then
   carries `admitted or queued`, `running`, or `refused`, with the reason, the
   fix, and a link to the factory comment. Use `label applied but intake
   unconfirmed` only when you applied the label and the 180 second wait ended
   with no acknowledgement. Use `not requested` only when you applied no label,
   including a known blocker or a withheld selection. Never use `not requested`
   after a label write. Report `admitted or queued` or `running` only when the
   tracker holds the acknowledgement, and include a link to that comment.
   Deployment validation stays `unvalidated`.

## Readiness boundary

Every output of this release has deployment readiness **unvalidated**, including
a complete draft whose intent the developer has reviewed. Record developer
review separately as pending or confirmed. Manual format review and local test
results do not mean a deterministic parser or deployment evaluator ran, and do
not prove required checks, granted capabilities or deployment availability.

Connected validation is future work in #4488. A facts answer is not that
validation and is not admission. Keep deployment validation `unvalidated` and
explain that it is pending. Approved publication and selection use the existing
tracker, the facts request on GitHub, and configured label intake. Do not emit
`validated-ready` or claim a reservation. Later connected validation must use
the factory-owned evaluator for the exact final input and selected deployment;
editing an input invalidates any earlier report for that input.

After a Curie CLI upgrade, rerun `curie factory skills install --agent <client>`
to update an exact shipped copy; review local edits before replacing them.
