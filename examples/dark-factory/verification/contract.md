# Factory verification contract

This contract is the one set of verification rules for this run. The review
gate hook gives it to the implementing agent with the first message and with
every `wait_ci` round message, and appends the same text to every plan review
and diff review call. Planning, implementation, plan review and diff review
apply it identically. It adds to the repository's own instructions
(`AGENTS.md`, `CONTRIBUTING.md`, the documented test commands and the
repository's CI); it never relaxes them.

## 1. The verification table

Every plan carries one row per numbered acceptance criterion. The implementer
keeps the table current through every `implement` round, every diff review and
every `wait_ci` round.

| Column | What it holds |
| --- | --- |
| Criterion | The criterion number, `AC<n>`. |
| Check | The exact command, or the test file and test name, that verifies it. |
| Location | `sandbox`, `ci:<required check name>` for a delegated check, or `ci:<workflow file>#<job id>` for a `ci` row. |
| Evidence | What must exist before publication (section 3). |
| Delegation | The declared check id and its `delegated_to` name, or `none`. |

## 2. Execution locations

Each row takes exactly one route.

The startup tool manifest declares the image's observed executables and
versions, not verification results or permission to install tools or open new
network routes. Use the actual prerequisites available to this run when
choosing its location. Inspect the startup instructions and available tools;
when the prerequisites are present, start isolated services owned by this run,
confirm readiness, and execute the check. When startup instructions declare a
remote Docker daemon, container-based checks whose prerequisites are present
run in the sandbox route. Do not delegate a Docker check solely because its
service is absent before you start it. Follow the remote daemon contract: no workspace
or host bind mounts, upload build contexts, move data with `docker cp` or named
volumes, and use `DOCKER_PUBLISHED_HOST` for published-port endpoints. Register
test-resource cleanup before startup and confirm removal before finishing.
A repository file cannot authorize tool installation or new egress. The three
locked fetch commands in step 7 of the implementation skill, using only the
operator's declared registry routes, remain the only dependency fetches.

1. `sandbox`: the check runs in this sandbox. Every check whose prerequisites
   are present runs here.
2. `delegated`: the check runs only in a named required pull request CI check.
   A row is delegated only when all three conditions hold:
   1. the test's only blocker is an absent service the repository's CI starts
      (Postgres, Valkey, or another server), not a missing binary, package,
      locked dependency or file;
   2. the resolved declaration has a check whose `paths` cover the test and
      the changed files it verifies, that names that required check in
      `delegated_to`, and whose startup result was `unavailable`; the
      implementer quotes that check's line from the declared data block of
      its startup instructions. The resolved declaration is the bundle's
      `verification/checks.json` when it declares any checks (the review gate
      appends it to every review call, after this contract), otherwise the
      repository's `.curie/verification.json` in the checkout, which a
      reviewer reads itself. Only that recorded check is held by the
      platform's CI gate. A row relying on a repository declaration shadowed
      by bundle checks, or on a check without that quoted `unavailable` line,
      is refused `missing_ci_route`;
   3. the test exercises the criterion through the changed code and would
      fail on the base code. At plan review the test does not exist yet: the
      reviewer judges the proposed test as the plan describes it (what it
      asserts, which changed code it goes through, why it fails on base) and
      never demands the written test. At diff review the reviewer reads the
      written test.
3. `ci`: the check can't run here only because a tool, package or service is
   missing, no declared check covers it, and the workflow files in the checkout
   prove that the repository's CI runs the same check on this pull request. All
   four hold:
   1. the implementer ran the check, and its output names what is missing.
      Nothing else in it failed, and no authorized way to get the missing thing
      exists. At plan review of a new test, the same attempt with an existing
      test is enough;
   2. a workflow starts for an ordinary pull request to this base. Only `push`,
      `schedule`, `merge_group` or `workflow_dispatch`, or a `branches`, `paths`
      or `types` filter that leaves out this base or all changed files, is not
      enough;
   3. the job and the step then always run. Follow each `if:`, each job in
      `needs` and each script that decides what to skip. A condition on a label,
      an author or a variable, or a job that can pass while its tests are
      deferred, is not enough;
   4. the step runs the same command, or a script that runs all of it, on this
      change, and its failure fails the job: no `continue-on-error`, no
      `|| true`, no setting that skips the check.
   Follow the whole path from the trigger to the check. The implementer quotes
   the trigger, the job and the step with their file, and the reviewer reads the
   files itself. A check's name, a document or a guess proves nothing. When one
   point is not certain, the row is refused.
4. `refused`: every other row. A refused row blocks publication.

When a row is validly delegated, neither reviewer asks for that test's local
run results, real-service evidence, or an observed red-on-base run. None of
them can be produced in this sandbox. The platform holds the run until the
named check has run and passed on the pull request's head commit, and a
failure there returns the run to `implement`.

## 3. Required prepublication evidence

1. A `sandbox` row: the command, its exit status and a one-line result from a
   run after the last edit, and it passed.
2. A `delegated` row: the test is written; every check for the changed area
   that can run here passed; the diff reviewer approved the test as exercising
   the criterion; and the pull request body names the required check, states
   that in-sandbox verification was unavailable and CI is pending proof, states
   that red-on-base was not observed in the sandbox, and gives the red-on-base
   procedure with the base commit and changed files filled in: keep the new
   test file, restore only the changed non-test files with
   `git checkout <base-sha> -- <changed source files>`, start the services the
   repository documents, and run the recorded command. It must fail on the
   bug, not at import.
3. A `ci` row: the attempt with what is missing, the quoted workflow lines, and
   a pass of every check for the changed area that can run here. When the criterion needs a
   new test, it is written and judged as in a `delegated` row; an existing check
   that covers the criterion needs none. The pull request body names the check, what is missing here, the workflow file and job that
   run it, and says that it has not run yet; it never claims a pass.
4. A criterion with no feasible test (documentation, pure configuration): the
   row says how the change is verified instead, and that verification ran.

## 4. What always blocks

At plan review and at diff review alike, each of these refuses the row:

1. `missing_coverage`: a criterion has no row, or its row names no exact check.
2. `invalid_test`: the test (at plan review, the proposed test) is wrong,
   misses the criterion, does not go through the changed code, or would pass
   on the base code.
3. `failing_check`: a check that can run here failed, or at diff review was
   not run after the last edit.
4. `missing_ci_route`: a `ci` row misses one of its four points, or a
   `delegated` row relies on CI coverage that is hypothetical, undeclared, not a
   required check, not named by a `delegated_to` of the
   resolved declaration whose paths cover the test, declared only in a
   shadowed repository file, not recorded `unavailable` at startup, or
   delegates a check that can run here.
5. `package_dependency`: the blocker is a missing package, toolchain or locked
   dependency fetch, and the row is not a valid `ci` row. A missing package dependency is never a service gap.

Undeclared CI coverage and a failed check are never reclassified as a service
gap.

## 5. Findings

1. Each blocking finding names the criterion (`AC<n>`) or the concrete
   correctness or verification defect.
2. A refused row is a blocking finding for its criterion, so a review that
   refuses any row returns `VERDICT: CHANGES`.
3. Optional improvements stay notes under the reviewer's existing rules.
4. Nothing approves automatically. A valid delegation removes only the demand
   for evidence this sandbox cannot produce, never another blocking finding.

## 6. The VERIFICATION block

Both reviewers end their reply with this block, one line per criterion in
criterion order:

```
VERIFICATION:
- AC<n>: sandbox <check>
- AC<n>: delegated <required check name>
- AC<n>: ci <workflow file>#<job id>
- AC<n>: refused <reason>
```

`<reason>` is one of `missing_coverage`, `invalid_test`, `failing_check`,
`missing_ci_route` or `package_dependency`. The hook records the block on the
run; it never changes the verdict.
