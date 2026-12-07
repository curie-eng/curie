# Scheduled nightly recordings

These files replay GitHub answers for `test_scheduled_nightly_resolver.py`. Each
one was recorded read-only from public `curie-eng/curie` runs with `gh api` (GET
requests only) on 2026-12-03 and 2026-12-04, then trimmed by hand.

Each case file holds `source` (the configured `ScheduledSource`), `repository`
(the bound `RepositoryRef`) and `exchanges`, in the order the resolver reads them.
An exchange's `url` is the path and query after `/repos/curie-eng/curie`, or the
absolute URL of a signed job log. A `json` or `text` field is the response body;
`headers.location` is the log redirect.

| File | What it records |
|---|---|
| `case1-main-nightly.json` | Scheduled kind CI run 47051389100 (cron `15 6 * * *`, main nightly) and its CI run 47051415522 (green). |
| `case2-next-nightly.json` | Scheduled kind CI run 47078892120 (cron `30 9 * * *`, next nightly) and CI run 47078915942. |
| `case3-midday-child-rerun.json` | Scheduled kind CI run 47106320871 (cron `15 12 * * *`, main, nightly false) and CI run 47106345111, whose current attempt is 3. |
| `main-newer-runs.json` | Completed CI runs on main, the attempt 1 jobs of push run 47067433518, the compare of 21e5d0f with 33bb2f3, and the wrapper's completed schedule runs. |

What was trimmed:

1. JSON bodies keep only the fields the resolver reads, plus `id`. Jobs other
   than the configured UI job keep only `id` and `name`.
2. Every human login is dropped (the wrapper's `actor` and every
   `triggering_actor`). The child's bot actor (`github-actions[bot]`, type `Bot`)
   is kept because the resolver checks it.
3. Job logs keep only the step groups that echo an `env:` block: the
   `##[group]Run` line, the first script line (with its timestamp and ESC
   prefix), the `shell:` line, the env entries and `##[endgroup]`. The byte order
   mark at the start of each log is kept. Masked values stay masked (`***`).
4. The signed query string of every log URL is replaced with the fixed dummy
   query `?sv=recorded&sig=redacted`.
5. The job log endpoint answered 302 when these were recorded (303 has also been
   observed); the recordings keep 302.
6. The wrapper jobs were read from the run's jobs listing; attempt 1 is the
   run's only attempt, so they are recorded under the `attempts/1/jobs` URL the
   resolver reads.

Tests build every exclusion control as a minimal edit of these recordings and
name each edit where it is made.
