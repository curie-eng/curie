# PR 6336 visual evidence

These screenshots use the same deterministic API fixtures and a 1244 px desktop viewport, except the 390 px phone capture. `before/` was captured before any UX edits; `after/` was captured after the final UI build.

| Screen | Review nits shown |
| --- | --- |
| `work-board.png` | Terminal failures and expirations in Completed; a single raw state pill per card, matching `next`; original side-by-side board layout |
| `team-error.png` | Team API failure is shown rather than an empty team list or fixture overview |
| `team-empty.png` | Empty Team setup points to the creation form |
| `coworkers-desktop.png` | Unassigned agents remain reachable; co-worker wording and full columns |
| `coworkers-mobile.png` | Deployment and channels visible on a phone |
| `coworker-detail.png` | Co-worker terminology in the detail view |
| `agent-logic.png` | Detail view remains reachable from Co-workers |
| `cost.png` | Cost view remains accessible; refresh progress is covered by `cost-kill-wired.spec.ts` |
