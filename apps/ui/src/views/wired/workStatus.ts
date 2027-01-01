import type { WorkItemOutcome, WorkItemState } from "../../api/client";

// The Work view's status model (design note 2a). Four statuses over the API's
// work item states. The map is typed `Record<WorkItemState, ...>` so a new enum
// value fails typecheck until it is placed. Outcome text comes from the API
// (`actionable_cause`, `pr.status`); nothing here compares a terminal_cause.

export type WorkStatusId = "queued" | "working" | "waiting-on-people" | "completed";

export const WORK_STATUSES: { id: WorkStatusId; label: string }[] = [
  { id: "queued", label: "Queued" },
  { id: "working", label: "Working" },
  { id: "waiting-on-people", label: "Needs human input" },
  { id: "completed", label: "Completed" },
];

type StateRow = {
  status: WorkStatusId;
  // The outcome headline shown on a Completed card, or null when the state has
  // none. `detail` is the API's own sentence and is shown beside it.
  outcome: ((item: WorkItemOutcome) => string) | null;
  dimmed?: boolean;
};

const PR_VERB: Record<string, string> = { open: "opened", merged: "merged", closed: "closed" };

function publishedOutcome(item: WorkItemOutcome): string {
  if (!item.pr) return "Published";
  const verb = PR_VERB[item.pr.status] ?? item.pr.status;
  return `Pull request #${item.pr.number} ${verb}`;
}

export const STATE_ROWS: Record<WorkItemState, StateRow> = {
  queued: { status: "queued", outcome: null },
  waiting: { status: "queued", outcome: null },
  running: { status: "working", outcome: null },
  cancellation_requested: { status: "working", outcome: null },
  publishing: { status: "working", outcome: null },
  awaiting_approval: { status: "waiting-on-people", outcome: null },
  completed_unpublished: {
    status: "completed",
    outcome: (item) => item.actionable_cause.startsWith("settled:") ? item.actionable_cause : "Completed without a pull request",
  },
  published: { status: "completed", outcome: publishedOutcome },
  failed: { status: "completed", outcome: () => "Failed" },
  expired: { status: "completed", outcome: () => "Expired" },
  cancelled: { status: "completed", outcome: () => "Canceled", dimmed: true },
};

// The API clears waiting_on_people for cancelled, failed and expired items and
// for answered rounds, so a true flag on completed_unpublished means the
// question round is still outstanding.
export function workStatus(item: Pick<WorkItemOutcome, "state" | "waiting_on_people">): WorkStatusId {
  if (item.state === "completed_unpublished" && item.waiting_on_people) return "waiting-on-people";
  if (["completed_unpublished", "published", "failed", "expired", "cancelled"].includes(item.state)) return "completed";
  if (item.state === "awaiting_approval" || item.waiting_on_people) return "waiting-on-people";
  return STATE_ROWS[item.state].status;
}

// Terminal outcomes remain visible even when their item needs human input.
export function workOutcome(item: WorkItemOutcome): string | null {
  return STATE_ROWS[item.state].outcome?.(item) ?? null;
}

export function isDimmed(item: Pick<WorkItemOutcome, "state">): boolean {
  return STATE_ROWS[item.state].dimmed === true;
}

export type TriggerId = WorkItemOutcome["origin"];

const TRIGGER_LABELS: Record<TriggerId, string> = {
  ci_signal: "CI signal",
  selected: "Labeled",
  unknown: "Not recorded",
};

export function triggerLabel(origin: TriggerId): string {
  return TRIGGER_LABELS[origin];
}

// "github · acme-corp/acme-bot": the tracker kind and the repository path,
// verbatim from the API.
export function sourceText(item: Pick<WorkItemOutcome, "tracker" | "repository">): string {
  return `${item.tracker.kind} · ${item.repository.path}`;
}

export type Counts<K extends string> = { key: K; count: number }[];

export function countByStatus(items: WorkItemOutcome[]): Counts<WorkStatusId> {
  return WORK_STATUSES.map(({ id }) => ({ key: id, count: items.filter((i) => workStatus(i) === id).length }));
}

export function countByTrigger(items: WorkItemOutcome[]): Counts<TriggerId> {
  return (Object.keys(TRIGGER_LABELS) as TriggerId[])
    .map((key) => ({ key, count: items.filter((i) => i.origin === key).length }))
    .filter((row) => row.count > 0);
}
