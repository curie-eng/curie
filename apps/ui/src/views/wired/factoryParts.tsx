import type { CSSProperties, ReactNode } from "react";
import { C } from "../../tokens";
import { Chip, Dot } from "../../primitives";
import { useStore } from "../../state/store";
import type { WorkItemOutcome, WorkItemStage } from "../../api/client";

// Shared pieces of the Factory view (#4102): the lane mapping, the state pill,
// the issue link, and the stage colors. A state comes from the API and the
// console never re-derives it (#2577); STATE_LABEL only words it for people.

// The list, the open detail and its usage all refetch this often (Decision 9).
export const REFETCH_MS = 15_000;

export type State = WorkItemOutcome["state"];
export type LaneId = "queued" | "running" | "needs-you" | "shipped";

// Decision 5. `cancelled` is in no lane. Typed as Record<State, ...> so a new
// enum value fails typecheck until it is placed.
export const STATE_LANE: Record<State, LaneId | null> = {
  queued: "queued",
  waiting: "queued",
  running: "running",
  cancellation_requested: "running",
  publishing: "running",
  failed: "needs-you",
  expired: "needs-you",
  awaiting_approval: "needs-you",
  completed_unpublished: "needs-you",
  published: "shipped",
  cancelled: null,
};

export const LANES: { id: LaneId; label: string; color: string }[] = [
  { id: "queued", label: "Queued", color: C.mutedStatus },
  { id: "running", label: "Running", color: C.brand },
  { id: "needs-you", label: "Needs you", color: C.warn },
  { id: "shipped", label: "Shipped", color: C.success },
];

// Decision 10: stage states on existing tokens only.
export const STAGE_COLOR: Record<WorkItemStage["state"], string> = {
  done: C.success,
  current: C.brand,
  redo: C.warn,
  blocked: C.warn,
  pending: C.borderStrong,
};

const PILL_COLOR: Record<LaneId, string> = {
  queued: C.text2,
  running: C.text2,
  "needs-you": C.warn,
  shipped: C.success,
};

// Typed as Record<State, ...> so a new enum value fails typecheck until it is worded.
export const STATE_LABEL: Record<State, string> = {
  queued: "Queued",
  waiting: "Waiting to start",
  running: "Running",
  cancellation_requested: "Canceling",
  publishing: "Publishing",
  awaiting_approval: "Needs approval",
  completed_unpublished: "No pull request",
  published: "Published",
  failed: "Failed",
  expired: "Expired",
  cancelled: "Canceled",
};

/** A ticket an authorized answer settled with no code change (#6456). */
export function isSettledNoChange(item: Pick<WorkItemOutcome, "state" | "actionable_cause">): boolean {
  return item.state === "completed_unpublished" && item.actionable_cause.startsWith("settled:");
}

/** An API code such as `no_pull_request` in words. Text that is already a sentence is unchanged. */
export function plainCode(code: string): string {
  return /^[a-z0-9]+(_[a-z0-9]+)+$/.test(code) ? code.replace(/_/g, " ") : code;
}

// What a person reads about why an item stands where it does. The API's sentence
// is shared with the CLI, and for a pending approval it names a CLI command; the
// console has an Approvals page, so it says what is going on and links there.
export function causeText(item: Pick<WorkItemOutcome, "state" | "actionable_cause">): string {
  if (item.state === "awaiting_approval") {
    if (item.actionable_cause.startsWith("publication approval")) return "The change is ready. Someone needs to approve publishing it.";
    if (item.actionable_cause.startsWith("a tool approval")) return "This work is paused until someone approves a tool call.";
    return "This work is paused until someone approves it.";
  }
  // "failed: owner_lost" and the like: a bare code after the word for the state.
  return item.actionable_cause.replace(/^(failed: )([a-z0-9_]+)/, (_all, lead: string, code: string) => lead + plainCode(code));
}

/** Opens the Approvals page. Never selects the card it sits in. */
export function ApprovalsLink() {
  const { dispatch } = useStore();
  return (
    <button
      type="button"
      onClick={(e) => {
        e.stopPropagation();
        dispatch({ type: "go", nav: "observability" });
      }}
      onKeyDown={(e) => e.stopPropagation()}
      style={{ border: 0, background: "none", padding: 0, color: C.link, fontSize: 12, cursor: "pointer" }}
    >
      Open Approvals
    </button>
  );
}

export function StatePill({ state, settled = false }: { state: State; settled?: boolean }) {
  const lane = STATE_LANE[state];
  const color = settled ? C.success : lane ? PILL_COLOR[lane] : C.text2;
  return (
    <span data-testid="work-state">
      <Chip
        color={color}
        border={lane === "queued" || lane === "running" || !lane ? C.borderStrong : color}
        pre={lane === "running" ? <Dot color={C.brand} size={7} /> : undefined}
      >
        {settled ? "Settled" : STATE_LABEL[state]}
      </Chip>
    </span>
  );
}

// The tracker's display key (a Jira key) when it has one, else the repository
// path and the issue id. The link is always the tracker's own (ADR 0197).
export function issueRef(item: WorkItemOutcome): string {
  return item.tracker.display_key ?? `${item.repository.path}#${item.tracker.issue_id}`;
}

// An outbound link that never selects the card it sits in.
export function ExtLink({ href, children, style }: { href: string; children: ReactNode; style?: CSSProperties }) {
  return (
    <a
      href={href}
      target="_blank"
      rel="noreferrer"
      onClick={(e) => e.stopPropagation()}
      onKeyDown={(e) => e.stopPropagation()}
      style={{ color: C.link, textDecoration: "none", ...style }}
    >
      {children}
    </a>
  );
}

// Where an item came from (#6202): text carries the meaning, color is secondary.
// `unknown` shows nothing.
export function OriginChip({ item }: { item: Pick<WorkItemOutcome, "origin" | "requester"> }) {
  if (item.origin === "ci_signal") return <Chip>CI</Chip>;
  if (item.origin === "selected") return <Chip>{item.requester ? `labeled · ${item.requester}` : "labeled"}</Chip>;
  return null;
}
