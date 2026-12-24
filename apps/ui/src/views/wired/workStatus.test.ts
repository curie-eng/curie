import { describe, expect, it } from "vitest";
import type { WorkItemOutcome, WorkItemState } from "../../api/client";
import {
  STATE_ROWS,
  WORK_STATUSES,
  countByStatus,
  countByTrigger,
  isDimmed,
  sourceText,
  workOutcome,
  workStatus,
} from "./workStatus";

const ALL_STATES = Object.keys(STATE_ROWS) as WorkItemState[];

function item(overrides: Partial<WorkItemOutcome> & { state: WorkItemState }): WorkItemOutcome {
  return {
    id: "wi-1",
    agent_id: "ag-1",
    origin: "selected",
    waiting_on_people: false,
    actionable_cause: "api sentence",
    pr: null,
    tracker: { kind: "github", host: "github.com", scope_id: "1", issue_id: "7", display_key: null, url: "https://example.test/7" },
    repository: { code_host_kind: "github", host: "github.com", project_id: "1", path: "acme/app" },
    ...overrides,
  } as unknown as WorkItemOutcome;
}

describe("work status map", () => {
  it("covers all 11 states", () => {
    expect(ALL_STATES).toHaveLength(11);
  });

  it("puts every state in exactly one status", () => {
    const ids = WORK_STATUSES.map((s) => s.id);
    for (const state of ALL_STATES) {
      const status = workStatus(item({ state }));
      expect(ids.filter((id) => id === status)).toHaveLength(1);
    }
    const items = ALL_STATES.map((state) => item({ state }));
    const total = countByStatus(items).reduce((sum, row) => sum + row.count, 0);
    expect(total).toBe(ALL_STATES.length);
  });

  it("maps each state to the design note status", () => {
    const expected: Record<WorkItemState, string> = {
      queued: "queued",
      waiting: "queued",
      running: "working",
      cancellation_requested: "working",
      publishing: "working",
      awaiting_approval: "waiting-on-people",
      completed_unpublished: "completed",
      published: "completed",
      failed: "completed",
      expired: "completed",
      cancelled: "completed",
    };
    for (const state of ALL_STATES) expect(workStatus(item({ state }))).toBe(expected[state]);
  });

  it("reads waiting_on_people as Needs human input on a running item", () => {
    const asked = item({ state: "running", waiting_on_people: true });
    expect(workStatus(asked)).toBe("waiting-on-people");
    expect(workOutcome(asked)).toBeNull();
    const done = item({ state: "completed_unpublished", waiting_on_people: false });
    expect(workStatus(done)).toBe("completed");
    expect(workStatus(item({ state: "failed", waiting_on_people: true }))).toBe("completed");
    expect(workOutcome(done)).toBe("Completed without a pull request");
  });

  it("puts an unanswered completed_unpublished item in Needs human input", () => {
    const outstanding = item({ state: "completed_unpublished", waiting_on_people: true });
    expect(workStatus(outstanding)).toBe("waiting-on-people");
    const answered = item({ state: "completed_unpublished", waiting_on_people: false });
    expect(workStatus(answered)).toBe("completed");
    const cancelled = item({ state: "cancelled", waiting_on_people: true });
    expect(workStatus(cancelled)).toBe("completed");
    const counts = countByStatus([outstanding, answered]);
    expect(counts.find((row) => row.key === "waiting-on-people")?.count).toBe(1);
    expect(counts.find((row) => row.key === "completed")?.count).toBe(1);
  });

  it("shows cancelled as Completed with the outcome Cancelled, dimmed", () => {
    const cancelled = item({ state: "cancelled" });
    expect(workStatus(cancelled)).toBe("completed");
    expect(workOutcome(cancelled)).toBe("Cancelled");
    expect(isDimmed(cancelled)).toBe(true);
    expect(isDimmed(item({ state: "failed" }))).toBe(false);
  });

  it("names the pull request state the API reports", () => {
    const pr = (status: string) =>
      item({ state: "published", pr: { number: 12, url: "https://example.test/pull/12", status } as WorkItemOutcome["pr"] });
    expect(workOutcome(pr("open"))).toBe("Pull request #12 opened");
    expect(workOutcome(pr("merged"))).toBe("Pull request #12 merged");
    expect(workOutcome(item({ state: "failed" }))).toBe("Failed");
    expect(workOutcome(item({ state: "expired" }))).toBe("Expired");
    expect(workOutcome(item({ state: "running" }))).toBeNull();
  });

  it("counts triggers and reads the source from the API fields", () => {
    const items = [item({ state: "queued", origin: "ci_signal" }), item({ state: "queued" }), item({ state: "queued" })];
    expect(countByTrigger(items)).toEqual([
      { key: "ci_signal", count: 1 },
      { key: "selected", count: 2 },
    ]);
    expect(sourceText(items[0])).toBe("github · acme/app");
  });
});
