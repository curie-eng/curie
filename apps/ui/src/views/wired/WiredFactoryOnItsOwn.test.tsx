import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { WiredFactoryOnItsOwn, reasonText } from "./WiredFactoryOnItsOwn";
import {
  ApiError,
  getFactoryAutonomy,
  listSchedules,
  listWorkItems,
  setSchedulePaused,
  type FactoryAutonomy,
  type ScheduleHook,
  type WorkItemOutcome,
} from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getFactoryAutonomy: vi.fn(),
    listSchedules: vi.fn(),
    listWorkItems: vi.fn(),
    setSchedulePaused: vi.fn(),
    getWorkItem: vi.fn().mockRejectedValue(new Error("detail unused")),
    getWorkItemUsage: vi.fn().mockRejectedValue(new Error("usage unused")),
  };
});

const REPO = { kind: "github", host: "github.com", project_id: "101", path: "acme/widgets" };

function policy(workflowIds: number[]): FactoryAutonomy {
  return {
    version: 1,
    always_ask: "",
    default: { level: 1 },
    levels: [
      { level: 1, name: "Supervised", description: "" },
      { level: 2, name: "Guided", description: "" },
    ],
    workflows: workflowIds.map((id) => ({
      repository: REPO,
      workflow_id: id,
      override: "inherit",
      effective: { level: id === 7 ? 2 : 1, source: "default" },
    })),
  } as unknown as FactoryAutonomy;
}

function item(id: string, issue: number, over: Record<string, unknown>): WorkItemOutcome {
  return {
    id,
    agent_id: "ag-1",
    state: "running",
    origin: "ci_signal",
    origin_workflow_id: 7,
    tracker: { kind: "github", host: "github.com", scope_id: "1", issue_id: String(issue), display_key: null, url: "u" },
    repository: { code_host_kind: "github", host: "github.com", project_id: "101", path: "acme/widgets" },
    ...over,
  } as unknown as WorkItemOutcome;
}

function hook(over: Partial<ScheduleHook> = {}): ScheduleHook {
  return {
    name: "nightly",
    schedule: "0 3 * * *",
    zone: "UTC",
    trigger: "cron",
    paused: false,
    last_fire_at: null,
    last_outcome: null,
    last_manual_fire_at: null,
    last_manual_outcome: null,
    last_manual_reason: null,
    ...over,
  } as ScheduleHook;
}

function schedules(hooks: ScheduleHook[], bundle_error: string | null = null) {
  vi.mocked(listSchedules).mockResolvedValue([{ agent: "factory", agent_id: "ag-1", bundle_error, hooks }]);
}

function renderTab() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <WiredFactoryOnItsOwn agentId="ag-1" />
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(listWorkItems).mockResolvedValue({ items: [], limit: 200, truncated: false });
  schedules([]);
});

describe("Watching CI", () => {
  it("lists each workflow with its unfinished CI-found items, or nothing open", async () => {
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy([7, 8]));
    vi.mocked(listWorkItems).mockResolvedValue({
      items: [
        item("a", 102, {}),
        item("done", 103, { state: "published" }),
        item("cancelled", 104, { state: "cancelled" }),
        item("labelled", 105, { origin: "selected", origin_workflow_id: null }),
        item("other", 106, { origin_workflow_id: 99 }),
      ],
      limit: 200,
      truncated: false,
    });
    renderTab();
    const rows = await screen.findAllByTestId("on-its-own-workflow");
    expect(rows).toHaveLength(2);
    expect(rows[0]).toHaveTextContent("acme/widgets");
    expect(rows[0]).toHaveTextContent("Guided");
    expect(within(rows[0]).getAllByTestId("on-its-own-item")).toHaveLength(1);
    expect(rows[0]).toHaveTextContent(["acme/widgets", 102].join("#"));
    expect(rows[1]).toHaveTextContent("Supervised");
    expect(rows[1]).toHaveTextContent("nothing open");
  });

  it("claims nothing open only once the list has loaded", async () => {
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy([7]));
    vi.mocked(listWorkItems).mockReturnValue(new Promise(() => {}));
    renderTab();
    const row = await screen.findByTestId("on-its-own-workflow");
    expect(row).toHaveTextContent("loading");
    expect(row).not.toHaveTextContent("nothing open");
  });

  it("shows the error, not nothing open, when the list fails", async () => {
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy([7]));
    vi.mocked(listWorkItems).mockRejectedValue(new ApiError(500, "boom"));
    renderTab();
    const row = await screen.findByTestId("on-its-own-workflow");
    await waitFor(() => expect(row).toHaveTextContent("could not load items"));
    expect(row).not.toHaveTextContent("nothing open");
  });

  it("does not claim zero from a truncated list, and gives a lower bound", async () => {
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy([7, 8]));
    vi.mocked(listWorkItems).mockResolvedValue({ items: [item("a", 102, {})], limit: 200, truncated: true });
    renderTab();
    const rows = await screen.findAllByTestId("on-its-own-workflow");
    expect(rows[0]).toHaveTextContent("at least 1");
    expect(rows[1]).toHaveTextContent("none in the first 200 items");
    expect(rows[1]).not.toHaveTextContent("nothing open");
  });

  it("says so when the agent has no policy or no workflows", async () => {
    vi.mocked(getFactoryAutonomy).mockRejectedValue(new ApiError(404, "factory_not_found"));
    renderTab();
    expect(await screen.findByText("No CI workflows are watched yet. Enroll one under Autonomy.")).toBeInTheDocument();
  });
});

describe("Routines", () => {
  beforeEach(() => {
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy([]));
  });

  it("shows last fire, outcome and plain reason, and never for a hook that has not fired", async () => {
    schedules([
      hook({ name: "nightly", last_fire_at: "2026-12-01T03:00:00Z", last_outcome: "skipped", last_reason: "budget_exhausted" }),
      hook({ name: "weekly", last_outcome: "blocked", last_reason: "something_new" as never }),
    ]);
    renderTab();
    const rows = await screen.findAllByTestId("on-its-own-routine");
    expect(rows[0]).toHaveTextContent("0 3 * * * UTC");
    expect(rows[0]).toHaveTextContent(new Date("2026-12-01T03:00:00Z").toLocaleString());
    expect(rows[0]).toHaveTextContent("skipped · budget exhausted");
    expect(rows[1]).toHaveTextContent("never");
    expect(rows[1]).toHaveTextContent("blocked · something_new");
    expect(reasonText("hook_paused")).toBe("paused");
  });

  it("pauses then resumes through the routes", async () => {
    schedules([hook()]);
    vi.mocked(setSchedulePaused).mockResolvedValue(undefined);
    renderTab();
    await userEvent.click(await screen.findByRole("button", { name: "Pause" }));
    expect(setSchedulePaused).toHaveBeenLastCalledWith("ag-1", "nightly", true);
    await userEvent.click(await screen.findByRole("button", { name: "Resume" }));
    expect(setSchedulePaused).toHaveBeenLastCalledWith("ag-1", "nightly", false);
  });

  it("rolls back and shows one line when the route refuses", async () => {
    schedules([hook()]);
    vi.mocked(setSchedulePaused).mockRejectedValue(new ApiError(409, "hook is busy"));
    renderTab();
    await userEvent.click(await screen.findByRole("button", { name: "Pause" }));
    expect(await screen.findByTestId("on-its-own-routine-error")).toHaveTextContent("hook is busy");
    await waitFor(() => expect(screen.getByRole("button", { name: "Pause" })).toBeInTheDocument());
  });

  it("shows the bundle error as one line instead of the table", async () => {
    schedules([hook()], "bundle unreadable");
    renderTab();
    expect(await screen.findByText("Routines unavailable: bundle unreadable")).toBeInTheDocument();
    expect(screen.queryByTestId("on-its-own-routines-table")).toBeNull();
  });

  it("says so when there are no routines", async () => {
    renderTab();
    expect(await screen.findByText("This agent declares no scheduled routines.")).toBeInTheDocument();
  });
});
