import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { StoreProvider } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import { WiredWork } from "./WiredWork";
import { getAgents, getWorkItem, getWorkItemUsage, listWorkItems, type AgentOut, type WorkItemOutcome } from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    listWorkItems: vi.fn(),
    getWorkItem: vi.fn(),
    getWorkItemUsage: vi.fn(),
  };
});

type State = WorkItemOutcome["state"];
type WorkType = NonNullable<WorkItemOutcome["work_type"]>;

const ISSUE_TYPE: WorkType = { id: "00000000-0000-4000-8000-000000000001", slug: "selected-issue", name: "Selected issue", source: "admitted" };
const CI_TYPE: WorkType = { id: "00000000-0000-4000-8000-000000000002", slug: "scheduled-ci-repair", name: "Scheduled CI repair", source: "admitted" };

const typedExtra = (work_type: WorkType, level: number | null = 2) => ({
  team_id: "00000000-0000-4000-8000-0000000000aa",
  work_type,
  autonomy_level_at_intake: level,
});

const AGENTS = [{ id: "ag-1", name: "factory", channels: [], model: null, created_at: "2026-09-01T00:00:00Z" }] as unknown as AgentOut[];

function outcome(id: string, state: State, extra: Record<string, unknown> = {}): WorkItemOutcome {
  return {
    id,
    agent_id: "ag-1",
    origin: "selected",
    origin_workflow_id: null,
    requester: "U0REQUEST1",
    waiting_on_people: false,
    tracker: { kind: "github", host: "github.com", scope_id: "1", issue_id: id.replace("wi-", ""), display_key: null, url: `https://example.test/${id}` },
    repository: { code_host_kind: "github", host: "github.com", project_id: "1", path: "acme/app" },
    cancelled_at: null,
    created_at: "2026-09-22T10:00:00Z",
    updated_at: "2026-09-22T10:05:00Z",
    objective: "do it",
    objective_truncated: false,
    state,
    actionable_cause: `cause-${state}`,
    title: `title-${id}`,
    progress: null,
    pr: null,
    publication: null,
    correctness: { asserted: false, owner: "bundle" },
    ci: null,
    requests: [],
    ...extra,
  } as unknown as WorkItemOutcome;
}

function wrapper() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return function Wrapper({ children }: PropsWithChildren) {
    return (
      <QueryClientProvider client={queryClient}>
        <StoreProvider>
          <WiredProvider>{children}</WiredProvider>
        </StoreProvider>
      </QueryClientProvider>
    );
  };
}

const ALL_STATES: State[] = [
  "queued", "waiting", "running", "cancellation_requested", "publishing", "awaiting_approval",
  "completed_unpublished", "published", "failed", "expired", "cancelled",
];

function serve(items: WorkItemOutcome[], truncated = false) {
  vi.mocked(listWorkItems).mockImplementation(async () => ({ items, limit: 200, truncated }));
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getAgents).mockResolvedValue(AGENTS);
  vi.mocked(getWorkItemUsage).mockResolvedValue({ models: [], estimated_cost_usd: "0", cost_complete: true } as never);
});

const lane = (id: string) => screen.getByTestId(`work-lane-${id}`);
const count = (id: string) => screen.getByTestId(`work-count-${id}`).textContent;

describe("WiredWork", () => {
  it("lands each of the 11 states in exactly one lane, in four lanes", async () => {
    serve(ALL_STATES.map((s, i) => outcome(`wi-${i + 1}`, s)));
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const lanes = screen.getAllByTestId(/^work-lane-/).map((el) => el.getAttribute("aria-label"));
    expect(lanes).toEqual(["Queued", "Working", "Waiting on people", "Completed"]);
    expect(screen.getAllByTestId("work-card")).toHaveLength(11);
    expect([count("queued"), count("working"), count("waiting-on-people"), count("completed")]).toEqual(["2", "3", "1", "5"]);
    expect(within(lane("completed")).getAllByTestId("work-card").map((c) => c.getAttribute("data-state")).sort()).toEqual(
      ["cancelled", "completed_unpublished", "expired", "failed", "published"],
    );
  });

  it("shows an item the API reports as waiting_on_people in Waiting on people", async () => {
    serve([outcome("wi-1", "completed_unpublished", { waiting_on_people: true }), outcome("wi-2", "completed_unpublished")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    expect(within(lane("waiting-on-people")).getAllByTestId("work-card")).toHaveLength(1);
    expect(within(lane("waiting-on-people")).getByText("title-wi-1")).toBeInTheDocument();
    expect(within(lane("completed")).getByText("title-wi-2")).toBeInTheDocument();
    expect(within(lane("completed")).getByText("Completed without a pull request")).toBeInTheDocument();
  });

  it("shows a cancelled item as Completed with the outcome Cancelled", async () => {
    serve([outcome("wi-1", "cancelled")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const card = within(lane("completed")).getByTestId("work-card");
    expect(within(card).getByText("Cancelled")).toBeInTheDocument();
    expect(card).toHaveStyle({ opacity: "0.6" });
  });

  it("names the pull request on a published card and renders the card fields", async () => {
    serve([outcome("wi-1", "published", { pr: { number: 5001, url: "https://example.test/pull/5001", status: "open" } })]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const card = within(lane("completed")).getByTestId("work-card");
    expect(within(card).getByText(["acme/app", "1"].join("\u0023"))).toBeInTheDocument();
    expect(within(card).getByText("title-wi-1")).toBeInTheDocument();
    expect(within(card).getByText("github · acme/app")).toBeInTheDocument();
    expect(within(card).getByText("Pull request #5001 opened")).toBeInTheDocument();
  });

  it("shows the API sentence on Waiting and Completed cards, not on queued or working ones", async () => {
    serve([outcome("wi-1", "queued"), outcome("wi-2", "running"), outcome("wi-3", "failed"), outcome("wi-4", "awaiting_approval")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    expect(within(lane("completed")).getByTestId("work-card-cause")).toHaveTextContent("cause-failed");
    expect(within(lane("waiting-on-people")).getByTestId("work-card-cause")).toHaveTextContent("cause-awaiting_approval");
    expect(within(lane("queued")).queryByTestId("work-card-cause")).toBeNull();
    expect(within(lane("working")).queryByTestId("work-card-cause")).toBeNull();
  });

  it("offers an agent picker for several agents and shows the picked agent's items", async () => {
    vi.mocked(getAgents).mockResolvedValue([
      ...AGENTS,
      { id: "ag-2", name: "beta", channels: [], model: null, created_at: "2026-09-01T00:00:00Z" },
    ] as unknown as AgentOut[]);
    vi.mocked(listWorkItems).mockImplementation(async (params) => ({
      items: [outcome("wi-1", "queued", { agent_id: "ag-1" }), outcome("wi-2", "running", { agent_id: "ag-2" })].filter(
        (i) => !params?.agentId || i.agent_id === params.agentId,
      ),
      limit: 200,
      truncated: false,
    }));
    render(<WiredWork />, { wrapper: wrapper() });
    const picker = await screen.findByLabelText("Agent");
    await waitFor(() => expect(within(lane("queued")).getAllByTestId("work-card")).toHaveLength(1));
    expect(picker).toHaveValue("ag-1");
    await userEvent.selectOptions(picker, "ag-2");
    await waitFor(() => expect(within(lane("working")).getAllByTestId("work-card")).toHaveLength(1));
    expect(within(lane("queued")).queryAllByTestId("work-card")).toHaveLength(0);
  });

  it("computes the breakdowns from the list and shows the not-recorded and not-available cards", async () => {
    serve([
      outcome("wi-1", "queued", { origin: "ci_signal" }),
      outcome("wi-2", "queued"),
      outcome("wi-3", "running"),
    ]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const trigger = screen.getByTestId("work-breakdown-trigger");
    expect(within(trigger).getByText("CI signal").nextSibling?.nextSibling).toHaveTextContent("1");
    expect(within(trigger).getByText("Labelled").nextSibling?.nextSibling).toHaveTextContent("2");
    const status = screen.getByTestId("work-breakdown-status");
    expect(within(status).getByText("Queued").nextSibling?.nextSibling).toHaveTextContent("2");
    expect(screen.getByTestId("work-types-card")).toHaveTextContent("Work types: not recorded");
    expect(screen.getByTestId("work-not-available")).toHaveTextContent("Not available yet");
  });

  it("opens the read-only detail panel for a card", async () => {
    serve([outcome("wi-1", "running")]);
    vi.mocked(getWorkItem).mockResolvedValue(outcome("wi-1", "running"));
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    await userEvent.click(screen.getByTestId("work-card"));
    await waitFor(() => expect(screen.getByTestId("factory-detail")).toBeInTheDocument());
    expect(getWorkItem).toHaveBeenCalledWith("wi-1");
  });

  it("says so when there are no work items, and when the list is truncated", async () => {
    serve([]);
    const { unmount } = render(<WiredWork />, { wrapper: wrapper() });
    expect(await screen.findByText("No work items yet")).toBeInTheDocument();
    unmount();
    serve([outcome("wi-1", "queued")], true);
    render(<WiredWork />, { wrapper: wrapper() });
    expect(await screen.findByTestId("work-truncated")).toHaveTextContent("Showing the first 200 work items");
  });

  describe("work types", () => {
    const rowCount = (testId: string, label: string) =>
      within(screen.getByTestId(testId)).getByText(label).nextSibling?.nextSibling?.textContent;

    it("typed items only: counts by work type and renders neither untyped breakdown", async () => {
      serve([
        outcome("wi-1", "queued", typedExtra(ISSUE_TYPE)),
        outcome("wi-2", "running", typedExtra(ISSUE_TYPE)),
        outcome("wi-3", "failed", typedExtra(CI_TYPE)),
      ]);
      render(<WiredWork />, { wrapper: wrapper() });
      await screen.findByTestId("work-board");
      expect(rowCount("work-breakdown-type", "Selected issue")).toBe("2");
      expect(rowCount("work-breakdown-type", "Scheduled CI repair")).toBe("1");
      expect(screen.queryByTestId("work-breakdown-trigger")).not.toBeInTheDocument();
      expect(screen.queryByTestId("work-breakdown-status")).not.toBeInTheDocument();
      expect(screen.queryByTestId("work-types-card")).not.toBeInTheDocument();
      expect(within(lane("queued")).getByTestId("work-type-chip")).toHaveTextContent("Selected issue");
    });

    it("mixed cohort: by work type counts typed items, trigger and status cover only the untyped ones", async () => {
      serve([
        outcome("wi-1", "queued", typedExtra(ISSUE_TYPE)),
        outcome("wi-2", "queued", { ...typedExtra(CI_TYPE), origin: "ci_signal" }),
        outcome("wi-3", "running"),
        outcome("wi-4", "running", { work_type: null }),
        outcome("wi-5", "failed", { origin: "ci_signal" }),
      ]);
      render(<WiredWork />, { wrapper: wrapper() });
      await screen.findByTestId("work-board");
      const byType = screen.getByTestId("work-breakdown-type");
      expect(within(byType).getAllByText(/^(Selected issue|Scheduled CI repair)$/)).toHaveLength(2);
      expect(rowCount("work-breakdown-type", "Selected issue")).toBe("1");
      expect(rowCount("work-breakdown-type", "Scheduled CI repair")).toBe("1");

      const status = screen.getByTestId("work-breakdown-status");
      expect(within(status).getByText("Queued").nextSibling?.nextSibling).toHaveTextContent("0");
      expect(rowCount("work-breakdown-status", "Working")).toBe("2");
      expect(rowCount("work-breakdown-status", "Completed")).toBe("1");
      const trigger = screen.getByTestId("work-breakdown-trigger");
      expect(rowCount("work-breakdown-trigger", "Labelled")).toBe("2");
      expect(rowCount("work-breakdown-trigger", "CI signal")).toBe("1");
      expect(within(trigger).queryByText("Not recorded")).not.toBeInTheDocument();
      expect(screen.getByText("By trigger (no work type)")).toBeInTheDocument();
      expect(screen.queryByTestId("work-types-card")).not.toBeInTheDocument();
    });

    it("untyped items only: no by-type card and the not-recorded card stays", async () => {
      serve([outcome("wi-1", "queued"), outcome("wi-2", "running", { work_type: null })]);
      render(<WiredWork />, { wrapper: wrapper() });
      await screen.findByTestId("work-board");
      expect(screen.queryByTestId("work-breakdown-type")).not.toBeInTheDocument();
      expect(screen.queryByTestId("work-type-chip")).not.toBeInTheDocument();
      expect(screen.getByTestId("work-types-card")).toHaveTextContent("Work types: not recorded");
      expect(rowCount("work-breakdown-status", "Queued")).toBe("1");
      expect(screen.getByText("By trigger")).toBeInTheDocument();
    });

    it("marks a derived type on the card and in the detail", async () => {
      const derived = outcome("wi-1", "failed", typedExtra({ ...ISSUE_TYPE, source: "derived_backfill" }, null));
      serve([derived, outcome("wi-2", "failed", typedExtra(ISSUE_TYPE))]);
      vi.mocked(getWorkItem).mockResolvedValue(derived);
      render(<WiredWork />, { wrapper: wrapper() });
      await screen.findByTestId("work-board");
      const [first, second] = screen.getAllByTestId("work-card");
      const cards = [first, second];
      const derivedCard = cards.find((c) => within(c).queryByText("title-wi-1"))!;
      const admittedCard = cards.find((c) => within(c).queryByText("title-wi-2"))!;
      expect(within(derivedCard).getByTestId("work-type-derived")).toHaveTextContent("derived");
      expect(within(admittedCard).queryByTestId("work-type-derived")).not.toBeInTheDocument();

      await userEvent.click(derivedCard);
      await waitFor(() => expect(screen.getByTestId("work-intake")).toBeInTheDocument());
      expect(screen.getByTestId("work-intake-type")).toHaveTextContent("Selected issue (derived from history)");
      expect(screen.getByTestId("work-intake-level")).toHaveTextContent("Not recorded");
    });

    it("shows the autonomy level at intake, level 0 included, and the tracker link in the detail", async () => {
      const item = outcome("wi-7", "running", typedExtra(ISSUE_TYPE, 0));
      serve([item]);
      vi.mocked(getWorkItem).mockResolvedValue(item);
      render(<WiredWork />, { wrapper: wrapper() });
      await screen.findByTestId("work-board");
      await userEvent.click(screen.getByTestId("work-card"));
      const detail = await screen.findByTestId("factory-detail");
      expect(screen.getByTestId("work-intake-type")).toHaveTextContent("Selected issue");
      expect(screen.getByTestId("work-intake-level")).toHaveTextContent("Level 0");
      expect(within(detail).getByRole("link", { name: /acme\/app/ })).toHaveAttribute("href", "https://example.test/wi-7");
    });
  });
});
