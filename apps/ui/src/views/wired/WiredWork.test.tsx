import { beforeEach, describe, expect, it, vi } from "vitest";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider, onlineManager } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { StoreProvider, useStore } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import { TeamProvider } from "../../state/team";
import { WiredWork } from "./WiredWork";
import {
  getAgents,
  getWorkItem,
  getWorkItemCostSummary,
  getWorkItemUsage,
  listCoworkerTeams,
  listWorkItems,
  type AgentOut,
  type CoworkerTeam,
  type WorkItemCostSummary,
  type WorkItemOutcome,
} from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    listWorkItems: vi.fn(),
    getWorkItem: vi.fn(),
    getWorkItemUsage: vi.fn(),
    getWorkItemCostSummary: vi.fn(),
    listCoworkerTeams: vi.fn(),
  };
});
vi.mock("./WorkItemDecisionCard", () => ({
  WorkItemDecisionCard: ({ workItemId }: { workItemId: string }) => <div data-testid="work-decision">{workItemId}</div>,
}));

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

const TEAM = {
  id: "team-1",
  tenant_id: "tenant-1",
  slug: "alpha-1234",
  name: "Alpha",
  description: "",
  owners: [],
  scopes: [],
  members: [{ agent_id: "ag-1", agent_name: "factory", assigned_at: "2026-12-01T00:00:00Z" }],
  memory_scope_key: "team:team-1",
  default_autonomy_level: 2,
  default_question_policy: "",
  work_types: [],
  levels: [],
  always_ask: "",
  answer_surfaces: ["console"],
  version: 1,
  policy_version: 1,
  created_at: "2026-12-01T00:00:00Z",
  updated_by: null,
  updated_at: null,
} as unknown as CoworkerTeam;

const SUMMARY: WorkItemCostSummary = {
  days: 30,
  tickets: 30,
  pull_requests: 16,
  merged_pull_requests: 10,
  total_estimated_cost_usd: "92.00",
  average_per_merged_pull_request_usd: "9.20",
  incomplete_cost_tickets: 0,
};

function summary(over: Partial<WorkItemCostSummary> = {}): WorkItemCostSummary {
  return { ...SUMMARY, ...over };
}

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
  vi.mocked(getWorkItemCostSummary).mockResolvedValue(SUMMARY);
  vi.mocked(listCoworkerTeams).mockResolvedValue([]);
});

const lane = (id: string) => screen.getByTestId(`work-lane-${id}`);
const count = (id: string) => screen.getByTestId(`work-count-${id}`).textContent;

describe("WiredWork", () => {
  it("shows a pending decision in the selected work item's detail", async () => {
    const user = userEvent.setup();
    const item = outcome("wi-1", "awaiting_approval");
    serve([item]);
    vi.mocked(getWorkItem).mockResolvedValue({ ...item, decision: { id: "decision-1", state: "outstanding" } } as WorkItemOutcome);
    render(<WiredWork />, { wrapper: wrapper() });
    await user.click(await screen.findByTestId("work-card"));
    expect(await screen.findByTestId("work-decision")).toHaveTextContent("wi-1");
  });

  it("closes the filter menu when clicking outside or pressing Escape", async () => {
    const user = userEvent.setup();
    serve([outcome("wi-1", "queued")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const filters = screen.getByRole("button", { name: /^Filters/ });
    await user.click(filters);
    expect(screen.getByLabelText("Filter status")).toBeInTheDocument();
    await user.click(screen.getByLabelText("Search work"));
    expect(screen.queryByLabelText("Filter status")).not.toBeInTheDocument();
    await user.click(filters);
    await user.keyboard("{Escape}");
    expect(screen.queryByLabelText("Filter status")).not.toBeInTheDocument();
  });

  it("toggles to a filterable list using the same live items", async () => {
    const user = userEvent.setup();
    serve([outcome("wi-1", "queued", typedExtra(ISSUE_TYPE)), outcome("wi-2", "published", typedExtra(CI_TYPE))]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    await user.click(screen.getByRole("button", { name: "List" }));
    expect(screen.getAllByTestId("work-list")).toHaveLength(1);
    await user.click(screen.getByRole("button", { name: /^Filters/ }));
    await user.selectOptions(screen.getByLabelText("Filter work type"), "Selected issue");
    expect(within(screen.getByTestId("work-list")).getByText("title-wi-1")).toBeInTheDocument();
    expect(within(screen.getByTestId("work-list")).queryByText("title-wi-2")).toBeNull();
    expect(screen.getByRole("button", { name: "Remove Work type: Selected issue filter" })).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Remove Work type: Selected issue filter" }));
    expect(within(screen.getByTestId("work-list")).getByText("title-wi-2")).toBeInTheDocument();
  });

  it("lands each of the 11 states in exactly one lane, in four lanes", async () => {
    serve(ALL_STATES.map((s, i) => outcome(`wi-${i + 1}`, s)));
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const lanes = screen.getAllByTestId(/^work-lane-/).map((el) => el.getAttribute("aria-label"));
    expect(lanes).toEqual(["Queued", "Working", "Needs human input", "Completed"]);
    expect(screen.getAllByTestId("work-card")).toHaveLength(11);
    expect([count("queued"), count("working"), count("waiting-on-people"), count("completed")]).toEqual(["2", "3", "1", "5"]);
    expect(within(lane("waiting-on-people")).getAllByTestId("work-card").map((c) => c.getAttribute("data-state")).sort()).toEqual(
      ["awaiting_approval"],
    );
  });

  it("keeps only unanswered items in Needs human input and terminal states in Completed", async () => {
    serve([outcome("wi-1", "running", { waiting_on_people: true }), outcome("wi-2", "completed_unpublished"), outcome("wi-3", "failed"), outcome("wi-4", "expired")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    expect(within(lane("waiting-on-people")).getAllByTestId("work-card")).toHaveLength(1);
    expect(within(lane("waiting-on-people")).getByText("title-wi-1")).toBeInTheDocument();
    expect(within(lane("completed")).getByText("No pull request")).toBeInTheDocument();
    expect(within(lane("completed")).getAllByTestId("work-card")).toHaveLength(3);
    const failed = within(lane("completed")).getAllByTestId("work-card").find((card) => card.getAttribute("data-state") === "failed");
    expect(failed).toBeDefined();
    expect(within(failed!).getAllByText("Failed", { exact: true })).toHaveLength(1);
    await userEvent.click(screen.getByRole("button", { name: "List" }));
    expect(within(screen.getByTestId("work-list")).getByText("Completed without a pull request")).toBeInTheDocument();
  });

  it("shows an outstanding question on a completed_unpublished item in Needs human input across board, list and tile", async () => {
    serve([outcome("wi-1", "completed_unpublished", { waiting_on_people: true }), outcome("wi-2", "completed_unpublished")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    expect(within(lane("waiting-on-people")).getAllByTestId("work-card")).toHaveLength(1);
    expect(within(lane("waiting-on-people")).getByText("title-wi-1")).toBeInTheDocument();
    expect(within(lane("completed")).getAllByTestId("work-card")).toHaveLength(1);
    expect(within(lane("completed")).getByText("title-wi-2")).toBeInTheDocument();
    expect(count("waiting-on-people")).toBe("1");
    const tile = screen.getByText("Questions and approvals").parentElement!;
    expect(within(tile).getByText("Needs human input")).toBeInTheDocument();
    expect(within(tile).getByText("1")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "List" }));
    const list = screen.getByTestId("work-list");
    expect(within(within(list).getByText("title-wi-1").closest("tr")!).getByText("Needs human input")).toBeInTheDocument();
    expect(within(within(list).getByText("title-wi-2").closest("tr")!).getByText("Completed")).toBeInTheDocument();
  });

  it("moves an item out of Needs human input when the question is answered or the item is cancelled", async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const Wrapper = ({ children }: PropsWithChildren) => (
      <QueryClientProvider client={client}>
        <StoreProvider>
          <WiredProvider>{children}</WiredProvider>
        </StoreProvider>
      </QueryClientProvider>
    );
    serve([outcome("wi-1", "completed_unpublished", { waiting_on_people: true }), outcome("wi-2", "completed_unpublished", { waiting_on_people: true })]);
    render(<WiredWork />, { wrapper: Wrapper });
    await screen.findByTestId("work-board");
    expect(within(lane("waiting-on-people")).getAllByTestId("work-card")).toHaveLength(2);
    expect(within(screen.getByText("Questions and approvals").parentElement!).getByText("2")).toBeInTheDocument();
    serve([outcome("wi-1", "completed_unpublished", { waiting_on_people: false }), outcome("wi-2", "cancelled")]);
    await act(async () => {
      await client.invalidateQueries();
    });
    await waitFor(() => expect(within(lane("completed")).getAllByTestId("work-card")).toHaveLength(2));
    expect(within(lane("waiting-on-people")).queryAllByTestId("work-card")).toHaveLength(0);
    expect(count("waiting-on-people")).toBe("0");
    expect(screen.getByText("nothing needs attention")).toBeInTheDocument();
    await userEvent.click(screen.getByRole("button", { name: "List" }));
    const list = screen.getByTestId("work-list");
    expect(within(within(list).getByText("title-wi-1").closest("tr")!).getByText("Completed")).toBeInTheDocument();
    expect(within(within(list).getByText("title-wi-2").closest("tr")!).getByText("Completed")).toBeInTheDocument();
  });

  it("shows a cancelled item as Completed with one state pill", async () => {
    serve([outcome("wi-1", "cancelled")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    const card = within(lane("completed")).getByTestId("work-card");
    expect(within(card).getByText("Canceled")).toBeInTheDocument();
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
    expect(within(card).getByRole("link", { name: "PR #5001" })).toHaveAttribute("href", "https://example.test/pull/5001");
  });

  it("shows the API sentence on Needs human input cards, not on queued or working ones", async () => {
    serve([outcome("wi-1", "queued"), outcome("wi-2", "running"), outcome("wi-3", "failed"), outcome("wi-4", "awaiting_approval")]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    expect(within(lane("waiting-on-people")).getAllByTestId("work-card-cause").map((el) => el.textContent)).toEqual([
      "This work is paused until someone approves it.",
    ]);
    expect(within(lane("queued")).queryByTestId("work-card-cause")).toBeNull();
    expect(within(lane("working")).queryByTestId("work-card-cause")).toBeNull();
  });

  it("sends a person from a pending approval to the Approvals page, not to the CLI", async () => {
    const cli = "a tool approval is pending on this conversation; resolve it with `curie <local|cluster> approvals <agent> --list`";
    const item = outcome("wi-1", "awaiting_approval", { actionable_cause: cli });
    serve([item]);
    vi.mocked(getWorkItem).mockResolvedValue(item);
    function Nav() {
      return <output data-testid="nav">{useStore().state.nav}</output>;
    }
    render(<><WiredWork /><Nav /></>, { wrapper: wrapper() });
    const card = await screen.findByTestId("work-card");
    await userEvent.click(card);
    expect(await screen.findByTestId("factory-detail")).toBeInTheDocument();
    expect(document.body).not.toHaveTextContent("curie <local|cluster>");
    await userEvent.click(within(card).getByRole("button", { name: "Open Approvals" }));
    expect(screen.getByTestId("nav")).toHaveTextContent("observability");
  });

  it("words the API code in a failure's cause and keeps the rest of the sentence", async () => {
    const item = outcome("wi-1", "failed", { actionable_cause: "failed: deadline_halted; raise worker.some_limit if needed" });
    serve([item]);
    vi.mocked(getWorkItem).mockResolvedValue(item);
    render(<WiredWork />, { wrapper: wrapper() });
    await userEvent.click(await screen.findByTestId("work-card"));
    expect(await screen.findByTestId("work-detail-cause")).toHaveTextContent(
      "failed: deadline halted; raise worker.some_limit if needed",
    );
  });

  it.each(ALL_STATES)("words the %s state for people", async (state) => {
    serve([outcome("wi-1", state)]);
    render(<WiredWork />, { wrapper: wrapper() });
    const card = await screen.findByTestId("work-card");
    const pill = within(card).getByTestId("work-state");
    expect(pill.textContent).toMatch(/^[A-Z][a-z]+( [a-z]+)*$/);
    expect(card).toHaveAttribute("data-state", state);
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

  it("does not show the old breakdown section below the board", async () => {
    serve([
      outcome("wi-1", "queued", { origin: "ci_signal" }),
      outcome("wi-2", "queued"),
      outcome("wi-3", "running"),
    ]);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    expect(screen.queryByTestId("work-breakdown-trigger")).not.toBeInTheDocument();
    expect(screen.queryByTestId("work-breakdown-status")).not.toBeInTheDocument();
    expect(screen.queryByTestId("work-breakdown-type")).not.toBeInTheDocument();
    expect(screen.queryByTestId("work-types-card")).not.toBeInTheDocument();
    expect(screen.queryByTestId("work-not-available")).not.toBeInTheDocument();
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

  it.each<[string, State, Record<string, unknown>]>([
    ["failed", "failed", {}],
    ["expired", "expired", {}],
    ["waiting on a person", "published", { waiting_on_people: true }],
  ])("shows the API cause in the detail for %s items", async (_label, state, extra) => {
    const item = outcome("wi-1", state, extra);
    serve([item]);
    vi.mocked(getWorkItem).mockResolvedValue(item);
    render(<WiredWork />, { wrapper: wrapper() });
    await screen.findByTestId("work-board");
    await userEvent.click(screen.getByTestId("work-card"));
    const detail = await screen.findByTestId("factory-detail");
    expect(within(detail).getByText(`cause-${state}`)).toBeInTheDocument();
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
    it("shows a recorded type on the card without a breakdown below the board", async () => {
      serve([outcome("wi-1", "queued", typedExtra(ISSUE_TYPE))]);
      render(<WiredWork />, { wrapper: wrapper() });
      await screen.findByTestId("work-board");
      expect(within(lane("queued")).getByTestId("work-type-chip")).toHaveTextContent("Selected issue");
      expect(screen.queryByTestId("work-breakdown-type")).not.toBeInTheDocument();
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

  describe("cost per merged pull request", () => {
    function wrapperWithTeam() {
      const Base = wrapper();
      return function Wrapper({ children }: PropsWithChildren) {
        return (
          <Base>
            <TeamProvider>{children}</TeamProvider>
          </Base>
        );
      };
    }

    it("shows the average, total and counts with the Estimated label", async () => {
      serve([outcome("wi-1", "queued")]);
      render(<WiredWork />, { wrapper: wrapper() });
      const card = await screen.findByTestId("work-cost-card");
      expect(within(card).getByText("Cost per merged pull request")).toBeInTheDocument();
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "About $9.20 per merged pull request. $92.00 for 30 tickets. 16 pull requests, 10 merged.",
        ),
      );
      expect(within(card).getByText("Estimated")).toBeInTheDocument();
      expect(getWorkItemCostSummary).toHaveBeenCalledWith(30);
    });

    it("shows the last 30 days, all teams period beside the Estimated label", async () => {
      serve([outcome("wi-1", "queued")]);
      render(<WiredWork />, { wrapper: wrapper() });
      const card = await screen.findByTestId("work-cost-card");
      expect(within(card).getByText("Last 30 days, all teams")).toBeInTheDocument();
      expect(within(card).getByText("Estimated")).toBeInTheDocument();
    });

    it("uses At least for the average when cost is incomplete", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockResolvedValue(
        summary({ incomplete_cost_tickets: 2 }),
      );
      render(<WiredWork />, { wrapper: wrapper() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "At least $9.20 per merged pull request. At least $92.00 for 30 tickets. 16 pull requests, 10 merged. 2 tickets have incomplete cost.",
        ),
      );
      expect(screen.getByTestId("work-cost-summary").textContent).not.toContain("About");
    });

    it("refetches the cost summary every 5 minutes, not every 15 seconds", async () => {
      vi.useFakeTimers();
      try {
        serve([outcome("wi-1", "queued")]);
        render(<WiredWork />, { wrapper: wrapper() });
        await act(async () => {
          await vi.advanceTimersByTimeAsync(0);
        });
        expect(getWorkItemCostSummary).toHaveBeenCalledTimes(1);
        await act(async () => {
          await vi.advanceTimersByTimeAsync(15_000);
        });
        expect(getWorkItemCostSummary).toHaveBeenCalledTimes(1);
        await act(async () => {
          await vi.advanceTimersByTimeAsync(284_999);
        });
        expect(getWorkItemCostSummary).toHaveBeenCalledTimes(1);
        await act(async () => {
          await vi.advanceTimersByTimeAsync(1);
        });
        expect(getWorkItemCostSummary).toHaveBeenCalledTimes(2);
      } finally {
        vi.useRealTimers();
      }
    });

    it("shows the total and says no merged pull requests yet without a per-PR figure", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockResolvedValue(
        summary({ merged_pull_requests: 0, average_per_merged_pull_request_usd: null }),
      );
      render(<WiredWork />, { wrapper: wrapper() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "No merged pull requests yet. $92.00 for 30 tickets. 16 pull requests, 0 merged.",
        ),
      );
      const text = screen.getByTestId("work-cost-summary");
      expect(text.textContent).not.toMatch(/About .* per merged pull request/);
      expect(text.textContent).not.toMatch(/\$0\.00 per merged pull request/);
    });

    it("keeps At least and the incomplete count beside no merged pull requests yet", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockResolvedValue(
        summary({
          merged_pull_requests: 0,
          average_per_merged_pull_request_usd: null,
          incomplete_cost_tickets: 2,
        }),
      );
      render(<WiredWork />, { wrapper: wrapper() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "No merged pull requests yet. At least $92.00 for 30 tickets. 16 pull requests, 0 merged. 2 tickets have incomplete cost.",
        ),
      );
    });

    it("suppresses a zero-looking per-PR average even when pull requests merged", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockResolvedValue(
        summary({
          tickets: 2,
          pull_requests: 2,
          merged_pull_requests: 2,
          total_estimated_cost_usd: "0.00",
          average_per_merged_pull_request_usd: "0.00",
          incomplete_cost_tickets: 2,
        }),
      );
      render(<WiredWork />, { wrapper: wrapper() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "No cost is known yet for 2 tickets. 2 pull requests, 2 merged.",
        ),
      );
      expect(screen.getByTestId("work-cost-summary").textContent).not.toContain(
        "per merged pull request",
      );
    });

    it("says how many tickets lack a cost when the rest really cost nothing so far", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockResolvedValue(
        summary({
          tickets: 12,
          pull_requests: 1,
          merged_pull_requests: 0,
          total_estimated_cost_usd: "0",
          average_per_merged_pull_request_usd: null,
          incomplete_cost_tickets: 8,
        }),
      );
      render(<WiredWork />, { wrapper: wrapper() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "No merged pull requests yet. $0.00 so far for 12 tickets. 1 pull request, 0 merged. 8 tickets have incomplete cost.",
        ),
      );
    });

    it("rounds the total with decimal half-up like the API average", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockResolvedValue(
        summary({
          tickets: 1,
          pull_requests: 1,
          merged_pull_requests: 1,
          total_estimated_cost_usd: "1.005000",
          average_per_merged_pull_request_usd: "1.01",
          incomplete_cost_tickets: 0,
        }),
      );
      render(<WiredWork />, { wrapper: wrapper() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "About $1.01 per merged pull request. $1.01 for 1 ticket. 1 pull request, 1 merged.",
        ),
      );
    });

    it("says cost is not available right now when the summary fails, never $0", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockRejectedValue(new Error("summary unavailable"));
      render(<WiredWork />, { wrapper: wrapper() });
      expect(await screen.findByText("Cost is not available right now")).toBeInTheDocument();
      expect(
        within(screen.getByTestId("work-cost-card")).getByText("Estimated"),
      ).toBeInTheDocument();
      expect(screen.getByTestId("work-cost-card").textContent).not.toMatch(/\$0/);
    });

    it("says cost is not available right now when the fetch is paused offline with no cache", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(getWorkItemCostSummary).mockReturnValue(new Promise(() => {}));
      onlineManager.setOnline(false);
      const view = render(<WiredWork />, { wrapper: wrapper() });
      try {
        expect(await screen.findByText("Cost is not available right now")).toBeInTheDocument();
        expect(
          within(screen.getByTestId("work-cost-card")).getByText("Estimated"),
        ).toBeInTheDocument();
      } finally {
        view.unmount();
        onlineManager.setOnline(true);
      }
    });

    it("still shows the global summary with an active team and when the team lookup fails", async () => {
      serve([outcome("wi-1", "queued")]);
      vi.mocked(listCoworkerTeams).mockResolvedValue([TEAM]);
      const first = render(<WiredWork />, { wrapper: wrapperWithTeam() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "About $9.20 per merged pull request. $92.00 for 30 tickets. 16 pull requests, 10 merged.",
        ),
      );
      expect(getWorkItemCostSummary).toHaveBeenLastCalledWith(30);
      first.unmount();

      vi.mocked(listCoworkerTeams).mockRejectedValue(new Error("team lookup failed"));
      render(<WiredWork />, { wrapper: wrapperWithTeam() });
      await waitFor(() =>
        expect(screen.getByTestId("work-cost-summary")).toHaveTextContent(
          "About $9.20 per merged pull request. $92.00 for 30 tickets. 16 pull requests, 10 merged.",
        ),
      );
      expect(screen.queryByText("Cost is not available right now")).toBeNull();
      expect(getWorkItemCostSummary).toHaveBeenLastCalledWith(30);
    });
  });
});
