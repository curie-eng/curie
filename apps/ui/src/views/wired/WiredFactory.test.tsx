import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { StoreProvider } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import { WiredFactory } from "./WiredFactory";
import { Sidebar } from "../../components/Sidebar";
import { WiredWorkItems } from "./WiredWorkItems";
import { useStore } from "../../state/store";
import * as client from "../../api/client";
import { ApiError, getAgents, getWorkItem, listWorkItems, getFactoryAutonomy, type AgentOut, type WorkItemOutcome } from "../../api/client";

// Factory view (#4102). Mock only the data-layer calls; the real view and the
// real WiredProvider run against the stubs. State and cause strings come from
// the API and are rendered verbatim (the console never re-derives them, #2577).
vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    listWorkItems: vi.fn(),
    getWorkItem: vi.fn(),
    getWorkItemUsage: vi.fn(),
    getFactoryAutonomy: vi.fn(),
  };
});

// getWorkItemUsage is added to client.ts by this change; reach it through the
// module namespace so the test compiles against the mocked module either way.
const getWorkItemUsage = (client as unknown as { getWorkItemUsage: ReturnType<typeof vi.fn> }).getWorkItemUsage;

type StageState = "done" | "current" | "redo" | "blocked" | "pending";
type Stage = { id: string; label: string; state: StageState; round_label: string | null };
type Progress = { current: string | null; note: string | null; stages: Stage[] } | null;
type State = WorkItemOutcome["state"];

const AGENTS: AgentOut[] = [
  { id: "ag-1", name: "factory", channels: [{ kind: "github", address: "acme/payments" }], model: null, created_at: "2026-09-01T00:00:00Z" },
] as unknown as AgentOut[];

const HOUR = 3_600_000;
const DAY = 24 * HOUR;

function iso(msAgo: number): string {
  return new Date(Date.now() - msAgo).toISOString();
}

const STAGES: Stage[] = [
  { id: "plan", label: "Plan", state: "done", round_label: null },
  { id: "implement", label: "Implement", state: "current", round_label: "round 2 of 3" },
  { id: "review", label: "Review", state: "redo", round_label: null },
  { id: "publish", label: "Publish", state: "pending", round_label: null },
];

const PROGRESS: Progress = { current: "implement", note: "zq-latest-note: fixing the retry jitter", stages: STAGES };

function outcome({
  issue = 398,
  ...overrides
}: Partial<Omit<WorkItemOutcome, "state">> & {
  state?: State;
  title?: string | null;
  progress?: Progress;
  issue?: number;
} = {}): WorkItemOutcome {
  return {
    id: "wi-1",
    agent_id: "ag-1",
    tracker: {
      kind: "github",
      host: "github.com",
      scope_id: "4401",
      issue_id: String(issue),
      display_key: null,
      url: `https://github.com/acme/payments/issues/${issue}`,
    },
    repository: { code_host_kind: "github", host: "github.com", project_id: "4401", path: "acme/payments" },
    cancelled_at: null,
    created_at: iso(2 * HOUR),
    updated_at: iso(HOUR),
    objective: "Implement the admitted work item",
    objective_truncated: false,
    requester: "U0REQUEST1",
    state: "running",
    actionable_cause: "zq-cause-verbatim",
    title: "Retry webhook delivery with exponential backoff",
    progress: null,
    pr: null,
    publication: null,
    correctness: { asserted: false, owner: "bundle" },
    ci: null,
    requests: [
      {
        sequence: 1,
        status: "running",
        created_at: iso(2 * HOUR),
        wait_deadline: null,
        started_at: iso(2 * HOUR),
        execution_deadline: null,
        terminal_at: null,
        terminal_cause: null,
        termination_observation: null,
        capacity_deferrals: 0,
        last_deferral_reason: null,
      },
    ],
    ...overrides,
  } as unknown as WorkItemOutcome;
}

function usage(overrides: Record<string, unknown> = {}) {
  return {
    work_item_id: "wi-1",
    total_tokens: 182_000,
    estimated_cost_usd: "1.23",
    cost_complete: true,
    requests_without_usage: 0,
    roles: {
      implementer: { tokens: 150_000, estimated_cost_usd: "1.00", cost_complete: true },
      reviewer: { tokens: 32_000, estimated_cost_usd: "0.23", cost_complete: true },
    },
    models: [
      {
        model: "zq-model-implementer",
        role: "implementer",
        input_tokens: 120_000,
        cached_input_tokens: 10_000,
        cache_write_tokens: 5_000,
        output_tokens: 15_000,
        estimated_cost_usd: "1.00",
      },
      {
        model: "zq-model-reviewer",
        role: "reviewer",
        input_tokens: 30_000,
        cached_input_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 2_000,
        estimated_cost_usd: "0.23",
      },
    ],
    requests: [{ request_id: "req-1", tokens: 182_000, estimated_cost_usd: "1.23" }],
    price_sources: [{ source: "litellm", as_of: "2026-10-01T00:00:00Z" }],
    pr_number: null,
    pr_url: null,
    ...overrides,
  };
}

function list(items: WorkItemOutcome[]) {
  return { items, limit: 200, truncated: false };
}

// The API filters by agent_id; the mock does the same.
function serve(items: WorkItemOutcome[]) {
  vi.mocked(listWorkItems).mockImplementation(async (params) =>
    list(items.filter((i) => !params?.agentId || i.agent_id === params.agentId)),
  );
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

function renderView() {
  return render(<WiredFactory />, { wrapper: wrapper() });
}

const ALL_STATES: State[] = [
  "queued", "waiting", "running", "cancellation_requested", "publishing", "failed", "expired",
  "awaiting_approval", "completed_unpublished", "published", "cancelled",
];

function group(id: string) {
  return screen.getByTestId(`factory-${id}`);
}

function linesIn(id: string) {
  return within(group(id)).queryAllByTestId("factory-line");
}

function Nav({ nav }: { nav: "work-items" | "memory" }) {
  const { dispatch, state } = useStore();
  return (
    <>
      <button type="button" onClick={() => dispatch({ type: "go", nav })}>go-nav</button>
      <span data-testid="nav-now">{`${state.nav}/${state.factoryTab}`}</span>
    </>
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getAgents).mockResolvedValue(AGENTS);
  getWorkItemUsage.mockResolvedValue(usage());
});

afterEach(() => {
  vi.useRealTimers();
});

const TWO_AGENTS: AgentOut[] = [
  { id: "ag-b", name: "beta", channels: [], model: null, created_at: "2026-09-01T00:00:00Z" },
  { id: "ag-a", name: "alpha", channels: [], model: null, created_at: "2026-09-01T00:00:00Z" },
] as unknown as AgentOut[];

describe("WiredFactory (#6201)", () => {
  it("has no Work items sidebar entry", () => {
    vi.mocked(listWorkItems).mockResolvedValue(list([]));
    render(<Sidebar />, { wrapper: wrapper() });
    const labels = within(screen.getByRole("navigation"))
      .getAllByRole("button")
      .map((button) => button.textContent?.trim());
    expect(labels).not.toContain("Work items");
    expect(labels).toContain("Coworker");
  });

  it("shows the title, subtitle and the three tabs", async () => {
    vi.mocked(listWorkItems).mockResolvedValue(list([]));
    renderView();
    expect(await screen.findByText("Coworker", { exact: true })).toBeInTheDocument();
    expect(
      screen.getByText("Admin view. Engineers work with the coworker in GitHub and Slack and never need this page."),
    ).toBeInTheDocument();
    for (const name of ["Overview", "Autonomy", "Work items"]) {
      expect(await screen.findByRole("button", { name })).toBeInTheDocument();
    }
  });

  it("opens Factory on the Work items tab when the work-items nav id is dispatched", async () => {
    vi.mocked(listWorkItems).mockResolvedValue(list([]));
    render(
      <>
        <Nav nav="work-items" />
        <WiredFactory />
      </>,
      { wrapper: wrapper() },
    );
    await userEvent.click(screen.getByRole("button", { name: "go-nav" }));
    expect(screen.getByTestId("nav-now")).toHaveTextContent("factory/work-items");
    await waitFor(() => expect(listWorkItems).toHaveBeenCalledWith({ agentId: "ag-1" }));
  });

  it("says there are no agents yet", async () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    vi.mocked(listWorkItems).mockResolvedValue(list([]));
    renderView();
    expect(await screen.findByText("No agents yet.")).toBeInTheDocument();
  });

  describe("Overview", () => {
    function everyState() {
      return ALL_STATES.map((state, i) =>
        outcome({
          id: `wi-${state}`,
          state,
          issue: 100 + i,
          title: `zq-title-${state}`,
          actionable_cause: `zq-cause-${state}`,
          pr:
            state === "published"
              ? { number: 900, url: "https://github.com/acme/payments/pull/900", status: "merged" }
              : state === "publishing"
                ? { number: 901, url: "https://github.com/acme/payments/pull/901", status: "open" }
                : null,
        }),
      );
    }

    it("marks each row's origin and links the waiting strip to the ask when the detail has one", async () => {
      const waiting = outcome({ id: "wi-w", issue: 7, state: "awaiting_approval", origin: "selected", requester: "ada" });
      vi.mocked(listWorkItems).mockResolvedValue(
        list([
          waiting,
          outcome({ id: "wi-c", issue: 8, state: "running", origin: "ci_signal", origin_workflow_id: 7 }),
          outcome({ id: "wi-u", issue: 9, state: "failed", origin: "unknown", requester: null }),
        ]),
      );
      vi.mocked(getWorkItem).mockResolvedValue({
        ...waiting,
        decision: { url: "https://github.com/acme/payments/issues/7#issuecomment-55" },
      } as unknown as WorkItemOutcome);
      renderView();
      await screen.findAllByTestId("factory-line");
      const line = (n: number) => screen.getAllByTestId("factory-line").find((l) => l.textContent?.includes(`#${n}`))!;
      expect(line(7)).toHaveTextContent("labelled · ada");
      expect(line(8)).toHaveTextContent("CI");
      expect(line(9)).not.toHaveTextContent("CI");
      expect(line(9)).not.toHaveTextContent("labelled");
      expect(await within(group("waiting")).findByRole("link", { name: "open the ask on GitHub" })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/issues/7#issuecomment-55",
      );
    });

    it("shows the four counts and each group for a list with every state", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list(everyState()));
      renderView();
      await screen.findAllByTestId("factory-line");

      expect(screen.getByTestId("factory-count-shipped")).toHaveTextContent("1");
      expect(screen.getByTestId("factory-count-running")).toHaveTextContent("3");
      expect(screen.getByTestId("factory-count-prs")).toHaveTextContent("1");
      expect(screen.getByTestId("factory-count-waiting")).toHaveTextContent("1");

      const waiting = group("waiting");
      expect(waiting).toHaveTextContent("Waiting on people");
      expect(waiting).toHaveTextContent("asked where they work; shown here in case one was missed");
      expect(waiting).toHaveTextContent("zq-title-awaiting_approval");
      expect(waiting).toHaveTextContent("zq-cause-awaiting_approval");
      expect(within(waiting).getByRole("link", { name: "open the issue" })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/issues/107",
      );

      const attention = group("attention");
      expect(attention).toHaveTextContent("Needs attention");
      for (const s of ["failed", "expired", "completed_unpublished"]) {
        expect(attention).toHaveTextContent(`zq-title-${s}`);
        expect(attention).toHaveTextContent(`zq-cause-${s}`);
      }
      expect(linesIn("attention")).toHaveLength(3);

      const running = group("running");
      expect(running).toHaveTextContent("Running");
      for (const s of ["running", "cancellation_requested", "publishing", "queued", "waiting"]) {
        expect(running).toHaveTextContent(`zq-title-${s}`);
      }
      expect(linesIn("running")).toHaveLength(5);
      expect(within(running).getAllByText("queued", { exact: true }).length).toBeGreaterThanOrEqual(2);

      const shipped = group("shipped");
      expect(shipped).toHaveTextContent("zq-title-published");
      expect(within(shipped).getByRole("link", { name: "PR #900" })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/pull/900",
      );
      expect(screen.getByTestId("factory-cancelled")).toHaveTextContent("1 cancelled");
      expect(screen.queryByText("zq-title-cancelled")).toBeNull();
      // No lane grid.
      expect(screen.queryByTestId("factory-lane-running")).toBeNull();
    });

    it("omits the waiting strip and Needs attention when their states are absent", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([outcome({ id: "r1", state: "running" }), outcome({ id: "p1", state: "published", issue: 2 })]),
      );
      renderView();
      await screen.findAllByTestId("factory-line");
      expect(screen.queryByTestId("factory-waiting")).toBeNull();
      expect(screen.queryByTestId("factory-attention")).toBeNull();
      expect(screen.queryByTestId("factory-cancelled")).toBeNull();
      expect(screen.getByTestId("factory-count-waiting")).toHaveTextContent("0");
    });

    it("counts shipped only for the last 7 days but lists older ones under Shipped", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([
          outcome({ id: "s1", state: "published", issue: 1, updated_at: iso(DAY) }),
          outcome({ id: "s2", state: "published", issue: 2, updated_at: iso(9 * DAY), title: "zq-old-ship" }),
        ]),
      );
      renderView();
      await screen.findAllByTestId("factory-line");
      expect(screen.getByTestId("factory-count-shipped")).toHaveTextContent("1");
      expect(linesIn("shipped")).toHaveLength(2);
    });

    it("caps Shipped at the 10 newest", async () => {
      const published = Array.from({ length: 12 }, (_, i) =>
        outcome({ id: `p${i}`, state: "published", issue: 500 + i, title: `zq-shipped-${i}`, updated_at: iso((12 - i) * HOUR) }),
      );
      vi.mocked(listWorkItems).mockResolvedValue(list(published));
      renderView();
      await screen.findAllByTestId("factory-line");
      const order = linesIn("shipped").map((c) => Number(/zq-shipped-(\d+)/.exec(c.textContent ?? "")?.[1]));
      expect(order).toEqual([11, 10, 9, 8, 7, 6, 5, 4, 3, 2]);
    });

    it("opens the detail panel for a selected item", async () => {
      const item = outcome({
        progress: PROGRESS,
        pr: { number: 4123, url: "https://github.com/acme/payments/pull/4123", status: "open" },
      });
      vi.mocked(listWorkItems).mockResolvedValue(list([item]));
      vi.mocked(getWorkItem).mockResolvedValue(item);
      renderView();
      await userEvent.click((await screen.findAllByTestId("factory-line"))[0]);
      await waitFor(() => expect(getWorkItem).toHaveBeenCalledWith("wi-1"));
      const panel = await screen.findByTestId("factory-detail");
      expect(panel).toHaveTextContent("Retry webhook delivery with exponential backoff");
      expect(panel).toHaveTextContent(/owned by the bundle/i);
      expect(await within(panel).findByTestId("factory-cost")).toHaveTextContent("$1.23");
    });

    it("says the item no longer exists when the detail is a 404", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      vi.mocked(getWorkItem).mockRejectedValue(new ApiError(404, "not_found"));
      getWorkItemUsage.mockRejectedValue(new ApiError(404, "not_found"));
      renderView();
      await userEvent.click((await screen.findAllByTestId("factory-line"))[0]);
      expect(await screen.findByText("This work item no longer exists.")).toBeInTheDocument();
    });

    it("renders an error notice when the list fails", async () => {
      vi.mocked(listWorkItems).mockRejectedValue(new ApiError(503, "zq-list-boom"));
      renderView();
      expect(await screen.findByText(/zq-list-boom/)).toBeInTheDocument();
    });

    it("renders no lines and no error for an empty install", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([]));
      renderView();
      await waitFor(() => expect(listWorkItems).toHaveBeenCalled());
      await screen.findByText("No coworker work items yet");
      expect(screen.queryAllByTestId("factory-line")).toHaveLength(0);
    });

    it("keeps its detail cache apart from the Work items view", async () => {
      const item = outcome({ title: "zq-shared-title", progress: PROGRESS });
      vi.mocked(listWorkItems).mockResolvedValue(list([item]));
      vi.mocked(getWorkItem).mockResolvedValue(item);
      const Shared = wrapper();
      const factory = render(<WiredFactory />, { wrapper: Shared });
      await userEvent.click((await screen.findAllByTestId("factory-line"))[0]);
      const panel = await screen.findByTestId("factory-detail");
      await within(panel).findByText("zq-shared-title");
      factory.unmount();
      vi.mocked(getWorkItem).mockReturnValue(new Promise<WorkItemOutcome>(() => {}));
      render(<WiredWorkItems />, { wrapper: Shared });
      await userEvent.click(await screen.findByTestId("work-item-row"));
      expect(await screen.findByText("Loading work item…")).toBeTruthy();
    });

    it("refetches the list and the open detail every 15 seconds", async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      vi.mocked(getWorkItem).mockResolvedValue(outcome());
      renderView();
      fireEvent.click((await screen.findAllByTestId("factory-line"))[0]);
      await screen.findByTestId("factory-detail");
      await waitFor(() => expect(getWorkItemUsage).toHaveBeenCalled());
      const listCalls = vi.mocked(listWorkItems).mock.calls.length;
      const detailCalls = vi.mocked(getWorkItem).mock.calls.length;
      await act(async () => {
        await vi.advanceTimersByTimeAsync(5_000);
      });
      expect(vi.mocked(listWorkItems).mock.calls.length).toBe(listCalls);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(15_000);
      });
      await waitFor(() => expect(vi.mocked(listWorkItems).mock.calls.length).toBeGreaterThan(listCalls));
      await waitFor(() => expect(vi.mocked(getWorkItem).mock.calls.length).toBeGreaterThan(detailCalls));
    });
  });

  describe("agent selector", () => {
    it("is hidden with one agent", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      renderView();
      await screen.findAllByTestId("factory-line");
      expect(screen.queryByRole("combobox", { name: "Agent" })).toBeNull();
    });

    it("lists two agents by name and defaults to the agent of the newest item", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      serve([
        outcome({ id: "old", agent_id: "ag-a", issue: 1, title: "zq-alpha-item", updated_at: iso(5 * HOUR) }),
        outcome({ id: "new", agent_id: "ag-b", issue: 2, title: "zq-beta-item", updated_at: iso(HOUR) }),
      ]);
      renderView();
      const select = await screen.findByRole("combobox", { name: "Agent" });
      expect(within(select).getAllByRole("option").map((o) => o.textContent)).toEqual(["alpha", "beta"]);
      await screen.findAllByTestId("factory-line");
      expect(select).toHaveValue("ag-b");
      expect(screen.getByText("zq-beta-item")).toBeInTheDocument();
      expect(screen.queryByText("zq-alpha-item")).toBeNull();
      // Overview reads the selected agent's own items.
      expect(listWorkItems).toHaveBeenCalledWith({ agentId: "ag-b" });
    });

    it("clears the open detail and shows zero counts when switching to an agent with no items", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      const item = outcome({ id: "new", agent_id: "ag-b", issue: 2, title: "zq-beta-item" });
      serve([item]);
      vi.mocked(getWorkItem).mockResolvedValue(item);
      renderView();
      await userEvent.click((await screen.findAllByTestId("factory-line"))[0]);
      await screen.findByTestId("factory-detail");
      await userEvent.selectOptions(screen.getByRole("combobox", { name: "Agent" }), "ag-a");
      await screen.findByText("No coworker work items yet");
      expect(screen.queryByTestId("factory-detail")).toBeNull();
      for (const id of ["shipped", "running", "prs", "waiting"]) {
        expect(screen.getByTestId(`factory-count-${id}`)).toHaveTextContent("0");
      }
    });

    it("falls back to the first agent by name when the list fails, with no counts beside the error", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      vi.mocked(listWorkItems).mockRejectedValue(new ApiError(503, "zq-boom"));
      renderView();
      const select = await screen.findByRole("combobox", { name: "Agent" });
      expect(await screen.findByText(/zq-boom/)).toBeInTheDocument();
      expect(select).toHaveValue("ag-a");
      expect(screen.queryByTestId("factory-count-running")).toBeNull();
    });

    it("keeps the chosen default when a later refresh makes another agent newest", async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      const a = outcome({ id: "a", agent_id: "ag-a", issue: 1, title: "zq-alpha-item", updated_at: iso(2 * HOUR) });
      serve([a, outcome({ id: "b", agent_id: "ag-b", issue: 2, updated_at: iso(5 * HOUR) })]);
      renderView();
      const select = await screen.findByRole("combobox", { name: "Agent" });
      await waitFor(() => expect(select).toHaveValue("ag-a"));
      serve([a, outcome({ id: "b", agent_id: "ag-b", issue: 2, updated_at: iso(1_000) })]);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(16_000);
      });
      await waitFor(() => expect(vi.mocked(listWorkItems).mock.calls.length).toBeGreaterThan(2));
      expect(select).toHaveValue("ag-a");
    });

    it("defaults to the first agent by name with no work items", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      vi.mocked(listWorkItems).mockResolvedValue(list([]));
      renderView();
      const select = await screen.findByRole("combobox", { name: "Agent" });
      expect(select).toHaveValue("ag-a");
    });

    it("switching it changes the Work items tab's request to that agent", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      vi.mocked(listWorkItems).mockResolvedValue(list([]));
      renderView();
      const select = await screen.findByRole("combobox", { name: "Agent" });
      await userEvent.click(screen.getByRole("button", { name: "Work items" }));
      await waitFor(() => expect(listWorkItems).toHaveBeenCalledWith({ agentId: "ag-a" }));
      expect(screen.queryByLabelText("Agent", { selector: "#work-items-agent-filter" })).toBeNull();
      await userEvent.selectOptions(select, "ag-b");
      await waitFor(() => expect(listWorkItems).toHaveBeenCalledWith({ agentId: "ag-b" }));
    });
  });

  describe("Autonomy tab", () => {
    it("renders the autonomy panel for the selected agent and links Learned rules to Memory", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([]));
      vi.mocked(getFactoryAutonomy).mockReturnValue(new Promise(() => {}));
      render(
        <>
          <Nav nav="memory" />
          <WiredFactory />
        </>,
        { wrapper: wrapper() },
      );
      await userEvent.click(await screen.findByRole("button", { name: "Autonomy" }));
      await waitFor(() => expect(getFactoryAutonomy).toHaveBeenCalledWith("ag-1"));
      await userEvent.click(screen.getByRole("button", { name: "Learned rules" }));
      expect(screen.getByTestId("nav-now")).toHaveTextContent("memory/");
    });
  });
});
