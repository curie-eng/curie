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
    runs: 1,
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

const LANE_IDS = ["queued", "running", "needs-you", "shipped"] as const;
type Lane = (typeof LANE_IDS)[number];

// Decision 5: every value of the WorkItemOutcomeOut state enum, and its lane.
// Typed as Record<State, ...> so a new enum value fails typecheck until it is
// placed here.
const STATE_LANE: Record<State, Lane | null> = {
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

function lane(id: Lane) {
  return screen.getByTestId(`factory-lane-${id}`);
}

function cardsIn(id: Lane) {
  return within(lane(id)).queryAllByTestId("factory-card");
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
  vi.mocked(getWorkItem).mockResolvedValue(outcome());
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
    expect(labels).toContain("Co-workers");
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
    it("marks each card's origin and links the waiting card to the ask when the detail has one", async () => {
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
      await screen.findAllByTestId("factory-card");
      const card = (n: number) => screen.getAllByTestId("factory-card").find((l) => l.textContent?.includes(`#${n}`))!;
      expect(card(7)).toHaveTextContent("labeled · ada");
      expect(card(8)).toHaveTextContent("CI");
      expect(card(9)).not.toHaveTextContent("CI");
      expect(card(9)).not.toHaveTextContent("labelled");
      expect(within(lane("needs-you")).getAllByTestId("factory-card")).toContain(card(7));
      expect(await within(card(7)).findByRole("link", { name: "open the ask on GitHub" })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/issues/7#issuecomment-55",
      );
      // Only an awaiting_approval card offers the link.
      expect(within(card(9)).queryByRole("link", { name: /open the (ask|issue)/ })).toBeNull();
      expect(within(card(8)).queryByRole("link", { name: /open the (ask|issue)/ })).toBeNull();
    });

    it("links an awaiting_approval card to its issue when the detail has no ask", async () => {
      const waiting = outcome({ id: "wi-w", issue: 7, state: "awaiting_approval" });
      vi.mocked(listWorkItems).mockResolvedValue(list([waiting]));
      vi.mocked(getWorkItem).mockResolvedValue(waiting);
      renderView();
      const card = (await screen.findAllByTestId("factory-card"))[0];
      expect(within(card).getByRole("link", { name: "open the issue" })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/issues/7",
      );
      expect(within(card).queryByRole("link", { name: "open the ask on GitHub" })).toBeNull();
    });


    it("places every state enum value in its Decision 5 lane and leaves cancelled in none", async () => {
      const states = Object.keys(STATE_LANE) as State[];
      const items = states.map((state, i) =>
        outcome({
          id: `wi-${state}`,
          state,
          issue: 100 + i,
          title: `zq-title-${state}`,
          actionable_cause: `zq-cause-${state}`,
        }),
      );
      vi.mocked(listWorkItems).mockResolvedValue(list(items));
      renderView();

      await screen.findAllByTestId("factory-card");
      for (const state of states) {
        const expected = STATE_LANE[state];
        for (const id of LANE_IDS) {
          const inLane = cardsIn(id).some((card) => card.textContent?.includes(`zq-title-${state}`));
          expect(inLane, `${state} in lane ${id}`).toBe(id === expected);
        }
        if (expected) {
          const card = cardsIn(expected).find((c) => c.textContent?.includes(`zq-title-${state}`))!;
          // The state pill words the API state for people.
          expect(within(card).getByTestId("work-state").textContent).toMatch(/^[A-Z][a-z ]+$/);
        }
      }
      // cancelled is in no lane: total cards is every state but one.
      expect(screen.getAllByTestId("factory-card")).toHaveLength(states.length - 1);
      expect(screen.queryByText("zq-title-cancelled")).toBeNull();
      expect(screen.getByTestId("factory-cancelled")).toHaveTextContent("1 canceled");
    });

    it("titles each lane and shows its count", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([
          outcome({ id: "q1", state: "queued", issue: 1 }),
          outcome({ id: "q2", state: "waiting", issue: 2 }),
          outcome({ id: "q3", state: "queued", issue: 3 }),
          outcome({ id: "r1", state: "running", issue: 4 }),
          outcome({ id: "n1", state: "failed", issue: 5 }),
          outcome({ id: "n2", state: "expired", issue: 6 }),
          outcome({ id: "s1", state: "published", issue: 7 }),
        ]),
      );
      renderView();
      await screen.findAllByTestId("factory-card");

      const expected: Record<Lane, [string, number]> = {
        queued: ["Queued", 3],
        running: ["Running", 1],
        "needs-you": ["Needs you", 2],
        shipped: ["Shipped", 1],
      };
      for (const id of LANE_IDS) {
        const [heading, count] = expected[id];
        expect(lane(id)).toHaveTextContent(heading);
        expect(within(lane(id)).getAllByText(String(count), { exact: true }).length).toBeGreaterThan(0);
        expect(cardsIn(id)).toHaveLength(count);
      }
    });

    it("omits the cancelled line when nothing is cancelled", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      renderView();
      await screen.findAllByTestId("factory-card");
      expect(screen.queryByTestId("factory-cancelled")).toBeNull();
    });

    it("counts several cancelled items on the cancelled line", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([
          outcome({ id: "c1", state: "cancelled", issue: 11 }),
          outcome({ id: "c2", state: "cancelled", issue: 12 }),
          outcome({ id: "c3", state: "cancelled", issue: 13 }),
          outcome({ id: "r1", state: "running", issue: 14 }),
        ]),
      );
      renderView();
      expect(await screen.findByTestId("factory-cancelled")).toHaveTextContent("3 canceled");
      expect(screen.getAllByTestId("factory-card")).toHaveLength(1);
    });

    it("caps Shipped at 10 cards newest first and says how many more", async () => {
      // 12 published items; index 0 is the oldest, index 11 the newest. The list
      // order is scrambled so the view must sort by updated_at itself.
      const published = Array.from({ length: 12 }, (_, i) =>
        outcome({
          id: `p${i}`,
          state: "published",
          issue: 500 + i,
          title: `zq-shipped-${i}`,
          updated_at: iso((12 - i) * HOUR),
          pr: { number: 900 + i, url: `https://github.com/acme/payments/pull/${900 + i}`, status: "merged" },
        }),
      );
      const scrambled = [published[3], published[11], published[0], published[7], published[1], published[10],
        published[5], published[2], published[9], published[4], published[8], published[6]];
      vi.mocked(listWorkItems).mockResolvedValue(list(scrambled));
      renderView();

      await screen.findAllByTestId("factory-card");
      const cards = cardsIn("shipped");
      expect(cards).toHaveLength(10);
      const order = cards.map((c) => Number(/zq-shipped-(\d+)/.exec(c.textContent ?? "")?.[1]));
      expect(order).toEqual([11, 10, 9, 8, 7, 6, 5, 4, 3, 2]);
      expect(screen.queryByText("zq-shipped-0")).toBeNull();
      expect(screen.queryByText("zq-shipped-1")).toBeNull();
      expect(screen.getByTestId("factory-shipped-more")).toHaveTextContent("2 more");
    });

    it("omits the N more line when Shipped fits", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome({ state: "published" })]));
      renderView();
      await screen.findAllByTestId("factory-card");
      expect(screen.queryByTestId("factory-shipped-more")).toBeNull();
    });

    it("computes the three KPI tiles: in flight, needs you, and shipped in the last 7 days", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([
          outcome({ id: "q1", state: "queued", issue: 1 }),
          outcome({ id: "q2", state: "waiting", issue: 2 }),
          outcome({ id: "r1", state: "running", issue: 3 }),
          outcome({ id: "r2", state: "publishing", issue: 4 }),
          outcome({ id: "r3", state: "cancellation_requested", issue: 5 }),
          outcome({ id: "n1", state: "awaiting_approval", issue: 6 }),
          outcome({ id: "n2", state: "completed_unpublished", issue: 7 }),
          outcome({ id: "s1", state: "published", issue: 8, updated_at: iso(DAY) }),
          outcome({ id: "s2", state: "published", issue: 9, updated_at: iso(6 * DAY) }),
          // Older than 7 days: in the Shipped lane but not the 7d tile.
          outcome({ id: "s3", state: "published", issue: 10, updated_at: iso(9 * DAY), title: "zq-old-ship" }),
          outcome({ id: "c1", state: "cancelled", issue: 11 }),
        ]),
      );
      renderView();
      await screen.findAllByTestId("factory-card");

      expect(screen.getByTestId("factory-kpi-in-flight")).toHaveTextContent(/\b5\b/);
      expect(screen.getByTestId("factory-kpi-needs-you")).toHaveTextContent(/\b2\b/);
      expect(screen.getByTestId("factory-kpi-shipped")).toHaveTextContent(/\b2\b/);
      expect(screen.getByTestId("factory-kpi-shipped")).not.toHaveTextContent(/\b3\b/);
      expect(cardsIn("shipped")).toHaveLength(3);
      expect(within(lane("shipped")).getByText("zq-old-ship")).toBeInTheDocument();
    });

    it("renders the lane card per Decision 7", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([
          outcome({ id: "r1", state: "running", issue: 398, progress: PROGRESS }),
          outcome({
            id: "n1",
            state: "failed",
            issue: 401,
            title: null,
            actionable_cause: "zq-needs-you-cause",
          }),
          outcome({
            id: "s1",
            state: "published",
            issue: 377,
            title: "zq-shipped-title",
            pr: { number: 4123, url: "https://github.com/acme/payments/pull/4123", status: "merged" },
          }),
        ]),
      );
      renderView();
      await screen.findAllByTestId("factory-card");

      const running = cardsIn("running")[0];
      expect(running).toHaveAttribute("role", "button");
      expect(within(running).getByRole("link", { name: /acme\/payments#398/ })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/issues/398",
      );
      expect(running).toHaveTextContent("Retry webhook delivery with exponential backoff");
      const track = within(running).getByTestId("factory-card-track");
      const segments = Array.from(track.children);
      expect(segments).toHaveLength(STAGES.length);
      expect(segments.map((s) => s.getAttribute("data-state"))).toEqual(STAGES.map((s) => s.state));

      // Null title falls back to repo#number; Needs-you cards show the cause verbatim.
      const needsYou = cardsIn("needs-you")[0];
      expect(within(needsYou).getAllByText(/acme\/payments#401/).length).toBeGreaterThanOrEqual(2);
      expect(needsYou).toHaveTextContent("zq-needs-you-cause");
      // No progress, no mini track.
      expect(within(needsYou).queryByTestId("factory-card-track")).toBeNull();

      // Shipped cards link the PR.
      const shipped = cardsIn("shipped")[0];
      expect(within(shipped).getByRole("link", { name: /^(PR )?#4123$/ })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/pull/4123",
      );

      // Only Needs-you cards show the cause.
      expect(running).not.toHaveTextContent("zq-cause-verbatim");
      expect(shipped).not.toHaveTextContent("zq-cause-verbatim");

      // Lane cards show no cost.
      for (const id of LANE_IDS) expect(lane(id).textContent).not.toContain("$");
    });

    it("draws no mini track when progress has no stages", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(
        list([outcome({ progress: { current: null, note: null, stages: [] } })]),
      );
      renderView();
      const card = (await screen.findAllByTestId("factory-card"))[0];
      expect(within(card).queryByTestId("factory-card-track")).toBeNull();
    });

    it("opens a read-only detail panel per Decision 8", async () => {
      const item = outcome({
        progress: PROGRESS,
        pr: { number: 4123, url: "https://github.com/acme/payments/pull/4123", status: "open" },
        ci: {
          state: "unavailable",
          reason: "zq-ci-reason",
          observed_at: "2026-10-06T10:06:00Z",
          head_sha: "1123456789abcdef0123456789abcdef01234567",
        },
      });
      vi.mocked(listWorkItems).mockResolvedValue(list([item]));
      vi.mocked(getWorkItem).mockResolvedValue(item);
      renderView();

      await userEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      await waitFor(() => expect(getWorkItem).toHaveBeenCalledWith("wi-1"));
      await waitFor(() => expect(getWorkItemUsage).toHaveBeenCalledWith("wi-1"));

      const panel = await screen.findByTestId("factory-detail");
      expect(within(panel).getByRole("link", { name: /acme\/payments#398/ })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/issues/398",
      );
      // State pill, verbatim (the request list may also say "running").
      expect(within(panel).getAllByText("running", { exact: true }).length).toBeGreaterThan(0);
      expect(panel).toHaveTextContent("Retry webhook delivery with exponential backoff");

      const stages = within(within(panel).getByTestId("factory-stage-track")).getAllByTestId("factory-stage");
      expect(stages).toHaveLength(STAGES.length);
      STAGES.forEach((stage, i) => {
        expect(stages[i]).toHaveAttribute("data-state", stage.state);
        expect(stages[i]).toHaveTextContent(stage.label);
      });
      expect(stages[1]).toHaveTextContent("round 2 of 3");
      expect(panel).toHaveTextContent("zq-latest-note: fixing the retry jitter");

      expect(panel).toHaveTextContent("Pull request");
      expect(within(panel).getByRole("link", { name: /#4123/ })).toHaveAttribute(
        "href",
        "https://github.com/acme/payments/pull/4123",
      );
      expect(panel).toHaveTextContent("CI");
      expect(panel).toHaveTextContent("unavailable");
      expect(panel).toHaveTextContent("zq-ci-reason");
      expect(panel).toHaveTextContent("Correctness");
      expect(panel).toHaveTextContent(/owned by the bundle/i);

      const cost = await within(panel).findByTestId("factory-cost");
      expect(cost).toHaveTextContent("This ticket so far$1.23 in 1 run");
      const models = within(cost).getAllByTestId("factory-cost-model");
      expect(models).toHaveLength(2);
      expect(models[0]).toHaveTextContent("zq-model-implementer");
      expect(models[1]).toHaveTextContent("zq-model-reviewer");
      expect(cost).not.toHaveTextContent(/at least|added when it ends/i);

      expect(within(panel).getByTestId("factory-requests")).toHaveTextContent("running");

      // Read-only (Decision 2): the panel has no buttons, and the view has no write verbs.
      expect(within(panel).queryAllByRole("button")).toHaveLength(0);
      expect(screen.queryByRole("button", { name: /cancel|retry|pause/i })).toBeNull();
    });

    it("keeps its detail cache apart from the Work items view", async () => {
      const item = outcome({ title: "zq-shared-title", progress: PROGRESS });
      vi.mocked(listWorkItems).mockResolvedValue(list([item]));
      vi.mocked(getWorkItem).mockResolvedValue(item);
      const Shared = wrapper();
      const factory = render(<WiredFactory />, { wrapper: Shared });
      await userEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      const panel = await screen.findByTestId("factory-detail");
      await within(panel).findByText("zq-shared-title");
      factory.unmount();

      // Work items opens the same id while its own fetch is still in flight.
      // Sharing a cache entry with the Factory panel would hand it a detail of
      // the wrong shape and leave the pane blank instead of loading.
      vi.mocked(getWorkItem).mockReturnValue(new Promise<WorkItemOutcome>(() => {}));
      render(<WiredWorkItems />, { wrapper: Shared });
      await userEvent.click(await screen.findByTestId("work-item-row"));
      expect(await screen.findByText("Loading work item…")).toBeTruthy();
    });

    it.each([
      [{ runs: 4, estimated_cost_usd: "17.660000" }, "$17.66 in 4 runs", null],
      [{ runs: 2, cost_complete: false }, "at least $1.23 in 2 runs", "The cost of a run is added when it ends."],
      [{ runs: 1, cost_complete: false, estimated_cost_usd: null }, "1 run, cost unknown", "The cost of a run is added when it ends."],
      [{ runs: 1, cost_complete: false, estimated_cost_usd: "0" }, "1 run, cost unknown", "The cost of a run is added when it ends."],
      [{ runs: undefined, estimated_cost_usd: "3.42" }, "$3.42", null],
      [{ runs: 2, estimated_cost_usd: "1.005000" }, "$1.01 in 2 runs", null],
      [{ runs: 0, estimated_cost_usd: null, models: [] }, "no runs yet", null],
    ])("shows what the whole ticket cost so far (%j)", async (overrides, total, hint) => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      vi.mocked(getWorkItem).mockResolvedValue(outcome());
      getWorkItemUsage.mockResolvedValue(usage(overrides));
      renderView();

      await userEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      const cost = await screen.findByTestId("factory-cost");
      await waitFor(() => expect(cost).toHaveTextContent(`This ticket so far${total}`));
      if (hint) expect(cost).toHaveTextContent(hint);
      else expect(cost).not.toHaveTextContent(/added when it ends/);
    });

    it("doesn't say that a finished ticket is still being counted", async () => {
      const done = outcome({ state: "failed" });
      vi.mocked(listWorkItems).mockResolvedValue(list([done]));
      vi.mocked(getWorkItem).mockResolvedValue(done);
      getWorkItemUsage.mockResolvedValue(usage({ cost_complete: false, runs: 2 }));
      renderView();

      await userEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      const cost = await screen.findByTestId("factory-cost");
      await waitFor(() => expect(cost).toHaveTextContent("Some usage has no known cost."));
      expect(cost).not.toHaveTextContent(/added when it ends/);
    });

    it("says the item no longer exists when the detail is a 404", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      vi.mocked(getWorkItem).mockRejectedValue(new ApiError(404, "not_found"));
      getWorkItemUsage.mockRejectedValue(new ApiError(404, "not_found"));
      renderView();

      await userEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      expect(await screen.findByText("This work item no longer exists.")).toBeInTheDocument();
    });

    it("renders an error notice when the list fails", async () => {
      vi.mocked(listWorkItems).mockRejectedValue(new ApiError(503, "zq-list-boom"));
      renderView();
      expect(await screen.findByText(/zq-list-boom/)).toBeInTheDocument();
    });

    it("renders no cards, no KPI tiles and no error for an empty install", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([]));
      renderView();
      await waitFor(() => expect(listWorkItems).toHaveBeenCalled());
      await screen.findByText("No coworker work items yet");
      expect(screen.queryAllByTestId("factory-card")).toHaveLength(0);
      expect(screen.queryByTestId("factory-kpi-in-flight")).toBeNull();
      expect(screen.queryByRole("alert")).toBeNull();
    });

    it("refetches the list, the open detail, and its usage every 15 seconds", async () => {
      vi.useFakeTimers({ shouldAdvanceTime: true });
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      vi.mocked(getWorkItem).mockResolvedValue(outcome());
      renderView();

      fireEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      await screen.findByTestId("factory-detail");
      await waitFor(() => expect(getWorkItemUsage).toHaveBeenCalled());

      const listCalls = vi.mocked(listWorkItems).mock.calls.length;
      const detailCalls = vi.mocked(getWorkItem).mock.calls.length;
      const usageCalls = getWorkItemUsage.mock.calls.length;

      // Not sooner than the 15 second interval.
      await act(async () => {
        await vi.advanceTimersByTimeAsync(5_000);
      });
      expect(vi.mocked(listWorkItems).mock.calls.length).toBe(listCalls);

      await act(async () => {
        await vi.advanceTimersByTimeAsync(15_000);
      });
      await waitFor(() => expect(vi.mocked(listWorkItems).mock.calls.length).toBeGreaterThan(listCalls));
      await waitFor(() => expect(vi.mocked(getWorkItem).mock.calls.length).toBeGreaterThan(detailCalls));
      await waitFor(() => expect(getWorkItemUsage.mock.calls.length).toBeGreaterThan(usageCalls));
    });

    it.each(["published", "failed", "expired"] as const)(
      "stops 15 second detail and usage polling when item state is terminal (%s)",
      async (terminalState) => {
        vi.useFakeTimers({ shouldAdvanceTime: true });
        const terminalItem = outcome({ id: `wi-${terminalState}`, state: terminalState });
        vi.mocked(listWorkItems).mockResolvedValue(list([terminalItem]));
        vi.mocked(getWorkItem).mockResolvedValue(terminalItem);
        renderView();

        fireEvent.click((await screen.findAllByTestId("factory-card"))[0]);
        await screen.findByTestId("factory-detail");
        await waitFor(() => expect(getWorkItemUsage).toHaveBeenCalled());

        const detailCalls = vi.mocked(getWorkItem).mock.calls.length;
        const usageCalls = getWorkItemUsage.mock.calls.length;

        await act(async () => {
          await vi.advanceTimersByTimeAsync(30_000);
        });

        expect(vi.mocked(getWorkItem).mock.calls.length).toBe(detailCalls);
        expect(getWorkItemUsage.mock.calls.length).toBe(usageCalls);
      },
    );
  });

  describe("agent selector", () => {
    it("is hidden with one agent", async () => {
      vi.mocked(listWorkItems).mockResolvedValue(list([outcome()]));
      renderView();
      await screen.findAllByTestId("factory-card");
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
      await screen.findAllByTestId("factory-card");
      expect(select).toHaveValue("ag-b");
      expect(screen.getByText("zq-beta-item")).toBeInTheDocument();
      expect(screen.queryByText("zq-alpha-item")).toBeNull();
      // Overview reads the selected agent's own items.
      expect(listWorkItems).toHaveBeenCalledWith({ agentId: "ag-b" });
    });

    it("clears the open detail and the board when switching to an agent with no items", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      const item = outcome({ id: "new", agent_id: "ag-b", issue: 2, title: "zq-beta-item" });
      serve([item]);
      vi.mocked(getWorkItem).mockResolvedValue(item);
      renderView();
      await userEvent.click((await screen.findAllByTestId("factory-card"))[0]);
      await screen.findByTestId("factory-detail");
      await userEvent.selectOptions(screen.getByRole("combobox", { name: "Agent" }), "ag-a");
      await screen.findByText("No coworker work items yet");
      expect(screen.queryByTestId("factory-detail")).toBeNull();
      expect(screen.queryAllByTestId("factory-card")).toHaveLength(0);
      expect(screen.queryByTestId("factory-kpi-in-flight")).toBeNull();
    });

    it("falls back to the first agent by name when the list fails, with no board beside the error", async () => {
      vi.mocked(getAgents).mockResolvedValue(TWO_AGENTS);
      vi.mocked(listWorkItems).mockRejectedValue(new ApiError(503, "zq-boom"));
      renderView();
      const select = await screen.findByRole("combobox", { name: "Agent" });
      expect(await screen.findByText(/zq-boom/)).toBeInTheDocument();
      expect(select).toHaveValue("ag-a");
      expect(screen.queryByTestId("factory-kpi-in-flight")).toBeNull();
      expect(screen.queryByTestId("factory-lane-running")).toBeNull();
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
