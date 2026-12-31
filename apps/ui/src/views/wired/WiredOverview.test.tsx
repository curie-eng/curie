import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { StoreProvider } from "../../state/store";
import { WiredProvider, useWired } from "../../state/wired";
import { useAgents } from "../../api/hooks";
import { WiredOverview } from "./WiredOverview";
import {
  getAgents,
  getConfig,
  getMetricsSummary,
  listAllDeployments,
  listTraces,
  type AgentOut,
  type MetricsSummary,
} from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn(),
    getMetricsSummary: vi.fn(),
    listTraces: vi.fn(),
    listAllDeployments: vi.fn(),
  };
});

const AGENT: AgentOut = {
  id: "ag-1",
  name: "acme-bot",
  channels: [{ kind: "slack", address: "C0EXAMPLE1" }],
  model: null,
  reviewer_model: null,
  approval_required_tools: null,
  approval_routes: null,
  behavior_packs: null,
  deploy_notifications: true,
  hook_partitions: null,
  memory: false,
  repo_full_name: null,
  secrets: null,
  source_bindings: null,
  thinking: null,
  created_at: "2026-09-01T00:00:00Z",
};

const SUMMARY: MetricsSummary = {
  start: "2026-09-18T00:00:00Z",
  end: "2026-09-25T00:00:00Z",
  runs: 7,
  latency_p95_ms: 420,
  tokens: 12000,
  cost_usd: 1.25,
  error_rate: 0,
};

function renderWithProviders(ui: React.ReactNode, staleTime = 15_000) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime } },
  });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider>
        <WiredProvider>{ui}</WiredProvider>
      </StoreProvider>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getConfig).mockResolvedValue({ org_name: "Acme" });
  vi.mocked(getMetricsSummary).mockResolvedValue(SUMMARY);
  vi.mocked(listTraces).mockResolvedValue([]);
  vi.mocked(listAllDeployments).mockResolvedValue([]);
});

describe("WiredOverview parallel boot and React Query /agents cache", () => {
  it("starts metrics summary, traces, and deployments in parallel while GET /agents is still pending", async () => {
    let resolveAgents!: (agents: AgentOut[]) => void;
    vi.mocked(getAgents).mockReturnValue(
      new Promise<AgentOut[]>((resolve) => {
        resolveAgents = resolve;
      }),
    );

    renderWithProviders(<WiredOverview />);

    expect(screen.getByText("Loading your workspace…")).toBeInTheDocument();
    // All four queries must be initiated without waiting for /agents to resolve.
    await waitFor(() => {
      expect(getAgents).toHaveBeenCalledTimes(1);
      expect(getMetricsSummary).toHaveBeenCalledTimes(1);
      expect(listTraces).toHaveBeenCalledTimes(1);
      expect(listAllDeployments).toHaveBeenCalledTimes(1);
    });

    resolveAgents([AGENT]);
    expect(await screen.findByText("acme-bot")).toBeInTheDocument();
    expect(screen.getByText("7")).toBeInTheDocument();
    expect(screen.getByText("$1.25")).toBeInTheDocument();
  });

  it("explains an empty trace list with the 7-day window wording", async () => {
    vi.mocked(getAgents).mockResolvedValue([AGENT]);
    vi.mocked(listTraces).mockResolvedValue([]);

    renderWithProviders(<WiredOverview />);

    expect(
      await screen.findByText("No runs in the last 7 days. Mention a co-worker in Slack to start one."),
    ).toBeInTheDocument();
    expect(screen.queryByText(/No runs yet/)).not.toBeInTheDocument();
    expect(screen.queryByText(/first trace/)).not.toBeInTheDocument();
  });

  it("keeps the trace loading notice while traces are pending", async () => {
    vi.mocked(getAgents).mockResolvedValue([AGENT]);
    vi.mocked(listTraces).mockReturnValue(new Promise(() => {}));

    renderWithProviders(<WiredOverview />);

    expect(await screen.findByText("Loading…")).toBeInTheDocument();
  });

  it("keeps the trace error notice when traces fail to load", async () => {
    vi.mocked(getAgents).mockResolvedValue([AGENT]);
    vi.mocked(listTraces).mockRejectedValue(new Error("traces down"));

    renderWithProviders(<WiredOverview />);

    expect(await screen.findByText("Could not load traces: Error: traces down")).toBeInTheDocument();
  });

  it("shares the React Query ['agents'] cache between WiredProvider and useAgents(true)", async () => {
    vi.mocked(getAgents).mockResolvedValue([AGENT]);

    function DualConsumer() {
      const wired = useWired();
      const query = useAgents(true);
      return (
        <div data-testid="counts">
          {wired.agents.length}:{query.data?.length ?? 0}
        </div>
      );
    }

    renderWithProviders(<DualConsumer />);

    await waitFor(() => expect(screen.getByTestId("counts")).toHaveTextContent("1:1"));
    expect(getAgents).toHaveBeenCalledTimes(1);
  });
});
