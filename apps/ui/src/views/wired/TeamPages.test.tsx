import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { StoreProvider } from "../../state/store";
import { TeamProvider } from "../../state/team";
import { WiredProvider } from "../../state/wired";
import { TeamOverview } from "./TeamPages";
import {
  getAgents,
  getMetricsSummary,
  listAllDeployments,
  listCoworkerTeams,
  listTraces,
  type AgentOut,
  type CoworkerTeam,
  type DeploymentOut,
} from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    getMetricsSummary: vi.fn(),
    listAllDeployments: vi.fn(),
    listCoworkerTeams: vi.fn(),
    listTraces: vi.fn(),
  };
});

const AGENT = { id: "ag-1", name: "acme-bot", channels: [], created_at: "2026-09-01T00:00:00Z" } as unknown as AgentOut;
const TEAM = {
  id: "team-1", name: "Support", slug: "support", members: [], work_types: [], scopes: [], owners: [],
} as unknown as CoworkerTeam;

function renderOverview() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider>
        <WiredProvider>
          <TeamProvider>
            <TeamOverview />
          </TeamProvider>
        </WiredProvider>
      </StoreProvider>
    </QueryClientProvider>,
  );
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getAgents).mockResolvedValue([AGENT]);
  vi.mocked(getMetricsSummary).mockRejectedValue(new Error("off"));
  vi.mocked(listTraces).mockRejectedValue(new Error("off"));
  vi.mocked(listAllDeployments).mockResolvedValue([]);
});

describe("TeamOverview", () => {
  it("waits for the teams instead of showing the page for an installation without one", async () => {
    let answer!: (teams: CoworkerTeam[]) => void;
    vi.mocked(listCoworkerTeams).mockReturnValue(new Promise((resolve) => (answer = resolve)));
    renderOverview();
    expect(screen.getByText("Loading your team…")).toBeInTheDocument();
    await vi.waitFor(() => expect(getAgents).toHaveBeenCalled());
    expect(screen.queryByText("Recent activity")).toBeNull();
    expect(listTraces).not.toHaveBeenCalled();
    answer([TEAM]);
    expect(await screen.findByRole("heading", { name: "Support" })).toBeInTheDocument();
    expect(listTraces).not.toHaveBeenCalled();
  });

  it("says where the co-workers are when none is active in the selected environment", async () => {
    vi.mocked(listCoworkerTeams).mockResolvedValue([]);
    vi.mocked(listAllDeployments).mockResolvedValue([
      { id: "d1", agent_id: "ag-1", version_id: "v1", environment: "dev", status: "active", deployed_at: "2026-09-02T00:00:00Z" },
    ] as unknown as DeploymentOut[]);
    renderOverview();
    expect(
      await screen.findByText("No co-worker is active in prod. Switch to DEV at the top of the page to see 1 co-worker."),
    ).toBeInTheDocument();
  });
});
