import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { App } from "./App";
import { StoreProvider } from "./state/store";
import { WiredProvider } from "./state/wired";
import { getAgents, getConfig, listCoworkerTeams, listDeployments, type AgentOut } from "./api/client";

// The console is always backed by the live API, so App renders the wired shell.
// We mock the data layer so the tree resolves deterministically without a backend.
vi.mock("./api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn(),
    listDeployments: vi.fn(),
    listCoworkerTeams: vi.fn(),
  };
});

// [FIXTURE-ONLY] ADR-0118: AgentOut carries `channels` (plural); unused by any
// assertion in this file.
const AGENT: AgentOut = {
  id: "a1",
  name: "deal-desk",
  channels: [{ kind: "slack", address: "C0123ABCD" }],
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
  created_at: "2026-07-01T00:00:00Z",
};

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getConfig).mockResolvedValue({ org_name: "Globex Corporation" });
  vi.mocked(listDeployments).mockResolvedValue([]);
  vi.mocked(listCoworkerTeams).mockResolvedValue([]);
});

function renderApp() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider>
        <WiredProvider>
          <App />
        </WiredProvider>
      </StoreProvider>
    </QueryClientProvider>,
  );
}

describe("App shell (wired)", () => {
  it("renders the demo navigation with Settings", () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    renderApp();
    const nav = screen.getByRole("navigation");
    const labels = within(nav)
      .getAllByRole("button")
      .map((b) => b.textContent?.replace(/\d+$/, "").trim());
    expect(labels).toEqual([
      "Overview",
      "Work",
      "Signals",
      "Approvals",
      "Autonomy",
      "Co-workers",
      "Team setup",
      "Connections",
      "Memory",
      "Settings",
    ]);
    expect(within(nav).queryByText("Observability")).toBeNull();
  });

  it("shows a team setup prompt when there is no team", async () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    renderApp();
    expect(await screen.findByText(/No co-worker team yet/)).toBeInTheDocument();
  });

  it("uses the top-level Memory page for team memory", async () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    const user = userEvent.setup();
    renderApp();
    await user.click(within(screen.getByRole("navigation")).getByRole("button", { name: "Memory" }));
    expect(await screen.findByRole("heading", { name: "Team memory" })).toBeInTheDocument();
  });

  it("shows connection setup guidance without treating stored references as configured apps", async () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    vi.mocked(listCoworkerTeams).mockResolvedValue([{
      id: "team-1", name: "Software Development", members: [], work_types: [], owners: [],
      scopes: [{ id: "scope-1", resource_kind: "connection", provider_kind: "github", display_name: "Engineering GitHub", external_id: "github-1" }],
      answer_surfaces: ["github", "slack", "console"], memory_scope_key: "team:team-1",
    }] as never);
    const user = userEvent.setup();
    renderApp();
    await user.click(within(screen.getByRole("navigation")).getByRole("button", { name: "Connections" }));
    expect(await screen.findByRole("heading", { name: "Connections" })).toBeInTheDocument();
    expect(screen.queryByText("Engineering GitHub · github-1")).toBeNull();
    expect(screen.queryByText("Answer surfaces")).toBeNull();
    expect(screen.getByText(/does not currently return their installation status/)).toBeInTheDocument();
  });

  it("shows the configured workspace name from the live config", async () => {
    vi.mocked(getAgents).mockResolvedValue([AGENT]);
    renderApp();
    await waitFor(() => expect(screen.getAllByText("Globex Corporation").length).toBeGreaterThanOrEqual(1));
  });

  it("shows the selected team label on every page", async () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    const team = (id: string, name: string) => ({ id, name, members: [], work_types: [], scopes: [], owners: [], answer_surfaces: [], memory_scope_key: "" });
    vi.mocked(listCoworkerTeams).mockResolvedValue([team("team-1", "Software Development"), team("team-2", "Platform") ] as never);
    const user = userEvent.setup();
    renderApp();
    expect(await screen.findByTestId("team-eyebrow")).toHaveTextContent("AI co-worker team · Software Development");
    await user.click(within(screen.getByRole("navigation")).getByText("Settings"));
    expect(screen.getByTestId("team-eyebrow")).toHaveTextContent("AI co-worker team · Software Development");
    await user.selectOptions(screen.getByLabelText("AI co-worker team"), "team-2");
    expect(screen.getByTestId("team-eyebrow")).toHaveTextContent("AI co-worker team · Platform");
  });

  it("navigates to Team setup and prompts to create the first team", async () => {
    vi.mocked(getAgents).mockResolvedValue([]);
    const user = userEvent.setup();
    renderApp();
    await user.click(within(screen.getByRole("navigation")).getByText("Team setup"));
    expect(await screen.findByTestId("team-create")).toBeInTheDocument();
  });
});
