import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { StoreProvider } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import { WiredTeamSetup } from "./WiredTeamSetup";
import {
  CoworkerTeamConflictError,
  CoworkerTeamRefusalError,
  createCoworkerTeam,
  createAgent,
  createVersion,
  uploadBundle,
  getAgents,
  getConfig,
  getConsoleSession,
  getVersionFiles,
  listCoworkerTeams,
  listDeployments,
  listVersions,
  patchCoworkerTeam,
  patchAgentChannel,
  addAgentSurface,
  deleteAgent,
  removeAgentSurface,
  updateAgent,
  type AgentOut,
  type CoworkerTeam,
} from "../../api/client";
import type { WiredTeamWorkSetupProps } from "./WiredTeamWorkSetup";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    getConsoleSession: vi.fn(),
    getVersionFiles: vi.fn().mockResolvedValue({ files: [] }),
    listCoworkerTeams: vi.fn(),
    listDeployments: vi.fn().mockResolvedValue([]),
    listVersions: vi.fn().mockResolvedValue([]),
    createCoworkerTeam: vi.fn(),
    createAgent: vi.fn(),
    createVersion: vi.fn(),
    uploadBundle: vi.fn(),
    patchCoworkerTeam: vi.fn(),
    patchAgentChannel: vi.fn(),
    addAgentSurface: vi.fn(),
    deleteAgent: vi.fn(),
    removeAgentSurface: vi.fn(),
    updateAgent: vi.fn(),
  };
});

// The Work setup editor belongs to another module; this stand-in only exposes the
// props contract so the shell's wiring of onSaved and onConflict is observable.
let workSetupProps: WiredTeamWorkSetupProps | null = null;
vi.mock("./WiredTeamWorkSetup", () => ({
  WiredTeamWorkSetup: (props: WiredTeamWorkSetupProps) => {
    workSetupProps = props;
    return <div data-testid="work-setup-stub">{`work setup for ${props.team.name} v${props.team.version}`}</div>;
  },
}));
vi.mock("./WiredFactoryAgent", () => ({
  WiredFactoryAgent: ({ agentId, initialPath, initialCaseId, showSummary }: { agentId: string; initialPath?: string | null; initialCaseId?: string | null; showSummary?: boolean }) => <div data-testid="factory-agent-stub">{`${agentId} ${initialPath ?? "all files"} ${initialCaseId ?? ""} ${showSummary ? "summary" : "files only"}`}</div>,
}));
vi.mock("./WiredAgentDetail", () => ({ WiredAgentDetail: ({ agentIdOverride, variant }: { agentIdOverride: string; variant: string }) => <div data-testid="bundle-editor-stub">{`${agentIdOverride} ${variant}`}</div> }));
vi.mock("./WiredAgentFactoryProgress", () => ({ WiredAgentFactoryProgress: ({ agentId, channel }: { agentId: string; channel: string | null }) => <div data-testid="progress-channel-stub">{`${agentId} ${channel ?? "none"}`}</div> }));
vi.mock("./WiredThreadReset", () => ({ WiredThreadReset: ({ agentId }: { agentId: string }) => <div data-testid="thread-reset-stub">{agentId}</div> }));
vi.mock("./WiredMemoryPage", () => ({ WiredMemoryPage: ({ agentId }: { agentId: string }) => <div data-testid="coworker-memory-stub">{agentId}</div> }));
vi.mock("./WiredAgentBehaviorPacks", () => ({ WiredAgentBehaviorPacks: ({ agentId }: { agentId: string }) => <div data-testid="behavior-packs-stub">{agentId}</div> }));
vi.mock("./WiredVersions", () => ({ VersionsTable: ({ agentId }: { agentId: string }) => <div data-testid="versions-stub">{agentId}</div> }));
vi.mock("./WiredFactoryOnItsOwn", () => ({ WiredFactoryOnItsOwn: ({ agentId }: { agentId: string }) => <div data-testid="schedules-stub">{agentId}</div> }));
vi.mock("./WiredEvals", () => ({ EvalResultsMatrix: ({ suite }: { suite: string }) => <div data-testid="results-stub">{suite}</div> }));

const team = (over: Partial<CoworkerTeam> = {}): CoworkerTeam =>
  ({
    id: "team-1",
    tenant_id: "tenant-1",
    slug: "alpha-1234",
    name: "Alpha",
    description: "Alpha description",
    owners: [{ principal_id: "p-1", display_name: "Pat Owner", email: "pat@example.com" }],
    scopes: [],
    members: [{ agent_id: "ag-1", agent_name: "builder", assigned_at: "2026-12-01T00:00:00Z" }],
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
    ...over,
  }) as unknown as CoworkerTeam;

const agent = (id: string, name: string) =>
  ({ id, name, channels: [], model: "opus", reviewer_model: null, created_at: "2026-09-01T00:00:00Z" }) as unknown as AgentOut;

function serve(teams: CoworkerTeam[], agents: AgentOut[] = [agent("ag-1", "builder"), agent("ag-2", "tester"), agent("ag-3", "taken")]) {
  vi.mocked(listCoworkerTeams).mockResolvedValue(teams);
  vi.mocked(getAgents).mockResolvedValue(agents);
  vi.mocked(getConsoleSession).mockResolvedValue({ kind: "operator", subject: "op", principal: null } as never);
}

function renderPage(mode: "setup" | "coworkers" | "autonomy" = "setup") {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const Wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>
      <StoreProvider>
        <WiredProvider>{children}</WiredProvider>
      </StoreProvider>
    </QueryClientProvider>
  );
  return render(<WiredTeamSetup mode={mode} />, { wrapper: Wrapper });
}

async function openScopeEditor() {
  await screen.findByTestId("team-scope");
  await userEvent.setup().click(screen.getByRole("button", { name: "Edit team scope →" }));
}

const conflictAt = (current: CoworkerTeam) =>
  new CoworkerTeamConflictError({ detail: { code: "team_version_conflict", current_version: current.version, current } });

beforeEach(() => {
  window.history.replaceState(null, "", "/");
  vi.clearAllMocks();
  workSetupProps = null;
});
afterEach(() => vi.restoreAllMocks());

describe("Team setup shell", () => {
  it("renders the real team: name, slug, owners, scopes and the read-only memory scope", async () => {
    serve([
      team({
        scopes: [{ id: "s-1", resource_kind: "repository", provider_kind: "github", host: "", external_id: "acme/widgets", display_name: "acme/widgets" }],
      }),
    ]);
    renderPage();
    await openScopeEditor();
    expect(screen.getByTestId("team-scope")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Team scope" })).toBeInTheDocument();
    expect(screen.getByText("GitHub Issues · acme/widgets")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Work sources and communication" })).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Routing" })).toBeNull();
    expect(screen.getByTestId("team-name")).toHaveValue("Alpha");
    expect(screen.getByTestId("team-slug")).toHaveTextContent("alpha-1234");
    expect(screen.getByTestId("team-memory-scope")).toHaveTextContent("team:team-1");
    expect(screen.getByTestId("team-owner")).toHaveTextContent("Pat Owner");
    expect(screen.getByTestId("team-scope-row")).toHaveTextContent("acme/widgets");
    expect(screen.getByTestId("team-version")).toHaveTextContent("Version 1");
    const text = document.body.textContent ?? "";
    for (const prototype of ["Software Delivery", "Bug triage", "Test repair", "PR review"]) expect(text).not.toContain(prototype);
  });

  it("offers a team picker over several teams and switches the page to the chosen one", async () => {
    const user = userEvent.setup();
    serve([team(), team({ id: "team-2", slug: "beta-5678", name: "Beta", description: "" })]);
    renderPage();
    await screen.findByTestId("team-scope");
    await user.selectOptions(screen.getByTestId("team-select"), "team-2");
    await openScopeEditor();
    expect(screen.getByTestId("team-name")).toHaveValue("Beta");
  });

  it("creates a team from a name, deriving the slug, and selects it", async () => {
    const user = userEvent.setup();
    serve([]);
    vi.mocked(createCoworkerTeam).mockResolvedValue(team({ id: "team-9", slug: "new-crew", name: "New crew" }));
    renderPage();
    const form = await screen.findByTestId("team-create");
    await user.type(within(form).getByLabelText("Team name"), "New crew");
    expect(within(form).getByLabelText("Slug (fixed after create)")).toHaveValue("new-crew");
    await user.click(screen.getByTestId("team-create-submit"));
    expect(createCoworkerTeam).toHaveBeenCalledWith({ name: "New crew", slug: "new-crew" });
    await openScopeEditor();
    expect(await screen.findByTestId("team-name")).toHaveValue("New crew");
  });

  it("shows the API's refusal when the slug is taken and keeps the form", async () => {
    const user = userEvent.setup();
    serve([]);
    vi.mocked(createCoworkerTeam).mockRejectedValue(
      new CoworkerTeamRefusalError(409, { detail: { code: "team_slug_exists", message: "That slug is taken." } }),
    );
    renderPage();
    const form = await screen.findByTestId("team-create");
    await user.type(within(form).getByLabelText("Team name"), "Alpha");
    await user.click(screen.getByTestId("team-create-submit"));
    expect(await screen.findByTestId("team-create-error")).toHaveTextContent("That slug is taken.");
    expect(screen.getByTestId("team-create")).toBeInTheDocument();
  });
});

describe("Scope tab", () => {
  it("creates an agent and assigns it to the selected team", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(createAgent).mockResolvedValue(agent("ag-new", "co-worker"));
    vi.mocked(createVersion).mockResolvedValue({ id: "ver-new", version_label: "v0.1.0" } as never);
    vi.mocked(uploadBundle).mockResolvedValue({} as never);
    vi.mocked(patchCoworkerTeam).mockResolvedValue(team({ version: 2, members: [
      { agent_id: "ag-1", agent_name: "builder", assigned_at: "2026-12-01T00:00:00Z" },
      { agent_id: "ag-new", agent_name: "co-worker", assigned_at: "2026-12-01T00:00:00Z" },
    ] }));
    renderPage();
    await screen.findByTestId("team-members");
    await user.click(screen.getByRole("button", { name: "Create co-worker" }));
    expect(screen.getByRole("heading", { name: "Create co-worker" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: /Team co-worker/ })).toHaveAttribute("aria-pressed", "true");
    await user.click(screen.getByRole("button", { name: /SRE triage/ }));
    expect((screen.getByTestId("skill-editor") as HTMLTextAreaElement).value).toContain("Investigates and routes production incidents");
    await user.type(screen.getByTestId("agent-channel"), "C0123ABCD");
    await user.click(screen.getByRole("button", { name: "Deploy" }));
    await waitFor(() => expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, member_agent_ids: ["ag-1", "ag-new"] }));
    expect(screen.queryByRole("heading", { name: "Create co-worker" })).toBeNull();
  });

  it("assigns and unassigns co-workers from team scope with version checks", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(patchCoworkerTeam).mockResolvedValueOnce(team({ version: 2, members: [
      { agent_id: "ag-1", agent_name: "builder", assigned_at: "2026-12-01T00:00:00Z" },
      { agent_id: "ag-2", agent_name: "tester", assigned_at: "2026-12-01T00:00:00Z" },
    ] })).mockResolvedValueOnce(team({ version: 3 }));
    renderPage();
    await screen.findByTestId("team-members");
    await user.selectOptions(screen.getByTestId("team-member-select"), "ag-2");
    await user.click(screen.getByTestId("team-member-assign"));
    await waitFor(() => expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, member_agent_ids: ["ag-1", "ag-2"] }));
    await user.click(within(screen.getByTestId("team-members")).getAllByRole("button", { name: "Unassign" })[1]);
    await waitFor(() => expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 2, member_agent_ids: ["ag-1"] }));
  });

  it("adds a repository and a tracker and saves them against the loaded version", async () => {
    const user = userEvent.setup();
    serve([team()]);
    const saved = team({
      version: 2,
      scopes: [
        { id: "s-1", resource_kind: "repository", provider_kind: "github", host: "", external_id: "acme/widgets", display_name: "acme/widgets" },
        { id: "s-2", resource_kind: "tracker", provider_kind: "jira", host: "", external_id: "WID", display_name: "Widgets board" },
      ],
    });
    vi.mocked(patchCoworkerTeam).mockResolvedValue(saved);
    renderPage();
    await openScopeEditor();

    await user.type(screen.getByTestId("scope-provider"), "github");
    await user.type(screen.getByTestId("scope-external-id"), "acme/widgets");
    await user.click(screen.getByTestId("scope-add"));
    await user.selectOptions(screen.getByTestId("scope-kind"), "tracker");
    await user.clear(screen.getByTestId("scope-provider"));
    await user.type(screen.getByTestId("scope-provider"), "jira");
    await user.type(screen.getByTestId("scope-external-id"), "WID");
    await user.type(screen.getByTestId("scope-display-name"), "Widgets board");
    await user.click(screen.getByTestId("scope-add"));
    expect(screen.getAllByTestId("team-scope-row")).toHaveLength(2);

    await user.click(screen.getByTestId("team-scope-save"));
    expect(patchCoworkerTeam).toHaveBeenCalledTimes(1);
    expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", {
      expected_version: 1,
      scopes: [
        { resource_kind: "repository", provider_kind: "github", host: "", external_id: "acme/widgets", display_name: "acme/widgets" },
        { resource_kind: "tracker", provider_kind: "jira", host: "", external_id: "WID", display_name: "Widgets board" },
      ],
    });
    await waitFor(() => expect(screen.getByTestId("team-version")).toHaveTextContent("Version 2"));
    expect(screen.getAllByText("Widgets board")).toHaveLength(2);
    expect(screen.queryByText("GitHub Issues · acme/widgets")).toBeNull();
    expect(screen.queryByTestId("team-conflict-banner")).toBeNull();
  });

  it("keeps Save off until something changed", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await openScopeEditor();
    expect(screen.getByTestId("team-scope-save")).toBeDisabled();
    await user.type(screen.getByTestId("team-name"), "!");
    expect(screen.getByTestId("team-scope-save")).toBeEnabled();
  });

  it("removes an owner by sending the remaining owner ids", async () => {
    const user = userEvent.setup();
    serve([team({ owners: [
      { principal_id: "p-1", display_name: "Pat Owner", email: "pat@example.com" },
      { principal_id: "p-2", display_name: null, email: "kim@example.com" },
    ] })]);
    vi.mocked(patchCoworkerTeam).mockResolvedValue(team({ version: 2 }));
    renderPage();
    await openScopeEditor();
    const owners = await screen.findAllByTestId("team-owner");
    expect(owners).toHaveLength(2);
    expect(owners[1]).toHaveTextContent("kim@example.com");
    await user.click(within(owners[1]).getByRole("button", { name: "Remove" }));
    await user.click(screen.getByTestId("team-scope-save"));
    expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, owner_principal_ids: ["p-1"] });
  });

  it("offers to add the signed-in principal as an owner, and only for a principal session", async () => {
    const user = userEvent.setup();
    serve([team({ owners: [] })]);
    vi.mocked(getConsoleSession).mockResolvedValue({
      kind: "principal",
      subject: "me",
      principal: { id: "p-me", display_name: "Me Myself", email: "me@example.com" },
    } as never);
    vi.mocked(patchCoworkerTeam).mockResolvedValue(team({ version: 2 }));
    renderPage();
    await openScopeEditor();
    await user.click(await screen.findByTestId("team-owner-add-me"));
    await user.click(screen.getByTestId("team-scope-save"));
    expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, owner_principal_ids: ["p-me"] });
  });

  it("does not offer owner add for an operator session", async () => {
    serve([team({ owners: [] })]);
    renderPage();
    await openScopeEditor();
    await waitFor(() => expect(getConsoleSession).toHaveBeenCalled());
    expect(screen.queryByTestId("team-owner-add-me")).toBeNull();
  });

  it("on a stale save shows the conflict banner and replaces the form with the current team", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(patchCoworkerTeam).mockRejectedValue(
      conflictAt(team({ version: 3, name: "Alpha renamed elsewhere", description: "Changed out of band" })),
    );
    renderPage();
    await openScopeEditor();
    await user.type(screen.getByTestId("team-name"), " mine");
    await user.click(screen.getByTestId("team-scope-save"));

    expect(await screen.findByTestId("team-conflict-banner")).toHaveTextContent("changed since you loaded it");
    expect(screen.getByTestId("team-name")).toHaveValue("Alpha renamed elsewhere");
    expect(screen.getByTestId("team-description")).toHaveValue("Changed out of band");
    expect(screen.getByTestId("team-version")).toHaveTextContent("Version 3");
    expect(screen.getByTestId("team-scope-save")).toBeDisabled();
  });

  it("handles the API's real 409 body: the actual client parses it into the current team", async () => {
    const user = userEvent.setup();
    serve([team()]);
    const real = await vi.importActual<typeof import("../../api/client")>("../../api/client");
    vi.mocked(patchCoworkerTeam).mockImplementation(real.patchCoworkerTeam);
    const body = {
      detail: {
        code: "team_version_conflict",
        current_version: 3,
        current: team({ version: 3, description: "Written by someone else" }),
      },
    };
    const fetchSpy = vi
      .spyOn(globalThis, "fetch")
      .mockResolvedValue(new Response(JSON.stringify(body), { status: 409, headers: { "Content-Type": "application/json" } }));
    renderPage();
    await openScopeEditor();
    await user.type(screen.getByTestId("team-name"), "!");
    await user.click(screen.getByTestId("team-scope-save"));

    expect(await screen.findByTestId("team-conflict-banner")).toBeInTheDocument();
    expect(screen.getByTestId("team-description")).toHaveValue("Written by someone else");
    expect(screen.getByTestId("team-name")).toHaveValue("Alpha");
    const [url, init] = fetchSpy.mock.calls[0];
    expect(String(url)).toContain("/coworker-teams/team-1");
    expect(JSON.parse(String((init as RequestInit).body))).toEqual({ name: "Alpha!", expected_version: 1 });
  });

  it("shows a coded refusal inline without touching the form", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(patchCoworkerTeam).mockRejectedValue(
      new CoworkerTeamRefusalError(404, { detail: { code: "principal_not_found", message: "Owner not found." } }),
    );
    renderPage();
    await openScopeEditor();
    await user.type(screen.getByTestId("team-name"), "x");
    await user.click(screen.getByTestId("team-scope-save"));
    expect(await screen.findByTestId("team-scope-error")).toHaveTextContent("Owner not found.");
    expect(screen.getByTestId("team-name")).toHaveValue("Alphax");
    expect(screen.queryByTestId("team-conflict-banner")).toBeNull();
  });
});

describe("Routing within Scope", () => {
  it("shows editable routes and an add form in one pane, without Slack", async () => {
    serve([team()], [{ ...agent("ag-1", "builder"), factory_slack_channel: "C0EXAMPLE1", channels: [
      { kind: "github", address: "acme/widgets", adapter: "github-app" },
      { kind: "slack", address: "C0EXAMPLE1", adapter: "default" },
    ] } as AgentOut]);
    renderPage();
    await screen.findByTestId("team-scope");
    expect(screen.queryByRole("button", { name: "Routing" })).toBeNull();
    expect(screen.getByTestId("team-routing")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Routing" })).toBeInTheDocument();
    expect(screen.getByTestId("routing-row")).toHaveTextContent("GitHub");
    expect(screen.getByRole("textbox", { name: "builder github address" })).toHaveValue("acme/widgets");
    expect(screen.queryByRole("combobox", { name: "builder github co-worker" })).toBeNull();
    expect(screen.getByRole("heading", { name: "Add route" })).toBeInTheDocument();
    expect(screen.getByRole("combobox", { name: "New route co-worker" })).toBeInTheDocument();
    expect(screen.queryByText("C0EXAMPLE1")).toBeNull();
    expect(screen.queryByTestId("progress-channel-stub")).toBeNull();
  });

  it("shows a Linear tracker as a route and offers it as a source", async () => {
    const binding = { kind: "linear", address: "ENG", adapter: "linear-app" };
    serve([team()], [{ ...agent("ag-1", "builder"), channels: [binding] } as AgentOut]);
    renderPage();
    const row = await screen.findByTestId("routing-row");
    expect(within(row).getByText("Linear")).toBeInTheDocument();
    expect(screen.getByRole("textbox", { name: "builder linear address" })).toHaveValue("ENG");
    const source = screen.getByRole("combobox", { name: "New route source" });
    expect(within(source).getAllByRole("option").map((option) => option.textContent)).toEqual(["GitHub", "GitLab", "Jira", "Linear"]);
  });

  it("edits and adds routes through the existing agent binding API", async () => {
    const user = userEvent.setup();
    const binding = { kind: "github", address: "acme/widgets", adapter: "github-app" };
    serve([team()], [{ ...agent("ag-1", "builder"), channels: [binding] } as AgentOut]);
    vi.mocked(patchAgentChannel).mockResolvedValue(agent("ag-1", "builder"));
    vi.mocked(addAgentSurface).mockResolvedValue(agent("ag-1", "builder"));
    renderPage();
    await screen.findByTestId("team-routing");
    await user.clear(screen.getByRole("textbox", { name: "builder github address" }));
    await user.type(screen.getByRole("textbox", { name: "builder github address" }), "acme/next");
    await user.click(within(screen.getByTestId("routing-row")).getByRole("button", { name: "Save" }));
    await waitFor(() => expect(patchAgentChannel).toHaveBeenCalledWith("ag-1", binding, { kind: "github", address: "acme/next" }));
    await user.selectOptions(screen.getByRole("combobox", { name: "New route source" }), "jira");
    await user.type(screen.getByRole("textbox", { name: "New route address" }), "WID");
    await user.selectOptions(screen.getByRole("combobox", { name: "New route co-worker" }), "ag-1");
    await user.type(screen.getByRole("textbox", { name: "New route endpoint" }), "https://example.test/reply");
    await user.type(screen.getByRole("textbox", { name: "New route adapter" }), "jira-app");
    await user.click(screen.getByRole("button", { name: "Add route" }));
    await waitFor(() => expect(addAgentSurface).toHaveBeenCalledWith("ag-1", { kind: "jira", address: "WID", endpoint: "https://example.test/reply", adapter: "jira-app" }));
    expect(removeAgentSurface).not.toHaveBeenCalled();
    vi.mocked(removeAgentSurface).mockResolvedValue();
    await user.click(within(screen.getByTestId("routing-row")).getByRole("button", { name: "Remove" }));
    await waitFor(() => expect(removeAgentSurface).toHaveBeenCalledWith("ag-1", binding));
  });

});

describe("Work types tab", () => {
  it("mounts the Work setup editor with the selected team", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await screen.findByTestId("team-scope");
    await user.click(screen.getByRole("button", { name: "Work types" }));
    expect(await screen.findByTestId("work-setup-stub")).toHaveTextContent("work setup for Alpha v1");
  });

  it("swaps in the current team and shows the banner when the editor reports a conflict", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await screen.findByTestId("team-scope");
    await user.click(screen.getByRole("button", { name: "Work types" }));
    await screen.findByTestId("work-setup-stub");
    workSetupProps!.onConflict(conflictAt(team({ version: 4, name: "Alpha current" })));
    expect(await screen.findByTestId("team-conflict-banner")).toBeInTheDocument();
    expect(screen.getByTestId("work-setup-stub")).toHaveTextContent("work setup for Alpha current v4");
  });

  it("takes a saved readback from the editor and clears the banner", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await screen.findByTestId("team-scope");
    await user.click(screen.getByRole("button", { name: "Work types" }));
    await screen.findByTestId("work-setup-stub");
    workSetupProps!.onConflict(conflictAt(team({ version: 4 })));
    await screen.findByTestId("team-conflict-banner");
    workSetupProps!.onSaved(team({ version: 5 }));
    await waitFor(() => expect(screen.queryByTestId("team-conflict-banner")).toBeNull());
    expect(screen.getByTestId("work-setup-stub")).toHaveTextContent("v5");
  });
});

describe("Co-workers page", () => {
  it("does not infer unassigned co-workers when teams fail to load", async () => {
    serve([team()]);
    vi.mocked(listCoworkerTeams).mockRejectedValue(new Error("Team service unavailable"));
    renderPage("coworkers");
    expect(await screen.findByText(/Could not load teams: Team service unavailable/)).toBeInTheDocument();
    expect(screen.queryByRole("tab", { name: /Unassigned/ })).toBeNull();
  });

  it("does not show an empty unassigned list when agents fail to load", async () => {
    serve([team()]);
    vi.mocked(getAgents).mockRejectedValue(new Error("Agent service unavailable"));
    renderPage("coworkers");
    expect(await screen.findByText(/Could not load co-workers: Agent service unavailable/)).toBeInTheDocument();
    expect(screen.queryByTestId("unassigned-coworkers")).toBeNull();
  });

  it("opens schedules and the eval results matrix from the co-worker detail", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    await user.click(screen.getByRole("button", { name: "Schedules" }));
    expect(screen.getByTestId("schedules-stub")).toHaveTextContent("ag-1");
    await user.click(screen.getByRole("button", { name: "Evals" }));
    await user.click(screen.getByRole("button", { name: "Results" }));
    expect(screen.getByTestId("results-stub")).toHaveTextContent("default");
    expect(screen.queryByText("Shared results")).toBeNull();
  });

  it("requires confirmation before deleting an agent", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(deleteAgent).mockResolvedValue();
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    await user.click(screen.getByRole("button", { name: "Delete co-worker" }));
    expect(deleteAgent).not.toHaveBeenCalled();
    await user.click(screen.getByRole("button", { name: "Confirm delete co-worker" }));
    await waitFor(() => expect(deleteAgent).toHaveBeenCalledWith("ag-1"));
  });

  it("keeps skill deployment, thread reset, behavior and versions reachable", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    await user.click(screen.getByRole("button", { name: "Agent logic" }));
    await user.click(screen.getByRole("button", { name: "View deployed bundle files →" }));
    expect(screen.getByTestId("factory-agent-stub")).toHaveTextContent("files only");
    await user.click(screen.getByRole("button", { name: "Edit skills and deploy new version →" }));
    expect(screen.getByTestId("bundle-editor-stub")).toHaveTextContent("ag-1 bundle");
    await user.click(screen.getByRole("button", { name: "← Agent logic" }));
    await user.click(screen.getByRole("button", { name: "Configure behavior packs →" }));
    expect(screen.getByTestId("behavior-packs-stub")).toHaveTextContent("ag-1");
    await user.click(screen.getByRole("button", { name: "← Agent logic" }));
    await user.click(screen.getByRole("button", { name: "Memory" }));
    expect(screen.getByTestId("coworker-memory-stub")).toHaveTextContent("ag-1");
    await user.click(screen.getByRole("button", { name: "Sandbox" }));
    expect(screen.getByTestId("thread-reset-stub")).toHaveTextContent("ag-1");
    await user.click(screen.getByRole("button", { name: "Versions" }));
    expect(screen.getByTestId("versions-stub")).toHaveTextContent("ag-1");
    await user.click(screen.getByRole("button", { name: "Communication" }));
    expect(screen.getByRole("heading", { name: "External identities" })).toBeInTheDocument();
    expect(screen.queryByTestId("bundle-editor-stub")).toBeNull();
  });

  it("shows stored external identity bindings and a separate progress channel", async () => {
    const user = userEvent.setup();
    serve([team()], [{ ...agent("ag-1", "builder"), channels: [
      { kind: "github", address: "acme/widgets", adapter: "github-app" },
      { kind: "slack", address: "C0EXAMPLE1", adapter: "default" },
    ] } as AgentOut]);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    expect(screen.getByRole("button", { name: "Copy co-worker ID" })).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Communication" }));
    expect(screen.getByRole("heading", { name: "External identities" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Progress channel" })).toBeInTheDocument();
    expect(screen.getByText("C0EXAMPLE1")).toBeInTheDocument();
    expect(screen.getByText("default")).toBeInTheDocument();
    expect(screen.queryByText("acme/widgets")).toBeNull();
    expect(screen.queryByTestId("bundle-editor-stub")).toBeNull();
    expect(screen.getByTestId("progress-channel-stub")).toHaveTextContent("ag-1 none");
    expect(screen.getByTestId("coworker-detail")).not.toHaveTextContent("display name unavailable");
    expect(screen.getByTestId("coworker-detail")).not.toHaveTextContent("Bot ID");
    expect(screen.queryByRole("heading", { name: "Purpose routing" })).toBeNull();
    expect(screen.queryByRole("heading", { name: "Surfaces and progress" })).toBeNull();
  });

  it("shows the runner default when the agent has no model override", async () => {
    const user = userEvent.setup();
    vi.mocked(getConfig).mockResolvedValue({ org_name: "Curie", default_model: "claude-sonnet-5-5" });
    serve([team()], [{ ...agent("ag-1", "builder"), model: null }]);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    await user.click(screen.getByRole("button", { name: "Agent logic" }));
    expect(screen.getByText("claude-sonnet-5-5 (platform default)")).toBeInTheDocument();
    expect(screen.getByTestId("coworker-detail")).not.toHaveTextContent("Declared LLM");
    vi.mocked(updateAgent).mockResolvedValue({ ...agent("ag-1", "builder"), model: "claude-opus-5-5", reviewer_model: "claude-sonnet-5-5" });
    await user.click(screen.getByRole("button", { name: "Edit models →" }));
    await user.type(screen.getByRole("textbox", { name: "Model override" }), "claude-opus-5-5");
    await user.type(screen.getByRole("textbox", { name: "Reviewer model override" }), "claude-sonnet-5-5");
    await user.click(screen.getByRole("button", { name: "Save models" }));
    await waitFor(() => expect(updateAgent).toHaveBeenCalledWith("ag-1", { model: "claude-opus-5-5", reviewer_model: "claude-sonnet-5-5" }));
    expect(await screen.findByText("claude-opus-5-5")).toBeInTheDocument();
  });

  it("shows the prototype columns without assignment actions and opens a co-worker", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage("coworkers");
    await screen.findByTestId("team-coworkers");
    expect(screen.getByText("1 assigned to this team")).toBeInTheDocument();
    expect(screen.getAllByRole("columnheader").map((cell) => cell.textContent)).toEqual(["Co-worker", "Purpose", "Deployed version", "Channels", "Details"]);
    expect(screen.getByTestId("team-member")).toHaveTextContent("builder");
    expect(screen.getByTestId("team-member")).not.toHaveTextContent("opus");
    expect(screen.queryByText("Assign a co-worker")).toBeNull();
    expect(screen.queryByRole("button", { name: "Unassign" })).toBeNull();
    expect(screen.queryByRole("button", { name: /Agent directory|Version inventory|All agent costs/ })).toBeNull();
    await user.click(screen.getByRole("button", { name: "Open builder" }));
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("Current deployment");
    expect(screen.getByText("ag-1")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "builder", level: 1 })).toBeInTheDocument();
    expect(screen.queryByRole("heading", { name: "Co-workers", level: 1 })).toBeNull();
    expect(screen.queryByText("Team setting")).toBeNull();
    expect(screen.queryByText("Console record")).toBeNull();
    await user.click(screen.getByRole("button", { name: "Inspect evals →" }));
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("Evaluation suites");
    await user.click(screen.getByRole("button", { name: "Agent logic" }));
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("Model");
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("opus");
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("Reviewer model");
    expect(screen.queryByTestId("factory-agent-stub")).toBeNull();
    expect(screen.queryByText(/These files describe available roles/)).toBeNull();
    expect(screen.queryByText(/Production view:/)).toBeNull();
    await user.click(screen.getByRole("button", { name: "View deployed bundle files →" }));
    expect(screen.getByTestId("coworker-bundle")).toHaveTextContent("deployed bundle");
    expect(screen.getByTestId("factory-agent-stub")).toHaveTextContent("ag-1 all files");
    await user.click(screen.getByRole("button", { name: "← Agent logic" }));
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("Model");
    await user.click(screen.getByRole("button", { name: "Sandbox" }));
    expect(screen.getByTestId("coworker-detail")).toHaveTextContent("Not exposed by the current deployment API");
    await user.click(screen.getByRole("button", { name: /All co-workers/ }));
    expect(screen.getByTestId("team-coworkers")).toBeInTheDocument();
  });

  it.each([
    [[{ path: ".mcp.json", content: '{"mcpServers":{"notes":{"command":"python3"}}}' }], "notes →"],
    [[{ path: ".mcp.json", content: "{" }], "The .mcp.json could not be read"],
    [[{ path: "evals/cases.json", content: "{}" }], "No .mcp.json in the active bundle"],
  ])("says what the active bundle declares in .mcp.json", async (files, shown) => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(listVersions).mockResolvedValue([{ id: "v1", version_label: "1.0", created_at: "2026-12-01T00:00:00Z" }] as never);
    vi.mocked(listDeployments).mockResolvedValue([{ id: "d1", version_id: "v1", status: "active" }] as never);
    vi.mocked(getVersionFiles).mockResolvedValue({ files } as never);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    await user.click(screen.getByRole("button", { name: "Agent logic" }));
    expect(await screen.findByText(shown)).toBeInTheDocument();
  });

  it("lists deployed eval suites and opens definitions and cases in the bundle", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(listVersions).mockResolvedValue([{ id: "v1", version_label: "1.0", created_at: "2026-12-01T00:00:00Z" }] as never);
    vi.mocked(listDeployments).mockResolvedValue([{ id: "d1", version_id: "v1", status: "active" }] as never);
    vi.mocked(getVersionFiles).mockResolvedValue({ files: [
      { path: "evals/cases.json", content: JSON.stringify({ name: "Factory behavior", cases: [{ id: "reads-issue" }, { id: "stops-safely" }] }) },
      { path: "evals/investigation-cases.json", content: JSON.stringify({ name: "Investigation classification", cases: [{ id: "reproduced" }] }) },
      { path: "evals/invalid.json", content: "not json" },
    ] } as never);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    await user.click(screen.getByRole("button", { name: "Evals" }));
    expect(await screen.findByRole("button", { name: /Factory behavior.*2 cases/ })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: /Investigation classification.*1 case/ })).toBeInTheDocument();
    expect(screen.queryByText("Eval runs")).toBeNull();
    await user.click(screen.getByRole("button", { name: /Investigation classification.*1 case/ }));
    expect(screen.getByRole("button", { name: /Investigation classification.*1 case/ })).toHaveAttribute("aria-pressed", "true");
    await user.click(screen.getByRole("button", { name: "View reproduced in deployed bundle" }));
    expect(screen.getByTestId("factory-agent-stub")).toHaveTextContent("ag-1 evals/investigation-cases.json reproduced");
    await user.click(screen.getByRole("button", { name: "← Evals" }));
    await user.click(screen.getByRole("button", { name: "evals/investigation-cases.json →" }));
    expect(screen.getByTestId("factory-agent-stub")).toHaveTextContent("ag-1 evals/investigation-cases.json");
  });

  it("names the environment a co-worker is deployed to", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(listVersions).mockResolvedValue([{ id: "v1", version_label: "1.0", created_at: "2026-12-01T00:00:00Z" }] as never);
    vi.mocked(listDeployments).mockResolvedValue([{ id: "d1", version_id: "v1", environment: "dev", status: "active", deployed_at: "2026-12-02T00:00:00Z" },
      // prod moved on from this version, but its row stays active.
      { id: "d2", version_id: "v1", environment: "prod", status: "active", deployed_at: "2026-12-01T00:00:00Z" },
      { id: "d3", version_id: "v0", environment: "prod", status: "active", deployed_at: "2026-12-03T00:00:00Z" },
    ] as never);
    renderPage("coworkers");
    await user.click(await screen.findByRole("button", { name: "Open builder" }));
    expect(await screen.findByText("Deployed 1.0 to dev")).toBeInTheDocument();
    expect(screen.getByText("Active in dev")).toBeInTheDocument();
  });
});
