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
  getAgents,
  getConsoleSession,
  listCoworkerTeams,
  patchCoworkerTeam,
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
    listCoworkerTeams: vi.fn(),
    createCoworkerTeam: vi.fn(),
    patchCoworkerTeam: vi.fn(),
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
  WiredFactoryAgent: ({ agentId }: { agentId: string }) => <div data-testid="factory-agent-stub">{agentId}</div>,
}));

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

function renderPage() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const Wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>
      <StoreProvider>
        <WiredProvider>{children}</WiredProvider>
      </StoreProvider>
    </QueryClientProvider>
  );
  return render(<WiredTeamSetup />, { wrapper: Wrapper });
}

const conflictAt = (current: CoworkerTeam) =>
  new CoworkerTeamConflictError({ detail: { code: "team_version_conflict", current_version: current.version, current } });

beforeEach(() => {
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
    expect(await screen.findByTestId("team-scope")).toBeInTheDocument();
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
    await screen.findByTestId("team-scope");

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
    expect(screen.queryByTestId("team-conflict-banner")).toBeNull();
  });

  it("keeps Save off until something changed", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await screen.findByTestId("team-scope");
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
    await user.click(await screen.findByTestId("team-owner-add-me"));
    await user.click(screen.getByTestId("team-scope-save"));
    expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, owner_principal_ids: ["p-me"] });
  });

  it("does not offer owner add for an operator session", async () => {
    serve([team({ owners: [] })]);
    renderPage();
    await screen.findByTestId("team-scope");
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
    await screen.findByTestId("team-scope");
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
    await screen.findByTestId("team-scope");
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
    await screen.findByTestId("team-scope");
    await user.type(screen.getByTestId("team-name"), "x");
    await user.click(screen.getByTestId("team-scope-save"));
    expect(await screen.findByTestId("team-scope-error")).toHaveTextContent("Owner not found.");
    expect(screen.getByTestId("team-name")).toHaveValue("Alphax");
    expect(screen.queryByTestId("team-conflict-banner")).toBeNull();
  });
});

describe("Work setup tab", () => {
  it("mounts the Work setup editor with the selected team", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await screen.findByTestId("team-scope");
    await user.click(screen.getByRole("button", { name: "Work setup" }));
    expect(await screen.findByTestId("work-setup-stub")).toHaveTextContent("work setup for Alpha v1");
  });

  it("swaps in the current team and shows the banner when the editor reports a conflict", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await screen.findByTestId("team-scope");
    await user.click(screen.getByRole("button", { name: "Work setup" }));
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
    await user.click(screen.getByRole("button", { name: "Work setup" }));
    await screen.findByTestId("work-setup-stub");
    workSetupProps!.onConflict(conflictAt(team({ version: 4 })));
    await screen.findByTestId("team-conflict-banner");
    workSetupProps!.onSaved(team({ version: 5 }));
    await waitFor(() => expect(screen.queryByTestId("team-conflict-banner")).toBeNull());
    expect(screen.getByTestId("work-setup-stub")).toHaveTextContent("v5");
  });
});

describe("Co-workers tab", () => {
  async function openTab(user: ReturnType<typeof userEvent.setup>) {
    await screen.findByTestId("team-scope");
    await user.click(screen.getByRole("button", { name: "Co-workers" }));
    await screen.findByTestId("team-coworkers");
  }

  it("lists the members and inspects one read-only with the sandbox note", async () => {
    const user = userEvent.setup();
    serve([team()]);
    renderPage();
    await openTab(user);
    expect(screen.getByTestId("team-member")).toHaveTextContent("builder");
    await user.click(screen.getByRole("button", { name: "Inspect" }));
    expect(screen.getByTestId("factory-agent-stub")).toHaveTextContent("ag-1");
    expect(screen.getByTestId("team-member-sandbox")).toHaveTextContent("managed by deployment");
  });

  it("assigns an unassigned agent and never offers one another team already holds", async () => {
    const user = userEvent.setup();
    serve([
      team(),
      team({ id: "team-2", slug: "beta-5678", name: "Beta", members: [{ agent_id: "ag-3", agent_name: "taken", assigned_at: "2026-12-01T00:00:00Z" }] }),
    ]);
    vi.mocked(patchCoworkerTeam).mockResolvedValue(team({ version: 2 }));
    renderPage();
    await openTab(user);
    const select = screen.getByTestId("team-member-select");
    const offered = within(select).getAllByRole("option").map((o) => o.textContent);
    expect(offered).toEqual(["Choose a co-worker", "tester"]);
    await user.selectOptions(select, "ag-2");
    await user.click(screen.getByTestId("team-member-assign"));
    expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, member_agent_ids: ["ag-1", "ag-2"] });
  });

  it("unassigns a member by sending the remaining ids", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(patchCoworkerTeam).mockResolvedValue(team({ version: 2, members: [] }));
    renderPage();
    await openTab(user);
    await user.click(screen.getByRole("button", { name: "Unassign" }));
    expect(patchCoworkerTeam).toHaveBeenCalledWith("team-1", { expected_version: 1, member_agent_ids: [] });
    expect(await screen.findByText("No co-worker is assigned to this team.")).toBeInTheDocument();
  });

  it("shows the conflict banner when a stale assignment is refused", async () => {
    const user = userEvent.setup();
    serve([team()]);
    vi.mocked(patchCoworkerTeam).mockRejectedValue(conflictAt(team({ version: 3, members: [] })));
    renderPage();
    await openTab(user);
    await user.click(screen.getByRole("button", { name: "Unassign" }));
    expect(await screen.findByTestId("team-conflict-banner")).toBeInTheDocument();
    expect(screen.queryByTestId("team-member")).toBeNull();
  });
});
