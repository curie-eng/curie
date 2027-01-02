import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { useEffect } from "react";
import { WiredAgentDetail } from "./WiredAgentDetail";
import { StoreProvider, useStore } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import {
  getAgents,
  listVersions,
  listDeployments,
  getVersionFiles,
  updateAgent,
  patchAgentChannel,
  addAgentSurface,
  removeAgentSurface,
  uploadBundle,
  createDeployment,
  createVersionFromEdits,
  ApiError,
  type AgentOut,
  type VersionOut,
  type DeploymentOut,
  type BundleFiles,
} from "../../api/client";

// Mock only the data-layer calls; preserve the real ApiError/BundleValidationError
// classes (the hooks branch on `instanceof ApiError`) and the untouched helpers.
// `patchAgentChannel` is mocked for the channel-edit tests; `updateAgent` for the
// model-edit tests; `createDeployment` for the promote-to-prod tests;
// `createVersionFromEdits` for the skill deploy tests. `uploadBundle` is stubbed to
// prove an edit never uploads an archive.
vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    listVersions: vi.fn(),
    listDeployments: vi.fn(),
    getVersionFiles: vi.fn(),
    updateAgent: vi.fn(),
    patchAgentChannel: vi.fn(),
    addAgentSurface: vi.fn(),
    removeAgentSurface: vi.fn(),
    createVersionFromEdits: vi.fn(),
    uploadBundle: vi.fn(),
    createDeployment: vi.fn(),
  };
});

// The mocked agent carries a Slack channel binding (the channel-edit test pre-fills
// the input with its address; the promote/bundle tests only need the detail to render).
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

const version = (id: string, label: string): VersionOut => ({
  id,
  agent_id: "a1",
  version_label: label,
  bundle_ref: "ref",
  bundle_sha256: "sha",
  commit_sha: null,
  created_by: "ui",
  created_at: "2026-07-01T00:00:00Z",
});

const deployment = (version_id: string, environment: "prod" | "dev", deployed_at: string): DeploymentOut => ({
  id: `dep-${version_id}-${environment}`,
  agent_id: "a1",
  version_id,
  environment,
  commit_sha: null,
  status: "active",
  deployed_at,
  workspace_enabled: false,
});

// v1 is the prod-active version (what the editor loads); v2 is the dev-active
// version — the one promote-to-prod must ship. Both versions exist so the detail
// renders and devActiveVersionId resolves to v2.
const VERSIONS = [version("v1", "v0.1.0"), version("v2", "v0.2.0")];
const DEPLOYMENTS = [
  deployment("v1", "prod", "2026-07-05T00:00:00Z"),
  deployment("v2", "dev", "2026-07-07T00:00:00Z"),
];

// A bundle with a SKILL.md AND the two non-skill files the bundle-tree test must
// surface (item 4): the manifest and evals/cases.json.
const FILES: BundleFiles = {
  files: [
    { path: "skills/deal-desk/SKILL.md", content: "---\nname: deal-desk\ndescription: d\n---\n# body" },
    { path: ".claude-plugin/plugin.json", content: '{"name":"deal-desk","version":"v0.1.0"}' },
    { path: "evals/cases.json", content: "[]" },
  ],
};

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getAgents).mockResolvedValue([AGENT]);
  vi.mocked(listVersions).mockResolvedValue(VERSIONS);
  vi.mocked(listDeployments).mockResolvedValue(DEPLOYMENTS);
  vi.mocked(getVersionFiles).mockResolvedValue(FILES);
  vi.mocked(updateAgent).mockResolvedValue(AGENT);
  vi.mocked(patchAgentChannel).mockResolvedValue({
    ...AGENT,
    channels: [{ kind: "slack", address: "C9999ZZZZ" }],
  });
  vi.mocked(addAgentSurface).mockResolvedValue(AGENT);
  vi.mocked(removeAgentSurface).mockResolvedValue();
  vi.mocked(createDeployment).mockResolvedValue(deployment("v2", "prod", "2026-07-08T00:00:00Z"));
});

// Render the detail surface directly, dispatching openAgentDetail on mount so the
// store points at the mocked agent (the same action the Agents list dispatches).
function Harness() {
  const { dispatch } = useStore();
  useEffect(() => {
    dispatch({ type: "openAgentDetail", id: AGENT.id });
  }, [dispatch]);
  return <WiredAgentDetail />;
}

function renderDetail() {
  // WiredAgentDetail consumes react-query hooks (useAgentVersions/useVersionFiles),
  // so it needs a QueryClientProvider. A fresh client per render with retry off,
  // mirroring main.tsx and hooks.rq.test.tsx, so error/404 sentinels resolve on the
  // first response instead of being retried.
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider>
        <WiredProvider>
          <Harness />
        </WiredProvider>
      </StoreProvider>
    </QueryClientProvider>,
  );
}

function renderBundleEditor() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider><WiredProvider><WiredAgentDetail agentIdOverride={AGENT.id} variant="bundle" /></WiredProvider></StoreProvider>
    </QueryClientProvider>,
  );
}

function renderCommunicationEditor() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider><WiredProvider><WiredAgentDetail agentIdOverride={AGENT.id} variant="communication" /></WiredProvider></StoreProvider>
    </QueryClientProvider>,
  );
}

function renderRoutingEditor() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider><WiredProvider><WiredAgentDetail agentIdOverride={AGENT.id} variant="routing" /></WiredProvider></StoreProvider>
    </QueryClientProvider>,
  );
}

describe("Co-worker bundle editor", () => {
  it("keeps skill editing and version deployment without the legacy agent controls", async () => {
    renderBundleEditor();
    expect(await screen.findByTestId("skill-editor")).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Deploy new version" })).toBeInTheDocument();
    expect(screen.queryByTestId("channel-input")).toBeNull();
    expect(screen.queryByTestId("agent-memory")).toBeNull();
  });

  const OTHER = { path: "skills/other/SKILL.md", content: "---\nname: other\ndescription: o\n---\n# other" };

  it("sends only the edited skill against the active version, then deploys the result", async () => {
    const user = userEvent.setup();
    vi.mocked(getVersionFiles).mockResolvedValue({ files: [...FILES.files, OTHER] });
    vi.mocked(createVersionFromEdits).mockResolvedValue(version("v3", "v0.2.1"));
    renderBundleEditor();
    const editor = await screen.findByTestId("skill-editor");
    await user.type(editor, " more");
    await user.click(screen.getByRole("button", { name: "Deploy new version" }));

    expect(await screen.findByTestId("deploy-success")).toHaveTextContent("Deployed v0.2.1");
    expect(vi.mocked(createVersionFromEdits).mock.calls.map((call) => call.slice(0, 3))).toEqual([
      ["a1", "v1", { version_label: "v0.2.1", created_by: "ui", environment: "prod", files: { [FILES.files[0].path]: FILES.files[0].content + " more" } }],
    ]);
    expect(vi.mocked(createDeployment).mock.calls[0][0]).toEqual({ agent_id: "a1", version_id: "v3", environment: "prod", expected_version_id: "v1" });
    expect(uploadBundle).not.toHaveBeenCalled();
  });

  it("keeps the edit and deploys nothing when the base is no longer the deployed version", async () => {
    const user = userEvent.setup();
    vi.mocked(createVersionFromEdits).mockRejectedValue(new ApiError(409, "no longer the deployed version"));
    renderBundleEditor();
    await user.type(await screen.findByTestId("skill-editor"), " more");
    await user.click(screen.getByRole("button", { name: "Deploy new version" }));

    expect(await screen.findByTestId("deploy-error")).toHaveTextContent("no longer the deployed version");
    expect(screen.getByTestId("skill-editor")).toHaveValue(FILES.files[0].content + " more");
    expect(createDeployment).not.toHaveBeenCalled();
  });

  // Each version has its own text, and the topbar's pill is two plain buttons.
  const skillOf = (id: string) => `${FILES.files[0].content} of ${id}`;
  function EnvButtons() {
    const { dispatch } = useStore();
    return <>{(["prod", "dev"] as const).map((env) => <button key={env} type="button" onClick={() => dispatch({ type: "setEnv", env })}>{env}</button>)}</>;
  }
  function renderPerVersion() {
    vi.mocked(getVersionFiles).mockImplementation(async (_agent, id) => ({ files: [{ path: FILES.files[0].path, content: skillOf(id) }] }));
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    render(
      <QueryClientProvider client={client}>
        <StoreProvider><WiredProvider><EnvButtons /><WiredAgentDetail agentIdOverride={AGENT.id} variant="bundle" /></WiredProvider></StoreProvider>
      </QueryClientProvider>,
    );
  }
  const shows = (text: string) => waitFor(() => expect(screen.getByTestId("skill-editor")).toHaveValue(text));
  const clickDeploy = () => userEvent.click(screen.getByRole("button", { name: "Deploy new version" }));

  it("edits the version of the environment it deploys to and keeps each environment's draft", async () => {
    vi.mocked(createVersionFromEdits).mockResolvedValue(version("v3", "v0.2.1"));
    renderPerVersion();
    await shows(skillOf("v1"));
    await userEvent.type(screen.getByTestId("skill-editor"), " prod edit");
    await userEvent.click(screen.getByRole("button", { name: "dev" }));
    await shows(skillOf("v2"));
    await userEvent.type(screen.getByTestId("skill-editor"), " dev edit");
    await clickDeploy();

    await screen.findByText(/Deployed v0\.2\.1/);
    expect(vi.mocked(createVersionFromEdits).mock.calls[0].slice(1, 3)).toEqual([
      "v2", { version_label: "v0.2.1", created_by: "ui", environment: "dev", files: { [FILES.files[0].path]: `${skillOf("v2")} dev edit` } },
    ]);
    expect(vi.mocked(createDeployment).mock.calls[0][0]).toMatchObject({ version_id: "v3", environment: "dev", expected_version_id: "v2" });
    await userEvent.click(screen.getByRole("button", { name: "prod" }));
    await shows(`${skillOf("v1")} prod edit`);
    expect(screen.queryByTestId("deploy-success")).toBeNull();
    expect(screen.getByText("v0.1.0 → prod · unsaved edits")).toBeInTheDocument();
  });

  it("opens its own version when the deployment took effect but its answer was lost", async () => {
    vi.mocked(createVersionFromEdits).mockResolvedValue(version("v3", "v0.2.1"));
    vi.mocked(createDeployment).mockRejectedValueOnce(new Error("network error"));
    renderPerVersion();
    await shows(skillOf("v1"));
    await userEvent.type(screen.getByTestId("skill-editor"), " A");
    vi.mocked(listVersions).mockResolvedValue([...VERSIONS, version("v3", "v0.2.1")]);
    vi.mocked(listDeployments).mockResolvedValue([...DEPLOYMENTS, deployment("v3", "prod", "2026-07-09T00:00:00Z")]);
    await clickDeploy();
    await shows(skillOf("v3"));
    expect(await screen.findByTestId("deploy-success")).toHaveTextContent("Deployed v0.2.1");
    expect(screen.queryByTestId("deploy-error")).toBeNull();
    await userEvent.type(screen.getByTestId("skill-editor"), "!");
    expect(screen.getByTestId("skill-editor")).toHaveValue(`${skillOf("v3")}!`);
    expect(screen.queryByTestId("draft-outdated")).toBeNull();
  });

  it("does not take a deployment in another environment for its own", async () => {
    vi.mocked(listDeployments).mockResolvedValue([DEPLOYMENTS[1]]);
    vi.mocked(createVersionFromEdits).mockResolvedValue(version("v3", "v0.2.1"));
    vi.mocked(createDeployment).mockRejectedValueOnce(new ApiError(503, "try again"));
    renderPerVersion();
    await shows(skillOf("v2"));
    await userEvent.type(screen.getByTestId("skill-editor"), " A");
    vi.mocked(listVersions).mockResolvedValue([...VERSIONS, version("v3", "v0.2.1")]);
    vi.mocked(listDeployments).mockResolvedValue([DEPLOYMENTS[1], deployment("v3", "dev", "2026-07-09T00:00:00Z")]);
    await clickDeploy();
    expect(await screen.findByTestId("deploy-error")).toHaveTextContent("try again");
    expect(screen.queryByTestId("deploy-success")).toBeNull();
    expect(screen.getByTestId("skill-editor")).toHaveValue(`${skillOf("v2")} A`);
  });

  it("edits the served version when the target environment runs nothing yet", async () => {
    vi.mocked(listDeployments).mockResolvedValue([DEPLOYMENTS[1]]);
    renderPerVersion();
    await shows(skillOf("v2"));
  });

  it("takes no typing while a deploy is running", async () => {
    let finish = (_: VersionOut) => {};
    vi.mocked(createVersionFromEdits).mockReturnValue(new Promise((resolve) => { finish = resolve; }));
    renderPerVersion();
    await shows(skillOf("v1"));
    await userEvent.type(screen.getByTestId("skill-editor"), " A");
    await clickDeploy();
    await userEvent.type(screen.getByTestId("skill-editor"), " B");
    expect(screen.getByTestId("skill-editor")).toHaveValue(`${skillOf("v1")} A`);
    expect(screen.getByTestId("skill-editor")).toHaveAttribute("readonly");
    finish(version("v3", "v0.2.1"));
    await shows(skillOf("v3"));
    expect(screen.getByTestId("skill-editor")).not.toHaveAttribute("readonly");
  });

  it("deploys the version it already made when a failed deployment is retried", async () => {
    vi.mocked(createVersionFromEdits).mockResolvedValue(version("v3", "v0.2.1"));
    vi.mocked(createDeployment).mockRejectedValueOnce(new ApiError(503, "try again"));
    renderPerVersion();
    await shows(skillOf("v1"));
    await userEvent.type(screen.getByTestId("skill-editor"), " A");
    await clickDeploy();
    await screen.findByTestId("deploy-error");
    vi.mocked(listVersions).mockResolvedValue([...VERSIONS, version("v3", "v0.2.1")]);
    await clickDeploy();
    await screen.findByText(/Deployed v0\.2\.1/);
    expect(createVersionFromEdits).toHaveBeenCalledTimes(1);
    expect(vi.mocked(createDeployment).mock.calls.map(([body]) => body.version_id)).toEqual(["v3", "v3"]);
  });

  it("makes another version when the edits change after a failed deployment", async () => {
    vi.mocked(createVersionFromEdits).mockResolvedValueOnce(version("v3", "v0.2.1")).mockResolvedValueOnce(version("v4", "v0.2.2"));
    vi.mocked(createDeployment).mockRejectedValueOnce(new ApiError(503, "try again"));
    renderPerVersion();
    await shows(skillOf("v1"));
    await userEvent.type(screen.getByTestId("skill-editor"), " A");
    vi.mocked(listVersions).mockResolvedValue([...VERSIONS, version("v3", "v0.2.1")]);
    await clickDeploy();
    await screen.findByTestId("deploy-error");
    await userEvent.type(screen.getByTestId("skill-editor"), "B");
    await clickDeploy();
    await screen.findByText(/Deployed v0\.2\.2/);
    expect(vi.mocked(createVersionFromEdits).mock.calls[1].slice(1, 3)).toEqual([
      "v1", { version_label: "v0.2.2", created_by: "ui", environment: "prod", files: { [FILES.files[0].path]: `${skillOf("v1")} AB` } },
    ]);
  });

  it("keeps the text and offers the newer version when another one was deployed", async () => {
    vi.mocked(createVersionFromEdits).mockRejectedValue(new ApiError(409, "no longer the deployed version"));
    renderPerVersion();
    await shows(skillOf("v1"));
    await userEvent.type(screen.getByTestId("skill-editor"), " A");
    vi.mocked(listVersions).mockResolvedValue([...VERSIONS, version("v9", "v0.9.0")]);
    vi.mocked(listDeployments).mockResolvedValue([...DEPLOYMENTS, deployment("v9", "prod", "2026-07-09T00:00:00Z")]);
    await clickDeploy();
    expect(await screen.findByTestId("draft-outdated")).toHaveTextContent("v0.9.0 is now deployed");
    expect(screen.getByTestId("skill-editor")).toHaveValue(`${skillOf("v1")} A`);
    await userEvent.click(screen.getByRole("button", { name: "Discard edits and open it" }));
    await shows(skillOf("v9"));
    expect(screen.queryByTestId("draft-outdated")).toBeNull();
  });
});

describe("Co-worker communication editor", () => {
  it("shows stored surfaces and identity selectors separately from progress", async () => {
    vi.mocked(getAgents).mockResolvedValue([{ ...AGENT, channels: [
      { kind: "github", address: "acme/widgets", adapter: "github-app" },
      { kind: "slack", address: "C0123ABCD", adapter: "default" },
    ] }]);
    renderCommunicationEditor();
    expect(await screen.findByTestId("surface-add")).toBeInTheDocument();
    expect(screen.getByTestId("channel-input")).toHaveValue("C0123ABCD");
    expect(screen.getByTestId("channel-identity")).toHaveTextContent("default");
    expect(screen.queryByDisplayValue("acme/widgets")).toBeNull();
    expect(screen.queryByText("github-app")).toBeNull();
    expect(screen.queryByTestId("factory-progress-input")).toBeNull();
    expect(screen.queryByTestId("model-input")).toBeNull();
    expect(screen.queryByTestId("skill-editor")).toBeNull();
  });
});

describe("Team routing editor", () => {
  it("shows repository and tracker bindings without Slack or unrelated agent controls", async () => {
    vi.mocked(getAgents).mockResolvedValue([{ ...AGENT, channels: [
      { kind: "github", address: "acme/widgets", adapter: "github-app" },
      { kind: "jira", address: "WID", adapter: "jira-app" },
      { kind: "linear", address: "ENG", adapter: "linear-app" },
      { kind: "slack", address: "C0123ABCD", adapter: "default" },
    ] }]);
    renderRoutingEditor();
    expect(await screen.findByTestId("surface-add")).toBeInTheDocument();
    expect(screen.getAllByTestId("channel-input").map((input) => (input as HTMLInputElement).value)).toEqual(["acme/widgets", "WID", "ENG"]);
    expect(screen.getByRole("combobox", { name: "Source type" })).toBeInTheDocument();
    expect(screen.queryByTestId("model-input")).toBeNull();
    expect(screen.queryByTestId("skill-editor")).toBeNull();
    expect(screen.queryByTestId("factory-progress-input")).toBeNull();
  });
});

describe("WiredAgentDetail — channel edit (item 5)", () => {
  it("saves an edited Slack channel via patchAgentChannel and refetches the agent list", async () => {
    const user = userEvent.setup();
    renderDetail();

    // Agent header loads once getAgents resolves; getAgents fired exactly once.
    expect(await screen.findByTestId("agent-detail-name")).toHaveTextContent("deal-desk");
    await waitFor(() => expect(getAgents).toHaveBeenCalledTimes(1));

    // The channel is now an editable input pre-filled with the current value.
    const input = await screen.findByTestId("channel-input");
    expect(input).toHaveValue("C0123ABCD");

    await user.clear(input);
    await user.type(input, "C9999ZZZZ");
    await user.click(screen.getByTestId("channel-save"));

    // Exactly one PATCH, with the right args: the selector names the binding's
    // ORIGINAL pair, never updateAgent.
    await waitFor(() => expect(patchAgentChannel).toHaveBeenCalledTimes(1));
    expect(patchAgentChannel).toHaveBeenCalledWith(
      "a1",
      { kind: "slack", address: "C0123ABCD" },
      { kind: "slack", address: "C9999ZZZZ" },
    );
    expect(updateAgent).not.toHaveBeenCalled();

    // Save triggers a refetch of the wired agent data (getAgents runs a 2nd time).
    await waitFor(() => expect(getAgents).toHaveBeenCalledTimes(2));
  });

  it("blocks saving an empty channel (no patchAgentChannel call)", async () => {
    const user = userEvent.setup();
    renderDetail();

    const input = await screen.findByTestId("channel-input");
    await user.clear(input);

    // Save is disabled / a no-op while the channel is empty.
    const save = screen.getByTestId("channel-save");
    await user.click(save).catch(() => {});
    expect(patchAgentChannel).not.toHaveBeenCalled();
  });

  it("warns on a non-Slack-ID channel but still allows saving (soft check)", async () => {
    const user = userEvent.setup();
    renderDetail();

    const input = await screen.findByTestId("channel-input");
    await user.clear(input);
    await user.type(input, "revenue-ops");

    // Soft warning shows (mirrors NewAgentModal's CHANNEL_ID_RE warning)…
    expect(screen.getByTestId("channel-warn")).toBeInTheDocument();

    // …but the value still saves.
    await user.click(screen.getByTestId("channel-save"));
    await waitFor(() =>
      expect(patchAgentChannel).toHaveBeenCalledWith(
        "a1",
        { kind: "slack", address: "C0123ABCD" },
        { kind: "slack", address: "revenue-ops" },
      ),
    );
  });

  it("does not show the Slack-shape warning for a non-slack kind", async () => {
    // ADR-0096 (#1459): the "does not look like a channel ID (C…)" hint is a
    // SLACK fact. A webhook binding's address is an arbitrary string by design,
    // so a kind-blind check warns on every correct value an adapter will ever
    // use. A permanent warning on a correct value is worse than no warning: the
    // operator learns to ignore this line, and the hint stops working for the
    // Slack binding it was written for (#143's guidance is the deliverable).
    const user = userEvent.setup();
    vi.mocked(getAgents).mockResolvedValue([
      { ...AGENT, channels: [{ kind: "webhook", address: "acme-room-7" }] },
    ]);
    renderDetail();

    const input = await screen.findByTestId("channel-input");
    expect(input).toHaveValue("acme-room-7");
    expect(screen.queryByTestId("channel-warn")).not.toBeInTheDocument();

    // A different non-Slack-shaped address is still not warned on, so this
    // cannot be satisfied by the seeded value happening to pass some rule.
    await user.clear(input);
    await user.type(input, "room/42");
    expect(screen.queryByTestId("channel-warn")).not.toBeInTheDocument();

    // The kind rides along on the save, unchanged.
    await user.click(screen.getByTestId("channel-save"));
    await waitFor(() =>
      expect(patchAgentChannel).toHaveBeenCalledWith(
        "a1",
        { kind: "webhook", address: "acme-room-7" },
        { kind: "webhook", address: "room/42" },
      ),
    );
  });

  it("moves a surface without reading or echoing its write-only reply route", async () => {
    // AgentOut intentionally exposes only the routing pair. PATCH omission is
    // the server-side preserve gesture, so the console must send only what it
    // can honestly know instead of manufacturing secret route fields.
    const user = userEvent.setup();
    vi.mocked(getAgents).mockResolvedValue([
      {
        ...AGENT,
        channels: [{ kind: "webhook", address: "acme-room-7" }],
      },
    ]);
    renderDetail();

    const input = await screen.findByTestId("channel-input");
    await user.clear(input);
    await user.type(input, "acme-room-8");
    await user.click(screen.getByTestId("channel-save"));

    await waitFor(() =>
      expect(patchAgentChannel).toHaveBeenCalledWith(
        "a1",
        { kind: "webhook", address: "acme-room-7" },
        { kind: "webhook", address: "acme-room-8" },
      ),
    );
  });

  it("still warns on a non-Slack-ID address when the kind IS slack", async () => {
    // The negative control for the test above. Dispatching on kind is only
    // correct if the slack arm keeps firing; a fix that disabled the check
    // outright would pass the webhook test and silently re-open #143.
    const user = userEvent.setup();
    renderDetail();

    const input = await screen.findByTestId("channel-input");
    await user.clear(input);
    await user.type(input, "revenue-ops");
    expect(screen.getByTestId("channel-warn")).toBeInTheDocument();
  });

  it("adds a second surface and thereby opts the agent in", async () => {
    const user = userEvent.setup();
    renderDetail();

    await user.type(await screen.findByTestId("surface-kind-new"), "discord");
    await user.type(screen.getByTestId("surface-address-new"), "123456789012345678");
    await user.type(screen.getByTestId("surface-endpoint-new"), "https://discord-adapter.example.com/replies");
    await user.type(screen.getByTestId("surface-adapter-new"), "discord");
    await user.click(screen.getByTestId("surface-add"));

    await waitFor(() =>
      expect(addAgentSurface).toHaveBeenCalledWith("a1", {
        kind: "discord",
        address: "123456789012345678",
        endpoint: "https://discord-adapter.example.com/replies",
        adapter: "discord",
      }),
    );
  });

  it("removes a selected surface but leaves final-surface enforcement to the API", async () => {
    const user = userEvent.setup();
    vi.mocked(getAgents).mockResolvedValue([
      {
        ...AGENT,
        channels: [
          { kind: "slack", address: "C0123ABCD" },
          { kind: "discord", address: "123456789012345678" },
        ],
      },
    ]);
    renderDetail();

    await user.click(await screen.findByTestId("surface-remove-1"));
    await waitFor(() =>
      expect(removeAgentSurface).toHaveBeenCalledWith("a1", {
        kind: "discord",
        address: "123456789012345678",
      }),
    );
  });

  // ADR-0168 decision 3: the read side returns a binding's identity, and the
  // console shows it beside the address (only when it is not "default",
  // since that is the pre-ADR Slack app every install already had -- showing
  // it everywhere would carry no new information) and forwards it as the
  // selector on a move or a removal.
  it("shows a non-default identity beside the address and forwards it as the move selector", async () => {
    const user = userEvent.setup();
    vi.mocked(getAgents).mockResolvedValue([
      {
        ...AGENT,
        channels: [{ kind: "slack", address: "C0EXAMPLE1", adapter: "finance" }],
      } as unknown as AgentOut,
    ]);
    renderDetail();

    expect(await screen.findByTestId("channel-identity")).toHaveTextContent("finance");

    const input = await screen.findByTestId("channel-input");
    await user.clear(input);
    await user.type(input, "C0EXAMPLE2");
    await user.click(screen.getByTestId("channel-save"));
    await waitFor(() =>
      expect(patchAgentChannel).toHaveBeenCalledWith(
        "a1",
        { kind: "slack", address: "C0EXAMPLE1", adapter: "finance" },
        { kind: "slack", address: "C0EXAMPLE2" },
      ),
    );
  });

  it("forwards a binding's identity as the remove selector", async () => {
    vi.mocked(getAgents).mockResolvedValue([
      {
        ...AGENT,
        channels: [{ kind: "slack", address: "C0EXAMPLE1", adapter: "finance" }],
      } as unknown as AgentOut,
    ]);
    renderDetail();

    const user = userEvent.setup();
    await user.click(await screen.findByTestId("surface-remove-0"));
    await waitFor(() =>
      expect(removeAgentSurface).toHaveBeenCalledWith("a1", {
        kind: "slack",
        address: "C0EXAMPLE1",
        adapter: "finance",
      }),
    );
  });

  // A default (or unset) identity shows no suffix at all -- the ordinary case
  // today, and the negative control for the test above.
  it("shows no identity suffix for the default identity", async () => {
    vi.mocked(getAgents).mockResolvedValue([
      {
        ...AGENT,
        channels: [{ kind: "slack", address: "C0EXAMPLE1", adapter: "default" }],
      } as unknown as AgentOut,
    ]);
    renderDetail();
    expect(await screen.findByTestId("channel-input")).toHaveValue("C0EXAMPLE1");
    expect(screen.queryByTestId("channel-identity")).not.toBeInTheDocument();
  });

  // Two bindings on the same address, distinguished only by identity, must
  // render as two rows rather than one clobbering the other (ADR-0168
  // decision 3). The editable rows key on position (#1525), so a shared pair
  // cannot collide them.
  it("renders two rows for two identities bound to the same address", async () => {
    vi.mocked(getAgents).mockResolvedValue([
      {
        ...AGENT,
        channels: [
          { kind: "slack", address: "C0EXAMPLE1", adapter: "default" },
          { kind: "slack", address: "C0EXAMPLE1", adapter: "finance" },
        ],
      } as unknown as AgentOut,
    ]);
    renderDetail();

    const inputs = await screen.findAllByTestId("channel-input");
    expect(inputs).toHaveLength(2);
    expect(inputs[0]).toHaveValue("C0EXAMPLE1");
    expect(inputs[1]).toHaveValue("C0EXAMPLE1");
    // Exactly one of the two rows carries a non-default identity badge.
    expect(await screen.findAllByTestId("channel-identity")).toHaveLength(1);
    expect(screen.getByTestId("channel-identity")).toHaveTextContent("finance");
  });
});

describe("WiredAgentDetail — model edit (#254)", () => {
  it("saves an edited per-agent model via updateAgent and refetches", async () => {
    const user = userEvent.setup();
    renderDetail();

    expect(await screen.findByTestId("agent-detail-name")).toHaveTextContent("deal-desk");
    await waitFor(() => expect(getAgents).toHaveBeenCalledTimes(1));

    // Model field seeds empty (AGENT.model is null) and accepts a model id.
    const input = await screen.findByTestId("model-input");
    expect(input).toHaveValue("");
    await user.type(input, "glm-5.2");
    await user.click(screen.getByTestId("model-save"));

    await waitFor(() => expect(updateAgent).toHaveBeenCalledTimes(1));
    expect(updateAgent).toHaveBeenCalledWith("a1", { model: "glm-5.2" });
    // Save refetches the wired agent list (getAgents runs a 2nd time).
    await waitFor(() => expect(getAgents).toHaveBeenCalledTimes(2));
  });

  // #1355. Blanking the box is the only clear gesture there is, and it used to
  // send `""`, which the API now refuses, and which reached the worker falsy
  // and skipped the platform default this test claims to restore. The assertion
  // was green through the whole defect because it asserted the bug's behavior,
  // so pin the wire value, not just "some call happened".
  it("clears the model to the platform default by sending null on save", async () => {
    const user = userEvent.setup();
    // This agent already has a pinned model, so the field seeds with it.
    vi.mocked(getAgents).mockResolvedValue([{ ...AGENT, model: "kimi-k2" }]);
    renderDetail();

    const input = await screen.findByTestId("model-input");
    await waitFor(() => expect(input).toHaveValue("kimi-k2"));
    await user.clear(input);
    await user.click(screen.getByTestId("model-save"));

    await waitFor(() => expect(updateAgent).toHaveBeenCalledWith("a1", { model: null }));
  });

  // Whitespace is the same gesture typed differently, and it is worse than empty:
  // it survives the falsy check downstream and is stored AND forwarded as a
  // garbage model id. It must reach the wire as the same null, not as "  ".
  it("treats a whitespace-only box as the same clear", async () => {
    const user = userEvent.setup();
    vi.mocked(getAgents).mockResolvedValue([{ ...AGENT, model: "kimi-k2" }]);
    renderDetail();

    const input = await screen.findByTestId("model-input");
    await waitFor(() => expect(input).toHaveValue("kimi-k2"));
    await user.clear(input);
    await user.type(input, "   ");
    await user.click(screen.getByTestId("model-save"));

    await waitFor(() => expect(updateAgent).toHaveBeenCalledWith("a1", { model: null }));
  });
});

describe("WiredAgentDetail — factory progress channel", () => {
  it("shows the agent's Slack progress channel beside the model field", async () => {
    vi.mocked(getAgents).mockResolvedValue([{ ...AGENT, factory_slack_channel: "C0EXAMPLE1" }]);
    renderDetail();

    const input = await screen.findByTestId("factory-progress-input");
    await waitFor(() => expect(input).toHaveValue("C0EXAMPLE1"));
    expect(screen.getByTestId("factory-progress-current")).toHaveTextContent("Posting progress to C0EXAMPLE1");
    expect(screen.getByTestId("model-input")).toBeInTheDocument();
  });

  it("passes the agent's Slack bindings so a duplicate-identity 409 says to remove one", async () => {
    const user = userEvent.setup();
    // A fresh Response per call: only the progress PATCH gets the real 409 body.
    const fetchMock = vi.fn(async (_url: string, init?: RequestInit) =>
      init?.method === "PATCH"
        ? new Response(JSON.stringify({ detail: { code: "factory_slack_channel_unbound" } }), {
            status: 409,
            headers: { "Content-Type": "application/json" },
          })
        : new Response("{}", { status: 404, headers: { "Content-Type": "application/json" } }),
    );
    vi.stubGlobal("fetch", fetchMock);
    try {
      vi.mocked(getAgents).mockResolvedValue([
        {
          ...AGENT,
          channels: [
            { kind: "slack", address: "C0EXAMPLE1", adapter: "default" },
            { kind: "slack", address: "C0EXAMPLE1", adapter: "second" },
          ],
        },
      ]);
      renderDetail();

      const input = await screen.findByTestId("factory-progress-input");
      await user.type(input, "C0EXAMPLE1");
      await user.click(screen.getByTestId("factory-progress-save"));

      expect(await screen.findByTestId("factory-progress-error")).toHaveTextContent(
        "This agent has 2 Slack bindings for C0EXAMPLE1",
      );
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe("WiredAgentDetail — factory progress hints use the agent id", () => {
  it("never puts the agent name in a copyable command, so an apostrophe cannot break the shell", async () => {
    const user = userEvent.setup();
    const fetchMock = vi.fn(async (_url: string, init?: RequestInit) =>
      init?.method === "PATCH"
        ? new Response(JSON.stringify({ detail: { code: "factory_slack_channel_unbound" } }), {
            status: 409,
            headers: { "Content-Type": "application/json" },
          })
        : new Response("{}", { status: 404, headers: { "Content-Type": "application/json" } }),
    );
    vi.stubGlobal("fetch", fetchMock);
    try {
      vi.mocked(getAgents).mockResolvedValue([{ ...AGENT, name: "acme's-bot", channels: [] }]);
      renderDetail();

      const input = await screen.findByTestId("factory-progress-input");
      await user.type(input, "C0EXAMPLE1");
      await user.click(screen.getByTestId("factory-progress-save"));
      await screen.findByTestId("factory-progress-error");

      const root = input.parentElement!.parentElement!;
      const hints = within(root)
        .getAllByRole("button", { name: /^Copy command:/ })
        .map((b) => b.getAttribute("aria-label") ?? "");
      // Two set commands, the two add-surface commands and the two named-identity ones.
      expect(hints).toHaveLength(6);
      for (const hint of hints) {
        expect(hint).not.toContain("acme");
        expect(hint).toContain(" a1");
      }
    } finally {
      vi.unstubAllGlobals();
    }
  });
});

describe("WiredAgentDetail — bundle tree (item 4)", () => {
  it("renders every bundle file, not just SKILL.md", async () => {
    renderDetail();
    expect(await screen.findByTestId("agent-detail-name")).toBeInTheDocument();

    // The full bundle tree is visible: the non-skill files are findable in the DOM.
    await waitFor(() => {
      expect(screen.getAllByText("evals/cases.json").length).toBeGreaterThan(0);
      expect(screen.getAllByText(".claude-plugin/plugin.json").length).toBeGreaterThan(0);
    });

    // SKILL.md is still present so the existing edit/deploy path is not lost.
    expect(screen.getAllByText("skills/deal-desk/SKILL.md").length).toBeGreaterThan(0);
  });

  it("pretty-prints the bundle manifest stored as one line of JSON", async () => {
    renderDetail();
    expect(await screen.findByTestId("agent-detail-name")).toBeInTheDocument();

    await userEvent.click(await findFileTab(".claude-plugin/plugin.json"));
    expect(screen.getByTestId("file-view").textContent).toBe(
      '{\n  "name": "deal-desk",\n  "version": "v0.1.0"\n}',
    );
  });

  it("renders bundle text that is not valid JSON unchanged", async () => {
    const raw = '{"name": "broken",\n  "version": ';
    vi.mocked(getVersionFiles).mockResolvedValue({
      files: [
        { path: "skills/deal-desk/SKILL.md", content: "---\nname: deal-desk\ndescription: d\n---\n# body" },
        { path: "evals/notes.json", content: raw },
      ],
    });
    renderDetail();
    expect(await screen.findByTestId("agent-detail-name")).toBeInTheDocument();

    await userEvent.click(await findFileTab("evals/notes.json"));
    expect(screen.getByTestId("file-view").textContent).toBe(raw);
  });
});

async function findFileTab(path: string): Promise<HTMLElement> {
  const tabs = await screen.findAllByTestId("file-tab");
  const tab = tabs.find((t) => t.textContent === path);
  if (!tab) throw new Error(`no file tab for ${path}`);
  return tab;
}

describe("WiredAgentDetail — promote-to-prod (item 6)", () => {
  it("promotes the dev-active version to prod on confirm, then refreshes", async () => {
    const user = userEvent.setup();
    renderDetail();

    // The detail body renders once agents + versions + files have loaded.
    expect(await screen.findByTestId("agent-detail-name")).toHaveTextContent("deal-desk");

    const promote = await screen.findByRole("button", { name: "Promote to prod" });
    expect(vi.mocked(listDeployments)).toHaveBeenCalledTimes(1);

    await user.click(promote);
    // Inline confirm (kill-switch pattern): nothing deployed until confirmed.
    await user.click(await screen.findByRole("button", { name: "Confirm promote" }));

    await waitFor(() => expect(vi.mocked(createDeployment)).toHaveBeenCalledTimes(1));
    expect(vi.mocked(createDeployment)).toHaveBeenCalledWith({
      agent_id: "a1",
      version_id: "v2",
      environment: "prod",
    });

    // A refresh follows the promote (re-fetch versions + deployments).
    await waitFor(() => expect(vi.mocked(listDeployments).mock.calls.length).toBeGreaterThan(1));
  });

  it("deploys nothing when the promote confirm is cancelled", async () => {
    const user = userEvent.setup();
    renderDetail();

    const promote = await screen.findByRole("button", { name: "Promote to prod" });
    await user.click(promote);
    await user.click(await screen.findByRole("button", { name: "Cancel" }));

    expect(vi.mocked(createDeployment)).not.toHaveBeenCalled();
  });
});

describe("WiredAgentDetail — multi-channel edit (ADR-0118)", () => {
  // [FAIL-FIRST] S5.3/S5.4: the current component renders exactly one channel
  // editor, keyed off the singular `agent.channel`. Once channels go plural
  // each binding gets its own editor keyed by `${kind}:${address}`, and
  // saving one PATCHes only that binding via patchAgentChannel's pair
  // selector -- the other row is untouched. Fails today: only one editor
  // exists, so `findAllByTestId("channel-input")` never reaches length 2.
  it("renders_one_editor_per_binding_and_saves_only_that_one", async () => {
    const user = userEvent.setup();
    const twoBindingAgent = {
      ...AGENT,
      channels: [
        { kind: "slack", address: "C0EXAMPLE1" },
        { kind: "slack", address: "C0EXAMPLE2" },
      ],
    } as unknown as AgentOut;
    vi.mocked(getAgents).mockResolvedValue([twoBindingAgent]);
    renderDetail();

    expect(await screen.findByTestId("agent-detail-name")).toHaveTextContent("deal-desk");

    const inputs = await screen.findAllByTestId("channel-input");
    expect(inputs).toHaveLength(2);
    expect(inputs[0]).toHaveValue("C0EXAMPLE1");
    expect(inputs[1]).toHaveValue("C0EXAMPLE2");

    // Edit and save only the second binding's row.
    await user.clear(inputs[1]);
    await user.type(inputs[1], "C0EXAMPLE3");
    const saves = screen.getAllByTestId("channel-save");
    await user.click(saves[1]);

    // The PATCH names the second pair as the selector and its new address as
    // the replacement -- never a bare updateAgent call, and never the first
    // binding's pair.
    await waitFor(() => expect(patchAgentChannel).toHaveBeenCalledTimes(1));
    expect(patchAgentChannel).toHaveBeenCalledWith(
      "a1",
      { kind: "slack", address: "C0EXAMPLE2" },
      { kind: "slack", address: "C0EXAMPLE3" },
    );
    expect(updateAgent).not.toHaveBeenCalled();

    // The first row is untouched by the second row's save.
    expect(inputs[0]).toHaveValue("C0EXAMPLE1");
  });

  // [FAIL-FIRST] finding 3, #1525 code review: the retired-selector bug. The
  // fix is only real if the second save still resolves correctly while the
  // refetch triggered by the first save is still in flight -- so `getAgents`
  // is wired to hang past its first (initial-load) call, and only the row's
  // own save response can rebase the selector.
  it("rebases a row's selector onto the just-saved pair, and an in-flight refetch does not clobber another row's unsaved edit", async () => {
    const user = userEvent.setup();
    const twoBindingAgent = {
      ...AGENT,
      channels: [
        { kind: "slack", address: "C0EXAMPLE1" },
        { kind: "slack", address: "C0EXAMPLE2" },
      ],
    } as unknown as AgentOut;

    // Call 1 (initial load) resolves immediately. Every later call (the
    // refetches fired by each save) hangs until the test explicitly resolves
    // it, so "immediately save again" genuinely races an unresolved refetch
    // instead of a fast mock that happens to beat it.
    const refetchResolvers: Array<(agents: AgentOut[]) => void> = [];
    let getAgentsCalls = 0;
    vi.mocked(getAgents).mockImplementation(() => {
      getAgentsCalls += 1;
      if (getAgentsCalls === 1) return Promise.resolve([twoBindingAgent]);
      return new Promise<AgentOut[]>((resolve) => refetchResolvers.push(resolve));
    });

    // Save 1: move the second binding C0EXAMPLE2 -> C0EXAMPLE3.
    vi.mocked(patchAgentChannel).mockResolvedValueOnce({
      ...twoBindingAgent,
      channels: [
        { kind: "slack", address: "C0EXAMPLE1" },
        { kind: "slack", address: "C0EXAMPLE3" },
      ],
    });

    renderDetail();
    expect(await screen.findByTestId("agent-detail-name")).toHaveTextContent("deal-desk");

    const inputs = await screen.findAllByTestId("channel-input");
    expect(inputs).toHaveLength(2);
    const saves = screen.getAllByTestId("channel-save");

    await user.clear(inputs[1]);
    await user.type(inputs[1], "C0EXAMPLE3");
    await user.click(saves[1]);
    await waitFor(() => expect(patchAgentChannel).toHaveBeenCalledTimes(1));
    // The refetch save 1 triggered is now hanging (getAgentsCalls === 2).
    await waitFor(() => expect(getAgentsCalls).toBe(2));

    // Type an unsaved edit into the OTHER (untouched) row -- it must survive
    // the pending refetch from save 1's completion.
    await user.clear(inputs[0]);
    await user.type(inputs[0], "C0EXAMPLE9");

    // Save 2: immediately edit and save the SAME row again, before save 1's
    // refetch has landed.
    vi.mocked(patchAgentChannel).mockResolvedValueOnce({
      ...twoBindingAgent,
      channels: [
        { kind: "slack", address: "C0EXAMPLE1" },
        { kind: "slack", address: "C0EXAMPLE4" },
      ],
    });
    await user.clear(inputs[1]);
    await user.type(inputs[1], "C0EXAMPLE4");
    await user.click(saves[1]);

    // The second PATCH's selector names the pair from save 1 (C0EXAMPLE3) --
    // not the retired C0EXAMPLE2 that agent.channels is still stuck on while
    // save 1's refetch hangs. Fails against the current code, which reuses
    // the (stale) `agent.channels` entry as the selector.
    await waitFor(() => expect(patchAgentChannel).toHaveBeenCalledTimes(2));
    expect(patchAgentChannel).toHaveBeenNthCalledWith(
      2,
      "a1",
      { kind: "slack", address: "C0EXAMPLE3" },
      { kind: "slack", address: "C0EXAMPLE4" },
    );

    // Now let save 1's refetch land with server-fresh data, while row 0's
    // unsaved "C0EXAMPLE9" edit is still sitting in the input. Its completion
    // must not stomp that unsaved edit back to the server's C0EXAMPLE1.
    refetchResolvers[0]([
      {
        ...twoBindingAgent,
        channels: [
          { kind: "slack", address: "C0EXAMPLE1" },
          { kind: "slack", address: "C0EXAMPLE3" },
        ],
      },
    ]);
    await waitFor(() => expect(inputs[0]).toHaveValue("C0EXAMPLE9"));
  });
});

describe("WiredAgentDetail — CLI hint (#279)", () => {
  it("renders the deploy CLI hint sourced from the manifest next to Deploy", async () => {
    renderDetail();

    // Deploy only renders once versions + bundle files resolve.
    expect(await screen.findByRole("button", { name: "Deploy new version" })).toBeInTheDocument();

    // The hint copies the exact `curie cluster deploy` (env clamps to prod at
    // level 3), resolved from the command manifest via cliCommand().
    expect(
      screen.getByRole("button", { name: "Copy command: curie cluster deploy" }),
    ).toBeInTheDocument();
  });
});
