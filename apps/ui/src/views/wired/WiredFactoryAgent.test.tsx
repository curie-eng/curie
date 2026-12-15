import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { StoreProvider } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import { WiredFactoryAgent } from "./WiredFactoryAgent";
import { getAgents, getVersionFiles, listDeployments, listVersions, type AgentOut } from "../../api/client";

vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    listVersions: vi.fn(),
    listDeployments: vi.fn(),
    getVersionFiles: vi.fn(),
  };
});

const agent = (over: Partial<AgentOut> = {}) =>
  ({ id: "ag-1", name: "factory", channels: [], model: "opus", reviewer_model: null, created_at: "2026-09-01T00:00:00Z", ...over }) as unknown as AgentOut;

const VERSION = { id: "v1", agent_id: "ag-1", version_label: "v1", bundle_ref: "r", bundle_sha256: "s", commit_sha: null, created_by: "ui", created_at: "2026-09-01T00:00:00Z" };
const DEPLOYMENT = { id: "d1", agent_id: "ag-1", version_id: "v1", environment: "prod", commit_sha: null, status: "active", deployed_at: "2026-09-01T00:00:00Z", workspace_enabled: false };

const fm = (name: string, extra = "") => `---\nname: ${name}\ndescription: Does ${name}\n${extra}---\nbody of ${name}\n`;
const FILES = [
  { path: ".claude-plugin/plugin.json", content: '{"name":"x"}' },
  { path: "agents/reviewer.md", content: fm("reviewer", "model: sonnet\n") },
  { path: "agents/planner.md", content: fm("planner") },
  { path: "skills/triage/SKILL.md", content: fm("triage") },
  { path: "skills/verify/SKILL.md", content: fm("verify") },
];

function serve(files: { path: string; content: string }[] | null, deployments: unknown[] = [DEPLOYMENT], agentOver: Partial<AgentOut> = {}) {
  vi.mocked(getAgents).mockResolvedValue([agent(agentOver)]);
  vi.mocked(listVersions).mockResolvedValue([VERSION] as never);
  vi.mocked(listDeployments).mockResolvedValue(deployments as never);
  vi.mocked(getVersionFiles).mockResolvedValue({ files } as never);
}

function renderTab() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const Wrapper = ({ children }: PropsWithChildren) => (
    <QueryClientProvider client={queryClient}>
      <StoreProvider>
        <WiredProvider>{children}</WiredProvider>
      </StoreProvider>
    </QueryClientProvider>
  );
  return render(<WiredFactoryAgent agentId="ag-1" />, { wrapper: Wrapper });
}

beforeEach(() => vi.clearAllMocks());
afterEach(() => vi.restoreAllMocks());

describe("Factory Agent tab", () => {
  it("shows model, reviewer model, counts, grouped paths and the first file's text", async () => {
    serve(FILES);
    renderTab();
    await screen.findByTestId("factory-agent-text");
    expect(screen.getByTestId("factory-agent-model")).toHaveTextContent("opus");
    expect(screen.getByTestId("factory-agent-reviewer")).toHaveTextContent("not set");
    expect(screen.getByTestId("factory-agent-subagents")).toHaveTextContent("2");
    expect(screen.getByTestId("factory-agent-skills")).toHaveTextContent("2");
    const groups = screen.getAllByTestId("factory-agent-group").map((g) => g.firstElementChild?.textContent);
    expect(groups).toEqual([".claude-plugin/", "agents/", "skills/"]);
    expect(screen.getByTestId("factory-agent-path")).toHaveTextContent(".claude-plugin/plugin.json");
    expect(screen.getByTestId("factory-agent-text").textContent).toBe('{\n  "name": "x"\n}');
    expect(screen.queryByText(/not deployed/)).toBeNull();
  });

  it("shows the selected file's text and a declared model", async () => {
    serve(FILES);
    renderTab();
    await screen.findByTestId("factory-agent-text");
    const row = screen.getAllByTestId("factory-agent-file").find((b) => within(b).queryByText(/reviewer · Does reviewer/));
    await userEvent.click(row!);
    expect(screen.getByTestId("factory-agent-path")).toHaveTextContent("agents/reviewer.md");
    expect(screen.getByTestId("factory-agent-text")).toHaveTextContent("body of reviewer");
    expect(screen.getByText("declares model: sonnet")).toBeInTheDocument();
  });

  it("shows a configured reviewer model", async () => {
    serve(FILES, [DEPLOYMENT], { reviewer_model: "opus-5" } as never);
    renderTab();
    await waitFor(() => expect(screen.getByTestId("factory-agent-reviewer")).toHaveTextContent("opus-5"));
  });

  it("labels the version not deployed without an active deployment", async () => {
    serve(FILES, []);
    renderTab();
    await screen.findByTestId("factory-agent-text");
    expect(screen.getByText(/not deployed v1/)).toBeInTheDocument();
  });

  it("shows one line for an empty file list", async () => {
    serve([]);
    renderTab();
    expect(await screen.findByTestId("factory-agent-empty")).toHaveTextContent("No files in this version.");
    expect(screen.queryAllByTestId("factory-agent-file")).toHaveLength(0);
  });

  it("flags a file without front matter and one without a name", async () => {
    serve([
      { path: "agents/plain.md", content: "no front matter here" },
      { path: "skills/x/SKILL.md", content: "---\ndescription: nameless\n---\nbody" },
    ]);
    renderTab();
    await screen.findByTestId("factory-agent-text");
    expect(screen.getAllByText("front matter not readable")).toHaveLength(2);
    expect(screen.getByTestId("factory-agent-text").textContent).toBe("no front matter here");
  });

  it("shows a non-JSON Markdown file's stored text byte for byte", async () => {
    const body = "---\nname: x\n---\n\n  indented   body\n";
    serve([{ path: "agents/x.md", content: body }]);
    renderTab();
    await screen.findByTestId("factory-agent-text");
    expect(screen.getByTestId("factory-agent-text").textContent).toBe(body);
  });
});
