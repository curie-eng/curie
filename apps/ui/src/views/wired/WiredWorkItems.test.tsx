import { beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { PropsWithChildren } from "react";
import { StoreProvider } from "../../state/store";
import { WiredProvider } from "../../state/wired";
import { WiredWorkItems } from "./WiredWorkItems";
import { WorkItemDecisionCard } from "./WorkItemDecisionCard";
import {
  ApiError,
  WorkItemDecisionRefusal,
  decideWorkItem,
  getAgents,
  getFactoryAutonomy,
  getWorkItem,
  listMemoryRules,
  listWorkItems,
  type AgentOut,
  type FactoryAutonomy,
  type WorkItemDecision,
  type MemoryRule,
  type MemoryRules,
  type WorkItemOutcome,
} from "../../api/client";

// Mock only the data-layer calls; the real view and the real WiredProvider run
// against the stubs. State and cause strings come from the API and must be
// rendered verbatim (the console never re-derives them, #2577 D1).
vi.mock("../../api/client", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../../api/client")>();
  return {
    ...actual,
    getAgents: vi.fn(),
    getConfig: vi.fn().mockResolvedValue({}),
    listWorkItems: vi.fn(),
    getWorkItem: vi.fn(),
    listMemoryRules: vi.fn(),
    decideWorkItem: vi.fn(),
    getFactoryAutonomy: vi.fn(),
  };
});

const AGENTS: AgentOut[] = [
  { id: "ag-1", name: "factory", channels: [{ kind: "github", address: "acme-corp/acme-bot" }], model: null, created_at: "2026-09-01T00:00:00Z" },
  { id: "ag-2", name: "other-factory", channels: [], model: null, created_at: "2026-09-01T00:00:00Z" },
] as AgentOut[];

function outcome(overrides: Partial<WorkItemOutcome> = {}): WorkItemOutcome {
  return {
    id: "wi-1",
    agent_id: "ag-1",
    tracker: {
      kind: "github",
      host: "github.com",
      scope_id: "4401",
      issue_id: "2577",
      display_key: null,
      url: "https://github.com/acme-corp/acme-bot/issues/2577",
    },
    repository: { code_host_kind: "github", host: "github.com", project_id: "4401", path: "acme-corp/acme-bot" },
    cancelled_at: null,
    created_at: "2026-09-22T10:00:00Z",
    updated_at: "2026-09-22T10:05:00Z",
    objective: "Implement the admitted work item",
    objective_truncated: false,
    requester: "U0REQUEST1",
    state: "published",
    actionable_cause: "PR opened; zq-cause-verbatim",
    pr: { number: 123, url: "https://github.com/acme-corp/acme-bot/pull/123", status: "open" },
    publication: { status: "succeeded", revision_number: 1, approval_status: "approved" },
    correctness: { asserted: false, owner: "bundle" },
    ci: null,
    requests: [
      {
        sequence: 1,
        status: "completed",
        created_at: "2026-09-22T10:00:00Z",
        wait_deadline: "2026-09-23T10:00:00Z",
        started_at: "2026-09-22T10:01:00Z",
        execution_deadline: "2026-09-22T10:31:00Z",
        terminal_at: "2026-09-22T10:04:00Z",
        terminal_cause: "completed",
        termination_observation: null,
        capacity_deferrals: 0,
        last_deferral_reason: null,
      },
    ],
    memory_rules: { state: "absent", count: 0, rule_numbers: [], sha256: null, format_version: null },
    ...overrides,
  } as WorkItemOutcome;
}

const WAITING = outcome({
  id: "wi-2",
  tracker: {
    kind: "github",
    host: "github.com",
    scope_id: "4401",
    issue_id: "2578",
    display_key: null,
    url: "https://github.com/acme-corp/acme-bot/issues/2578",
  },
  repository: { code_host_kind: "github", host: "github.com", project_id: "4401", path: "acme-corp/acme-bot" },
  state: "waiting",
  actionable_cause: "no capacity yet; zq-waiting-verbatim",
  pr: null,
  publication: null,
});

function wrapper() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return function Wrapper({ children }: PropsWithChildren) {
    return (
      <QueryClientProvider client={client}>
        <StoreProvider>
          <WiredProvider>{children}</WiredProvider>
        </StoreProvider>
      </QueryClientProvider>
    );
  };
}

const DIGEST = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
const PINNED: WorkItemOutcome["memory_rules"] = {
  state: "selected",
  count: 2,
  rule_numbers: [1, 4],
  sha256: DIGEST,
  format_version: 1,
};

function rule(overrides: Partial<MemoryRule>): MemoryRule {
  return {
    id: "rule-id",
    number: 1,
    label: "R1",
    scope_kind: "repository",
    scope_key: "github:github.com:4401",
    scope_label: "acme-corp/acme-bot",
    state: "accepted",
    text: "",
    reason: "",
    source_url: null,
    proposed_by: "factory",
    proposed_at: "2026-09-01T00:00:00Z",
    accepted_by: null,
    accepted_at: null,
    rejected_by: null,
    rejected_at: null,
    removed_by: null,
    removed_at: null,
    version: 1,
    ...overrides,
  } as MemoryRule;
}

function rulesList(rules: MemoryRule[]): MemoryRules {
  return { rules, scopes: [], in_force_limit: 20 } as MemoryRules;
}

function renderView() {
  return render(<WiredWorkItems />, { wrapper: wrapper() });
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(getAgents).mockResolvedValue(AGENTS);
});

describe("WiredWorkItems (#2577)", () => {
  it("labels an issue by its tracker display key and links to the tracker's url (ADR 0197)", async () => {
    const jira = outcome({
      id: "wi-3",
      tracker: {
        kind: "jira_cloud",
        host: "acme.atlassian.net",
        scope_id: "cloud-1",
        issue_id: "10012",
        display_key: "PROJ-12",
        url: "https://acme.atlassian.net/browse/PROJ-12",
      },
    });
    vi.mocked(listWorkItems).mockResolvedValue({ items: [jira], limit: 50, truncated: false });
    renderView();

    const [row] = await screen.findAllByTestId("work-item-row");
    expect(within(row).getByRole("link", { name: "PROJ-12" })).toHaveAttribute(
      "href",
      "https://acme.atlassian.net/browse/PROJ-12",
    );
  });

  it("renders one row per item with the API state, issue link, PR link and cause", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome(), WAITING], limit: 50, truncated: false });
    renderView();

    const rows = await screen.findAllByTestId("work-item-row");
    expect(rows).toHaveLength(2);

    const published = rows[0];
    expect(within(published).getByText("Published")).toBeInTheDocument();
    expect(within(published).getByText(/zq-cause-verbatim/)).toBeInTheDocument();
    const issue = within(published).getByRole("link", { name: /acme-corp\/acme-bot#2577/ });
    expect(issue).toHaveAttribute("href", "https://github.com/acme-corp/acme-bot/issues/2577");
    expect(issue).toHaveAttribute("target", "_blank");
    expect(issue).toHaveAttribute("rel", expect.stringContaining("noreferrer"));
    const pr = within(published).getByRole("link", { name: /#?123/ });
    expect(pr).toHaveAttribute("href", "https://github.com/acme-corp/acme-bot/pull/123");

    const waiting = rows[1];
    expect(within(waiting).getByText("Waiting to start")).toBeInTheDocument();
    expect(within(waiting).getByText(/zq-waiting-verbatim/)).toBeInTheDocument();
    expect(within(waiting).getByText("none")).toBeInTheDocument();
    expect(within(waiting).queryByRole("link", { name: /pull/ })).toBeNull();
  });

  it("shows a queued revision with no wait deadline", async () => {
    const queued = outcome({
      state: "queued",
      actionable_cause: "revision waiting for the current run",
      publication: null,
      requests: [{
        ...outcome().requests[0],
        status: "queued",
        wait_deadline: null,
        started_at: null,
        execution_deadline: null,
        terminal_at: null,
        terminal_cause: null,
      }],
    });
    vi.mocked(listWorkItems).mockResolvedValue({ items: [queued], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockResolvedValue(queued);
    renderView();

    const row = await screen.findByTestId("work-item-row");
    expect(within(row).getByText("Queued")).toBeInTheDocument();
    expect(row).toHaveTextContent("revision waiting for the current run");
    await userEvent.click(row);
    expect(await screen.findByTestId("work-item-detail")).toHaveTextContent("#1 queued");
  });

  it("words a pending approval and a failed read for people", async () => {
    const pending = outcome({
      state: "awaiting_approval",
      actionable_cause: "a tool approval is pending on this conversation; resolve it with `curie <local|cluster> approvals <agent> --list`",
    });
    vi.mocked(listWorkItems).mockResolvedValue({ items: [pending], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockRejectedValue(new ApiError(500, "database is down"));
    renderView();
    const row = await screen.findByTestId("work-item-row");
    expect(row).toHaveTextContent("Needs approval");
    expect(row).toHaveTextContent("This work is paused until someone approves a tool call.");
    expect(row).not.toHaveTextContent("curie <local|cluster>");
    await userEvent.click(row);
    expect(await screen.findByText("Could not load work item: database is down")).toBeInTheDocument();
  });

  it("tells a publication approval from a tool approval", async () => {
    const pending = outcome({
      state: "awaiting_approval",
      actionable_cause: "publication approval pending; resolve it with `curie <local|cluster> approvals <agent> --list`",
    });
    vi.mocked(listWorkItems).mockResolvedValue({ items: [pending], limit: 50, truncated: false });
    renderView();
    expect(await screen.findByTestId("work-item-row")).toHaveTextContent(
      "The change is ready. Someone needs to approve publishing it.",
    );
  });

  it("renders the empty state, not an error, for an empty install", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [], limit: 50, truncated: false });
    renderView();

    expect(await screen.findByText(/no coworker work items/i)).toBeInTheDocument();
    expect(screen.queryAllByTestId("work-item-row")).toHaveLength(0);
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("opens the detail with CI state and reason and the correctness line", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome()], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockResolvedValue(
      outcome({
        ci: {
          state: "unavailable",
          reason: "github_forbidden",
          observed_at: "2026-09-22T10:06:00Z",
          head_sha: "1123456789abcdef0123456789abcdef01234567",
        },
      }),
    );
    renderView();

    await userEvent.click(await screen.findByTestId("work-item-row"));

    await waitFor(() => expect(getWorkItem).toHaveBeenCalledWith("wi-1"));
    const detail = await screen.findByTestId("work-item-detail");
    expect(detail).toHaveTextContent("unavailable");
    expect(detail).toHaveTextContent("github forbidden");
    expect(detail).toHaveTextContent(/not asserted by the platform/i);
    expect(detail).toHaveTextContent(/owned by the bundle/i);
    expect(detail).toHaveTextContent("succeeded");
    // Request history is shown.
    expect(detail).toHaveTextContent("completed");
  });

  it("heads the detail with the issue and PR links, and says when there is no PR", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome(), WAITING], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockImplementation(async (id: string) => (id === "wi-1" ? outcome() : WAITING));
    renderView();

    const rows = await screen.findAllByTestId("work-item-row");
    await userEvent.click(rows[0]);
    let header = await screen.findByTestId("work-item-detail-header");
    expect(within(header).getByRole("link", { name: `acme-corp/acme-bot#${2577}` })).toHaveAttribute(
      "href",
      "https://github.com/acme-corp/acme-bot/issues/2577",
    );
    expect(within(header).getByRole("link", { name: /PR #123/ })).toHaveAttribute(
      "href",
      "https://github.com/acme-corp/acme-bot/pull/123",
    );

    await userEvent.click(rows[1]);
    await waitFor(() =>
      expect(within(screen.getByTestId("work-item-detail-header")).getByRole("link", { name: `acme-corp/acme-bot#${2578}` })).toBeInTheDocument(),
    );
    header = screen.getByTestId("work-item-detail-header");
    expect(within(header).queryByRole("link", { name: /PR #/ })).toBeNull();
    expect(header).toHaveTextContent("no PR");
  });

  it("says the item no longer exists when the detail is a 404", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome()], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockRejectedValue(new ApiError(404, "not_found"));
    renderView();

    await userEvent.click(await screen.findByTestId("work-item-row"));

    expect(await screen.findByText(/no longer exists/i)).toBeInTheDocument();
  });

  it("renders an error notice when the list fails", async () => {
    vi.mocked(listWorkItems).mockRejectedValue(new ApiError(503, "zq-list-boom"));
    renderView();

    expect(await screen.findByText(/zq-list-boom/)).toBeInTheDocument();
    expect(screen.queryByText(/no coworker work items/i)).toBeNull();
  });

  it("filters by agent through the API, not client-side", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome()], limit: 50, truncated: false });
    renderView();
    await screen.findAllByTestId("work-item-row");

    const select = await screen.findByLabelText(/agent/i);
    await waitFor(() => expect(within(select).getByRole("option", { name: "other-factory" })).toBeInTheDocument());
    await userEvent.selectOptions(select, "ag-2");

    await waitFor(() =>
      expect(listWorkItems).toHaveBeenLastCalledWith(expect.objectContaining({ agentId: "ag-2" })),
    );
  });

  // --- review round 1 regressions ---------------------------------------------

  it("shows a visible truncation notice naming the limit when the API truncates", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome()], limit: 50, truncated: true });
    renderView();

    await screen.findAllByTestId("work-item-row");
    const notice = await screen.findByTestId("work-items-truncated");
    expect(notice).toBeVisible();
    expect(notice).toHaveTextContent("50");
  });

  it("does not keep showing agent A's detail after switching the filter to agent B", async () => {
    vi.mocked(listWorkItems).mockImplementation(async (opts?: { agentId?: string }) =>
      opts?.agentId === "ag-2"
        ? { items: [], limit: 50, truncated: false }
        : { items: [outcome()], limit: 50, truncated: false },
    );
    vi.mocked(getWorkItem).mockImplementation(async (_id: string, scope?: { agentId?: string }) => {
      if (scope?.agentId && scope.agentId !== "ag-1") throw new ApiError(404, "not_found");
      return outcome({ actionable_cause: "zq-agent-a-detail" });
    });
    renderView();

    await userEvent.click(await screen.findByTestId("work-item-row"));
    const detail = await screen.findByTestId("work-item-detail");
    expect(detail).toHaveTextContent("zq-agent-a-detail");

    const select = await screen.findByLabelText(/agent/i);
    await waitFor(() => expect(within(select).getByRole("option", { name: "other-factory" })).toBeInTheDocument());
    await userEvent.selectOptions(select, "ag-2");

    await screen.findByText(/no coworker work items/i);
    await waitFor(() => expect(screen.queryByTestId("work-item-detail")).toBeNull());
    expect(screen.queryByText(/zq-agent-a-detail/)).toBeNull();
  });

  it("refreshes the list and the selected detail, and shows when CI was observed", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome()], limit: 50, truncated: false });
    vi.mocked(getWorkItem)
      .mockResolvedValueOnce(
        outcome({
          ci: { state: "pending", reason: null, observed_at: "2026-09-22T10:06:00Z", head_sha: "1123456789abcdef0123456789abcdef01234567" },
        }),
      )
      .mockResolvedValue(
        outcome({
          ci: { state: "passing", reason: null, observed_at: "2026-09-22T10:09:00Z", head_sha: "1123456789abcdef0123456789abcdef01234567" },
        }),
      );
    renderView();

    await userEvent.click(await screen.findByTestId("work-item-row"));
    const detail = await screen.findByTestId("work-item-detail");
    expect(detail).toHaveTextContent("pending");
    expect(detail.querySelector('time[datetime="2026-09-22T10:06:00Z"]')).not.toBeNull();

    const listCalls = vi.mocked(listWorkItems).mock.calls.length;
    const detailCalls = vi.mocked(getWorkItem).mock.calls.length;
    await userEvent.click(screen.getByRole("button", { name: /refresh/i }));

    await waitFor(() => expect(vi.mocked(listWorkItems).mock.calls.length).toBeGreaterThan(listCalls));
    await waitFor(() => expect(vi.mocked(getWorkItem).mock.calls.length).toBeGreaterThan(detailCalls));
    await waitFor(() => expect(screen.getByTestId("work-item-detail")).toHaveTextContent("passing"));
    expect(
      screen.getByTestId("work-item-detail").querySelector('time[datetime="2026-09-22T10:09:00Z"]'),
    ).not.toBeNull();
  });

  it("offers the CLI equivalent of this view", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [], limit: 50, truncated: false });
    renderView();

    await screen.findByText(/no coworker work items/i);
    expect(
      screen.getByRole("button", { name: /copy command: curie (local|cluster) work-items/i }),
    ).toBeInTheDocument();
  });
});

describe("pinned learned rules on the detail (#5798)", () => {
  async function openDetail(item: WorkItemOutcome) {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [item], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockResolvedValue(item);
    renderView();
    await userEvent.click(await screen.findByTestId("work-item-row"));
    return screen.findByTestId("work-item-detail");
  }

  it("lists each pinned rule by number with its text, and the digest", async () => {
    vi.mocked(listMemoryRules).mockResolvedValue(
      rulesList([
        rule({ id: "a", number: 1, label: "R1", text: "Run the formatter before pushing." }),
        rule({ id: "b", number: 2, label: "R2", text: "Not pinned on this item." }),
        rule({ id: "c", number: 4, label: "R4", text: "Keep migrations reversible.", state: "removed" }),
        // Same number in another repository's scope must not be taken.
        rule({ id: "d", number: 1, label: "R1", scope_key: "github:github.com:9999", text: "Other repo rule." }),
      ]),
    );

    const detail = await openDetail(outcome({ memory_rules: PINNED }));

    const rules = await within(detail).findAllByTestId("work-item-learned-rule");
    expect(rules).toHaveLength(2);
    expect(rules[0]).toHaveTextContent("R1");
    expect(rules[0]).toHaveTextContent("Run the formatter before pushing.");
    expect(rules[1]).toHaveTextContent("R4");
    expect(rules[1]).toHaveTextContent("Keep migrations reversible.");
    expect(rules[1]).toHaveTextContent("removed since");
    expect(detail).not.toHaveTextContent("Other repo rule.");
    expect(detail).not.toHaveTextContent("Not pinned on this item.");
    expect(detail).toHaveTextContent("2 pinned when this work item was admitted");
    expect(detail).toHaveTextContent(DIGEST.slice(0, 12));
    expect(listMemoryRules).toHaveBeenCalledWith("ag-1");
  });

  it("still names the pinned numbers when the rule text cannot be read", async () => {
    vi.mocked(listMemoryRules).mockRejectedValue(new ApiError(403, "forbidden"));

    const detail = await openDetail(outcome({ memory_rules: PINNED }));

    await waitFor(() => expect(within(detail).getAllByText("Rule text unavailable.")).toHaveLength(2));
    expect(detail).toHaveTextContent("R1");
    expect(detail).toHaveTextContent("R4");
  });

  it("shows nothing extra, and reads no rules, for an item with none pinned", async () => {
    const detail = await openDetail(outcome());

    expect(detail).not.toHaveTextContent(/learned rules/i);
    expect(within(detail).queryByTestId("work-item-learned-rules")).toBeNull();
    expect(listMemoryRules).not.toHaveBeenCalled();
  });
});

// ---- Factory work-item decisions (ADR 0299) ----

const PERMITS_AUTONOMOUS =
  "Also decide known shared service contracts; ask about architecture, including adding a service or a new public API.";

function decision(overrides: Partial<WorkItemDecision> = {}): WorkItemDecision {
  return {
    url: null,
    id: "0a1b2c3d-0000-4000-8000-000000000001",
    reference: "D-0a1b2c3dv1",
    question_version: 1,
    state: "outstanding",
    category: "shared_contract",
    required_level: 4,
    offered: ["once", "always"],
    effective: { level: 3, name: "Trusted", source: "override", policy_version: 1 },
    proposed: { level: 4, name: "Autonomous", permits: PERMITS_AUTONOMOUS },
    workflow: {
      repository: { kind: "github", host: "github.com", project_id: "4401", path: "acme-corp/acme-bot" },
      workflow_id: 7,
    },
    outcome: null,
    ...overrides,
  };
}

const RESOLVED_ALWAYS = decision({
  state: "always_allowed",
  outcome: {
    choice: "always",
    actor: { id: "6601", login: "octocat" },
    surface: "console",
    resolved_at: "2026-12-04T10:00:00Z",
    policy_version: 2,
  },
});

function policy(): FactoryAutonomy {
  const levels = [
    { level: 0, name: "Off", description: "Leave this workflow's signals alone." },
    { level: 3, name: "Trusted", description: "Also decide structure within one service; ask about shared boundaries and architecture." },
    { level: 4, name: "Autonomous", description: PERMITS_AUTONOMOUS },
  ];
  return {
    version: 2,
    default: { level: 2, updated_by: null, updated_at: null },
    workflows: [
      {
        repository: { kind: "github", host: "github.com", project_id: "4401", path: "acme-corp/acme-bot" },
        workflow_id: 7,
        override: 4,
        effective: { level: 4, source: "override" },
        enrolled_at: "2026-12-01T00:00:00Z",
        updated_by: { id: "6601", login: "octocat" },
        updated_at: "2026-12-04T10:00:00Z",
      },
    ],
    levels,
    always_ask: "Architectural and unknown scope always ask, even at Autonomous.",
  } as unknown as FactoryAutonomy;
}

async function openDecision(found: WorkItemDecision) {
  const item = outcome({ decision: found });
  vi.mocked(listWorkItems).mockResolvedValue({ items: [item], limit: 50, truncated: false });
  vi.mocked(getWorkItem).mockResolvedValue(item);
  renderView();
  await userEvent.click(await screen.findByTestId("work-item-row"));
  return screen.findByTestId("work-item-decision");
}

describe("WorkItemDecisionCard (ADR 0299)", () => {
  it("shows why a removed binding closed the question and removes its reply controls", async () => {
    const card = await openDecision(decision({ state: "binding_removed", offered: [] }));

    expect(within(card).getByTestId("work-item-decision-outcome")).toHaveTextContent(
      "Closed because the repository binding was removed.",
    );
    expect(within(card).queryByRole("button", { name: "Allow once" })).toBeNull();
    expect(within(card).queryByRole("button", { name: "Always allow" })).toBeNull();
  });

  it("renders an outstanding decision with both choices and the level text", async () => {
    const card = await openDecision(decision());

    expect(within(card).getByTestId("work-item-decision-reference")).toHaveTextContent("D-0a1b2c3dv1");
    expect(within(card).getByTestId("work-item-decision-question")).toHaveTextContent(
      "The proposed repair changes shared contract, which needs Autonomous.",
    );
    expect(within(card).getByTestId("work-item-decision-current")).toHaveTextContent(
      "Trusted (explicit) for acme-corp/acme-bot workflow 7",
    );
    expect(within(card).getByRole("button", { name: "Allow once" })).toBeInTheDocument();
    expect(card).toHaveTextContent("Covers this repair only.");
    expect(within(card).getByRole("button", { name: "Always allow" })).toBeInTheDocument();
    expect(within(card).getByTestId("work-item-decision-always-text")).toHaveTextContent(
      `Sets acme-corp/acme-bot workflow 7 to Autonomous: ${PERMITS_AUTONOMOUS}`,
    );
  });

  it("names an inherited current level and offers only allow once for unknown scope", async () => {
    const card = await openDecision(
      decision({
        category: "unknown",
        required_level: "unknown",
        offered: ["once"],
        proposed: null,
        effective: { level: 2, name: "Guided", source: "default", policy_version: 1 },
      }),
    );

    expect(within(card).getByTestId("work-item-decision-current")).toHaveTextContent(
      "Guided (inherited from the coworker default)",
    );
    expect(within(card).getByRole("button", { name: "Allow once" })).toBeInTheDocument();
    expect(within(card).queryByRole("button", { name: "Always allow" })).toBeNull();
  });

  it("allow once sends the shown version and level and reports it applied", async () => {
    vi.mocked(decideWorkItem).mockResolvedValue({
      result: "allowed_once",
      decision: decision({
        state: "allowed_once",
        outcome: {
          choice: "once",
          actor: { id: "6601", login: "octocat" },
          surface: "console",
          resolved_at: "2026-12-04T10:00:00Z",
          policy_version: null,
        },
      }),
    });
    const card = await openDecision(decision());

    await userEvent.click(within(card).getByRole("button", { name: "Allow once" }));

    expect(decideWorkItem).toHaveBeenCalledTimes(1);
    const [agentId, workItemId, answer] = vi.mocked(decideWorkItem).mock.calls[0];
    expect([agentId, workItemId]).toEqual(["ag-1", "wi-1"]);
    expect(answer).toMatchObject({
      decision_id: "0a1b2c3d-0000-4000-8000-000000000001",
      question_version: 1,
      choice: "once",
      displayed_level: 4,
    });
    expect(answer.request_key).toMatch(/^[0-9a-f-]{36}$/);
    expect(await within(card).findByTestId("work-item-decision-notice")).toHaveTextContent(
      "Allowed once. The run continues with this repair.",
    );
    expect(within(card).queryByRole("button", { name: "Allow once" })).toBeNull();
    expect(getFactoryAutonomy).not.toHaveBeenCalled();
  });

  it("always allow needs an explicit confirm, then shows the workflow's level readback", async () => {
    vi.mocked(decideWorkItem).mockResolvedValue({ result: "always_allowed", decision: RESOLVED_ALWAYS });
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy());
    const card = await openDecision(decision());

    await userEvent.click(within(card).getByRole("button", { name: "Always allow" }));
    expect(decideWorkItem).not.toHaveBeenCalled();
    expect(within(card).getByTestId("work-item-decision-confirm")).toHaveTextContent(
      `Set acme-corp/acme-bot workflow 7 to Autonomous? From then on it may: ${PERMITS_AUTONOMOUS}`,
    );
    await userEvent.click(within(card).getByRole("button", { name: "Cancel" }));
    expect(within(card).queryByTestId("work-item-decision-confirm")).toBeNull();
    expect(decideWorkItem).not.toHaveBeenCalled();

    await userEvent.click(within(card).getByRole("button", { name: "Always allow" }));
    await userEvent.click(within(card).getByRole("button", { name: "Confirm: always allow Autonomous" }));

    expect(decideWorkItem).toHaveBeenCalledTimes(1);
    expect(vi.mocked(decideWorkItem).mock.calls[0][2]).toMatchObject({ choice: "always", displayed_level: 4 });
    expect(await within(card).findByTestId("work-item-decision-readback")).toHaveTextContent(
      "Workflow level now: Autonomous (explicit), changed by octocat",
    );
    expect(getFactoryAutonomy).toHaveBeenCalledWith("ag-1");
  });

  it("a stale answer re-renders the refreshed offer and asks again with its version", async () => {
    const refreshed = decision({
      reference: "D-0a1b2c3dv2",
      question_version: 2,
      effective: { level: 1, name: "Supervised", source: "default", policy_version: 2 },
    });
    vi.mocked(decideWorkItem)
      .mockRejectedValueOnce(new WorkItemDecisionRefusal(409, "stale", "The decision changed.", refreshed))
      .mockResolvedValueOnce({ result: "always_allowed", decision: { ...RESOLVED_ALWAYS, question_version: 2 } });
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy());
    const card = await openDecision(decision());

    await userEvent.click(within(card).getByRole("button", { name: "Always allow" }));
    await userEvent.click(within(card).getByRole("button", { name: "Confirm: always allow Autonomous" }));

    expect(await within(card).findByTestId("work-item-decision-notice")).toHaveTextContent(
      "This decision changed since it was shown.",
    );
    expect(within(card).getByTestId("work-item-decision-reference")).toHaveTextContent("D-0a1b2c3dv2");
    expect(within(card).getByTestId("work-item-decision-current")).toHaveTextContent(
      "Supervised (inherited from the coworker default)",
    );
    // Asked again: the confirm step is required again for the refreshed offer.
    expect(within(card).queryByTestId("work-item-decision-confirm")).toBeNull();
    await userEvent.click(within(card).getByRole("button", { name: "Always allow" }));
    await userEvent.click(within(card).getByRole("button", { name: "Confirm: always allow Autonomous" }));
    expect(vi.mocked(decideWorkItem).mock.calls[1][2]).toMatchObject({ question_version: 2 });
  });

  it("explains a linked GitHub account with write access when the answer is refused", async () => {
    for (const code of ["link_required", "not_eligible", "link_ambiguous"]) {
      vi.mocked(decideWorkItem).mockRejectedValueOnce(new WorkItemDecisionRefusal(403, code, "refused", null));
    }
    const card = await openDecision(decision());

    for (const extra of [null, null, "exactly one must be"]) {
      await userEvent.click(within(card).getByRole("button", { name: "Allow once" }));
      const notice = await within(card).findByTestId("work-item-decision-notice");
      await waitFor(() =>
        expect(notice).toHaveTextContent(
          "Deciding needs a GitHub account linked to you that has write access to this repository.",
        ),
      );
      if (extra) expect(notice).toHaveTextContent(extra);
    }
    expect(within(card).getByRole("button", { name: "Allow once" })).toBeInTheDocument();
  });

  it("an already decided answer shows who decided and the resolved state", async () => {
    vi.mocked(decideWorkItem).mockRejectedValueOnce(
      new WorkItemDecisionRefusal(409, "already_decided", "already", RESOLVED_ALWAYS),
    );
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy());
    const card = await openDecision(decision());

    await userEvent.click(within(card).getByRole("button", { name: "Allow once" }));

    expect(await within(card).findByTestId("work-item-decision-notice")).toHaveTextContent(
      "Already decided. Always allowed by octocat on console",
    );
    expect(within(card).queryByRole("button", { name: "Allow once" })).toBeNull();
  });

  describe("local copy versus the reloaded decision", () => {
    const ALLOWED_ONCE = decision({
      state: "allowed_once",
      outcome: {
        choice: "once",
        actor: { id: "6601", login: "octocat" },
        surface: "github",
        resolved_at: "2026-12-04T10:00:00Z",
        policy_version: null,
      },
    });

    function renderCard(loaded: WorkItemDecision) {
      const Wrapper = wrapper();
      const ui = (d: WorkItemDecision) => (
        <Wrapper>
          <WorkItemDecisionCard agentId="ag-1" workItemId="wi-1" decision={d} onChanged={() => {}} />
        </Wrapper>
      );
      const view = render(ui(loaded));
      return { rerender: (d: WorkItemDecision) => view.rerender(ui(d)) };
    }

    it("a reload resolved at the same version beats a local refreshed offer", async () => {
      const refreshed = decision({ question_version: 2, reference: "D-0a1b2c3dv2" });
      vi.mocked(decideWorkItem).mockRejectedValueOnce(
        new WorkItemDecisionRefusal(409, "stale", "The decision changed.", refreshed),
      );
      const view = renderCard(decision());
      await userEvent.click(screen.getByRole("button", { name: "Allow once" }));
      expect(await screen.findByTestId("work-item-decision-reference")).toHaveTextContent("D-0a1b2c3dv2");

      view.rerender({ ...ALLOWED_ONCE, question_version: 2, reference: "D-0a1b2c3dv2" });

      expect(screen.queryByRole("button", { name: "Allow once" })).toBeNull();
      expect(screen.queryByRole("button", { name: "Always allow" })).toBeNull();
      expect(screen.getByTestId("work-item-decision-outcome")).toHaveTextContent("Allowed once by octocat on github");
    });

    it("a local applied answer still shows until the reload lands", async () => {
      vi.mocked(decideWorkItem).mockResolvedValueOnce({ result: "allowed_once", decision: ALLOWED_ONCE });
      const view = renderCard(decision());
      await userEvent.click(screen.getByRole("button", { name: "Allow once" }));
      expect(await screen.findByTestId("work-item-decision-outcome")).toBeInTheDocument();

      view.rerender(decision());

      expect(screen.getByTestId("work-item-decision-outcome")).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Allow once" })).toBeNull();
    });

    it("a local refreshed offer at a higher version still beats a loaded older one", async () => {
      const refreshed = decision({ question_version: 2, reference: "D-0a1b2c3dv2" });
      vi.mocked(decideWorkItem).mockRejectedValueOnce(
        new WorkItemDecisionRefusal(409, "stale", "The decision changed.", refreshed),
      );
      const view = renderCard(decision());
      await userEvent.click(screen.getByRole("button", { name: "Allow once" }));
      expect(await screen.findByTestId("work-item-decision-reference")).toHaveTextContent("D-0a1b2c3dv2");

      view.rerender(decision());

      expect(screen.getByTestId("work-item-decision-reference")).toHaveTextContent("D-0a1b2c3dv2");
      expect(screen.getByRole("button", { name: "Allow once" })).toBeInTheDocument();
    });
  });

  it("renders a resolved decision's outcome and readback without actions", async () => {
    vi.mocked(getFactoryAutonomy).mockResolvedValue(policy());
    const card = await openDecision(RESOLVED_ALWAYS);

    expect(within(card).getByTestId("work-item-decision-outcome")).toHaveTextContent(
      "Always allowed by octocat on console",
    );
    expect(within(card).queryByRole("button", { name: "Allow once" })).toBeNull();
    expect(within(card).queryByRole("button", { name: "Always allow" })).toBeNull();
    expect(await within(card).findByTestId("work-item-decision-readback")).toHaveTextContent(
      "Workflow level now: Autonomous (explicit), changed by octocat",
    );
  });

  it("names the coworker default's actor for an inherited level, apart from the workflow setting's", async () => {
    const inherited = policy();
    inherited.default = { level: 4, updated_by: { id: "7702", login: "defaulter" }, updated_at: "2026-12-03T09:00:00Z" };
    inherited.workflows[0] = {
      ...inherited.workflows[0],
      override: "inherit",
      effective: { level: 4, source: "default" },
      updated_by: { id: "6601", login: "octocat" },
    };
    vi.mocked(getFactoryAutonomy).mockResolvedValue(inherited);
    const card = await openDecision(RESOLVED_ALWAYS);

    const readback = await within(card).findByTestId("work-item-decision-readback");
    expect(readback).toHaveTextContent(
      "Workflow level now: Autonomous (inherited from the coworker default), coworker default changed by defaulter; workflow setting changed by octocat",
    );
    expect(readback).not.toHaveTextContent("), changed by octocat");
  });

  it("names the workflow's actor for an explicit level even when the default has its own", async () => {
    const explicit = policy();
    explicit.default = { level: 2, updated_by: { id: "7702", login: "defaulter" }, updated_at: "2026-12-03T09:00:00Z" };
    vi.mocked(getFactoryAutonomy).mockResolvedValue(explicit);
    const card = await openDecision(RESOLVED_ALWAYS);

    const readback = await within(card).findByTestId("work-item-decision-readback");
    expect(readback).toHaveTextContent("Workflow level now: Autonomous (explicit), changed by octocat");
    expect(readback).not.toHaveTextContent("defaulter");
  });

  it("shows no decision card when the work item has none", async () => {
    vi.mocked(listWorkItems).mockResolvedValue({ items: [outcome()], limit: 50, truncated: false });
    vi.mocked(getWorkItem).mockResolvedValue(outcome({ decision: null }));
    renderView();
    await userEvent.click(await screen.findByTestId("work-item-row"));
    await screen.findByTestId("work-item-detail");
    expect(screen.queryByTestId("work-item-decision")).toBeNull();
  });
});
