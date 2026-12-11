import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { WiredFactoryAutonomy } from "./WiredFactoryAutonomy";
import { StoreProvider, useStore } from "../../state/store";
import type {
  FactoryAutonomy,
  FactoryAutonomyConflict,
  FactoryAutonomyRefusal,
  FactoryAutonomyWorkflow,
} from "../../api/client";

// The API's own level copy (apps/api/src/curie_api/factory_autonomy_levels.py).
const LEVELS: FactoryAutonomy["levels"] = [
  { level: 0, name: "Off", description: "Leave this workflow's signals alone." },
  {
    level: 1,
    name: "Supervised",
    description: "Investigate and show a plan; ask before making any engineering choice.",
  },
  {
    level: 2,
    name: "Guided",
    description:
      "Make implementation-detail decisions, including ordinary local test fixes; ask about service structure, shared boundaries and architecture.",
  },
  {
    level: 3,
    name: "Trusted",
    description: "Also decide structure within one service; ask about shared boundaries and architecture.",
  },
  {
    level: 4,
    name: "Autonomous",
    description:
      "Also decide known shared service contracts; ask about architecture, including adding a service or a new public API.",
  },
];

const ALWAYS_ASK =
  "Architectural and unknown scope always ask, even at Autonomous. There is no standing permission for unknown scope.";

const DEFAULT_AT = "2026-11-30T15:04:00Z";
const WORKFLOW_AT = "2026-12-01T09:30:00Z";

function workflow(overrides: Partial<FactoryAutonomyWorkflow> = {}): FactoryAutonomyWorkflow {
  return {
    repository: { kind: "github", host: "github.com", project_id: "R_kgDOexample", path: "acme/widgets" },
    workflow_id: 4242,
    override: "inherit",
    effective: { level: 2, source: "default" },
    enrolled_at: "2026-11-29T12:00:00Z",
    updated_by: { id: "session:abc", login: "bob" },
    updated_at: WORKFLOW_AT,
    ...overrides,
  };
}

function policy(overrides: Partial<FactoryAutonomy> = {}): FactoryAutonomy {
  return {
    version: 3,
    default: { level: 2, updated_by: { id: "principal:p1", login: "alice" }, updated_at: DEFAULT_AT },
    workflows: [workflow()],
    levels: LEVELS,
    always_ask: ALWAYS_ASK,
    ...overrides,
  };
}

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

// The network boundary: GET answers with the current readback; each PUT takes the
// next queued response and records what was sent.
let fetchMock: ReturnType<typeof vi.fn>;
let current: FactoryAutonomy;
let putResponses: Array<() => Response>;
let puts: Array<{ url: string; body: unknown }>;

beforeEach(() => {
  current = policy();
  putResponses = [];
  puts = [];
  fetchMock = vi.fn(async (url: string, init: RequestInit = {}) => {
    if ((init.method ?? "GET") === "GET") return jsonResponse(200, current);
    puts.push({ url, body: JSON.parse(String(init.body)) });
    const next = putResponses.shift();
    if (!next) throw new Error(`unexpected ${init.method} ${url}`);
    return next();
  });
  vi.stubGlobal("fetch", fetchMock);
});

afterEach(() => {
  vi.unstubAllGlobals();
});

function ToastProbe() {
  const { state } = useStore();
  return <div data-testid="toast-probe">{state.toast ?? ""}</div>;
}

function renderPanel() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <StoreProvider>
        <ToastProbe />
        <WiredFactoryAutonomy agentId="a1" />
      </StoreProvider>
    </QueryClientProvider>,
  );
}

async function loaded() {
  return screen.findByTestId("factory-autonomy-default-select");
}

function optionTexts(select: HTMLElement): string[] {
  return within(select)
    .getAllByRole("option")
    .map((o) => o.textContent ?? "");
}

describe("WiredFactoryAutonomy", () => {
  it("renders the levels and the selected level's description from the API", async () => {
    current = policy({
      levels: LEVELS.map((l) => ({ ...l, name: `${l.name} lvl`, description: `${l.description} (served)` })),
    });
    renderPanel();
    const select = await loaded();
    expect(fetchMock.mock.calls[0][0]).toBe("/api/agents/a1/factory-autonomy");
    expect(optionTexts(select)).toEqual(["Off lvl", "Supervised lvl", "Guided lvl", "Trusted lvl", "Autonomous lvl"]);
    expect(screen.getByTestId("factory-autonomy-default-description")).toHaveTextContent(
      "Make implementation-detail decisions, including ordinary local test fixes; ask about service structure, shared boundaries and architecture. (served)",
    );
    await userEvent.selectOptions(select, "3");
    expect(screen.getByTestId("factory-autonomy-default-description")).toHaveTextContent(
      "Also decide structure within one service; ask about shared boundaries and architecture. (served)",
    );
    expect(screen.getByTestId("factory-autonomy-version")).toHaveTextContent("version 3");
  });

  it("shows an inheriting workflow at the coworker default's level, marked inherited", async () => {
    renderPanel();
    await loaded();
    const select = screen.getByTestId("factory-autonomy-workflow-select-4242");
    expect(select).toHaveValue("inherit");
    expect(optionTexts(select)[0]).toBe("Inherit (coworker default: Guided)");
    expect(screen.getByTestId("factory-autonomy-workflow-effective-4242")).toHaveTextContent("Guided (inherited)");
    expect(screen.getByText("Inherits Guided from the coworker default")).toBeInTheDocument();
    expect(screen.getByText("acme/widgets")).toBeInTheDocument();
  });

  it("shows an explicit override marked explicit", async () => {
    current = policy({ workflows: [workflow({ override: 3, effective: { level: 3, source: "override" } })] });
    renderPanel();
    await loaded();
    expect(screen.getByTestId("factory-autonomy-workflow-select-4242")).toHaveValue("3");
    expect(screen.getByTestId("factory-autonomy-workflow-effective-4242")).toHaveTextContent("Trusted (explicit)");
    expect(screen.queryByText(/from the coworker default/)).not.toBeInTheDocument();
  });

  it("saving an override sends exactly the identity, the override and the loaded version", async () => {
    const saved = policy({
      version: 4,
      workflows: [
        workflow({
          override: 3,
          effective: { level: 3, source: "override" },
          updated_by: { id: "session:abc", login: "dana" },
        }),
      ],
    });
    putResponses.push(() => jsonResponse(200, saved));
    renderPanel();
    await loaded();
    const save = screen.getByTestId("factory-autonomy-workflow-save-4242");
    expect(save).toBeDisabled();
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "3");
    expect(save).toBeEnabled();
    current = saved;
    await userEvent.click(save);

    await waitFor(() => expect(puts).toHaveLength(1));
    expect(puts[0].url).toBe("/api/agents/a1/factory-autonomy/workflow");
    expect(puts[0].body).toEqual({
      repository: { kind: "github", host: "github.com", project_id: "R_kgDOexample" },
      workflow_id: 4242,
      override: 3,
      expected_version: 3,
    });
    expect(await screen.findByText("Trusted (explicit)")).toBeInTheDocument();
    expect(screen.getByTestId("factory-autonomy-version")).toHaveTextContent("version 4");
    expect(screen.getByTestId("factory-autonomy-workflow-changed-4242")).toHaveTextContent("Changed by dana");
    expect(screen.getByTestId("toast-probe")).toHaveTextContent("acme/widgets workflow 4242 set to Trusted");
    expect(screen.queryByTestId("factory-autonomy-conflict")).not.toBeInTheDocument();
    // Success refetches the readback.
    await waitFor(() =>
      expect(fetchMock.mock.calls.filter(([, init]) => ((init as RequestInit | undefined)?.method ?? "GET") === "GET")).toHaveLength(2),
    );
  });

  it("saving inherit sends the string inherit", async () => {
    current = policy({ workflows: [workflow({ override: 4, effective: { level: 4, source: "override" } })] });
    putResponses.push(() => jsonResponse(200, policy({ version: 4 })));
    renderPanel();
    await loaded();
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "inherit");
    await userEvent.click(screen.getByTestId("factory-autonomy-workflow-save-4242"));
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(puts[0].body).toMatchObject({ override: "inherit", expected_version: 3 });
  });

  it("saving the coworker default sends the level and the loaded version", async () => {
    putResponses.push(() =>
      jsonResponse(200, policy({ version: 4, default: { level: 3, updated_by: { id: "x", login: "erin" }, updated_at: DEFAULT_AT } })),
    );
    renderPanel();
    const select = await loaded();
    const save = screen.getByTestId("factory-autonomy-default-save");
    expect(save).toBeDisabled();
    await userEvent.selectOptions(select, "3");
    await userEvent.click(save);
    await waitFor(() => expect(puts).toHaveLength(1));
    expect(puts[0].url).toBe("/api/agents/a1/factory-autonomy/default");
    expect(puts[0].body).toEqual({ level: 3, expected_version: 3 });
    expect(await screen.findByText("Coworker default set to Trusted")).toBeInTheDocument();
  });

  it("on 409 shows the conflict notice and replaces the stale selection with the current value", async () => {
    const now = policy({
      version: 5,
      workflows: [
        workflow({
          override: 1,
          effective: { level: 1, source: "override" },
          updated_by: { id: "principal:p2", login: "carol" },
        }),
      ],
    });
    const conflict: FactoryAutonomyConflict = {
      detail: { code: "policy_version_conflict", current_version: 5, current: now },
    };
    putResponses.push(() => jsonResponse(409, conflict));
    putResponses.push(() => jsonResponse(200, policy({ version: 6 })));
    renderPanel();
    await loaded();
    const select = screen.getByTestId("factory-autonomy-workflow-select-4242");
    await userEvent.selectOptions(select, "4");
    await userEvent.click(screen.getByTestId("factory-autonomy-workflow-save-4242"));

    expect(await screen.findByTestId("factory-autonomy-conflict")).toHaveTextContent(
      "This policy changed since you loaded it. The current values are shown; review them and save again.",
    );
    expect(screen.getByTestId("factory-autonomy-workflow-select-4242")).toHaveValue("1");
    expect(screen.getByTestId("factory-autonomy-workflow-effective-4242")).toHaveTextContent("Supervised (explicit)");
    expect(screen.getByTestId("factory-autonomy-workflow-changed-4242")).toHaveTextContent("Changed by carol");
    expect(screen.getByTestId("factory-autonomy-version")).toHaveTextContent("version 5");
    expect(screen.getByTestId("factory-autonomy-workflow-save-4242")).toBeDisabled();
    expect(screen.getByTestId("toast-probe")).toHaveTextContent("");

    // The next save is based on the version the conflict showed.
    current = policy({ version: 6 });
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "3");
    await userEvent.click(screen.getByTestId("factory-autonomy-workflow-save-4242"));
    await waitFor(() => expect(puts).toHaveLength(2));
    expect(puts[1].body).toMatchObject({ override: 3, expected_version: 5 });
    await waitFor(() => expect(screen.queryByTestId("factory-autonomy-conflict")).not.toBeInTheDocument());
  });

  it("shows other refusals with their message", async () => {
    const refusal: FactoryAutonomyRefusal = {
      detail: { code: "workflow_not_enrolled", message: "This workflow is not enrolled in the factory's autonomy policy. Enroll it first." },
    };
    putResponses.push(() => jsonResponse(404, refusal));
    renderPanel();
    await loaded();
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "3");
    await userEvent.click(screen.getByTestId("factory-autonomy-workflow-save-4242"));
    expect(await screen.findByTestId("factory-autonomy-workflow-error-4242")).toHaveTextContent(
      "Could not save: This workflow is not enrolled in the factory's autonomy policy. Enroll it first.",
    );
    expect(screen.queryByTestId("factory-autonomy-conflict")).not.toBeInTheDocument();
  });

  it("shows who changed each value and when", async () => {
    renderPanel();
    await loaded();
    expect(screen.getByTestId("factory-autonomy-default-changed")).toHaveTextContent(
      `Changed by alice, ${new Date(DEFAULT_AT).toLocaleString()}`,
    );
    expect(screen.getByTestId("factory-autonomy-workflow-changed-4242")).toHaveTextContent(
      `Changed by bob, ${new Date(WORKFLOW_AT).toLocaleString()}`,
    );
  });

  it("says the default was never changed when the API has no actor", async () => {
    current = policy({ version: 0, default: { level: 2, updated_by: null, updated_at: null } });
    renderPanel();
    await loaded();
    expect(screen.getByTestId("factory-autonomy-default-changed")).toHaveTextContent("Not changed yet");
  });

  it("explains what proceeds and what asks for the effective level", async () => {
    renderPanel();
    await loaded();
    const explain = screen.getByTestId("factory-autonomy-workflow-explain-4242");
    expect(explain).toHaveTextContent("What proceeds and what asks at Guided");
    expect(explain).toHaveTextContent("Supervised: Investigate and show a plan.");
    expect(explain).toHaveTextContent("Guided: Make implementation-detail decisions, including ordinary local test fixes.");
    expect(explain).not.toHaveTextContent("Trusted:");
    expect(explain).toHaveTextContent("Asks first");
    expect(explain).toHaveTextContent("Ask about service structure, shared boundaries and architecture.");
    expect(explain).toHaveTextContent(ALWAYS_ASK);

    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "0");
    expect(explain).toHaveTextContent("What proceeds and what asks at Off once saved");
    expect(explain).toHaveTextContent("Off: Leave this workflow's signals alone.");
    expect(explain).not.toHaveTextContent("Proceeds without asking");
    expect(explain).toHaveTextContent(ALWAYS_ASK);
  });

  it("offers CLI commands for the current edits, each pinned to the displayed version", async () => {
    renderPanel();
    const select = await loaded();
    await userEvent.selectOptions(select, "4");
    const hint = (tier: string, text: RegExp) =>
      screen.getByLabelText(new RegExp(`^Copy command: curie ${tier} factory-autonomy .*${text.source}`));
    hint("cluster", /--default 4/);
    hint("local", /--default 4/);
    expect(hint("cluster", /--default 4/).getAttribute("aria-label")).toMatch(/--expected-version 3(?!\d)/);
    expect(hint("local", /--default 4/).getAttribute("aria-label")).toMatch(/--expected-version 3(?!\d)/);
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "3");
    const override = hint("cluster", /--override 3/).getAttribute("aria-label") ?? "";
    expect(override).toContain("--workflow-id 4242 --repository-kind github --repository-host github.com");
    expect(override).toMatch(/--expected-version 3(?!\d)/);
    expect(hint("local", /--override 3/).getAttribute("aria-label")).toMatch(/--expected-version 3(?!\d)/);
  });

  it("keeps a project id with glob characters as one literal argument in the hint", async () => {
    current = policy({
      workflows: [
        workflow({
          repository: { kind: "github", host: "github.com", project_id: "repo[1]", path: "acme/widgets" },
        }),
      ],
    });
    renderPanel();
    await loaded();
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "3");
    const label =
      screen.getByLabelText(/^Copy command: curie cluster factory-autonomy .*--override 3/).getAttribute("aria-label") ?? "";
    expect(label).toContain("--repository-id 'repo[1]' ");
    expect(label).not.toContain("--repository-id repo[1]");
  });

  it("changes the hinted version when a refresh brings a newer policy", async () => {
    const now = policy({
      version: 5,
      workflows: [workflow({ override: 1, effective: { level: 1, source: "override" } })],
    });
    putResponses.push(() => jsonResponse(409, { detail: { code: "policy_version_conflict", current_version: 5, current: now } }));
    renderPanel();
    await loaded();
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "4");
    await userEvent.click(screen.getByTestId("factory-autonomy-workflow-save-4242"));
    await screen.findByTestId("factory-autonomy-conflict");
    await userEvent.selectOptions(screen.getByTestId("factory-autonomy-workflow-select-4242"), "3");
    const label =
      screen.getByLabelText(/^Copy command: curie cluster factory-autonomy .*--override 3/).getAttribute("aria-label") ?? "";
    expect(label).toMatch(/--expected-version 5(?!\d)/);
    expect(label).not.toMatch(/--expected-version 3(?!\d)/);
  });

  it("shows the empty state with the enroll command when no workflow is enrolled", async () => {
    current = policy({ workflows: [] });
    renderPanel();
    await loaded();
    const empty = screen.getByTestId("factory-autonomy-empty");
    expect(empty).toHaveTextContent("No CI workflow is enrolled for this coworker.");
    expect(
      within(empty).getByLabelText(
        "Copy command: curie cluster factory-autonomy --agent a1 --enroll --workflow-id '<workflow-id>' --repository-kind '<kind>' --repository-host '<host>' --repository-id '<project-id>' --repository-path '<owner/name>'",
      ),
    ).toBeInTheDocument();
    expect(screen.queryByTestId(/factory-autonomy-workflow-select-/)).not.toBeInTheDocument();
  });
});
