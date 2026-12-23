import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { WiredTeamWorkSetup, type WorkSection } from "./WiredTeamWorkSetup";
import { StoreProvider, useStore } from "../../state/store";
import type { CoworkerTeam, CoworkerTeamConflictError, CoworkerWorkType } from "../../api/client";

// The levels and always-ask rule are served by the API; the strings here are
// deliberately not the production copy, so a test that passes proves the view
// renders what it was given.
const LEVELS: CoworkerTeam["levels"] = [
  { level: 0, name: "Off", description: "served-off: leave matching signals alone" },
  { level: 1, name: "Supervised", description: "served-1: plan only; ask about everything" },
  { level: 2, name: "Guided", description: "served-2: decide details; ask about structure" },
  { level: 3, name: "Trusted", description: "served-3: decide structure in one service" },
  { level: 4, name: "Autonomous", description: "served-4: decide shared contracts" },
];

const TEAM_ID = "11111111-1111-1111-1111-111111111111";
const WT_SELECTED = "33333333-3333-3333-3333-333333333331";
const WT_CI = "33333333-3333-3333-3333-333333333332";

function workType(overrides: Partial<CoworkerWorkType> = {}): CoworkerWorkType {
  return {
    id: WT_SELECTED,
    slug: "selected-issue",
    name: "Selected issue",
    objective: "Resolve an issue a person selected",
    acceptable_result: "A reviewed pull request",
    triggers: [
      { id: "t1", trigger_kind: "label", repository: null, workflow_id: null, enabled: true },
      { id: "t2", trigger_kind: "manual_api", repository: null, workflow_id: null, enabled: true },
    ],
    admission_mode: "allow",
    admission_rule: "Any labelled issue in scope",
    autonomy_override: "inherit",
    effective_autonomy: { level: 2, source: "default" },
    question_policy: null,
    effective_question_policy: "Ask the requester",
    updated_by: { id: "principal:p1", login: "alice" },
    updated_at: "2026-12-01T09:30:00Z",
    ...overrides,
  };
}

function ciWorkType(overrides: Partial<CoworkerWorkType> = {}): CoworkerWorkType {
  return workType({
    id: WT_CI,
    slug: "scheduled-ci-repair",
    name: "CI repair",
    triggers: [
      {
        id: "t3",
        trigger_kind: "ci_workflow",
        repository: { kind: "github", host: "github.com", project_id: "R_kgDOexample", path: "acme/widgets" },
        workflow_id: 4242,
        enabled: true,
      },
    ],
    autonomy_override: 3,
    effective_autonomy: { level: 3, source: "override" },
    ...overrides,
  });
}

function team(overrides: Partial<CoworkerTeam> = {}): CoworkerTeam {
  return {
    id: TEAM_ID,
    tenant_id: "44444444-4444-4444-4444-444444444444",
    slug: "release",
    name: "Release",
    description: "",
    owners: [],
    scopes: [],
    members: [],
    memory_scope_key: `team:${TEAM_ID}`,
    default_autonomy_level: 2,
    default_question_policy: "Ask in the thread",
    work_types: [workType(), ciWorkType()],
    levels: LEVELS,
    always_ask: "served-always-ask: architecture and unknown scope",
    answer_surfaces: ["github", "console"],
    version: 5,
    policy_version: 2,
    created_at: "2026-11-01T00:00:00Z",
    updated_by: { id: "principal:p1", login: "alice" },
    updated_at: "2026-12-01T09:00:00Z",
    ...overrides,
  };
}

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

let fetchMock: ReturnType<typeof vi.fn>;
let writes: Array<{ method: string; url: string; body: unknown }>;
let responses: Array<() => Response>;
let onSaved: ReturnType<typeof vi.fn<(t: CoworkerTeam) => void>>;
let onConflict: ReturnType<typeof vi.fn<(e: CoworkerTeamConflictError) => void>>;

beforeEach(() => {
  writes = [];
  responses = [];
  onSaved = vi.fn();
  onConflict = vi.fn();
  fetchMock = vi.fn(async (url: string, init: RequestInit = {}) => {
    writes.push({ method: init.method ?? "GET", url, body: init.body ? JSON.parse(String(init.body)) : undefined });
    const next = responses.shift();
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

function renderTab(t: CoworkerTeam = team(), section: WorkSection = "all") {
  return render(
    <StoreProvider>
      <ToastProbe />
      <WiredTeamWorkSetup team={t} section={section} onSaved={onSaved} onConflict={onConflict} />
    </StoreProvider>,
  );
}

function optionTexts(select: HTMLElement): string[] {
  return within(select)
    .getAllByRole("option")
    .map((o) => o.textContent ?? "");
}

async function fillValid(user: ReturnType<typeof userEvent.setup>, slug = "triage") {
  await user.type(screen.getByTestId("team-work-name"), "Triage");
  await user.type(screen.getByTestId("team-work-slug"), slug);
  await user.type(screen.getByTestId("team-work-objective"), "Sort new issues");
  await user.type(screen.getByTestId("team-work-acceptable-result"), "Every issue has an owner");
  await user.type(screen.getByTestId("team-work-admission-rule"), "Issues in scope");
}

describe("WiredTeamWorkSetup", () => {
  it("shows prototype-style work type, trigger, and policy summaries from stored data", async () => {
    const user = userEvent.setup();
    const { rerender } = renderTab(team(), "work-types");
    expect(screen.getByRole("columnheader", { name: "Satisfactory result" })).toBeInTheDocument();
    expect(screen.getByTestId("team-work-type-selected-issue")).toHaveTextContent("A reviewed pull request");
    await user.click(screen.getByTestId("team-work-edit-selected-issue"));
    expect(screen.getByTestId("team-work-editor")).toBeInTheDocument();

    rerender(<StoreProvider><WiredTeamWorkSetup team={team()} section="triggers" onSaved={onSaved} onConflict={onConflict} /></StoreProvider>);
    expect(screen.getByRole("columnheader", { name: "Signal" })).toBeInTheDocument();
    expect(screen.getByTestId("team-trigger-t3")).toHaveTextContent("acme/widgets");
    expect(screen.getByTestId("team-trigger-t3")).toHaveTextContent("CI repair");
    expect(screen.queryByText("SRE team handoff")).toBeNull();

    rerender(<StoreProvider><WiredTeamWorkSetup team={team()} section="policies" onSaved={onSaved} onConflict={onConflict} /></StoreProvider>);
    expect(screen.getByRole("heading", { name: "Decision and question policy" })).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Completion policy" })).toBeInTheDocument();
    expect(screen.getAllByText("Ask the requester").length).toBeGreaterThan(0);
    expect(screen.getAllByText("A reviewed pull request").length).toBeGreaterThan(0);
  });
  it("previews the team and work type autonomy dials before saving", async () => {
    const user = userEvent.setup();
    renderTab(team(), "autonomy");
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("served-always-ask: architecture and unknown scope");
    expect(screen.getByTestId("team-autonomy")).not.toHaveTextContent("Policy version");
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("1 · Supervised");
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("Asks about architecture and service boundaries and structure in a service");
    await user.click(screen.getByRole("button", { name: "Team default autonomy: Trusted" }));
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("Unsaved preview");
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("served-3: decide structure in one service");
    await user.click(screen.getByRole("button", { name: "Selected issue autonomy: Off" }));
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("Matching signals are not admitted; no work item is created.");
    await user.click(screen.getByRole("button", { name: "Discard" }));
    expect(screen.queryByText(/Unsaved preview/)).not.toBeInTheDocument();
  });

  it("saves a work type override from the autonomy screen with the team version", async () => {
    const user = userEvent.setup();
    const saved = team({ version: 6, work_types: [workType({ autonomy_override: 3, effective_autonomy: { level: 3, source: "override" } }), ciWorkType()] });
    responses.push(() => jsonResponse(200, saved));
    renderTab(team(), "autonomy");
    await user.click(screen.getByRole("button", { name: "Selected issue autonomy: Trusted" }));
    await user.click(screen.getByRole("button", { name: "Save policy" }));
    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(saved));
    expect(writes[0].method).toBe("PUT");
    expect(writes[0].url).toBe(`/api/coworker-teams/${TEAM_ID}/work-types/${WT_SELECTED}`);
    expect(writes[0].body).toMatchObject({ expected_version: 5, autonomy_override: 3, slug: "selected-issue" });
  });

  it("saves a changed default and override in order using each returned version", async () => {
    const user = userEvent.setup();
    const afterDefault = team({ version: 6, default_autonomy_level: 3 });
    const saved = team({ version: 7, default_autonomy_level: 3, work_types: [workType({ autonomy_override: 1, effective_autonomy: { level: 1, source: "override" } }), ciWorkType()] });
    responses.push(() => jsonResponse(200, afterDefault), () => jsonResponse(200, saved));
    renderTab(team(), "autonomy");
    await user.click(screen.getByRole("button", { name: "Team default autonomy: Trusted" }));
    await user.click(screen.getByRole("button", { name: "Selected issue autonomy: Supervised" }));
    await user.click(screen.getByRole("button", { name: "Save policy" }));
    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(saved));
    expect(writes[0]).toEqual({ method: "PATCH", url: `/api/coworker-teams/${TEAM_ID}`, body: { expected_version: 5, default_autonomy_level: 3 } });
    expect(writes[1].method).toBe("PUT");
    expect(writes[1].body).toMatchObject({ expected_version: 6, autonomy_override: 1 });
  });

  it("selects a work type from any part of its autonomy row without writing", async () => {
    const user = userEvent.setup();
    renderTab(team(), "autonomy");
    const autonomyRow = (name: string) => {
      const button = screen.getByRole("button", { name: `${name} →` });
      return button.parentElement!.parentElement as HTMLElement;
    };
    const preview = () => {
      const heading = screen.getByRole("heading", { name: /^(Selected issue|CI repair) · / });
      return heading.parentElement as HTMLElement;
    };
    const details: Record<string, { subtitle: string; summary: string; heading: string }> = {
      "Selected issue": {
        subtitle: "Uses team default · Guided",
        summary: "Asks about architecture and service boundaries and structure in a service",
        heading: "Selected issue · Level 2 · Guided",
      },
      "CI repair": {
        subtitle: "Override · Trusted",
        summary: "Asks about architecture and service boundaries",
        heading: "CI repair · Level 3 · Trusted",
      },
    };

    for (const start of ["Selected issue", "CI repair"]) {
      const target = start === "Selected issue" ? "CI repair" : "Selected issue";
      const actions: Array<[string, () => HTMLElement]> = [
        ["subtitle", () => within(autonomyRow(target)).getByText(details[target].subtitle)],
        ["summary", () => within(autonomyRow(target)).getByText(details[target].summary)],
        ["name", () => within(autonomyRow(target)).getByRole("button", { name: `${target} →` })],
        ["background", () => autonomyRow(target)],
      ];
      for (const [, targetElement] of actions) {
        await user.click(within(autonomyRow(start)).getByRole("button", { name: `${start} →` }));
        expect(screen.getByRole("heading", { name: details[start].heading })).toBeInTheDocument();
        await user.click(targetElement());
        expect(screen.getByRole("heading", { name: details[target].heading })).toBeInTheDocument();
        expect(screen.getByRole("button", { name: `${target} →` })).toHaveAttribute("aria-pressed", "true");
        expect(screen.getByRole("button", { name: `${start} →` })).toHaveAttribute("aria-pressed", "false");
        expect(within(preview()).getAllByText("Ask a person").length).toBe(target === "CI repair" ? 2 : 3);
        expect(within(preview()).getAllByText("Co-worker decides").length).toBe(target === "CI repair" ? 2 : 1);
      }
    }
    expect(screen.queryByText(/Unsaved preview/)).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Save policy" })).not.toBeInTheDocument();
    expect(writes).toHaveLength(0);
  });

  it("keeps keyboard selection and drafts while saving only the restored default once", async () => {
    const user = userEvent.setup();
    const saved = team({
      version: 6,
      work_types: [
        workType(),
        ciWorkType({ autonomy_override: "inherit", effective_autonomy: { level: 2, source: "default" } }),
      ],
    });
    renderTab(team(), "autonomy");
    const autonomyRow = (name: string) => {
      const button = screen.getByRole("button", { name: `${name} →` });
      return button.parentElement!.parentElement as HTMLElement;
    };

    const ciName = screen.getByRole("button", { name: "CI repair →" });
    ciName.focus();
    expect(ciName).toHaveFocus();
    await user.keyboard("{Enter}");
    expect(screen.getByRole("heading", { name: "CI repair · Level 3 · Trusted" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "CI repair autonomy: Trusted" })).toHaveAttribute("aria-pressed", "true");

    await user.click(within(autonomyRow("Selected issue")).getByText("Uses team default · Guided"));
    expect(screen.getByRole("heading", { name: "Selected issue · Level 2 · Guided" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Selected issue →" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: "CI repair →" })).toHaveAttribute("aria-pressed", "false");
    expect(writes).toHaveLength(0);

    // A dial level on the unselected row selects it and applies the draft once.
    await user.click(screen.getByRole("button", { name: "CI repair autonomy: Guided" }));
    expect(screen.getByRole("heading", { name: "CI repair · Level 2 · Guided" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "CI repair →" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: "CI repair autonomy: Guided" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("Unsaved preview");
    expect(writes).toHaveLength(0);

    await user.click(within(autonomyRow("Selected issue")).getByText("Asks about architecture and service boundaries and structure in a service"));
    expect(screen.getByRole("heading", { name: "Selected issue · Level 2 · Guided" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Selected issue →" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: "CI repair →" })).toHaveAttribute("aria-pressed", "false");
    expect(within(autonomyRow("CI repair")).getByText("Override · Guided")).toBeInTheDocument();
    expect(writes).toHaveLength(0);

    // Default on the unselected row also selects it, restoring the draft without writing.
    await user.click(screen.getByRole("button", { name: "CI repair autonomy: Default" }));
    expect(screen.getByRole("button", { name: "CI repair →" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("button", { name: "CI repair autonomy: Default" })).toHaveAttribute("aria-pressed", "true");
    expect(screen.getByRole("heading", { name: "CI repair · Level 2 · Guided" })).toBeInTheDocument();
    expect(within(autonomyRow("CI repair")).getByText("Uses team default · Guided")).toBeInTheDocument();
    expect(screen.getByTestId("team-autonomy")).toHaveTextContent("Unsaved preview");
    expect(writes).toHaveLength(0);

    responses.push(() => jsonResponse(200, saved));
    await user.click(screen.getByRole("button", { name: "Save policy" }));
    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(saved));
    expect(writes).toHaveLength(1);
    expect(writes[0].method).toBe("PUT");
    expect(writes[0].url).toBe(`/api/coworker-teams/${TEAM_ID}/work-types/${WT_CI}`);
    expect(writes[0].body).toMatchObject({ expected_version: 5, autonomy_override: "inherit", slug: "scheduled-ci-repair" });
  });

  it("renders levels, descriptions, always-ask and answer surfaces from the readback only", () => {
    renderTab();
    expect(optionTexts(screen.getByTestId("team-work-default-level"))).toEqual([
      "Off: matching signals are not admitted",
      "Supervised",
      "Guided",
      "Trusted",
      "Autonomous",
    ]);
    expect(screen.getByTestId("team-work-default-description")).toHaveTextContent(
      "served-2: decide details; ask about structure",
    );
    expect(screen.getByTestId("team-work-always-ask")).toHaveTextContent(
      "served-always-ask: architecture and unknown scope",
    );
    expect(screen.getByTestId("team-work-answer-surfaces")).toHaveTextContent("github, console");
    expect(screen.getByTestId("team-work-version")).toHaveTextContent("version 5");
  });

  it("lists each work type with its triggers, effective level and attribution", () => {
    renderTab();
    const selected = screen.getByTestId("team-work-type-selected-issue");
    expect(within(selected).getByText("Label")).toBeInTheDocument();
    expect(within(selected).getByText("Manual API")).toBeInTheDocument();
    expect(screen.getByTestId("team-work-effective-selected-issue")).toHaveTextContent("Guided (inherited)");
    expect(within(selected).getByText("Changed by alice, " + new Date("2026-12-01T09:30:00Z").toLocaleString())).toBeInTheDocument();
    const ci = screen.getByTestId("team-work-type-scheduled-ci-repair");
    expect(within(ci).getByText("CI workflow: acme/widgets workflow 4242")).toBeInTheDocument();
    expect(screen.getByTestId("team-work-effective-scheduled-ci-repair")).toHaveTextContent("Trusted (explicit)");
  });

  it("marks an Off work type and a denied one as not admitting", () => {
    renderTab(
      team({
        work_types: [
          workType({ autonomy_override: 0, effective_autonomy: { level: 0, source: "override" } }),
          ciWorkType({ admission_mode: "deny" }),
        ],
      }),
    );
    expect(screen.getByTestId("team-work-not-admitted-selected-issue")).toHaveTextContent(
      "Off: matching signals are not admitted.",
    );
    expect(screen.getByTestId("team-work-not-admitted-scheduled-ci-repair")).toHaveTextContent(
      "Admission is denied: matching signals are not admitted.",
    );
  });

  it("shows an empty team honestly", () => {
    renderTab(team({ work_types: [] }));
    expect(screen.getByTestId("team-work-empty")).toHaveTextContent("Nothing is admitted until one has a matching trigger.");
  });

  it("saves the defaults as a PATCH of only what changed, at the loaded version", async () => {
    const saved = team({ version: 6, default_autonomy_level: 3 });
    responses.push(() => jsonResponse(200, saved));
    const user = userEvent.setup();
    renderTab();
    const save = screen.getByTestId("team-work-defaults-save");
    expect(save).toBeDisabled();
    await user.selectOptions(screen.getByTestId("team-work-default-level"), "3");
    expect(screen.getByTestId("team-work-default-description")).toHaveTextContent("served-3: decide structure in one service");
    await user.click(save);
    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(saved));
    expect(writes).toEqual([
      { method: "PATCH", url: `/api/coworker-teams/${TEAM_ID}`, body: { expected_version: 5, default_autonomy_level: 3 } },
    ]);
    expect(screen.getByTestId("toast-probe")).toHaveTextContent("Team defaults saved");
  });

  it("creates a work type with a trigger, an admission rule and an Off override", async () => {
    const created = team({
      version: 6,
      work_types: [workType({ slug: "triage", name: "Triage", autonomy_override: 0, effective_autonomy: { level: 0, source: "override" } })],
    });
    responses.push(() => jsonResponse(200, created));
    const user = userEvent.setup();
    renderTab(team({ work_types: [] }));
    await user.click(screen.getByTestId("team-work-add"));
    const save = screen.getByTestId("team-work-save");
    expect(save).toBeDisabled();
    await fillValid(user);
    await user.click(screen.getByTestId("team-work-trigger-label"));
    await user.selectOptions(screen.getByTestId("team-work-override"), "0");
    expect(screen.getByTestId("team-work-override-description")).toHaveTextContent("served-off: leave matching signals alone");
    expect(optionTexts(screen.getByTestId("team-work-override"))[0]).toBe("Inherit (team default: Guided)");
    expect(save).toBeEnabled();
    await user.click(save);

    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(created));
    expect(writes).toEqual([
      {
        method: "POST",
        url: `/api/coworker-teams/${TEAM_ID}/work-types`,
        body: {
          expected_version: 5,
          slug: "triage",
          name: "Triage",
          objective: "Sort new issues",
          acceptable_result: "Every issue has an owner",
          triggers: [{ trigger_kind: "label", enabled: true }],
          admission_mode: "allow",
          admission_rule: "Issues in scope",
          autonomy_override: 0,
          question_policy: null,
        },
      },
    ]);
  });

  it("can create a work type from the Work types tab before adding a trigger", async () => {
    const created = team({ version: 6, work_types: [workType({ slug: "triage", name: "Triage", triggers: [] })] });
    responses.push(() => jsonResponse(200, created));
    const user = userEvent.setup();
    renderTab(team({ work_types: [] }), "work-types");
    await user.click(screen.getByTestId("team-work-add"));
    await fillValid(user);
    await user.click(screen.getByTestId("team-work-save"));

    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(created));
    expect(writes[0]).toMatchObject({
      method: "POST",
      url: `/api/coworker-teams/${TEAM_ID}/work-types`,
      body: { slug: "triage", admission_rule: "Issues in scope", triggers: [] },
    });
  });

  it("refuses a slug the API would reject before sending anything", async () => {
    const user = userEvent.setup();
    renderTab(team({ work_types: [] }));
    await user.click(screen.getByTestId("team-work-add"));
    await fillValid(user, "Bad Slug");
    expect(screen.getByTestId("team-work-save")).toBeDisabled();
    expect(screen.getByTestId("team-work-editor-problem")).toHaveTextContent("lowercase letters, digits and hyphens");
    expect(writes).toEqual([]);
  });

  it("edits a work type with a PUT that keeps its slug and its CI trigger identity, and a disabled trigger", async () => {
    const existing = workType({
      triggers: [
        { id: "t1", trigger_kind: "label", repository: null, workflow_id: null, enabled: false },
        {
          id: "t3",
          trigger_kind: "ci_workflow",
          repository: { kind: "github", host: "github.com", project_id: "R_kgDOexample", path: "acme/widgets" },
          workflow_id: 4242,
          enabled: true,
        },
      ],
    });
    const saved = team({ version: 6 });
    responses.push(() => jsonResponse(200, saved));
    const user = userEvent.setup();
    renderTab(team({ work_types: [existing] }));
    await user.click(screen.getByTestId("team-work-edit-selected-issue"));
    expect(screen.getByTestId("team-work-slug")).toBeDisabled();
    expect(screen.getByTestId("team-work-trigger-label")).not.toBeChecked();
    await user.selectOptions(screen.getByTestId("team-work-admission-mode"), "deny");
    await user.type(screen.getByTestId("team-work-question-policy"), "Ask the owner");
    await user.click(screen.getByTestId("team-work-save"));

    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(saved));
    expect(writes).toHaveLength(1);
    expect(writes[0].method).toBe("PUT");
    expect(writes[0].url).toBe(`/api/coworker-teams/${TEAM_ID}/work-types/${WT_SELECTED}`);
    expect(writes[0].body).toEqual({
      expected_version: 5,
      slug: "selected-issue",
      name: "Selected issue",
      objective: "Resolve an issue a person selected",
      acceptable_result: "A reviewed pull request",
      triggers: [
        { trigger_kind: "label", enabled: false },
        {
          trigger_kind: "ci_workflow",
          enabled: true,
          workflow_id: 4242,
          repository: { kind: "github", host: "github.com", path: "acme/widgets", project_id: "R_kgDOexample" },
        },
      ],
      admission_mode: "deny",
      admission_rule: "Any labelled issue in scope",
      autonomy_override: "inherit",
      question_policy: "Ask the owner",
    });
  });

  it("allows at most one CI workflow trigger on a work type", async () => {
    const user = userEvent.setup();
    renderTab(team({ work_types: [] }));
    await user.click(screen.getByTestId("team-work-add"));
    await user.click(screen.getByTestId("team-work-add-ci"));
    expect(screen.queryByTestId("team-work-add-ci")).not.toBeInTheDocument();
    expect(screen.getAllByTestId("team-work-ci")).toHaveLength(1);
    await fillValid(user);
    expect(screen.getByTestId("team-work-editor-problem")).toHaveTextContent("workflow id must be a whole number from 1 to");
    expect(screen.getByTestId("team-work-save")).toBeDisabled();
    await user.click(screen.getByTestId("team-work-remove-ci"));
    expect(screen.getByTestId("team-work-add-ci")).toBeInTheDocument();
  });

  it("refuses a CI workflow id the API cannot hold and bounds each field at the API's length", async () => {
    const user = userEvent.setup();
    renderTab(team({ work_types: [] }));
    await user.click(screen.getByTestId("team-work-add"));
    await user.click(screen.getByTestId("team-work-add-ci"));
    await fillValid(user);
    expect(screen.getByTestId("team-work-name")).toHaveAttribute("maxlength", "120");
    expect(screen.getByTestId("team-work-ci-kind")).toHaveAttribute("maxlength", "512");
    expect(screen.getByTestId("team-work-ci-host")).toHaveAttribute("maxlength", "512");
    expect(screen.getByTestId("team-work-ci-projectId")).toHaveAttribute("maxlength", "512");
    expect(screen.getByTestId("team-work-ci-path")).toHaveAttribute("maxlength", "1024");
    await user.type(screen.getByTestId("team-work-ci-host"), "github.com");
    await user.type(screen.getByTestId("team-work-ci-path"), "acme/widgets");
    await user.type(screen.getByTestId("team-work-ci-projectId"), "R_kgDOexample");
    const workflow = screen.getByTestId("team-work-ci-workflowId");
    // 2^53 and 2^53 + 1 are past the API's bound and past what a JS number holds exactly.
    for (const id of ["9007199254740992", "9007199254740993"]) {
      await user.clear(workflow);
      await user.type(workflow, id);
      expect(screen.getByTestId("team-work-editor-problem")).toHaveTextContent("whole number from 1 to 9007199254740991");
      expect(screen.getByTestId("team-work-save")).toBeDisabled();
    }
    await user.clear(workflow);
    await user.type(workflow, "9007199254740991");
    expect(screen.queryByTestId("team-work-editor-problem")).not.toBeInTheDocument();
    expect(screen.getByTestId("team-work-save")).toBeEnabled();
  });

  it("hands a stale write to onConflict and does not show its own banner", async () => {
    const current = team({ version: 9 });
    responses.push(() =>
      jsonResponse(409, {
        detail: { code: "team_version_conflict", message: "stale", current_version: 9, current },
      }),
    );
    const user = userEvent.setup();
    renderTab();
    await user.selectOptions(screen.getByTestId("team-work-default-level"), "4");
    await user.click(screen.getByTestId("team-work-defaults-save"));
    await waitFor(() => expect(onConflict).toHaveBeenCalledTimes(1));
    expect(onConflict.mock.calls[0][0].current).toEqual(current);
    expect(onConflict.mock.calls[0][0].currentVersion).toBe(9);
    expect(onSaved).not.toHaveBeenCalled();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("resets unsaved edits when a new readback arrives", async () => {
    const user = userEvent.setup();
    const { rerender } = renderTab();
    await user.selectOptions(screen.getByTestId("team-work-default-level"), "4");
    expect(screen.getByTestId("team-work-default-level")).toHaveValue("4");
    rerender(
      <StoreProvider>
        <WiredTeamWorkSetup team={team({ version: 9, default_autonomy_level: 1 })} onSaved={onSaved} onConflict={onConflict} />
      </StoreProvider>,
    );
    expect(screen.getByTestId("team-work-default-level")).toHaveValue("1");
    expect(screen.getByTestId("team-work-version")).toHaveTextContent("version 9");
  });

  it("shows a coded refusal beside the form and keeps the editor open", async () => {
    responses.push(() =>
      jsonResponse(409, { detail: { code: "work_type_slug_exists", message: "That slug is taken in this team." } }),
    );
    const user = userEvent.setup();
    renderTab(team({ work_types: [] }));
    await user.click(screen.getByTestId("team-work-add"));
    await fillValid(user);
    await user.click(screen.getByTestId("team-work-save"));
    expect(await screen.findByTestId("team-work-error-editor")).toHaveTextContent(
      "Could not save: That slug is taken in this team.",
    );
    expect(screen.getByTestId("team-work-editor")).toBeInTheDocument();
    expect(onSaved).not.toHaveBeenCalled();
    expect(onConflict).not.toHaveBeenCalled();
    expect(screen.getByTestId("team-work-save")).toBeEnabled();
  });

  it("deletes a work type only after a second click, at the loaded version", async () => {
    const saved = team({ version: 6, work_types: [ciWorkType()] });
    responses.push(() => jsonResponse(200, saved));
    const user = userEvent.setup();
    renderTab();
    await user.click(screen.getByTestId("team-work-delete-selected-issue"));
    expect(writes).toEqual([]);
    await user.click(screen.getByTestId("team-work-confirm-delete-selected-issue"));
    await waitFor(() => expect(onSaved).toHaveBeenCalledWith(saved));
    expect(writes).toEqual([
      { method: "DELETE", url: `/api/coworker-teams/${TEAM_ID}/work-types/${WT_SELECTED}?expected_version=5`, body: undefined },
    ]);
  });

  it("says why a delete was refused", async () => {
    responses.push(() =>
      jsonResponse(409, { detail: { code: "work_type_in_use", message: "Work items still reference this work type." } }),
    );
    const user = userEvent.setup();
    renderTab();
    await user.click(screen.getByTestId("team-work-delete-selected-issue"));
    await user.click(screen.getByTestId("team-work-confirm-delete-selected-issue"));
    expect(await screen.findByTestId(`team-work-error-delete-${WT_SELECTED}`)).toHaveTextContent(
      "Work items still reference this work type.",
    );
    expect(onSaved).not.toHaveBeenCalled();
  });
});
