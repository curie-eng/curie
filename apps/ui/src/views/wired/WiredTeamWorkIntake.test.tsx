import { beforeEach, afterEach, describe, expect, it, vi } from "vitest";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { StoreProvider, useStore } from "../../state/store";
import type { CoworkerIntakeRule, CoworkerTeam, CoworkerWorkType } from "../../api/client";
import { WiredTeamWorkSetup } from "./WiredTeamWorkSetup";

const LEVELS: CoworkerTeam["levels"] = [
  { level: 0, name: "Off", description: "off" },
  { level: 1, name: "Supervised", description: "supervised" },
  { level: 2, name: "Guided", description: "guided" },
  { level: 3, name: "Trusted", description: "trusted" },
  { level: 4, name: "Autonomous", description: "autonomous" },
];
const TEAM_ID = "11111111-1111-1111-1111-111111111111";
const WT_A = "33333333-3333-3333-3333-333333333331";
const WT_B = "33333333-3333-3333-3333-333333333332";
const MEMBER = "55555555-5555-5555-5555-555555555551";

const CATALOG = {
  schema_version: "1",
  families: [],
  providers: [],
  provider_pairs: [
    {
      provider_kind: "github",
      provider_name: "GitHub",
      signal_key: "tracker.issue_selected",
      schema_version: "1",
      status: "implemented" as const,
      adapter: "curie_api.forges.github.tracker",
      notes: "Verified label-add intake.",
    },
    {
      provider_kind: "github",
      provider_name: "GitHub",
      signal_key: "ci.scheduled_test_failure",
      schema_version: "1",
      status: "implemented" as const,
      adapter: "curie_api.factory_scheduled_intake",
      notes: "Scheduled CI failures.",
    },
  ],
  definitions: [
    {
      key: "tracker.issue_selected",
      family: "tracker",
      name: "Tracker issue selected",
      description: "Tracker label selection.",
      schema_version: "1",
      status: "implemented" as const,
      state: "selected",
      logical_work_key: "tracker-qualified issue id",
      fields: [
        { name: "label", type: "string", meaning: "Selected label.", required: true },
        { name: "source_system_kind", type: "string", meaning: "Provider kind.", required: true },
        { name: "source_host", type: "string", meaning: "Provider host.", required: true },
        { name: "resource_native_id", type: "string", meaning: "Resource id.", required: true },
      ],
      sample: { label: "curie-factory" },
    },
    {
      key: "ci.scheduled_test_failure",
      family: "ci",
      name: "Scheduled test failure",
      description: "CI failure.",
      schema_version: "1",
      status: "implemented" as const,
      state: "failed",
      logical_work_key: "scheduled key",
      fields: [
        { name: "wrapper_workflow_id", type: "integer", meaning: "Wrapper workflow id.", required: true },
        { name: "source_system_kind", type: "string", meaning: "Provider kind.", required: true },
        { name: "source_host", type: "string", meaning: "Provider host.", required: true },
        { name: "resource_native_id", type: "string", meaning: "Resource id.", required: true },
      ],
      sample: { wrapper_workflow_id: 4242 },
    },
  ],
};

function workType(overrides: Partial<CoworkerWorkType> = {}): CoworkerWorkType {
  return {
    id: WT_A,
    slug: "first-work",
    name: "First work",
    objective: "Do the first thing",
    acceptable_result: "First thing done",
    triggers: [],
    admission_mode: "allow",
    admission_rule: "Allow configured intake",
    autonomy_override: "inherit",
    effective_autonomy: { level: 2, source: "default" },
    question_policy: null,
    effective_question_policy: "Ask",
    updated_by: null,
    updated_at: null,
    ...overrides,
  };
}

function rule(overrides: Partial<CoworkerIntakeRule> = {}): CoworkerIntakeRule {
  return {
    id: "77777777-7777-7777-7777-777777777771",
    team_id: TEAM_ID,
    team_name: "Release",
    work_type_id: WT_A,
    work_type_slug: "first-work",
    work_type_name: "First work",
    agent_id: MEMBER,
    agent_name: "builder",
    signal_key: "tracker.issue_selected",
    provider_kind: "github",
    source_host: "github.com",
    connection_name: "github",
    binding_name: "acme-binding",
    resource_kind: "tracker",
    resource_native_id: "4401",
    resource_display_name: "acme/widgets (acme-binding)",
    pickup_labels: ["curie-factory", "bug"],
    conditions: [],
    notes: "Reviewed by release",
    enabled: true,
    match_summary: "Start First work when an authorized person applies any of curie-factory, bug.",
    legacy_trigger_id: null,
    updated_by: null,
    updated_at: null,
    ...overrides,
  };
}

function team(overrides: Partial<CoworkerTeam> = {}): CoworkerTeam {
  const second = workType({ id: WT_B, slug: "second-work", name: "Second work" });
  return {
    id: TEAM_ID,
    tenant_id: "44444444-4444-4444-4444-444444444444",
    slug: "release",
    name: "Release",
    description: "",
    owners: [],
    scopes: [{ id: "s1", resource_kind: "tracker", provider_kind: "github", host: "github.com", external_id: "4401", display_name: "acme/widgets" }],
    members: [{ agent_id: MEMBER, agent_name: "builder", assigned_at: "2026-12-01T00:00:00Z" }],
    memory_scope_key: `team:${TEAM_ID}`,
    default_autonomy_level: 2,
    default_question_policy: "",
    work_types: [workType(), second],
    intake_rules: [],
    levels: LEVELS,
    always_ask: "Architecture",
    answer_surfaces: ["github", "console"],
    version: 5,
    policy_version: 2,
    created_at: "2026-11-01T00:00:00Z",
    updated_by: null,
    updated_at: null,
    ...overrides,
  };
}

const TRACKER_RESOURCE = {
  connection_name: "github",
  provider_kind: "github",
  provider_name: "GitHub",
  source_host: "github.com",
  binding_name: "acme-binding",
  resource_kind: "tracker" as const,
  resource_native_id: "4401",
  resource_path: "acme/widgets",
  display_name: "acme/widgets (acme-binding)",
  team_scope: true,
  configured: true,
  observable: true,
  limitation: null,
};
const CI_RESOURCE = {
  connection_name: "github",
  provider_kind: "github",
  provider_name: "GitHub",
  source_host: "github.com",
  binding_name: "acme-binding",
  resource_kind: "repository" as const,
  resource_native_id: "4401",
  resource_path: "acme/widgets",
  display_name: "acme/widgets",
  team_scope: true,
  configured: true,
  observable: true,
  limitation: null,
};

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), { status, headers: { "Content-Type": "application/json" } });
}

let calls: Array<{ method: string; url: string; body: unknown }>;
interface PreviewBody {
  labels?: string[];
  sample?: { wrapper_workflow_id?: number };
}
let previewHandler: (body: PreviewBody) => unknown;
let providerOptionsOverride: (signal: string) => unknown;
let labelsOverride: () => unknown;
let workflowsOverride: () => unknown;
let savedTeam: CoworkerTeam;

beforeEach(() => {
  calls = [];
  previewHandler = (body) => ({
    outcome: (body.labels?.length || body.sample?.wrapper_workflow_id) ? "match" : "no_match",
    message: (body.labels?.length || body.sample?.wrapper_workflow_id) ? "The selected route matches." : "No enabled intake rule matches this sample.",
    matches: (body.labels?.length || body.sample?.wrapper_workflow_id)
      ? [{
          rule_id: null,
          team_id: TEAM_ID,
          team_name: "Release",
          work_type_id: WT_A,
          work_type_name: "First work",
          agent_id: MEMBER,
          agent_name: "builder",
          status: "match",
          reason: "matched",
          match_summary: "Start First work when an authorized person applies any of curie-factory, bug.",
        }]
      : [],
  });
  providerOptionsOverride = (signal) => ({
    signal_key: signal,
    resources: signal === "ci.scheduled_test_failure" ? [CI_RESOURCE] : [TRACKER_RESOURCE],
    label_picker_available: true,
    workflow_picker_available: true,
    independent_pickup: true,
    limitation: null,
  });
  labelsOverride = () => ({ labels: [{ name: "curie-factory" }, { name: "bug" }], observable: true, limitation: null });
  workflowsOverride = () => ({
    workflows: [
      { id: 4242, name: "Scheduled repair", path: ".github/workflows/repair.yml", state: "active", observable: true, limitation: null },
      { id: 9999, name: "Other workflow", path: ".github/workflows/other.yml", state: "active", observable: false, limitation: "No scheduled CI source is configured for this actual workflow." },
    ],
    observable: true,
    limitation: null,
  });
  savedTeam = team();
  vi.stubGlobal("fetch", vi.fn(async (url: string, init: RequestInit = {}) => {
    const method = init.method ?? "GET";
    const body = init.body ? JSON.parse(String(init.body)) : undefined;
    calls.push({ method, url, body });
    if (url.endsWith("/signals/catalog")) return jsonResponse(200, CATALOG);
    if (url.includes("/provider-options/labels")) return jsonResponse(200, labelsOverride());
    if (url.includes("/provider-options/workflows")) return jsonResponse(200, workflowsOverride());
    if (url.includes("/provider-options?")) {
      const signal = new URL(url, "http://example.test").searchParams.get("signal_key") ?? "";
      return jsonResponse(200, providerOptionsOverride(signal));
    }
    if (url.endsWith("/intake-rules/preview")) return jsonResponse(200, previewHandler(body));
    if (method === "POST" && url.endsWith("/intake-rules")) return jsonResponse(201, savedTeam);
    if (method === "DELETE" && url.includes("/intake-rules/")) return jsonResponse(200, savedTeam);
    throw new Error(`unexpected ${method} ${url}`);
  }));
});

afterEach(() => {
  vi.unstubAllGlobals();
});

function renderIntake(t = team(), section: "triggers" | "autonomy" = "triggers", focus?: string) {
  return render(
    <StoreProvider>
      <WiredTeamWorkSetup team={t} section={section} onSaved={vi.fn()} onConflict={vi.fn()} focusWorkTypeId={focus} />
    </StoreProvider>,
  );
}

function StateProbe() {
  const { state } = useStore();
  return <div data-testid="state-probe">{`${state.nav}|${state.workIntakeFocus?.workTypeId ?? ""}`}</div>;
}

describe("Work intake rules", () => {
  it("shows the Scheduled CI workflow button prominently and keyboard-accessibly at the empty state", async () => {
    const user = userEvent.setup();
    renderIntake();
    expect(screen.getByTestId("team-intake-rules-empty")).toBeInTheDocument();
    const button = screen.getByTestId("team-work-add-ci-workflow");
    expect(button.tagName).toBe("BUTTON");
    expect(button).toHaveTextContent("Add Scheduled CI workflow");
    button.focus();
    expect(button).toHaveFocus();
    await user.keyboard("{Enter}");
    expect(await screen.findByTestId("team-intake-rule-editor")).toBeInTheDocument();
    expect(screen.getByTestId("rule-signal")).toHaveValue("ci.scheduled_test_failure");
  });

  it("picks actual workflows, refuses an unobservable one, and previews an observable one", async () => {
    const user = userEvent.setup();
    renderIntake();
    await user.click(screen.getByTestId("team-work-add-ci-workflow"));
    const editor = await screen.findByTestId("team-intake-rule-editor");
    await within(editor).findByRole("option", { name: /Scheduled repair/ });
    await user.selectOptions(screen.getByTestId("rule-workflow"), "9999");
    expect(screen.getByTestId("rule-workflow-selected-limitation")).toHaveTextContent("No scheduled CI source");
    expect(screen.getByTestId("rule-save")).toBeDisabled();
    await user.selectOptions(screen.getByTestId("rule-workflow"), "4242");
    expect(screen.queryByTestId("rule-workflow-selected-limitation")).toBeNull();
    await user.click(screen.getByTestId("rule-preview-workflow"));
    expect(await screen.findByTestId("rule-ci-preview")).toHaveTextContent("Match");
  });

  it("reads actual labels, states any-of matching, keeps classification and notes separate, and previews four combinations", async () => {
    const user = userEvent.setup();
    renderIntake();
    await user.click(screen.getByTestId("team-work-add-rule"));
    const editor = await screen.findByTestId("team-intake-rule-editor");
    expect(await within(editor).findByText("Any selected label can start work")).toBeInTheDocument();
    await user.click(await screen.findByTestId("rule-pickup-label-curie-factory"));
    await user.click(screen.getByTestId("rule-pickup-label-bug"));
    expect(screen.getByTestId("rule-summary")).toHaveTextContent("any of curie-factory, bug");
    expect(screen.getByText("Classification conditions (all must match)")).toBeInTheDocument();
    expect(screen.getByTestId("rule-notes")).toBeInTheDocument();
    await user.type(screen.getByTestId("rule-notes"), "Descriptive only");
    expect(screen.getByTestId("rule-summary")).not.toHaveTextContent("Descriptive only");
    await user.click(screen.getByTestId("rule-preview-labels"));
    const previews = await screen.findByTestId("rule-label-previews");
    expect(within(previews).getByText("Neither label")).toBeInTheDocument();
    expect(within(previews).getByText("Only curie-factory")).toBeInTheDocument();
    expect(within(previews).getByText("Only bug")).toBeInTheDocument();
    expect(within(previews).getByText("Both labels")).toBeInTheDocument();
    expect(within(previews).getAllByText("Match").length).toBeGreaterThanOrEqual(3);
    expect(within(previews).getByText("No match")).toBeInTheDocument();
    await user.click(screen.getByTestId("rule-save"));
    await waitFor(() => expect(calls.some((call) => call.method === "POST" && call.url.endsWith("/intake-rules"))).toBe(true));
    const post = calls.find((call) => call.method === "POST" && call.url.endsWith("/intake-rules"));
    expect(post?.body).toMatchObject({
      pickup_labels: ["curie-factory", "bug"],
      conditions: [],
      notes: "Descriptive only",
      enabled: true,
    });
  });

  it("explains an unobservable pickup limitation and blocks an enabled save", async () => {
    const user = userEvent.setup();
    labelsOverride = () => ({ labels: [], observable: false, limitation: "This provider cannot observe a selected pickup label as an independent event." });
    renderIntake();
    await user.click(screen.getByTestId("team-work-add-rule"));
    expect(await screen.findByTestId("rule-pickup-limitation")).toHaveTextContent("cannot observe a selected pickup label");
    expect(screen.getByTestId("rule-save")).toBeDisabled();
    await user.click(screen.getByTestId("rule-enabled"));
    expect(screen.getByTestId("rule-save")).toBeEnabled();
  });
});

describe("Autonomy work intake link and warning", () => {
  it("warns beside the dial when no enabled intake path exists and links each selected work type", async () => {
    const user = userEvent.setup();
    render(
      <StoreProvider>
        <StateProbe />
        <WiredTeamWorkSetup team={team()} section="autonomy" onSaved={vi.fn()} onConflict={vi.fn()} />
      </StoreProvider>,
    );
    expect(screen.getByTestId("team-autonomy-no-intake-first-work")).toHaveTextContent("No active intake rule. This work type won’t start automatically.");
    expect(screen.getByTestId("team-autonomy-no-intake-second-work")).toBeInTheDocument();
    await user.click(screen.getByTestId("team-autonomy-intake-second-work"));
    expect(screen.getByTestId("state-probe")).toHaveTextContent(`team|${WT_B}`);
  });

  it("opens the linked work type's editor, not the first one", async () => {
    renderIntake(team(), "triggers", WT_B);
    expect(await screen.findByTestId("team-intake-rule-editor")).toBeInTheDocument();
    expect(screen.getByTestId("rule-work-type")).toHaveValue(WT_B);
  });

  it("keeps the warning with disabled rules and clears it with an enabled path", () => {
    const disabledTeam = team({ intake_rules: [rule({ enabled: false, work_type_id: WT_B, work_type_name: "Second work" })] });
    const { rerender } = render(<StoreProvider><WiredTeamWorkSetup team={disabledTeam} section="autonomy" onSaved={vi.fn()} onConflict={vi.fn()} /></StoreProvider>);
    expect(screen.getByTestId("team-autonomy-no-intake-second-work")).toBeInTheDocument();
    rerender(<StoreProvider><WiredTeamWorkSetup team={team({ intake_rules: [rule({ work_type_id: WT_B, work_type_name: "Second work" })] })} section="autonomy" onSaved={vi.fn()} onConflict={vi.fn()} /></StoreProvider>);
    expect(screen.queryByTestId("team-autonomy-no-intake-second-work")).toBeNull();
    expect(screen.getByTestId("team-autonomy-no-intake-first-work")).toBeInTheDocument();
  });
});