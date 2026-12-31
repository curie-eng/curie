import { expect, test, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// Stackless journey for Team setup -> Work intake (#6381): the no-intake warning
// on Autonomy, its direct link to the selected work type, the keyboard-accessible
// Scheduled CI workflow picker at the empty state, a disabled-rule save that keeps
// the warning, and an enabled-rule save that clears it without changing autonomy.

const json = (status: number, body: unknown) => ({
  status,
  contentType: "application/json",
  body: JSON.stringify(body),
});

const CATALOG = {
  schema_version: "1",
  families: [],
  providers: [],
  provider_pairs: [
    { provider_kind: "github", provider_name: "GitHub", signal_key: "tracker.issue_selected", schema_version: "1", status: "implemented", adapter: "curie_api.forges.github.tracker", notes: "Verified label-add intake." },
    { provider_kind: "github", provider_name: "GitHub", signal_key: "ci.scheduled_test_failure", schema_version: "1", status: "implemented", adapter: "curie_api.factory_scheduled_intake", notes: "Scheduled CI failures." },
  ],
  definitions: [
    {
      key: "tracker.issue_selected", family: "tracker", name: "Tracker issue selected",
      description: "Tracker selection.", schema_version: "1", status: "implemented", state: "selected",
      logical_work_key: "tracker-qualified issue id",
      fields: [
        { name: "label", type: "string", meaning: "Selected label.", required: true },
        { name: "source_system_kind", type: "string", meaning: "Provider kind.", required: true },
        { name: "source_host", type: "string", meaning: "Host.", required: true },
        { name: "resource_native_id", type: "string", meaning: "Resource id.", required: true },
      ],
      sample: { label: "curie-factory" },
    },
    {
      key: "ci.scheduled_test_failure", family: "ci", name: "Scheduled test failure",
      description: "Scheduled failure.", schema_version: "1", status: "implemented", state: "failed",
      logical_work_key: "scheduled key",
      fields: [{ name: "wrapper_workflow_id", type: "integer", meaning: "Wrapper workflow id.", required: true }],
      sample: { wrapper_workflow_id: 4242 },
    },
  ],
};
CATALOG.provider_pairs = CATALOG.providers = CATALOG.provider_pairs;

const LEVELS = [
  { level: 0, name: "Off", description: "Off" },
  { level: 1, name: "Supervised", description: "Supervised" },
  { level: 2, name: "Guided", description: "Guided" },
  { level: 3, name: "Trusted", description: "Trusted" },
  { level: 4, name: "Autonomous", description: "Autonomous" },
];

function workType(id: string, slug: string, name: string) {
  return {
    id, slug, name, objective: `Objective for ${name}`, acceptable_result: `Result for ${name}`,
    triggers: [], admission_mode: "allow", admission_rule: "Configured in Work intake",
    autonomy_override: "inherit", effective_autonomy: { level: 2, source: "default" },
    question_policy: null, effective_question_policy: "Ask", updated_by: null, updated_at: null,
  };
}

function initialTeam() {
  return {
    id: "team-1", tenant_id: "tenant-1", slug: "release", name: "Release", description: "",
    owners: [],
    scopes: [{ id: "s1", resource_kind: "tracker", provider_kind: "github", host: "github.com", external_id: "4401", display_name: "acme/widgets" }],
    members: [{ agent_id: "ag-1", agent_name: "builder", assigned_at: "2026-12-01T00:00:00Z" }],
    memory_scope_key: "team:team-1", default_autonomy_level: 2, default_question_policy: "",
    work_types: [workType("wt-1", "first-work", "First work"), workType("wt-2", "second-work", "Second work")],
    intake_rules: [], levels: LEVELS, always_ask: "Architecture",
    answer_surfaces: ["github", "console"], version: 1, policy_version: 1,
    created_at: "2026-12-01T00:00:00Z", updated_by: null, updated_at: null,
  };
}

async function stub(page: Page) {
  await stubConsoleSession(page);
  let team = initialTeam();
  await page.route(/\/api\/config(?:\?.*)?$/, (route) => route.fulfill(json(200, { org_name: "Acme", default_model: "test" })));
  await page.route(/\/api\/agents(?:\?.*)?$/, (route) => route.fulfill(json(200, [])));
  await page.route(/\/api\/deployments(?:\?.*)?$/, (route) => route.fulfill(json(200, [])));
  await page.route(/\/api\/signals\/catalog$/, (route) => route.fulfill(json(200, CATALOG)));
  await page.route(/\/api\/coworker-teams(?:\?.*)?$/, (route) => {
    const method = route.request().method();
    if (method === "GET") return route.fulfill(json(200, { items: [team] }));
    if (method === "PATCH") {
      const body = JSON.parse(route.request().postData() ?? "{}");
      team = { ...team, default_autonomy_level: body.default_autonomy_level ?? team.default_autonomy_level, version: team.version + 1 };
      return route.fulfill(json(200, team));
    }
    return route.fulfill(json(405, { detail: "method" }));
  });
  await page.route(/\/api\/coworker-teams\/team-1\/work-types\/wt-2$/, (route) => {
    if (route.request().method() !== "PUT") return route.fulfill(json(405, { detail: "method" }));
    const body = JSON.parse(route.request().postData() ?? "{}");
    team = {
      ...team,
      work_types: team.work_types.map((row) => row.id === "wt-2" ? { ...row, autonomy_override: body.autonomy_override, effective_autonomy: { level: body.autonomy_override === "inherit" ? 2 : body.autonomy_override, source: body.autonomy_override === "inherit" ? "default" : "override" } } : row),
      version: team.version + 1,
    };
    return route.fulfill(json(200, team));
  });
  await page.route(/\/api\/coworker-teams\/team-1$/, (route) => {
    if (route.request().method() !== "PATCH") return route.fulfill(json(405, { detail: "method" }));
    const body = JSON.parse(route.request().postData() ?? "{}");
    team = { ...team, default_autonomy_level: body.default_autonomy_level ?? team.default_autonomy_level, version: team.version + 1 };
    return route.fulfill(json(200, team));
  });
  await page.route(/\/api\/coworker-teams\/team-1\/provider-options\?.*$/, (route) => {
    const signal = new URL(route.request().url()).searchParams.get("signal_key");
    const resource = signal === "ci.scheduled_test_failure"
      ? { connection_name: "github", provider_kind: "github", provider_name: "GitHub", source_host: "github.com", binding_name: "repo-4401", resource_kind: "repository", resource_native_id: "4401", resource_path: "acme/widgets", display_name: "acme/widgets", team_scope: true, configured: true, observable: true, limitation: null }
      : { connection_name: "github", provider_kind: "github", provider_name: "GitHub", source_host: "github.com", binding_name: "repo-4401", resource_kind: "tracker", resource_native_id: "4401", resource_path: "acme/widgets", display_name: "acme/widgets", team_scope: true, configured: true, observable: true, limitation: null };
    return route.fulfill(json(200, {
      signal_key: signal, resources: [resource], label_picker_available: true,
      workflow_picker_available: true, independent_pickup: true, limitation: null,
    }));
  });
  await page.route(/\/api\/coworker-teams\/team-1\/provider-options\/labels.*$/, (route) =>
    route.fulfill(json(200, { labels: [{ name: "curie-factory" }, { name: "bug" }], observable: true, limitation: null })),
  );
  await page.route(/\/api\/coworker-teams\/team-1\/provider-options\/workflows.*$/, (route) =>
    route.fulfill(json(200, {
      workflows: [{ id: 4242, name: "Scheduled repair", path: ".github/workflows/repair.yml", state: "active", observable: true, limitation: null }],
      observable: true, limitation: null,
    })),
  );
  await page.route(/\/api\/coworker-teams\/team-1\/intake-rules\/preview$/, (route) =>
    route.fulfill(json(200, { outcome: "match", message: "The selected route matches.", matches: [] })),
  );
  await page.route(/\/api\/coworker-teams\/team-1\/intake-rules$/, (route) => {
    if (route.request().method() !== "POST") return route.fulfill(json(405, { detail: "method" }));
    const body = JSON.parse(route.request().postData() ?? "{}");
    const workTypeRow = team.work_types.find((row) => row.id === body.work_type_id) ?? team.work_types[0];
    const rule = {
      id: `rule-${team.version}`, team_id: team.id, team_name: team.name,
      work_type_id: body.work_type_id, work_type_slug: workTypeRow.slug, work_type_name: workTypeRow.name,
      agent_id: body.agent_id, agent_name: "builder", signal_key: body.signal_key,
      provider_kind: body.provider_kind, source_host: body.source_host, connection_name: body.connection_name,
      binding_name: body.binding_name, resource_kind: body.resource_kind,
      resource_native_id: body.resource_native_id, resource_display_name: body.resource_display_name,
      pickup_labels: body.pickup_labels ?? [], conditions: body.conditions ?? [], notes: body.notes ?? "",
      enabled: body.enabled ?? true,
      match_summary: `Start ${workTypeRow.name} when an authorized person applies any of ${(body.pickup_labels ?? []).join(", ")}.`,
      legacy_trigger_id: null, updated_by: null, updated_at: null,
    };
    team = { ...team, intake_rules: [rule], version: team.version + 1 };
    return route.fulfill(json(201, team));
  });
  await page.route(/\/api\/coworker-teams\/team-1\/intake-rules\/[^/]+$/, (route) => {
    if (route.request().method() !== "PUT") return route.fulfill(json(405, { detail: "method" }));
    const body = JSON.parse(route.request().postData() ?? "{}");
    const existing = team.intake_rules[0];
    const workTypeRow = team.work_types.find((row) => row.id === body.work_type_id) ?? team.work_types[0];
    team = {
      ...team,
      intake_rules: [{ ...existing, ...body, work_type_slug: workTypeRow.slug, work_type_name: workTypeRow.name }],
      version: team.version + 1,
    };
    return route.fulfill(json(200, team));
  });
}

test("no-intake warning links to the selected work type and clears only on an enabled rule save", async ({ page }) => {
  await stub(page);
  await page.goto("/?api=1");

  await page.getByRole("navigation").getByRole("button", { name: "Autonomy" }).click();
  await expect(page.getByTestId("team-autonomy-no-intake-second-work")).toHaveText(
    "No active intake rule. This work type won’t start automatically.",
  );
  await page.getByTestId("team-autonomy-intake-second-work").click();
  await expect(page.getByTestId("team-intake-rule-editor")).toBeVisible();
  await expect(page.getByTestId("rule-work-type")).toHaveValue("wt-2");
  await page.getByTestId("rule-cancel").click();

  // The Scheduled CI workflow action is a button, reachable by keyboard at the
  // empty state, ahead of unrelated intake options.
  const ciButton = page.getByTestId("team-work-add-ci-workflow");
  await expect(ciButton).toBeVisible();
  await ciButton.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByTestId("rule-signal")).toHaveValue("ci.scheduled_test_failure");
  await page.getByTestId("rule-cancel").click();

  // Save only a disabled intake rule: the warning stays.
  await page.getByTestId("team-work-add-rule").click();
  await expect(page.getByTestId("team-intake-rule-editor")).toBeVisible();
  await page.getByTestId("rule-work-type").selectOption("wt-2");
  await page.getByTestId("rule-pickup-label-curie-factory").click();
  await page.getByTestId("rule-pickup-label-bug").click();
  await page.getByTestId("rule-enabled").uncheck();
  await page.getByTestId("rule-save").click();
  await expect(page.getByTestId("team-intake-rule-editor")).toHaveCount(0);
  await page.getByRole("navigation").getByRole("button", { name: "Autonomy" }).click();
  await expect(page.getByTestId("team-autonomy-no-intake-second-work")).toBeVisible();

  // Save the selected work type's autonomy override while the warning is present: it stays.
  await page.getByRole("button", { name: "Second work →" }).click();
  await page.getByRole("button", { name: "Second work autonomy: Trusted" }).click();
  await page.getByRole("button", { name: "Save policy" }).click();
  await expect(page.getByTestId("team-autonomy-no-intake-second-work")).toBeVisible();

  // Follow the warning again, enable the rule, and save without touching autonomy.
  await page.getByTestId("team-autonomy-intake-second-work").click();
  await expect(page.getByTestId("team-intake-rule-editor")).toBeVisible();
  await page.getByTestId("rule-enabled").check();
  await page.getByTestId("rule-save").click();
  await expect(page.getByTestId("team-intake-rule-editor")).toHaveCount(0);
  await page.getByRole("navigation").getByRole("button", { name: "Autonomy" }).click();
  await expect(page.getByTestId("team-autonomy-no-intake-second-work")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Second work autonomy: Trusted" })).toHaveAttribute(
    "aria-pressed",
    "true",
  );
  await expect(page.getByRole("button", { name: "Team default autonomy: Guided" })).toHaveAttribute(
    "aria-pressed",
    "true",
  );

  // The link remains direct to the selected work type even after an enabled path exists.
  await page.getByTestId("team-autonomy-intake-second-work").click();
  await expect(page.getByTestId("team-intake-rule-editor")).toBeVisible();
  await expect(page.getByTestId("rule-work-type")).toHaveValue("wt-2");
  await page.getByTestId("rule-cancel").click();
});