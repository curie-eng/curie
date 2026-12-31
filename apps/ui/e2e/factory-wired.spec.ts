import { openDetailedWork } from "./support/consoleNavigation";
import { test, expect, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// Wired Factory view (#4102) in the stackless suite: GET /work-items,
// GET /work-items/{id} and GET /work-items/{id}/usage are stubbed with
// real-shaped responses (including title and progress) via route
// interception, so these run headless with no backend.

// The console sits behind the login gate (#1047): sign this spec in.
test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
});

const AGENT = { id: "ag-1", name: "factory", channels: [{ kind: "github", address: "acme/payments" }], created_at: "2026-09-01T00:00:00Z" };

const HOUR = 3_600_000;

function iso(msAgo: number): string {
  return new Date(Date.now() - msAgo).toISOString();
}

function json(status: number, body: unknown) {
  return { status, contentType: "application/json", body: JSON.stringify(body) };
}

type Stage = { id: string; label: string; state: "done" | "current" | "redo" | "blocked" | "pending"; round_label: string | null };

function stages(states: Stage["state"][], rounds: Record<number, string> = {}): Stage[] {
  const labels = ["Plan", "Implement", "Review", "Verify", "Publish"];
  return labels.map((label, i) => ({ id: label.toLowerCase(), label, state: states[i], round_label: rounds[i] ?? null }));
}

function request(status: string, sequence = 1) {
  return {
    sequence,
    status,
    created_at: iso(3 * HOUR),
    wait_deadline: null,
    started_at: status === "queued" ? null : iso(3 * HOUR),
    execution_deadline: null,
    terminal_at: status === "completed" || status === "failed" ? iso(HOUR) : null,
    terminal_cause: status === "completed" || status === "failed" ? status : null,
    termination_observation: null,
    capacity_deferrals: 0,
    last_deferral_reason: null,
  };
}

function item({ repo = "acme/payments", issue, ...overrides }: Record<string, unknown> & { repo?: string; issue: number }) {
  return {
    agent_id: AGENT.id,
    tracker: {
      kind: "github",
      host: "github.com",
      scope_id: "4401",
      issue_id: String(issue),
      display_key: null,
      url: `https://github.com/${repo}/issues/${issue}`,
    },
    repository: { code_host_kind: "github", host: "github.com", project_id: "4401", path: repo },
    cancelled_at: null,
    created_at: iso(4 * HOUR),
    updated_at: iso(HOUR),
    objective: "Implement the admitted work item",
    objective_truncated: false,
    requester: "U0REQUEST1",
    origin: "unknown",
    origin_workflow_id: null,
    actionable_cause: "In progress",
    title: null,
    progress: null,
    pr: null,
    publication: null,
    correctness: { asserted: false, owner: "bundle" },
    ci: null,
    requests: [request("running")],
    ...overrides,
  };
}

const RUNNING = item({
  id: "wi-398",
  origin: "ci_signal",
  origin_workflow_id: 7,
  issue: 398,
  state: "running",
  title: "Retry webhook delivery with exponential backoff",
  progress: {
    current: "implement",
    note: "Reviewer asked for jitter on the backoff; adding it now.",
    stages: stages(["done", "current", "redo", "pending", "pending"], { 1: "round 2 of 3" }),
  },
  pr: { number: 412, url: "https://github.com/acme/payments/pull/412", status: "open" },
  ci: { state: "pending", reason: null, observed_at: iso(HOUR / 4), head_sha: "1123456789abcdef0123456789abcdef01234567" },
});

const ITEMS = [
  item({
    id: "wi-401",
    repo: "acme/ledger",
    issue: 401,
    state: "queued",
    title: "Add idempotency keys to ledger writes",
    origin: "selected",
    requests: [request("queued")],
  }),
  item({
    id: "wi-402",
    repo: "acme/web",
    issue: 402,
    state: "waiting",
    title: "Paginate the invoices table",
    actionable_cause: "Waiting for runner capacity",
    requests: [request("queued")],
  }),
  RUNNING,
  item({
    id: "wi-405",
    repo: "acme/web",
    issue: 405,
    state: "publishing",
    title: "Dark mode for the settings page",
    progress: { current: "publish", note: null, stages: stages(["done", "done", "done", "done", "current"]) },
  }),
  item({
    id: "wi-387",
    issue: 387,
    state: "failed",
    title: "Migrate refunds to the v2 processor API",
    actionable_cause: "Run failed: tests could not reach the sandbox database",
    progress: { current: "verify", note: "Integration tests timed out.", stages: stages(["done", "done", "done", "blocked", "pending"]) },
    requests: [request("failed")],
  }),
  item({
    id: "wi-390",
    repo: "acme/ledger",
    issue: 390,
    state: "awaiting_approval",
    title: "Rotate the ledger signing key",
    actionable_cause: "Publication awaits approval",
    publication: { status: "pending", revision_number: 1, approval_status: "pending" },
    decision: { url: "https://github.com/acme/ledger/issues/390#issuecomment-5150" },
    requests: [request("completed")],
  }),
  item({
    id: "wi-391",
    repo: "acme/ledger",
    issue: 391,
    state: "awaiting_approval",
    title: "Rotate the web signing key",
    actionable_cause: "Publication awaits approval",
    requests: [request("completed")],
  }),
  ...[371, 368, 362].map((n, i) =>
    item({
      id: `wi-${n}`,
      repo: i === 1 ? "acme/web" : "acme/payments",
      issue: n,
      state: "published",
      title: ["Cache exchange rates for 60 seconds", "Fix focus trap in the checkout modal", "Log webhook signature failures"][i],
      actionable_cause: "PR opened",
      updated_at: iso((i + 1) * 5 * HOUR),
      pr: { number: 380 + i, url: `https://github.com/acme/${i === 1 ? "web" : "payments"}/pull/${380 + i}`, status: "merged" },
      publication: { status: "succeeded", revision_number: 1, approval_status: "approved" },
      requests: [request("completed")],
    }),
  ),
  item({
    id: "wi-410",
    issue: 410,
    state: "cancellation_requested",
    title: "Drop the legacy export job",
    actionable_cause: "Cancellation requested",
  }),
  item({
    id: "wi-411",
    issue: 411,
    state: "expired",
    title: "Backfill invoice currencies",
    actionable_cause: "Expired before a runner picked it up",
  }),
  item({
    id: "wi-412",
    issue: 412,
    state: "completed_unpublished",
    title: "Tidy the audit log columns",
    actionable_cause: "Finished with no change to publish",
  }),
  item({ id: "wi-355", issue: 355, state: "cancelled", cancelled_at: iso(20 * HOUR), requests: [request("completed")] }),
];

function usageFor(id: string) {
  return {
    work_item_id: id,
    total_tokens: 1_284_000,
    estimated_cost_usd: "3.42",
    cost_complete: true,
    requests_without_usage: 0,
    roles: {
      implementer: { tokens: 1_100_000, estimated_cost_usd: "2.91", cost_complete: true },
      reviewer: { tokens: 184_000, estimated_cost_usd: "0.51", cost_complete: true },
    },
    models: [
      {
        model: "claude-opus-4-1",
        role: "implementer",
        input_tokens: 900_000,
        cached_input_tokens: 120_000,
        cache_write_tokens: 30_000,
        output_tokens: 50_000,
        estimated_cost_usd: "2.91",
      },
      {
        model: "gpt-5-codex",
        role: "reviewer",
        input_tokens: 170_000,
        cached_input_tokens: 0,
        cache_write_tokens: 0,
        output_tokens: 14_000,
        estimated_cost_usd: "0.51",
      },
    ],
    requests: [{ request_id: "8c1f0000-0000-4000-8000-000000000001", tokens: 1_284_000, estimated_cost_usd: "3.42" }],
    price_sources: [{ source: "litellm", as_of: "2026-10-01T00:00:00Z" }],
    pr_number: 412,
    pr_url: "https://github.com/acme/payments/pull/412",
  };
}

type Hits = { list: number; detail: number; usage: number };

// Precise regexes so the list route does not swallow /{id} or /{id}/usage,
// and the detail route does not swallow /usage.
const LIST = /\/api\/work-items(\?.*)?$/;
const DETAIL = /\/api\/work-items\/([^/?]+)(\?.*)?$/;
const USAGE = /\/api\/work-items\/([^/?]+)\/usage(\?.*)?$/;

async function stubFactory(page: Page, items: object[] = ITEMS): Promise<Hits> {
  const hits: Hits = { list: 0, detail: 0, usage: 0 };
  const byId = new Map(items.map((i) => [(i as { id: string }).id, i]));
  await page.route(/\/api\/agents(\?.*)?$/, (route) => route.fulfill(json(200, [AGENT])));
  await page.route(LIST, (route) => {
    hits.list += 1;
    return route.fulfill(json(200, { items, limit: 200, truncated: false }));
  });
  await page.route(DETAIL, (route) => {
    hits.detail += 1;
    const id = decodeURIComponent(DETAIL.exec(route.request().url())![1]);
    const found = byId.get(id);
    return route.fulfill(found ? json(200, found) : json(404, { code: "not_found" }));
  });
  await page.route(USAGE, (route) => {
    hits.usage += 1;
    const id = decodeURIComponent(USAGE.exec(route.request().url())![1]);
    return route.fulfill(byId.has(id) ? json(200, usageFor(id)) : json(404, { code: "not_found" }));
  });
  return hits;
}

async function openFactory(page: Page) {
  await page.goto("/?api=1");
  await openDetailedWork(page);
  await expect(page.getByRole("heading", { name: "Coworker", exact: true })).toBeVisible();
  // The tab row renders once the default agent has settled; wait for it before
  // clicking a tab so the sidebar's same-named page button is never selected.
  await expect(tab(page, "Overview")).toBeVisible();
}

function cardFor(page: Page, repo: string, issue: number) {
  return page.getByTestId("factory-card").filter({ hasText: `${repo}#${issue}` });
}

test("an install with no work items shows the Coworker empty state", async ({ page }) => {
  await stubFactory(page, []);
  await openFactory(page);
  await expect(page.getByText("No coworker work items yet")).toBeVisible();
});

const TABS = ["Overview", "On its own", "Autonomy", "Work items", "Agent"];

// The sidebar also has an Overview button; the tab row comes after it.
function tab(page: Page, name: string) {
  return page.getByRole("button", { name, exact: true }).last();
}

test("cards land in all four lanes", async ({ page }) => {
  await stubFactory(page);
  await openFactory(page);

  await expect(page.getByTestId("factory-lane-queued").getByTestId("factory-card")).toHaveCount(2);
  await expect(page.getByTestId("factory-lane-running").getByTestId("factory-card")).toHaveCount(3);
  await expect(page.getByTestId("factory-lane-needs-you").getByTestId("factory-card")).toHaveCount(5);
  await expect(page.getByTestId("factory-lane-shipped").getByTestId("factory-card")).toHaveCount(3);
  await expect(page.getByTestId("factory-cancelled")).toHaveText(/1 canceled/);

  await expect(page.getByTestId("factory-kpi-in-flight")).toContainText("5");
  await expect(page.getByTestId("factory-kpi-needs-you")).toContainText("5");
  await expect(page.getByTestId("factory-kpi-shipped")).toContainText("3");

  const needsYou = page.getByTestId("factory-lane-needs-you");
  await expect(needsYou).toContainText("Publication awaits approval");
  await expect(needsYou).toContainText("Run failed: tests could not reach the sandbox database");
  await expect(needsYou).toContainText("Expired before a runner picked it up");
  await expect(needsYou).toContainText("Finished with no change to publish");
  await expect(cardFor(page, "acme/payments", 398).getByTestId("factory-card-track")).toBeVisible();

  // Each item sits in its own lane only.
  await expect(page.getByTestId("factory-lane-shipped")).not.toContainText("Retry webhook delivery");
  await expect(page.getByTestId("factory-lane-running")).not.toContainText("Cache exchange rates");
  await expect(needsYou).not.toContainText("Dark mode for the settings page");

  const shipped = page.getByTestId("factory-lane-shipped");
  for (const [title, pr] of [
    ["Cache exchange rates for 60 seconds", "PR #380"],
    ["Fix focus trap in the checkout modal", "PR #381"],
    ["Log webhook signature failures", "PR #382"],
  ]) {
    const card = shipped.getByTestId("factory-card").filter({ hasText: title });
    await expect(card, title).toHaveCount(1);
    await expect(card.getByRole("link", { name: pr })).toBeVisible();
  }
});

test("cards carry origin chips and a waiting card links to the ask", async ({ page }) => {
  await stubFactory(page);
  await openFactory(page);

  // Origin chips: CI, labeled with the requester, and none for unknown.
  await expect(cardFor(page, "acme/payments", 398)).toContainText("CI");
  await expect(cardFor(page, "acme/ledger", 401)).toContainText("labeled · U0REQUEST1");
  await expect(cardFor(page, "acme/ledger", 390)).not.toContainText("labeled");

  // The ask's own link when the detail has one, else the issue.
  await expect(cardFor(page, "acme/ledger", 390).getByRole("link", { name: "open the ask on GitHub" })).toHaveAttribute(
    "href",
    "https://github.com/acme/ledger/issues/390#issuecomment-5150",
  );
  await expect(cardFor(page, "acme/ledger", 391).getByRole("link", { name: "open the issue" })).toHaveAttribute(
    "href",
    "https://github.com/acme/ledger/issues/391",
  );
  await expect(cardFor(page, "acme/payments", 387).getByRole("link", { name: /open the (ask|issue)/ })).toHaveCount(0);
});

test("Overview omits the cancelled line when nothing is cancelled", async ({ page }) => {
  await stubFactory(page, [RUNNING]);
  await openFactory(page);
  await expect(page.getByTestId("factory-lane-running").getByTestId("factory-card")).toHaveCount(1);
  await expect(page.getByTestId("factory-cancelled")).toHaveCount(0);
  await expect(page.getByText("Select a card to see its stages, outcome, and cost.")).toBeVisible();
});

test("the sidebar has no Work items entry and its nav id opens that tab", async ({ page }) => {
  await stubFactory(page);
  await page.goto("/?api=1");
  await expect(page.getByRole("navigation").getByText("Work items", { exact: true })).toHaveCount(0);
  await openDetailedWork(page);
  for (const name of TABS) await expect(tab(page, name)).toBeVisible();
  await tab(page, "Work items").click();
  await expect(page.getByTestId("work-item-row").first()).toBeVisible();
});

async function stubAutonomy(page: Page): Promise<() => unknown> {
  const levels = [
    { level: 0, name: "Off", description: "off" },
    { level: 1, name: "Supervised", description: "sup" },
    { level: 2, name: "Guided", description: "guided" },
  ];
  const policy = (version: number, level: number) => ({
    version,
    default: { level, updated_by: null, updated_at: null },
    workflows: [],
    levels,
    always_ask: "Architectural and unknown scope always ask.",
  });
  let sent: unknown = null;
  await page.route(/\/api\/agents\/ag-1\/factory-autonomy(\/default)?(\?.*)?$/, (route) => {
    if (route.request().method() === "PUT") {
      sent = route.request().postDataJSON();
      return route.fulfill(json(200, policy(2, 1)));
    }
    return route.fulfill(json(200, policy(1, 2)));
  });
  return () => sent;
}

test("the Autonomy tab saves a default through the existing route", async ({ page }) => {
  await stubFactory(page);
  const sentOf = await stubAutonomy(page);
  await openFactory(page);
  await tab(page, "Autonomy").click();
  await page.getByTestId("factory-autonomy-default-select").selectOption("1");
  await page.getByTestId("factory-autonomy-default-save").click();
  await expect.poll(sentOf).toEqual({ level: 1, expected_version: 1 });
  await expect(page.getByRole("button", { name: "Learned rules" })).toBeVisible();
});

for (const width of [390, 1280]) {
  test(`no sideways scroll and every tab visible at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 900 });
    await stubFactory(page);
    await openFactory(page);
    for (const name of TABS) {
      const btn = tab(page, name);
      await expect(btn).toBeInViewport();
      await expect(btn).toHaveText(name);
    }
    await stubAutonomy(page);
    await page.route(/\/api\/schedules(\?.*)?$/, (route) =>
      route.fulfill(json(200, { schedules: [{ agent: AGENT.name, agent_id: AGENT.id, bundle_error: null, hooks: [] }] })),
    );
    await page.route("**/api/agents/ag-1/versions", (r) =>
      r.fulfill(json(200, [{ id: "v1", agent_id: "ag-1", version_label: "v1", bundle_ref: "r", bundle_sha256: "s", commit_sha: null, created_by: "ui", created_at: iso(5 * HOUR) }])),
    );
    await page.route("**/api/deployments*", (r) =>
      r.fulfill(json(200, [{ id: "d1", agent_id: "ag-1", version_id: "v1", environment: "prod", commit_sha: null, status: "active", deployed_at: iso(4 * HOUR), workspace_enabled: false }])),
    );
    await page.route("**/api/agents/ag-1/versions/v1/files*", (r) =>
      r.fulfill(json(200, { files: [{ path: "agents/planner.md", content: "---\nname: planner\ndescription: Plans\n---\nbody\n" }] })),
    );
    // Each tab's real content must be on screen before its width is measured.
    const rendered: Record<string, () => Promise<void>> = {
      Overview: async () => {
        for (const id of ["queued", "running", "needs-you", "shipped"]) {
          await expect(page.getByTestId(`factory-lane-${id}`)).toBeVisible();
        }
        await expect(page.getByTestId("factory-kpi-in-flight")).toBeVisible();
      },
      "On its own": () => expect(page.getByTestId("on-its-own-routines")).toBeVisible(),
      Autonomy: () => expect(page.getByTestId("factory-autonomy-panel")).toBeVisible(),
      Agent: () => expect(page.getByTestId("factory-agent-text")).toBeVisible(),
      "Work items": async () => {
        await expect(page.getByTestId("work-item-row").first()).toBeVisible();
        await expect(page.getByTestId("work-item-row")).toHaveCount(ITEMS.length);
      },
    };
    for (const name of TABS) {
      await tab(page, name).click();
      await rendered[name]();
      const wide = await page.evaluate(() => document.documentElement.scrollWidth <= document.documentElement.clientWidth);
      expect(wide, `${name} at ${width}`).toBe(true);
    }
  });
}

test("clicking a card opens the detail panel with stages, note and cost", async ({ page }) => {
  const hits = await stubFactory(page);
  await openFactory(page);

  await cardFor(page, "acme/payments", 398).click();
  const detail = page.getByTestId("factory-detail");
  await expect(detail).toBeVisible();
  await expect(detail).toContainText("Retry webhook delivery with exponential backoff");

  const stagesInPanel = detail.getByTestId("factory-stage-track").getByTestId("factory-stage");
  await expect(stagesInPanel).toHaveCount(5);
  await expect(stagesInPanel.nth(1)).toHaveAttribute("data-state", "current");
  await expect(stagesInPanel.nth(1)).toContainText("Implement");
  await expect(stagesInPanel.nth(1)).toContainText("round 2 of 3");
  await expect(detail).toContainText("Reviewer asked for jitter on the backoff; adding it now.");
  await expect(detail).toContainText(/owned by the bundle/i);

  const cost = detail.getByTestId("factory-cost");
  await expect(cost).toContainText("$3.42");
  await expect(cost.getByTestId("factory-cost-model")).toHaveCount(2);
  await expect(cost.getByTestId("factory-cost-model").first()).toContainText("claude-opus-4-1");
  await expect(cost).not.toContainText(/estimate incomplete/i);
  await expect(detail.getByTestId("factory-requests")).toBeVisible();
  await expect(detail.getByRole("button")).toHaveCount(0);

  expect(hits.detail).toBeGreaterThan(0);
  expect(hits.usage).toBeGreaterThan(0);
});

test("the list, open detail and usage refetch every 15 seconds", async ({ page }) => {
  await page.clock.install();
  const hits = await stubFactory(page);
  await openFactory(page);

  await cardFor(page, "acme/payments", 398).click();
  await expect(page.getByTestId("factory-detail").getByTestId("factory-cost")).toContainText("$3.42");
  await expect.poll(() => hits.usage).toBeGreaterThan(0);

  const before = { ...hits };
  await page.clock.fastForward(15_000);

  await expect.poll(() => hits.list).toBeGreaterThan(before.list);
  await expect.poll(() => hits.detail).toBeGreaterThan(before.detail);
  await expect.poll(() => hits.usage).toBeGreaterThan(before.usage);
});

test("a detail 404 says the item no longer exists", async ({ page }) => {
  await stubFactory(page);
  await page.route(DETAIL, (route) => route.fulfill(json(404, { code: "not_found" })));
  await page.route(USAGE, (route) => route.fulfill(json(404, { code: "not_found" })));
  await openFactory(page);

  await cardFor(page, "acme/payments", 398).click();
  await expect(page.getByText("This work item no longer exists.")).toBeVisible();
});


test("design review screenshot", async ({ page }) => {
  test.skip(process.env.FACTORY_IMPL_SCREENSHOT !== "1", "set FACTORY_IMPL_SCREENSHOT=1 to write design-review/factory-impl.png");
  await page.setViewportSize({ width: 1600, height: 1000 });
  await stubFactory(page);
  await openFactory(page);

  for (const id of ["queued", "running", "needs-you", "shipped"]) {
    await expect(page.getByTestId(`factory-lane-${id}`).getByTestId("factory-card").first()).toBeVisible();
  }
  await cardFor(page, "acme/payments", 398).click();
  await expect(page.getByTestId("factory-detail").getByTestId("factory-cost")).toContainText("$3.42");

  // Relative to apps/ui, the Playwright cwd (`pnpm e2e` runs there).
  await page.screenshot({ path: "design-review/factory-impl.png" });
});
