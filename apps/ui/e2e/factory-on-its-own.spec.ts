import { openDetailedWork } from "./support/consoleNavigation";
import { test, expect, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// Factory > On its own (#6202) in the stackless suite: the agent list, work items,
// factory autonomy and schedules routes are stubbed with real-shaped responses.

test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
});

const AGENT = { id: "ag-1", name: "factory", channels: [{ kind: "github", address: "acme/widgets" }], created_at: "2026-09-01T00:00:00Z" };

function json(status: number, body: unknown) {
  return { status, contentType: "application/json", body: JSON.stringify(body) };
}

const REPO = { kind: "github", host: "github.com", project_id: "101", path: "acme/widgets" };

const POLICY = {
  version: 1,
  always_ask: "",
  default: { level: 1 },
  levels: [
    { level: 1, name: "Supervised", description: "" },
    { level: 2, name: "Guided", description: "" },
  ],
  workflows: [
    { repository: REPO, workflow_id: 7, override: 2, effective: { level: 2, source: "override" } },
    { repository: REPO, workflow_id: 8, override: "inherit", effective: { level: 1, source: "default" } },
  ],
};

const CI_ITEM = {
  id: "wi-ci",
  agent_id: AGENT.id,
  state: "running",
  origin: "ci_signal",
  origin_workflow_id: 7,
  requester: null,
  title: "Fix the nightly build",
  tracker: { kind: "github", host: "github.com", scope_id: "101", issue_id: "102", display_key: null, url: "https://github.com/acme/widgets/issues/102" },
  repository: { code_host_kind: "github", host: "github.com", project_id: "101", path: "acme/widgets" },
  created_at: "2026-12-01T00:00:00Z",
  updated_at: "2026-12-01T01:00:00Z",
  cancelled_at: null,
  objective: "Fix it",
  objective_truncated: false,
  actionable_cause: "In progress",
  progress: null,
  pr: null,
  publication: null,
  correctness: { asserted: false, owner: "bundle" },
  ci: null,
  requests: [],
};

function hooks(paused: { nightly: boolean }) {
  return {
    schedules: [
      {
        agent: "factory",
        agent_id: AGENT.id,
        bundle_error: null,
        hooks: [
          {
            name: "nightly",
            schedule: "0 3 * * *",
            zone: "UTC",
            trigger: "cron",
            paused: paused.nightly,
            last_fire_at: "2026-12-01T03:00:00Z",
            last_outcome: "skipped",
            last_reason: "budget_exhausted",
            last_manual_fire_at: null,
            last_manual_outcome: null,
            last_manual_reason: null,
          },
          {
            name: "weekly",
            schedule: "0 4 * * 1",
            zone: "UTC",
            trigger: "cron",
            paused: false,
            last_fire_at: null,
            last_outcome: null,
            last_manual_fire_at: null,
            last_manual_outcome: null,
            last_manual_reason: null,
          },
        ],
      },
    ],
  };
}

type Control = { posts: string[]; refuse: boolean; paused: { nightly: boolean } };

async function stub(page: Page, opts: { policy?: object | null } = {}): Promise<Control> {
  const control: Control = { posts: [], refuse: false, paused: { nightly: false } };
  const policy = opts.policy === undefined ? POLICY : opts.policy;
  await page.route(/\/api\/agents(\?.*)?$/, (route) => route.fulfill(json(200, [AGENT])));
  await page.route(/\/api\/work-items(\?.*)?$/, (route) =>
    route.fulfill(json(200, { items: [CI_ITEM], limit: 200, truncated: false })),
  );
  await page.route(/\/api\/work-items\/wi-ci(\?.*)?$/, (route) => route.fulfill(json(200, CI_ITEM)));
  await page.route(/\/api\/work-items\/wi-ci\/usage(\?.*)?$/, (route) => route.fulfill(json(404, { code: "not_found" })));
  await page.route(/\/api\/agents\/ag-1\/factory-autonomy(\?.*)?$/, (route) =>
    route.fulfill(policy ? json(200, policy) : json(404, { detail: { code: "factory_not_found", message: "no factory" } })),
  );
  await page.route(/\/api\/schedules(\?.*)?$/, (route) => route.fulfill(json(200, hooks(control.paused))));
  await page.route(/\/api\/schedules\/ag-1\/nightly\/(pause|resume)$/, (route) => {
    const url = route.request().url();
    control.posts.push(url.slice(url.indexOf("/api/") + 4));
    if (control.refuse) return route.fulfill(json(409, { detail: "hook is busy" }));
    control.paused.nightly = url.endsWith("/pause");
    return route.fulfill(json(200, { agent: "factory", name: "nightly", paused: control.paused.nightly }));
  });
  return control;
}

async function openTab(page: Page) {
  await page.goto("/?api=1");
  await openDetailedWork(page);
  await page.getByRole("button", { name: "On its own", exact: true }).last().click();
}

test("lists enrolled workflows with their CI-found items and nothing open", async ({ page }) => {
  await stub(page);
  await openTab(page);
  const rows = page.getByTestId("on-its-own-workflow");
  await expect(rows).toHaveCount(2);
  await expect(rows.nth(0)).toContainText("Guided");
  await expect(rows.nth(0)).toContainText(["acme/widgets", 102].join("#"));
  await expect(rows.nth(1)).toContainText("nothing open");
  await rows.nth(0).getByTestId("on-its-own-item").click();
  await expect(page.getByText("Fix the nightly build").first()).toBeVisible();
});

test("shows the empty state when no workflow is watched", async ({ page }) => {
  await stub(page, { policy: null });
  await openTab(page);
  await expect(page.getByText("No CI workflows are watched yet. Enroll one under Autonomy.")).toBeVisible();
});

test("lists routines and pauses then resumes through the routes", async ({ page }) => {
  const control = await stub(page);
  await openTab(page);
  const rows = page.getByTestId("on-its-own-routine");
  await expect(rows.nth(0)).toContainText("skipped · budget exhausted");
  await expect(rows.nth(1)).toContainText("never");

  await page.getByTestId("on-its-own-toggle-nightly").click();
  await expect(page.getByTestId("on-its-own-toggle-nightly")).toHaveText("Resume");
  await page.getByTestId("on-its-own-toggle-nightly").click();
  await expect(page.getByTestId("on-its-own-toggle-nightly")).toHaveText("Pause");
  expect(control.posts).toEqual(["/schedules/ag-1/nightly/pause", "/schedules/ag-1/nightly/resume"]);
});

test("a refused pause rolls the button back and says why", async ({ page }) => {
  const control = await stub(page);
  control.refuse = true;
  await openTab(page);
  await page.getByTestId("on-its-own-toggle-nightly").click();
  await expect(page.getByTestId("on-its-own-routine-error")).toContainText("hook is busy");
  await expect(page.getByTestId("on-its-own-toggle-nightly")).toHaveText("Pause");
});

test("at 390px the tables scroll inside their own box and the page does not", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 900 });
  await stub(page);
  await openTab(page);
  await expect(page.getByTestId("on-its-own-routines-table")).toBeVisible();
  const page_ = await page.evaluate(() => ({
    sw: document.documentElement.scrollWidth,
    cw: document.documentElement.clientWidth,
  }));
  expect(page_.sw).toBeLessThanOrEqual(page_.cw);
  for (const id of ["on-its-own-watching-table", "on-its-own-routines-table"]) {
    const box = await page.getByTestId(id).evaluate((el) => ({ sw: el.scrollWidth, cw: el.clientWidth }));
    expect(box.sw, id).toBeGreaterThan(box.cw);
  }
});
