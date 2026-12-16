import { test, expect, type Page } from "@playwright/test";
import { stubConsoleSession } from "./support/consoleSession";

// The Work view in the stackless suite: GET /agents, GET /work-items,
// GET /work-items/{id} and its usage are stubbed with real-shaped responses via
// route interception, so this runs headless with no backend. The view is opened
// the way a reload reopens a shared view: the history entry names it.

test.beforeEach(async ({ page }) => {
  await stubConsoleSession(page);
});

const AGENT = { id: "ag-1", name: "factory", channels: [{ kind: "github", address: "acme-corp/acme-bot" }], created_at: "2026-09-01T00:00:00Z" };

const HOUR = 3_600_000;
const iso = (msAgo: number) => new Date(Date.now() - msAgo).toISOString();
const json = (status: number, body: unknown) => ({ status, contentType: "application/json", body: JSON.stringify(body) });

function request(status: string, cause: string | null) {
  return {
    sequence: 1,
    status,
    created_at: iso(3 * HOUR),
    wait_deadline: null,
    started_at: status === "queued" ? null : iso(3 * HOUR),
    execution_deadline: null,
    terminal_at: cause ? iso(HOUR) : null,
    terminal_cause: cause,
    termination_observation: null,
    capacity_deferrals: 0,
    last_deferral_reason: null,
  };
}

function item(issue: number, state: string, extra: Record<string, unknown> = {}) {
  return {
    id: `wi-${issue}`,
    agent_id: AGENT.id,
    origin: "selected",
    origin_workflow_id: null,
    requester: "U0REQUEST1",
    waiting_on_people: false,
    tracker: {
      kind: "github",
      host: "github.com",
      scope_id: "4401",
      issue_id: String(issue),
      display_key: null,
      url: `https://github.com/acme-corp/acme-bot/issues/${issue}`,
    },
    repository: { code_host_kind: "github", host: "github.com", project_id: "4401", path: "acme-corp/acme-bot" },
    cancelled_at: null,
    created_at: iso(4 * HOUR),
    updated_at: iso(HOUR - issue * 1000),
    objective: "Implement the admitted work item",
    objective_truncated: false,
    state,
    actionable_cause: `cause for ${state}`,
    title: `Item ${issue} (${state})`,
    progress: null,
    pr: null,
    publication: null,
    correctness: { asserted: false, owner: "bundle" },
    ci: null,
    requests: [request("completed", "completed")],
    ...extra,
  };
}

const ITEMS = [
  item(201, "queued", { requests: [request("queued", null)] }),
  item(202, "running", { requests: [request("running", null)], origin: "ci_signal", origin_workflow_id: 7 }),
  item(203, "awaiting_approval", { requests: [request("running", null)] }),
  item(204, "completed_unpublished", { waiting_on_people: true, requests: [request("completed", "questions_asked")] }),
  item(205, "published", { pr: { number: 5001, url: "https://github.com/acme-corp/acme-bot/pull/5001", status: "open" } }),
  item(206, "failed", { requests: [request("failed", "deadline_halted")] }),
  item(207, "cancelled", { requests: [request("cancelled", "issue_cancelled")] }),
];

async function stubWork(page: Page) {
  await page.route(/\/api\/agents(\?.*)?$/, (route) => route.fulfill(json(200, [AGENT])));
  await page.route(/\/api\/work-items(\?.*)?$/, (route) => route.fulfill(json(200, { items: ITEMS, limit: 200, truncated: false })));
  await page.route(/\/api\/work-items\/[^/?]+\/usage(\?.*)?$/, (route) =>
    route.fulfill(json(200, { work_item_id: "wi-205", estimated_cost_usd: "2.50", cost_complete: true, models: [] })),
  );
  await page.route(/\/api\/work-items\/[^/?]+(\?.*)?$/, (route) => {
    const id = new URL(route.request().url()).pathname.split("/").pop();
    return route.fulfill(json(200, ITEMS.find((i) => i.id === id) ?? ITEMS[0]));
  });
}

async function openWork(page: Page) {
  await page.goto("/?api=1");
  await page.evaluate(() => window.history.replaceState({ nav: "work" }, ""));
  await page.reload();
}

test("the Work board shows four lanes with counts and cards", async ({ page }, testInfo) => {
  await stubWork(page);
  await openWork(page);

  await expect(page.getByTestId("work-board")).toBeVisible();
  await expect(page.getByRole("button", { name: /Detailed work activity|Approvals →/ })).toHaveCount(0);
  const lanes = page.getByTestId(/^work-lane-/);
  await expect(lanes).toHaveCount(4);
  await expect(lanes.nth(0)).toHaveAttribute("aria-label", "Queued");
  await expect(lanes.nth(1)).toHaveAttribute("aria-label", "Working");
  await expect(lanes.nth(2)).toHaveAttribute("aria-label", "Needs human input");
  await expect(lanes.nth(3)).toHaveAttribute("aria-label", "Completed");
  expect(await lanes.nth(3).evaluate((element) => element.getBoundingClientRect().width)).toBeGreaterThanOrEqual(190);
  await expect(page.getByTestId("work-count-queued")).toHaveText("1");
  await expect(page.getByTestId("work-count-working")).toHaveText("1");
  await expect(page.getByTestId("work-count-waiting-on-people")).toHaveText("1");
  await expect(page.getByTestId("work-count-completed")).toHaveText("4");

  const completed = page.getByTestId("work-lane-completed");
  await expect(completed.getByText("Pull request #5001 opened")).toBeVisible();
  await expect(completed.getByText("Failed", { exact: true })).toBeVisible();
  await expect(completed.getByText("Cancelled", { exact: true })).toBeVisible();
  await expect(page.getByTestId("work-types-card")).toHaveCount(0);

  const shot = testInfo.outputPath("work-board.png");
  await page.screenshot({ path: shot, fullPage: true });
  await testInfo.attach("work-board", { path: shot, contentType: "image/png" });
});

test("a card opens the read-only detail panel", async ({ page }, testInfo) => {
  await stubWork(page);
  await openWork(page);

  await page.getByRole("button", { name: /Open acme-corp\/acme-bot#205/ }).click();
  const detail = page.getByTestId("factory-detail");
  await expect(detail).toBeVisible();
  await expect(detail.getByRole("heading", { name: "Item 205 (published)" })).toBeVisible();
  await expect(detail.getByText("Outcome", { exact: true })).toBeVisible();
  await expect(detail.getByText("Cost", { exact: true })).toBeVisible();
  await expect(detail.getByText("Requests", { exact: true })).toBeVisible();
  await expect(detail.getByRole("button")).toHaveCount(0);

  const shot = testInfo.outputPath("work-detail.png");
  await page.screenshot({ path: shot, fullPage: true });
  await testInfo.attach("work-detail", { path: shot, contentType: "image/png" });
});
