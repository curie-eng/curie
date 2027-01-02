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

const COST_SUMMARY = {
  days: 30,
  tickets: 30,
  pull_requests: 16,
  merged_pull_requests: 10,
  total_estimated_cost_usd: "92.00",
  average_per_merged_pull_request_usd: "9.20",
  incomplete_cost_tickets: 0,
};

async function stubWork(
  page: Page,
  items: Array<Record<string, unknown>> = ITEMS,
  options: { detailDelay?: number; detailStatus?: number } = {},
) {
  await page.route(/\/api\/agents(\?.*)?$/, (route) => route.fulfill(json(200, [AGENT])));
  await page.route(/\/api\/work-items(\?.*)?$/, (route) => route.fulfill(json(200, { items, limit: 200, truncated: false })));
  await page.route(/\/api\/work-items\/cost-summary(\?.*)?$/, (route) => {
    const params = new URL(route.request().url()).searchParams;
    if ([...params.keys()].join(",") !== "days" || params.get("days") !== "30") {
      return route.fulfill(json(400, { detail: "unexpected cost summary query" }));
    }
    return route.fulfill(json(200, COST_SUMMARY));
  });
  await page.route(/\/api\/work-items\/[^/?]+\/usage(\?.*)?$/, (route) =>
    route.fulfill(json(200, { work_item_id: "wi-205", estimated_cost_usd: "2.50", cost_complete: true, models: [] })),
  );
  await page.route(/\/api\/work-items\/(?!cost-summary(?:\?|$))[^/?]+(\?.*)?$/, async (route) => {
    if (options.detailDelay) await new Promise((resolve) => setTimeout(resolve, options.detailDelay));
    if (options.detailStatus) return route.fulfill(json(options.detailStatus, { detail: "failed" }));
    const id = new URL(route.request().url()).pathname.split("/").pop();
    return route.fulfill(json(200, items.find((i) => i.id === id) ?? items[0]));
  });
}
const MANY_ITEMS = Array.from({ length: 28 }, (_, i) => item(300 + i, "queued", { requests: [request("queued", null)] }));
const LAST_ITEM_TITLE = "Item 300 (queued)";

function tallItem() {
  const requests = Array.from({ length: 60 }, (_, i) => ({ ...request("completed", "completed"), sequence: i + 1 }));
  return item(350, "published", { requests });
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
  await expect(page.getByTestId("work-count-queued")).toHaveText("1");
  await expect(page.getByTestId("work-count-working")).toHaveText("1");
  await expect(page.getByTestId("work-count-waiting-on-people")).toHaveText("2");
  await expect(page.getByTestId("work-count-completed")).toHaveText("3");

  const completed = page.getByTestId("work-lane-completed");
  await expect(completed.getByRole("link", { name: "PR #5001" })).toBeVisible();
  await expect(completed.getByText("Failed", { exact: true })).toHaveCount(1);
  await expect(completed.getByText("Canceled", { exact: true })).toBeVisible();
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

test("a pending approval leads to the Approvals page", async ({ page }) => {
  await stubWork(page);
  await openWork(page);

  const card = page.getByTestId("work-lane-waiting-on-people").getByTestId("work-card").filter({ hasText: "Item 203" });
  await expect(card).toContainText("Needs approval");
  await expect(card).toContainText("This work is paused until someone approves it.");
  await card.getByRole("button", { name: "Open Approvals" }).click();
  await expect(page.getByRole("heading", { name: "Approvals", exact: true })).toBeVisible();
});

test("a failed item's detail shows the API cause", async ({ page }) => {
  await stubWork(page);
  await openWork(page);

  await page.getByRole("button", { name: /Open acme-corp\/acme-bot#206/ }).click();
  const detail = page.getByTestId("factory-detail");
  await expect(detail.getByText("cause for failed", { exact: true })).toBeVisible();
});

test("clicking the last card at 1493px keeps the detail heading in view", async ({ page }) => {
  await page.setViewportSize({ width: 1493, height: 900 });
  await stubWork(page, MANY_ITEMS);
  await openWork(page);

  const last = page.getByTestId("work-card").last();
  await last.scrollIntoViewIfNeeded();
  await expect(last).toBeInViewport();
  const scrollBeforeClick = await page.evaluate(() => window.scrollY);
  await last.click();

  const heading = page.getByTestId("factory-detail").getByRole("heading", { name: LAST_ITEM_TITLE });
  await expect(heading).toBeInViewport();
  const box = await heading.boundingBox();
  expect(box).not.toBeNull();
  expect(box!.y).toBeGreaterThanOrEqual(48);
  expect(box!.y + box!.height).toBeLessThanOrEqual(900);
  expect(await page.evaluate(() => window.scrollY)).toBe(scrollBeforeClick);
});

test("clicking the last card at 390px brings the detail into view without sideways scroll", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await stubWork(page, MANY_ITEMS);
  await openWork(page);

  const last = page.getByTestId("work-card").last();
  await last.scrollIntoViewIfNeeded();
  await expect(last).toBeInViewport();
  await last.click();

  await expect(page.getByTestId("factory-detail").getByRole("heading", { name: LAST_ITEM_TITLE })).toBeInViewport();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
});

test("pressing Enter on the last card at 390px brings the detail into view without sideways scroll", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await stubWork(page, MANY_ITEMS);
  await openWork(page);

  const last = page.getByTestId("work-card").last();
  await last.scrollIntoViewIfNeeded();
  await last.focus();
  await last.press("Enter");

  await expect(page.getByTestId("factory-detail").getByRole("heading", { name: LAST_ITEM_TITLE })).toBeInViewport();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
});

test("a detail taller than the viewport can be scrolled to its end", async ({ page }) => {
  await page.setViewportSize({ width: 1493, height: 600 });
  await stubWork(page, [tallItem()]);
  await openWork(page);

  await page.getByTestId("work-card").first().click();
  await expect(page.getByTestId("factory-detail").getByRole("heading", { name: "Item 350 (published)" })).toBeVisible();

  const panel = page.getByTestId("factory-detail").locator("..");
  const panelBox = await panel.boundingBox();
  expect(panelBox).not.toBeNull();
  expect(panelBox!.height).toBeLessThanOrEqual(600);

  const lastRequest = page.getByTestId("factory-requests").getByText("#60", { exact: true });
  await lastRequest.scrollIntoViewIfNeeded();
  await expect(lastRequest).toBeInViewport();
});

test("clearing a search that hid the selected card does not move the viewport", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await stubWork(page, MANY_ITEMS);
  await openWork(page);

  await page.getByTestId("work-card").last().click();
  await expect(page.getByTestId("factory-detail").getByRole("heading", { name: LAST_ITEM_TITLE })).toBeInViewport();

  const search = page.getByLabel("Search work");
  await search.fill("Item 305");
  await expect(page.getByTestId("factory-detail")).toHaveCount(0);
  const scrollBeforeClear = await page.evaluate(() => window.scrollY);
  await search.fill("");
  await expect(page.getByTestId("factory-detail")).toBeVisible();
  await page.waitForTimeout(100);
  expect(Math.abs((await page.evaluate(() => window.scrollY)) - scrollBeforeClear)).toBeLessThanOrEqual(1);
});

test("hiding a selected card before its detail loads cancels the pending reveal", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await stubWork(page, MANY_ITEMS, { detailDelay: 800 });
  await openWork(page);

  await page.getByTestId("work-card").last().click();
  const search = page.getByLabel("Search work");
  await search.fill("Item 305");
  await expect(page.getByTestId("factory-detail")).toHaveCount(0);
  await page.waitForTimeout(1000);
  const scrollBeforeClear = await page.evaluate(() => window.scrollY);
  await search.fill("");
  await expect(page.getByTestId("work-card").last()).toBeVisible();
  await expect(page.getByTestId("factory-detail")).toBeVisible();
  await page.waitForTimeout(100);
  expect(Math.abs((await page.evaluate(() => window.scrollY)) - scrollBeforeClear)).toBeLessThanOrEqual(1);
});

test("a missing detail notice is brought into view at 390px", async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await stubWork(page, MANY_ITEMS, { detailStatus: 404 });
  await openWork(page);

  const last = page.getByTestId("work-card").last();
  await last.scrollIntoViewIfNeeded();
  await last.click();

  await expect(page.getByText("This work item no longer exists.")).toBeInViewport();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
});

test("the Work page shows the cost per merged pull request card", async ({ page }) => {
  await stubWork(page);
  await openWork(page);

  const card = page.getByTestId("work-cost-card");
  await expect(card).toBeVisible();
  await expect(card.getByText("Cost per merged pull request")).toBeVisible();
  await expect(card.getByText("Estimated")).toBeVisible();
  await expect(card.getByTestId("work-cost-summary")).toHaveText(
    "About $9.20 per merged pull request. $92.00 for 30 tickets. 16 pull requests, 10 merged.",
  );
});
